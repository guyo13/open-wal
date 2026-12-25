//! LazyFS **torn-write** cases — `torn-op` and `torn-seq` (spec §14.4b; kickoff
//! M2 / M3; audit findings F2, F3, F4 in
//! `docs/research/crash_consistency_audit.md`).
//!
//! This is a `harness = false` test target: a plain program, driven by
//! `scripts/lazyfs-torn.sh`. Under a bare `cargo test` it prints one line and
//! exits 0 (it needs a LazyFS build and FUSE). The fabricated, no-FUSE versions
//! of the same states run per PR in `tests/torn_fabricated.rs`.
//!
//! # One case
//!
//! ```text
//! TORN_CASE=<name> LAZYFS_BIN=<lazyfs> TORN_WORK=<dir> \
//!     cargo test --test lazyfs_torn
//! ```
//! prints exactly one line on stdout,
//! `TORN-VERDICT <case> PASS|VIOLATION(F2)|UNDECIDED(F3:<class>)|INCONCLUSIVE <detail>`
//! (`<class>` is what `open` did in the F3 state: `TornMidLog` today)
//! (and `FAIL <detail>` for a contract failure that is not F2 — a word no
//! manifest entry can match), and writes `<TORN_WORK>/report/<case>.md`.
//!
//! Every LazyFS torn fault kills LazyFS, so each case owns its mounts: mount,
//! set up, arm on the FIFO at a sync point, run the faulted step, see LazyFS
//! die, `fusermount3 -uz`, read the segment image straight from LazyFS's root
//! directory, remount the same root with no fault, verify.
//!
//! # Why a case mounts more than once
//!
//! The FUSE requests LazyFS sees are not the `pwrite`s the WAL issued (the
//! kernel splits them by request size and at a not-up-to-date first page). So
//! every fault is **derived from a fault-free dry run** of the same steps in
//! the same process layout: the dry run's `lfs_write(size=,off=)` lines give
//! the request shapes, the case's *intent* (which bytes persist) is mapped onto
//! them, and the faulted run must show the same shapes or the case is
//! INCONCLUSIVE. A case with two faults (F2(b)) does three runs.
//!
//! # Anti-vacuity (each failure is INCONCLUSIVE, never PASS)
//!
//! - LazyFS logged the persist lines for exactly the intended parts and
//!   `Killing LazyFS pid`, and the process died;
//! - the segment image after the fault equals, byte for byte, the image at the
//!   arming point overlaid with exactly the intended persisted bytes;
//! - `torn_common::analyze` classifies that image as the state the case is
//!   about (which header is zero or torn; where the first CRC-valid stale
//!   record sits relative to the write offset and the scan bound).
//!
//! # Process layout
//!
//! The workload steps run in child processes (this binary re-executed with
//! `TORN_CHILD_OPS`), which append to a ledger **outside** the mount after each
//! `commit` returns. The verification (kickoff M4) runs in this process on the
//! fault-free remount.

mod torn_common;

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use open_wal::{Lsn, Wal, WalConfig};
use torn_common::{
    Dump, Outcome, Plan, SEG_HEADER, State, analyze, encode_run, error_class, framed, payload,
    verify_m4,
};

const SEGMENT_NAME: &str = "00000000000000000001.wal";

// --- geometry and cases ------------------------------------------------------

#[derive(Clone, Copy)]
struct Geom {
    segment_size: u64,
    max_record_size: u32,
    payload_len: usize,
    /// Records committed (and acknowledged) before the torn batch.
    committed: u64,
    /// Records in the torn batch.
    batch: u64,
}

impl Geom {
    fn cfg(&self) -> WalConfig {
        WalConfig {
            segment_size: self.segment_size,
            max_record_size: self.max_record_size,
        }
    }
    fn framed(&self) -> u64 {
        framed(self.payload_len)
    }
    /// Write offset after the committed records: where the batch starts.
    fn x(&self) -> u64 {
        SEG_HEADER + self.committed * self.framed()
    }
    fn batch_end(&self) -> u64 {
        self.x() + self.batch * self.framed()
    }
    fn env(&self) -> String {
        format!(
            "{},{},{}",
            self.segment_size, self.max_record_size, self.payload_len
        )
    }
}

/// Which bytes of the armed step's writes are meant to persist.
#[derive(Clone)]
enum Intent {
    /// These absolute byte ranges of the batch persist; the rest of it is lost.
    Persist(Vec<(u64, u64)>),
    /// `torn-seq` over the dry run's requests (needs at least four of them).
    FirstRequest,
    AllButFirstRequest,
    FirstAndLastRequest,
    /// `torn-seq persist=1`: the first write of the run persists, LazyFS dies
    /// at the second.
    FirstWriteOnly,
    /// `torn-op` on the first write of the run: only its bytes up to this
    /// absolute offset persist.
    FirstWriteUpTo(u64),
}

/// What the armed writes carry, to predict the image after the fault.
#[derive(Clone, Copy)]
enum Data {
    Batch,
    Zeros,
}

struct Stage {
    /// Child processes, in order; the last one contains the `wait` arming point.
    procs: Vec<&'static str>,
    intent: Intent,
    data: Data,
    /// The state the image must be in after this stage's fault.
    expect: State,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    /// All of kickoff M4.
    Contract,
    /// Characterization only (audit F3): report what `open` does.
    F3,
    /// Kickoff N5: the zeroing `open` does is durable when `open` returns, on
    /// the clean-end path (state F2) and on the torn-tail path (any other
    /// state). `open` on the crashed state, drop the handle, `clear-cache`,
    /// read the image from LazyFS's root, reopen.
    ZeroingDurable,
}

struct Case {
    name: &'static str,
    what: &'static str,
    geom: Geom,
    stages: Vec<Stage>,
    kind: Kind,
}

/// The critic's geometry: 1024-byte frames, three committed records, a batch
/// of ten at offset 3136.
const SMALL: Geom = Geom {
    segment_size: 64 * 1024,
    max_record_size: 8192,
    payload_len: 1000,
    committed: 3,
    batch: 10,
};

/// `torn-seq` geometry. 46400-byte frames put the batch at offset 139264, a
/// multiple of 4096, so request boundaries are page-aligned whatever the
/// request size; and neither 128 KiB nor 1 MiB is a multiple of the frame, so
/// a request boundary inside the batch is inside a record. The batch (72
/// records, 3.19 MiB) is more than three 1 MiB requests.
const BIG: Geom = Geom {
    segment_size: 4 * 1024 * 1024,
    max_record_size: 49152,
    payload_len: 46380,
    committed: 3,
    batch: 72,
};

/// F2(b): 256 KiB segment, 80-record batch, so the tail owes more than one
/// 64 KiB zeroing chunk.
const ZEROING: Geom = Geom {
    segment_size: 256 * 1024,
    max_record_size: 8192,
    payload_len: 1000,
    committed: 3,
    batch: 80,
};

const SAME_PROCESS: &str = "open,commit_n,append,wait,commit";

fn cases() -> Vec<Case> {
    let one = |intent, expect| {
        vec![Stage {
            procs: vec![SAME_PROCESS],
            intent,
            data: Data::Batch,
            expect,
        }]
    };
    let (x, end) = (SMALL.x(), SMALL.batch_end());
    vec![
        Case {
            name: "op-prefix",
            what: "torn-op: a prefix of the batch persists ([x, 8192)); plain torn tail",
            geom: SMALL,
            stages: one(Intent::Persist(vec![(x, 8192)]), State::TornTail),
            kind: Kind::Contract,
        },
        Case {
            name: "op-f2-first-block-lost",
            what: "torn-op: everything but the first block [x, 4096) persists; the lost part starts on a record boundary (audit F2)",
            geom: SMALL,
            stages: one(Intent::Persist(vec![(4096, end)]), State::F2),
            kind: Kind::Contract,
        },
        Case {
            name: "op-f3-middle-block-lost",
            what: "torn-op: first and last parts persist, [4096, 8192) is lost; it starts inside record 4 and record 9 is intact within the scan bound (audit F3)",
            geom: SMALL,
            stages: one(Intent::Persist(vec![(x, 4096), (8192, end)]), State::F3),
            kind: Kind::F3,
        },
        Case {
            name: "op-hole-beyond-scan-bound",
            what: "torn-op: the same hole [4096, 8192) with max_record_size 1024, so the next intact record is beyond the scan bound; a correct truncation",
            geom: Geom {
                max_record_size: 1024,
                ..SMALL
            },
            stages: one(
                Intent::Persist(vec![(x, 4096), (8192, end)]),
                State::LongHole,
            ),
            kind: Kind::Contract,
        },
        Case {
            name: "op-f2-after-recovery-new-process",
            what: "the F2 tear ([x, 4096) lost) when the torn commit follows a recovery in a new process; on LazyFS this differs from op-f2-first-block-lost only in the write shape",
            geom: SMALL,
            stages: vec![Stage {
                procs: vec!["open,commit_n", "open,append,wait,commit"],
                intent: Intent::Persist(vec![(4096, end)]),
                data: Data::Batch,
                expect: State::F2,
            }],
            kind: Kind::Contract,
        },
        Case {
            name: "seq-prefix",
            what: "torn-seq: only the first request of a multi-request batch persists",
            geom: BIG,
            stages: vec![Stage {
                procs: vec![SAME_PROCESS],
                intent: Intent::FirstRequest,
                data: Data::Batch,
                expect: State::TornTail,
            }],
            kind: Kind::Contract,
        },
        Case {
            name: "seq-all-but-first",
            what: "torn-seq: every request but the first persists; the batch's first header is zero and stale records follow (audit F2)",
            geom: BIG,
            stages: vec![Stage {
                procs: vec![SAME_PROCESS],
                intent: Intent::AllButFirstRequest,
                data: Data::Batch,
                expect: State::F2,
            }],
            kind: Kind::Contract,
        },
        Case {
            name: "seq-first-and-last",
            what: "torn-seq: the first and the last request persist; the hole starts inside a record and is longer than the scan bound; a correct truncation",
            geom: BIG,
            stages: vec![Stage {
                procs: vec![SAME_PROCESS],
                intent: Intent::FirstAndLastRequest,
                data: Data::Batch,
                expect: State::LongHole,
            }],
            kind: Kind::Contract,
        },
        Case {
            name: "seq-f2b-torn-zeroing",
            what: "F2(b): a torn-op leaves stale records beyond the scan bound ([4096, 16384) lost); after a remount, torn-seq persist=1 armed just before open tears recovery's own zero_to_eof",
            geom: ZEROING,
            stages: vec![
                Stage {
                    procs: vec![SAME_PROCESS],
                    intent: Intent::Persist(vec![
                        (ZEROING.x(), 4096),
                        (16384, ZEROING.batch_end()),
                    ]),
                    data: Data::Batch,
                    expect: State::LongHole,
                },
                Stage {
                    procs: vec!["wait,open"],
                    intent: Intent::FirstWriteOnly,
                    data: Data::Zeros,
                    expect: State::F2,
                },
            ],
            kind: Kind::Contract,
        },
        Case {
            name: "op-f2-zeroing-survives-power-loss",
            what: "kickoff N5: the F2 tear ([x, 4096) of an 80-record batch lost, stale records across two 64 KiB zeroing chunks); open reports StaleBytesCleared; after the handle is dropped and LazyFS's cache is cleared (a power loss), [x, segment_size) is zero in the backing file and a reopen reports Clean",
            geom: ZEROING,
            stages: vec![Stage {
                procs: vec![SAME_PROCESS],
                intent: Intent::Persist(vec![(4096, ZEROING.batch_end())]),
                data: Data::Batch,
                expect: State::F2,
            }],
            kind: Kind::ZeroingDurable,
        },
        Case {
            name: "op-hole-zeroing-survives-power-loss",
            what: "the torn-tail counterpart of kickoff N5: [4096, 16384) of an 80-record batch lost, the next intact record beyond the scan bound; open reports TruncatedAt; after the handle is dropped and LazyFS's cache is cleared, [x, segment_size) is zero in the backing file and a reopen reports Clean. (tests/lazyfs_gate.rs::zeroed_tail_survives_power_loss reads the tail only after a second recovery has zeroed it again, so it cannot see a zeroing that was not durable.)",
            geom: ZEROING,
            stages: vec![Stage {
                procs: vec![SAME_PROCESS],
                intent: Intent::Persist(vec![(ZEROING.x(), 4096), (16384, ZEROING.batch_end())]),
                data: Data::Batch,
                expect: State::LongHole,
            }],
            kind: Kind::ZeroingDurable,
        },
        Case {
            name: "op-f2b-torn-zeroing-first-block",
            what: "F2(b) with a block-aligned tear: the same first fault, then torn-op on the first write of recovery's zero_to_eof so that only its first block [x, 4096) persists",
            geom: ZEROING,
            stages: vec![
                Stage {
                    procs: vec![SAME_PROCESS],
                    intent: Intent::Persist(vec![
                        (ZEROING.x(), 4096),
                        (16384, ZEROING.batch_end()),
                    ]),
                    data: Data::Batch,
                    expect: State::LongHole,
                },
                Stage {
                    procs: vec!["wait,open"],
                    intent: Intent::FirstWriteUpTo(4096),
                    data: Data::Zeros,
                    expect: State::F2,
                },
            ],
            kind: Kind::Contract,
        },
    ]
}

// --- the workload child ------------------------------------------------------

fn append_ledger(path: &str, line: &str) {
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("ledger");
    writeln!(f, "{line}").expect("ledger write");
}

/// Runs the comma-separated ops in `TORN_CHILD_OPS` against `TORN_DIR`. Every
/// result goes to the ledger (`TORN_LEDGER`, outside the mount) **after** the
/// call returned. An op that fails ends the child with exit code 0: a failing
/// `commit` or `open` is what a torn fault looks like from here.
fn child_main(ops: &str) {
    let dir = PathBuf::from(std::env::var("TORN_DIR").expect("TORN_DIR"));
    let ledger = std::env::var("TORN_LEDGER").expect("TORN_LEDGER");
    let g: Vec<u64> = std::env::var("TORN_GEOM")
        .expect("TORN_GEOM")
        .split(',')
        .map(|v| v.parse().unwrap())
        .collect();
    let counts: Vec<u64> = std::env::var("TORN_COUNTS")
        .expect("TORN_COUNTS")
        .split(',')
        .map(|v| v.parse().unwrap())
        .collect();
    let cfg = WalConfig {
        segment_size: g[0],
        max_record_size: g[1] as u32,
    };
    let payload_len = g[2] as usize;
    let (committed, batch) = (counts[0], counts[1]);

    let mut wal: Option<Wal> = None;
    let append = |wal: &mut Wal, n: u64| {
        for _ in 0..n {
            let lsn = wal.last_lsn().0 + 1;
            let got = wal.append(&payload(0, lsn, payload_len)).expect("append");
            assert_eq!(got, Lsn(lsn));
            append_ledger(&ledger, &format!("appended {lsn}"));
        }
    };
    for op in ops.split(',') {
        match op {
            "open" => match Wal::open(&dir, cfg) {
                Ok((w, r)) => {
                    append_ledger(
                        &ledger,
                        &format!(
                            "open-ok durable={} tail={:?}",
                            r.durable_lsn.0, r.tail_state
                        ),
                    );
                    wal = Some(w);
                }
                Err(e) => {
                    append_ledger(&ledger, &format!("open-err {e:?}"));
                    return;
                }
            },
            "commit_n" => {
                let w = wal.as_mut().expect("open first");
                append(w, committed);
                let lsn = w.commit().expect("the setup commit must succeed");
                append_ledger(&ledger, &format!("ack {}", lsn.0));
            }
            "append" => append(wal.as_mut().expect("open first"), batch),
            "wait" => {
                println!("READY");
                std::io::stdout().flush().unwrap();
                let mut line = String::new();
                std::io::stdin().read_line(&mut line).unwrap();
            }
            "commit" => match wal.as_mut().expect("open first").commit() {
                Ok(lsn) => append_ledger(&ledger, &format!("ack {}", lsn.0)),
                Err(e) => {
                    append_ledger(&ledger, &format!("commit-err {e:?}"));
                    return;
                }
            },
            other => panic!("unknown child op {other:?}"),
        }
    }
}

// --- LazyFS mount handling ---------------------------------------------------

struct Env {
    lazyfs_bin: PathBuf,
    /// Per-case work directory (outside any mount).
    work: PathBuf,
    mnt: PathBuf,
    cache: String,
}

struct Mount {
    daemon: Child,
    mnt: PathBuf,
    fifo: PathBuf,
    log: PathBuf,
}

fn is_mounted(mnt: &Path) -> bool {
    let needle = format!(" {} ", mnt.display());
    std::fs::read_to_string("/proc/mounts")
        .map(|s| s.lines().any(|l| l.contains(&needle)))
        .unwrap_or(false)
}

fn fusermount(mnt: &Path, lazy: bool) {
    let flag = if lazy { "-uz" } else { "-u" };
    let _ = Command::new("fusermount3")
        .arg(flag)
        .arg(mnt)
        .stderr(Stdio::null())
        .status();
}

impl Env {
    /// Mount LazyFS over `root`. `seq` numbers the log / config / FIFO files so
    /// that every mount of a case keeps its own log.
    fn mount(&self, root: &Path, seq: usize) -> Result<Mount, String> {
        if is_mounted(&self.mnt) {
            fusermount(&self.mnt, true);
        }
        std::fs::create_dir_all(&self.mnt).map_err(|e| e.to_string())?;
        std::fs::create_dir_all(root).map_err(|e| e.to_string())?;
        let fifo = self.work.join(format!("faults-{seq}.fifo"));
        let log = self.work.join(format!("lazyfs-{seq}.log"));
        let cfg = self.work.join(format!("config-{seq}.toml"));
        let _ = std::fs::remove_file(&fifo);
        let _ = std::fs::remove_file(&log);
        let c_fifo = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        // SAFETY: a valid NUL-terminated path; mkfifo has no other preconditions.
        if unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) } != 0 {
            return Err(format!("mkfifo: {}", std::io::Error::last_os_error()));
        }
        // A torn-specific config: `log_all_operations=true` is what makes the
        // request shapes visible. The clear-cache gate's config is untouched.
        std::fs::write(
            &cfg,
            format!(
                "[faults]\nfifo_path=\"{}\"\n\n[cache]\napply_eviction=false\n\n[cache.simple]\ncustom_size=\"{}\"\nblocks_per_page=1\n\n[filesystem]\nlog_all_operations=true\nlogfile=\"{}\"\n",
                fifo.display(),
                self.cache,
                log.display()
            ),
        )
        .map_err(|e| e.to_string())?;
        let out =
            File::create(self.work.join(format!("mount-{seq}.out"))).map_err(|e| e.to_string())?;
        // `-f`: LazyFS stays in the foreground, so the pid we spawned is the
        // daemon and we can see it die (and kill exactly it, never `pkill`).
        let mut daemon = Command::new(&self.lazyfs_bin)
            .arg(&self.mnt)
            .arg("--config-path")
            .arg(&cfg)
            .args(["-o", "allow_other", "-o", "modules=subdir", "-o"])
            .arg(format!("subdir={}", root.display()))
            .args(["-s", "-f"])
            .stdin(Stdio::null())
            .stdout(out.try_clone().map_err(|e| e.to_string())?)
            .stderr(out)
            .spawn()
            .map_err(|e| format!("cannot start {}: {e}", self.lazyfs_bin.display()))?;
        let start = Instant::now();
        while !is_mounted(&self.mnt) {
            if let Ok(Some(st)) = daemon.try_wait() {
                return Err(format!("LazyFS exited before mounting ({st})"));
            }
            if start.elapsed() > Duration::from_secs(60) {
                let _ = daemon.kill();
                return Err("LazyFS did not mount within 60 s".into());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(Mount {
            daemon,
            mnt: self.mnt.clone(),
            fifo,
            log,
        })
    }
}

impl Mount {
    /// Fault-free teardown.
    fn unmount(mut self) {
        fusermount(&self.mnt, false);
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(10) {
            if let Ok(Some(_)) = self.daemon.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        fusermount(&self.mnt, true);
        let _ = self.daemon.kill(); // our own pid only
        let _ = self.daemon.wait();
    }

    /// After a fault: LazyFS must have killed itself. Returns whether it did.
    fn reap_after_fault(mut self) -> bool {
        let start = Instant::now();
        let mut died = false;
        while start.elapsed() < Duration::from_secs(15) {
            if let Ok(Some(_)) = self.daemon.try_wait() {
                died = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        if !died {
            let _ = self.daemon.kill();
            let _ = self.daemon.wait();
        }
        fusermount(&self.mnt, true);
        died
    }

    fn log_len(&self) -> u64 {
        std::fs::metadata(&self.log).map(|m| m.len()).unwrap_or(0)
    }

    fn log_since(&self, mark: u64) -> String {
        let mut s = String::new();
        if let Ok(mut f) = File::open(&self.log) {
            let _ = f.seek(SeekFrom::Start(mark));
            let mut bytes = Vec::new();
            let _ = f.read_to_end(&mut bytes);
            s = String::from_utf8_lossy(&bytes).into_owned();
        }
        s
    }

    /// Send one fault command and wait until LazyFS logged that it parsed it.
    /// (`configured successfully` proves parsing, not injection.)
    fn arm(&self, command: &str, mark: u64) -> Result<(), String> {
        let start = Instant::now();
        let mut f = loop {
            match OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&self.fifo)
            {
                Ok(f) => break f,
                Err(e)
                    if e.raw_os_error() == Some(libc::ENXIO)
                        && start.elapsed() < Duration::from_secs(5) =>
                {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(e) => return Err(format!("cannot open the faults FIFO: {e}")),
            }
        };
        // One `write(2)` for the command and its newline. LazyFS drops the last
        // byte of whatever one `read` returns. `writeln!(f, "{command}")` — the
        // interpolated form — issues two writes on a `File` (the text, then the
        // newline), and a read between them truncates the command.
        // `writeln!` with a literal and no argument issues one write.
        f.write_all(format!("{command}\n").as_bytes())
            .map_err(|e| e.to_string())?;
        drop(f);
        let start = Instant::now();
        loop {
            let log = self.log_since(mark);
            if log.contains("configured successfully") {
                return Ok(());
            }
            if log.contains("INVALID") || start.elapsed() > Duration::from_secs(10) {
                return Err(format!(
                    "LazyFS did not accept the fault command {command:?}"
                ));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Mount {
    /// `lazyfs::clear-cache`: drop everything that was not synced (a power
    /// loss that LazyFS survives). Waits for LazyFS to log that it is done.
    fn clear_cache(&self) -> Result<(), String> {
        let cleared = |log: &str| log.matches("cache is cleared").count();
        let before = cleared(&self.log_since(0));
        let mut f = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&self.fifo)
            .map_err(|e| format!("cannot open the faults FIFO: {e}"))?;
        // One `write(2)`, as in `arm`.
        f.write_all(b"lazyfs::clear-cache\n")
            .map_err(|e| e.to_string())?;
        drop(f);
        let start = Instant::now();
        while cleared(&self.log_since(0)) <= before {
            if start.elapsed() > Duration::from_secs(30) {
                return Err("clear-cache did not complete within 30 s".into());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }
}

/// Kickoff N5 on the fault-free remount of the crashed state: the zeros
/// recovery wrote are on stable storage when `open` returns.
///
/// 1. `open` reports, for a zero header at `x` (state F2),
///    `StaleBytesCleared { offset: x, first_stale }` with the `first_stale`
///    computed here from the crashed image; for a torn record at `x`,
///    `TruncatedAt { offset: x }`; and `durable_lsn` = the last acknowledged
///    LSN.
/// 2. Drop the handle; `clear-cache` (everything not synced is gone).
/// 3. The image in LazyFS's **root** is zero over `[x, segment_size)`, is
///    `segment_size` long, and is unchanged below `x`.
/// 4. A reopen through the mount reports `Clean` and the same `durable_lsn`,
///    and replays exactly the acknowledged records.
fn verify_zeroing_durable(
    mount: &Mount,
    dir: &Path,
    seg_in_root: &Path,
    g: &Geom,
    crashed: &[u8],
    at_x: torn_common::AtX,
    acked: u64,
) -> Result<String, String> {
    let x = g.x();
    let first_stale = crashed
        .iter()
        .enumerate()
        .skip(x as usize)
        .find(|&(_, &b)| b != 0)
        .map(|(i, _)| i as u64)
        .ok_or("the crashed image holds no non-zero byte beyond x")?;
    let want = match at_x {
        torn_common::AtX::ZeroHeader => open_wal::TailState::StaleBytesCleared {
            segment_base: Lsn(1),
            offset: x,
            first_stale,
        },
        torn_common::AtX::Torn => open_wal::TailState::TruncatedAt {
            segment_base: Lsn(1),
            offset: x,
        },
    };
    let (wal, rep) = Wal::open(dir, g.cfg()).map_err(|e| format!("open failed (D9): {e:?}"))?;
    let open = format!(
        "open=Ok(durable={},tail={:?})",
        rep.durable_lsn.0, rep.tail_state
    );
    if rep.durable_lsn.0 != acked || rep.tail_state != want {
        return Err(format!("{open}: expected durable {acked} and {want:?}"));
    }
    drop(wal);
    mount.clear_cache()?;
    let img = std::fs::read(seg_in_root).map_err(|e| format!("cannot read the root image: {e}"))?;
    if img.len() as u64 != g.segment_size {
        return Err(format!(
            "{open}: after clear-cache the root image is {} bytes, expected {}",
            img.len(),
            g.segment_size
        ));
    }
    if let Some(at) = img.iter().skip(x as usize).position(|&b| b != 0) {
        return Err(format!(
            "{open}: after the handle was dropped and the cache cleared, [{x}, {}) of the backing file is not all zero: first non-zero byte at {} (D10: the zeroing was not durable when open returned)",
            g.segment_size,
            x + at as u64
        ));
    }
    if img[..x as usize] != crashed[..x as usize] {
        return Err(format!("{open}: bytes below x = {x} changed"));
    }
    let (wal, rep2) =
        Wal::open(dir, g.cfg()).map_err(|e| format!("reopen after clear-cache failed: {e:?}"))?;
    if rep2.durable_lsn.0 != acked || rep2.tail_state != open_wal::TailState::Clean {
        return Err(format!(
            "{open}: the reopen after clear-cache reports durable {} tail {:?}, expected {acked} Clean (D7)",
            rep2.durable_lsn.0, rep2.tail_state
        ));
    }
    let mut r = wal.reader_from(Lsn(0)).map_err(|e| format!("{e:?}"))?;
    let mut n = 0u64;
    while let Some(item) = r.next() {
        let (lsn, bytes) = item.map_err(|e| format!("reader: {e:?}"))?;
        n += 1;
        if lsn != Lsn(n) || bytes != payload(0, n, g.payload_len).as_slice() {
            return Err(format!(
                "{open}: replay after clear-cache: record {n} is wrong (D6)"
            ));
        }
    }
    if n != acked {
        return Err(format!(
            "{open}: replay after clear-cache ends at {n}, expected {acked}"
        ));
    }
    Ok(format!(
        "{open} clear-cache root-image-zero=[{x},{}) reopen=Ok(durable={acked},tail=Clean)",
        g.segment_size
    ))
}

/// `(offset, size)` of every `lfs_write` to `seg` in a piece of LazyFS log.
fn writes_in(log: &str, seg: &Path) -> Vec<(u64, u64)> {
    let needle = format!("lfs_write(path={},size=", seg.display());
    let mut out = Vec::new();
    for line in log.lines() {
        if let Some(i) = line.find(&needle) {
            let rest = &line[i + needle.len()..];
            let mut it = rest.trim_end_matches(')').split(",off=");
            if let (Some(size), Some(off)) = (it.next(), it.next()) {
                if let (Ok(size), Ok(off)) = (size.parse(), off.parse()) {
                    out.push((off, size));
                }
            }
        }
    }
    out
}

fn shapes(w: &[(u64, u64)]) -> String {
    let mut parts: Vec<String> = Vec::new();
    // Collapse runs of equal-sized contiguous requests: "64576@3136 3x65536@67712".
    let mut i = 0;
    while i < w.len() {
        let mut n = 1;
        while i + n < w.len() && w[i + n].1 == w[i].1 && w[i + n].0 == w[i].0 + n as u64 * w[i].1 {
            n += 1;
        }
        parts.push(if n > 1 {
            format!("{n}x{}@{}", w[i].1, w[i].0)
        } else {
            format!("{}@{}", w[i].1, w[i].0)
        });
        i += n;
    }
    format!("[{}]", parts.join(" "))
}

// --- deriving a fault from the dry run ---------------------------------------

#[derive(Clone)]
enum Fault {
    TornOp {
        parts: Vec<u64>,
        persist: Vec<usize>,
    },
    TornSeq {
        persist: Vec<usize>,
    },
}

#[derive(Clone)]
struct Derived {
    fault: Fault,
    /// Absolute byte ranges that must be on disk after the fault.
    persisted: Vec<(u64, u64)>,
    /// The requests the faulted run must show after arming (a prefix of the dry run).
    observed: Vec<(u64, u64)>,
    /// The dry run's requests.
    dry: Vec<(u64, u64)>,
    /// Alignment of the persisted / lost boundaries inside the run.
    alignment: String,
}

fn join<T: ToString>(v: &[T]) -> String {
    v.iter().map(T::to_string).collect::<Vec<_>>().join(",")
}

impl Derived {
    fn command(&self, seg: &Path) -> String {
        let cmd = self.command_inner(seg);
        // Harness self-test (`scripts/lazyfs-torn.sh` runs it once): an
        // attribute the FIFO parser does not know makes LazyFS drop the fault.
        // The case must then report INCONCLUSIVE, never a verdict.
        if std::env::var_os("TORN_SELFTEST_NO_INJECT").is_some() {
            return format!("{cmd}::occurrence=1");
        }
        cmd
    }
    fn command_inner(&self, seg: &Path) -> String {
        match &self.fault {
            // Never `occurrence` on the FIFO: it is not an attribute there and
            // the command would be dropped.
            Fault::TornOp { parts, persist } => format!(
                "lazyfs::torn-op::file={}::persist={}::parts_bytes={}",
                seg.display(),
                join(persist),
                join(parts)
            ),
            Fault::TornSeq { persist } => format!(
                "lazyfs::torn-seq::op=write::file={}::persist={}",
                seg.display(),
                join(persist)
            ),
        }
    }
    fn text(&self) -> String {
        match &self.fault {
            Fault::TornOp { parts, persist } => {
                format!(
                    "torn-op parts_bytes={} persist={}",
                    join(parts),
                    join(persist)
                )
            }
            Fault::TornSeq { persist } => format!("torn-seq op=write persist={}", join(persist)),
        }
    }
}

fn alignment(persisted: &[(u64, u64)], run: (u64, u64)) -> String {
    let edges: Vec<u64> = persisted
        .iter()
        .flat_map(|&(a, b)| [a, b])
        .filter(|&e| e > run.0 && e < run.1)
        .collect();
    if edges.iter().all(|e| e % 4096 == 0) {
        "4096".into()
    } else if edges.iter().all(|e| e % 512 == 0) {
        "512".into()
    } else {
        "sub-512".into()
    }
}

fn derive(dry: &[(u64, u64)], intent: &Intent, geom: &Geom) -> Result<Derived, String> {
    if dry.is_empty() {
        return Err("the dry run showed no write to the segment after the arming point".into());
    }
    for pair in dry.windows(2) {
        if pair[0].0 + pair[0].1 != pair[1].0 {
            return Err(format!(
                "the dry run's writes are not contiguous: {}",
                shapes(dry)
            ));
        }
    }
    let run = (dry[0].0, dry[dry.len() - 1].0 + dry[dry.len() - 1].1);
    let max_req = dry.iter().map(|w| w.1).max().unwrap();
    let whole = |i: usize| (dry[i].0, dry[i].0 + dry[i].1);
    let seq = |persist: Vec<usize>| -> Result<Derived, String> {
        if dry.len() < 2 {
            return Err("torn-seq needs a run of at least two writes".into());
        }
        let persisted: Vec<(u64, u64)> = persist.iter().map(|&p| whole(p - 1)).collect();
        // LazyFS kills at the largest persisted index; with persist=1 alone it
        // learns that write 1 was "followed by another" at write 2.
        let last = (*persist.last().unwrap()).max(2);
        Ok(Derived {
            // torn-seq drops whole requests: the boundaries are the kernel's
            // request boundaries (or the WAL's own `pwrite` boundaries).
            alignment: format!("request-boundary/{}", alignment(&persisted, run)),
            fault: Fault::TornSeq { persist },
            persisted,
            observed: dry[..last].to_vec(),
            dry: dry.to_vec(),
        })
    };
    let multi = || -> Result<(), String> {
        if run != (geom.x(), geom.batch_end()) {
            return Err(format!(
                "the dry run's writes {} are not the batch",
                shapes(dry)
            ));
        }
        if dry.len() < 4 || run.1 - run.0 <= 3 * max_req {
            return Err(format!(
                "the batch must span more than three requests; the dry run shows {}",
                shapes(dry)
            ));
        }
        Ok(())
    };
    match intent {
        Intent::FirstWriteOnly => seq(vec![1]),
        Intent::FirstWriteUpTo(end) => {
            let (a, b) = whole(0);
            if !(a < *end && *end < b) {
                return Err(format!(
                    "the first write {} does not straddle offset {end}",
                    shapes(&dry[..1])
                ));
            }
            let persisted = vec![(a, *end)];
            Ok(Derived {
                alignment: alignment(&persisted, (a, b)),
                fault: Fault::TornOp {
                    parts: vec![end - a, b - end],
                    persist: vec![1],
                },
                persisted,
                observed: dry[..1].to_vec(),
                dry: dry.to_vec(),
            })
        }
        Intent::FirstRequest => multi().and_then(|()| seq(vec![1])),
        Intent::AllButFirstRequest => multi().and_then(|()| seq((2..=dry.len()).collect())),
        Intent::FirstAndLastRequest => multi().and_then(|()| seq(vec![1, dry.len()])),
        Intent::Persist(ranges) => {
            if run != (geom.x(), geom.batch_end()) {
                return Err(format!(
                    "the dry run's writes {} are not the batch",
                    shapes(dry)
                ));
            }
            let inside = |a: u64, b: u64| ranges.iter().any(|&(s, e)| s <= a && b <= e);
            let outside = |a: u64, b: u64| ranges.iter().all(|&(s, e)| b <= s || e <= a);
            if dry.len() == 1 {
                // One request: cut it at the intent's edges.
                let mut cuts = vec![run.0, run.1];
                for &(s, e) in ranges {
                    for edge in [s, e] {
                        if edge > run.0 && edge < run.1 {
                            cuts.push(edge);
                        }
                    }
                }
                cuts.sort_unstable();
                cuts.dedup();
                let parts: Vec<u64> = cuts.windows(2).map(|c| c[1] - c[0]).collect();
                let persist: Vec<usize> = cuts
                    .windows(2)
                    .enumerate()
                    .filter(|(_, c)| inside(c[0], c[1]))
                    .map(|(i, _)| i + 1)
                    .collect();
                if persist.is_empty() {
                    return Err("the intent persists nothing".into());
                }
                let persisted: Vec<(u64, u64)> =
                    persist.iter().map(|&p| (cuts[p - 1], cuts[p])).collect();
                Ok(Derived {
                    alignment: alignment(&persisted, run),
                    fault: Fault::TornOp { parts, persist },
                    persisted,
                    observed: dry.to_vec(),
                    dry: dry.to_vec(),
                })
            } else {
                // Several requests: the intent must be a set of whole requests
                // (LazyFS tears one request with torn-op, or drops whole
                // requests with torn-seq, never both).
                let mut persist = Vec::new();
                for (i, _) in dry.iter().enumerate() {
                    let (a, b) = whole(i);
                    if inside(a, b) {
                        persist.push(i + 1);
                    } else if !outside(a, b) {
                        return Err(format!(
                            "the intent cuts inside a request of a multi-request write {}: not expressible as one LazyFS fault",
                            shapes(dry)
                        ));
                    }
                }
                if persist.is_empty() {
                    return Err("the intent persists nothing".into());
                }
                seq(persist)
            }
        }
    }
}

// --- running a case ----------------------------------------------------------

/// A case stops with `Err` when it cannot reach or prove its intended state.
type Inconclusive = String;

/// A stage's result with the mount it left up, or the reason it could not be
/// run and the mount to tear down.
type StageOutcome = Result<(StageResult, Option<Mount>), Box<(Inconclusive, Option<Mount>)>>;

struct Run<'a> {
    env: &'a Env,
    case: &'a Case,
    root: PathBuf,
    ledger: PathBuf,
    mounts: usize,
}

struct StageResult {
    writes: Vec<(u64, u64)>,
    /// Image of the segment after the stage (read from LazyFS's root).
    image: Vec<u8>,
}

impl Run<'_> {
    fn seg_in_root(&self) -> PathBuf {
        self.root.join("wal").join(SEGMENT_NAME)
    }

    fn spawn_child(&self, ops: &str) -> Result<Child, Inconclusive> {
        Command::new(std::env::current_exe().map_err(|e| e.to_string())?)
            .env("TORN_CHILD_OPS", ops)
            .env("TORN_DIR", self.env.mnt.join("wal"))
            .env("TORN_LEDGER", &self.ledger)
            .env("TORN_GEOM", self.case.geom.env())
            .env(
                "TORN_COUNTS",
                format!("{},{}", self.case.geom.committed, self.case.geom.batch),
            )
            .env_remove("TORN_CASE")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|e| format!("cannot start the workload child: {e}"))
    }

    fn wait_child(mut child: Child, what: &str) -> Result<(), Inconclusive> {
        let start = Instant::now();
        loop {
            match child.try_wait() {
                Ok(Some(st)) if st.success() => return Ok(()),
                Ok(Some(st)) => return Err(format!("workload child ({what}) failed: {st}")),
                Ok(None) if start.elapsed() > Duration::from_secs(300) => {
                    let _ = child.kill();
                    return Err(format!("workload child ({what}) hung"));
                }
                Ok(None) => std::thread::sleep(Duration::from_millis(10)),
                Err(e) => return Err(e.to_string()),
            }
        }
    }

    /// Run one stage on a live mount. With `fault`, arm it at the stage's sync
    /// point, check the injection proof, and leave LazyFS dead and unmounted.
    /// Without, the stage runs fault-free and the mount stays up.
    fn stage(&mut self, stage: &Stage, fault: Option<&Derived>, mount: Mount) -> StageOutcome {
        let seg = self.seg_in_root();
        let (last, pre) = stage.procs.split_last().unwrap();
        for ops in pre {
            let r = self.spawn_child(ops).and_then(|c| Self::wait_child(c, ops));
            if let Err(e) = r {
                return Err(Box::new((e, Some(mount))));
            }
        }
        let mut child = match self.spawn_child(last) {
            Ok(c) => c,
            Err(e) => return Err(Box::new((e, Some(mount)))),
        };
        // The sync point: the child has done everything before `wait`.
        let mut ready = String::new();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        if stdout.read_line(&mut ready).is_err() || ready.trim() != "READY" {
            let _ = child.kill();
            return Err(Box::new((
                "the workload child did not reach the arming point".into(),
                Some(mount),
            )));
        }
        // Everything before this point is synced, so LazyFS's root holds it.
        let before = std::fs::read(&seg).unwrap_or_default();
        let mark = mount.log_len();
        if let Some(d) = fault {
            if let Err(e) = mount.arm(&d.command(&seg), mark) {
                let _ = child.kill();
                return Err(Box::new((e, Some(mount))));
            }
        }
        let _ = child.stdin.take().unwrap().write_all(b"go\n");
        if let Err(e) = Self::wait_child(child, last) {
            return Err(Box::new((e, Some(mount))));
        }

        let Some(d) = fault else {
            let writes = writes_in(&mount.log_since(mark), &seg);
            let image = std::fs::read(&seg).unwrap_or_default();
            return Ok((StageResult { writes, image }, Some(mount)));
        };

        // --- the fault must have been injected -------------------------------
        let log_path = mount.log.clone();
        let died = mount.reap_after_fault();
        let log = {
            let mut s = String::new();
            if let Ok(mut f) = File::open(&log_path) {
                let _ = f.seek(SeekFrom::Start(mark));
                let mut b = Vec::new();
                let _ = f.read_to_end(&mut b);
                s = String::from_utf8_lossy(&b).into_owned();
            }
            s
        };
        let fail = |m: String| Err(Box::new((m, None)));
        if !died {
            return fail("LazyFS did not die after the armed step: no fault was injected".into());
        }
        if !log.contains("Killing LazyFS pid") {
            return fail("no `Killing LazyFS pid` line: no fault was injected".into());
        }
        if log.contains("Could not inject") {
            return fail("LazyFS logged `Could not inject`".into());
        }
        match &d.fault {
            Fault::TornOp { .. } => {
                // "Write to path <p>: will persist <n> bytes from offset <o>"
                let mut got = Vec::new();
                for line in log.lines().filter(|l| l.contains("will persist")) {
                    let nums: Vec<u64> = line
                        .rsplit("will persist ")
                        .next()
                        .unwrap_or("")
                        .split(|c: char| !c.is_ascii_digit())
                        .filter_map(|t| t.parse().ok())
                        .collect();
                    if nums.len() == 2 {
                        got.push((nums[1], nums[1] + nums[0]));
                    }
                }
                if got != d.persisted {
                    return fail(format!(
                        "LazyFS persisted {got:?}, the intent was {:?}",
                        d.persisted
                    ));
                }
            }
            Fault::TornSeq { persist } => {
                for p in persist {
                    if !log.contains(&format!("Going to persist the write {p} ")) {
                        return fail(format!("no `Going to persist the write {p}` line"));
                    }
                }
            }
        }
        let writes = writes_in(&log, &seg);
        if writes != d.observed {
            return fail(format!(
                "write shape differs from the dry run: faulted {} vs expected {} (dry run {})",
                shapes(&writes),
                shapes(&d.observed),
                shapes(&d.dry)
            ));
        }

        // --- and it must have left exactly the intended bytes ----------------
        let image = match std::fs::read(&seg) {
            Ok(i) => i,
            Err(e) => return fail(format!("cannot read the segment from LazyFS's root: {e}")),
        };
        let mut want = before.clone();
        let g = &self.case.geom;
        let batch = match stage.data {
            Data::Batch => encode_run(
                g.committed + 1,
                g.committed + g.batch,
                g.payload_len,
                &[g.committed + 1],
            ),
            Data::Zeros => Vec::new(),
        };
        for &(a, b) in &d.persisted {
            for off in a..b {
                want[off as usize] = match stage.data {
                    Data::Batch => batch[(off - g.x()) as usize],
                    Data::Zeros => 0,
                };
            }
        }
        if image != want {
            let first = image.iter().zip(&want).position(|(a, b)| a != b);
            return fail(format!(
                "the segment image after the fault is not `image at arming + intended persisted bytes` (first difference at {first:?}, lengths {} / {})",
                image.len(),
                want.len()
            ));
        }
        if image == before {
            return fail("the fault left the segment unchanged".into());
        }
        Ok((StageResult { writes, image }, None))
    }

    fn mount(&mut self) -> Result<Mount, Inconclusive> {
        self.mounts += 1;
        self.env.mount(&self.root, self.mounts)
    }
}

struct Report {
    lines: Vec<String>,
}

enum Verdict {
    Pass,
    ViolationF2,
    /// Audit F3, with the observed class of `open`'s result (`TornMidLog`,
    /// `Ok`, …): part of the verdict the manifest is compared with.
    UndecidedF3(String),
    Inconclusive,
    Fail,
}

impl Verdict {
    fn word(&self) -> String {
        match self {
            Verdict::Pass => "PASS".into(),
            Verdict::ViolationF2 => "VIOLATION(F2)".into(),
            Verdict::UndecidedF3(class) => format!("UNDECIDED(F3:{class})"),
            Verdict::Inconclusive => "INCONCLUSIVE".into(),
            Verdict::Fail => "FAIL".into(),
        }
    }
}

fn last_ledger(ledger: &Path, key: &str) -> u64 {
    std::fs::read_to_string(ledger)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| {
            l.strip_prefix(key)
                .and_then(|v| v.trim().parse::<u64>().ok())
        })
        .next_back()
        .unwrap_or(0)
}

fn run_case(env: &Env, case: &Case, report: &mut Report) -> (Verdict, String) {
    let g = &case.geom;
    let scan_bound = torn_common::scan_bound(g.max_record_size);
    report.lines.push(format!(
        "- geometry: segment {} B, max_record_size {} (scan bound {scan_bound}), {}-byte frames, {} committed, batch of {} at [{}, {})",
        g.segment_size, g.max_record_size, g.framed(), g.committed, g.batch, g.x(), g.batch_end()
    ));
    let inconclusive = |m: String| (Verdict::Inconclusive, m);

    // Derive fault k from a dry run in which faults 1..k-1 are injected.
    let mut faults: Vec<Derived> = Vec::new();
    let mut final_dump: Option<Dump> = None;
    let mut final_image: Vec<u8> = Vec::new();
    let mut final_root = PathBuf::new();
    let mut final_ledger = PathBuf::new();
    let n = case.stages.len();
    for pass in 0..=n {
        let dry_stage = (pass < n).then_some(pass);
        let root = env.work.join(format!("root-{pass}"));
        let _ = std::fs::remove_dir_all(&root);
        let ledger = env.work.join(format!("ledger-{pass}.txt"));
        let _ = std::fs::remove_file(&ledger);
        let mut run = Run {
            env,
            case,
            root: root.clone(),
            ledger: ledger.clone(),
            mounts: pass * 10,
        };
        let mut mount = match run.mount() {
            Ok(m) => Some(m),
            Err(e) => return inconclusive(e),
        };
        if let Err(e) = std::fs::create_dir_all(env.mnt.join("wal")) {
            mount.take().unwrap().unmount();
            return inconclusive(format!("cannot create the WAL directory on the mount: {e}"));
        }
        for (k, stage) in case.stages.iter().enumerate() {
            let m = match mount.take() {
                Some(m) => m,
                None => match run.mount() {
                    Ok(m) => m,
                    Err(e) => return inconclusive(e),
                },
            };
            let fault = (Some(k) != dry_stage).then(|| faults[k].clone());
            match run.stage(stage, fault.as_ref(), m) {
                Err(failed) => {
                    let (e, m) = *failed;
                    if let Some(m) = m {
                        m.unmount();
                    }
                    return inconclusive(format!("stage {}: {e}", k + 1));
                }
                Ok((res, m)) => {
                    if Some(k) == dry_stage {
                        // The dry run of stage k: derive its fault and stop this pass.
                        if let Some(m) = m {
                            m.unmount();
                        }
                        match derive(&res.writes, &stage.intent, g) {
                            Ok(d) => faults.push(d),
                            Err(e) => {
                                return inconclusive(format!("stage {} dry run: {e}", k + 1));
                            }
                        }
                        break;
                    }
                    // A faulted stage: assert the intended state from the image.
                    let d = &faults[k];
                    let dump = match analyze(&res.image, g.max_record_size, Some(g.payload_len)) {
                        Ok(d) => d,
                        Err(e) => return inconclusive(format!("stage {}: dump: {e}", k + 1)),
                    };
                    if pass == n {
                        report
                            .lines
                            .push(format!("- fault {}: `{}`", k + 1, d.text()));
                        report.lines.push(format!(
                            "  - write shape after arming: dry run {}, faulted run {}",
                            shapes(&d.dry),
                            shapes(&res.writes)
                        ));
                        report.lines.push(format!(
                            "  - persisted {:?}; persisted / lost boundaries: {}",
                            d.persisted, d.alignment
                        ));
                        report
                            .lines
                            .push(format!("  - non-zero ranges left: {}", dump.nonzero_text()));
                        report
                            .lines
                            .push(format!("  - state from the dump: {}", dump.describe()));
                    }
                    if dump.state != stage.expect {
                        return inconclusive(format!(
                            "stage {}: the image is {} but the case is about {:?}",
                            k + 1,
                            dump.describe(),
                            stage.expect
                        ));
                    }
                    let acked = last_ledger(&ledger, "ack ");
                    if dump.run_last < acked {
                        return (
                            Verdict::Fail,
                            format!(
                                "stage {}: the dump holds 1..={} but {acked} was acknowledged (D1)",
                                k + 1,
                                dump.run_last
                            ),
                        );
                    }
                    final_dump = Some(dump);
                    final_image = res.image;
                    mount = None; // LazyFS is dead; the next stage remounts.
                }
            }
        }
        final_root = root;
        final_ledger = ledger;
    }

    let dump = final_dump.expect("at least one stage");
    let acked = last_ledger(&final_ledger, "ack ");
    let appended = last_ledger(&final_ledger, "appended ");
    if acked != g.committed || appended != g.committed + g.batch {
        return inconclusive(format!(
            "ledger: acked {acked}, appended {appended}; expected {} and {}",
            g.committed,
            g.committed + g.batch
        ));
    }
    let detail_head = format!(
        "{} state={} acked={acked} appended={appended}",
        faults
            .iter()
            .map(|d| format!(
                "fault={} dry={} align={}",
                d.text(),
                shapes(&d.dry),
                d.alignment
            ))
            .collect::<Vec<_>>()
            .join(" + "),
        dump.describe()
    );

    // Remount the same root with no fault and verify (kickoff M4).
    let mut run = Run {
        env,
        case,
        root: final_root,
        ledger: final_ledger,
        mounts: 90,
    };
    let mount = match run.mount() {
        Ok(m) => m,
        Err(e) => return inconclusive(e),
    };
    let dir = env.mnt.join("wal");
    let plan = Plan {
        cfg: g.cfg(),
        payload_len: g.payload_len,
        acked,
        appended,
    };
    if case.kind == Kind::ZeroingDurable {
        let seg_in_root = run.seg_in_root();
        if dump.x != g.x() || dump.stale.is_none() {
            mount.unmount();
            return inconclusive(format!(
                "the case needs stale records beyond x = {}; the image is {}",
                g.x(),
                dump.describe()
            ));
        }
        let r = verify_zeroing_durable(
            &mount,
            &dir,
            &seg_in_root,
            g,
            &final_image,
            dump.at_x,
            acked,
        );
        mount.unmount();
        return match r {
            Ok(m) => (Verdict::Pass, format!("{detail_head} {m}")),
            Err(m) => (Verdict::Fail, format!("{detail_head} {m}")),
        };
    }
    // Both passes of `verify_m4` run on the fault-free remount; the second
    // works on a copy of the crashed log taken before the first `open`.
    let v = verify_m4(&dir, &env.mnt.join("wal-copy"), &plan);
    let open = match (&v.recovered, &v.outcome) {
        (Some((d, t)), _) => format!("open=Ok(durable={d},tail={t:?})"),
        (None, Outcome::OpenErr(e)) => format!("open=Err({e})"),
        (None, _) => "open=not-reached".to_string(),
    };
    // M4 step 4's precondition: a CRC-valid stale record beyond the write offset.
    let d10 = if dump.stale.is_some() {
        "d10=exercised(stale record present before recovery)"
    } else {
        "d10=not-exercised(no stale record in this state)"
    };
    let (verdict, tail) = if case.kind == Kind::F3 {
        // Characterization (audit F3): the compared verdict carries the class
        // of what `open` did, as an observation. If `open` succeeded, the
        // contract applies in full before anything is reported.
        let acked_on_disk = format!(
            "nothing-acknowledged-lost-on-disk=yes(dump run 1..={})",
            dump.run_last
        );
        match v.outcome {
            Outcome::OpenErr(e) => (
                Verdict::UndecidedF3(error_class(&e).to_string()),
                format!("{open} {acked_on_disk}"),
            ),
            Outcome::Pass { new_commits } => (
                Verdict::UndecidedF3("Ok".into()),
                format!("{open} {acked_on_disk} new-commits={new_commits} m4-holds"),
            ),
            Outcome::F2 { at_lsn, detail } => (
                Verdict::Fail,
                format!("{open} stale records survive in the F3 state, at-lsn={at_lsn}: {detail}"),
            ),
            Outcome::Fail(m) => (Verdict::Fail, format!("{open} {m}")),
        }
    } else {
        match v.outcome {
            Outcome::Pass { new_commits } => (
                Verdict::Pass,
                format!("{open} {d10} new-commits={new_commits} m4-holds(tail-zero,both-passes)"),
            ),
            Outcome::F2 { at_lsn, detail } => (
                Verdict::ViolationF2,
                format!("{open} at-lsn={at_lsn}: {detail}"),
            ),
            Outcome::Fail(m) => (Verdict::Fail, format!("{open} {m}")),
            Outcome::OpenErr(e) => (Verdict::Fail, format!("open failed (D9): {e}")),
        }
    };
    mount.unmount();
    (verdict, format!("{detail_head} {tail}"))
}

/// The fault derivation on request shapes this machine may not produce (the
/// kernel's first-page split). Pure logic; no mount. Run by the script.
fn selftest_derive() {
    let g = SMALL;
    let (x, end) = (g.x(), g.batch_end());
    let f2 = Intent::Persist(vec![(4096, end)]);
    // One request: torn-op, cut at the block boundary.
    let d = derive(&[(x, end - x)], &f2, &g).unwrap();
    assert_eq!(d.text(), "torn-op parts_bytes=960,9280 persist=2");
    assert_eq!(
        (d.persisted.clone(), d.alignment.as_str()),
        (vec![(4096, end)], "4096")
    );
    // Split at the first page boundary: the same intent is whole requests.
    let split = [(x, 960), (4096, end - 4096)];
    let d = derive(&split, &f2, &g).unwrap();
    assert_eq!(d.text(), "torn-seq op=write persist=2");
    assert_eq!(
        (d.persisted.clone(), d.observed.len()),
        (vec![(4096, end)], 2)
    );
    // An intent that cuts inside a request of a split write is not one fault.
    let f3 = Intent::Persist(vec![(x, 4096), (8192, end)]);
    assert!(derive(&split, &f3, &g).is_err());
    assert_eq!(
        derive(&[(x, end - x)], &f3, &g).unwrap().text(),
        "torn-op parts_bytes=960,4096,5184 persist=1,3"
    );
    // Writes that are not the batch, or no write at all.
    assert!(derive(&[(x + 8, end - x)], &f2, &g).is_err());
    assert!(derive(&[], &f2, &g).is_err());
    // Request-level intents need more than three requests.
    assert!(derive(&split, &Intent::AllButFirstRequest, &g).is_err());
    let b = BIG;
    let m = 1 << 20;
    let four = [
        (b.x(), m),
        (b.x() + m, m),
        (b.x() + 2 * m, m),
        (b.x() + 3 * m, b.batch_end() - b.x() - 3 * m),
    ];
    assert_eq!(
        derive(&four, &Intent::AllButFirstRequest, &b)
            .unwrap()
            .text(),
        "torn-seq op=write persist=2,3,4"
    );
    let d = derive(&four, &Intent::FirstRequest, &b).unwrap();
    assert_eq!(
        (d.text().as_str(), d.observed.len()),
        ("torn-seq op=write persist=1", 2)
    );
    assert_eq!(
        derive(&four, &Intent::FirstAndLastRequest, &b)
            .unwrap()
            .text(),
        "torn-seq op=write persist=1,4"
    );
    // The zeroing run.
    let z = [(3136, 65536), (68672, 960), (69632, 64576)];
    let d = derive(&z, &Intent::FirstWriteUpTo(4096), &ZEROING).unwrap();
    assert_eq!(d.text(), "torn-op parts_bytes=960,64576 persist=1");
    assert_eq!(d.observed, vec![(3136, 65536)]);
    assert!(derive(&z[..1], &Intent::FirstWriteOnly, &ZEROING).is_err());
}

fn main() {
    if let Ok(ops) = std::env::var("TORN_CHILD_OPS") {
        child_main(&ops);
        return;
    }
    let Ok(name) = std::env::var("TORN_CASE") else {
        println!(
            "lazyfs_torn: needs a LazyFS build and FUSE; run scripts/lazyfs-torn.sh (nothing was tested here)"
        );
        return;
    };
    let all = cases();
    if name == "selftest-derive" {
        selftest_derive();
        println!("TORN-SELFTEST derive ok");
        return;
    }
    if name == "list" {
        for c in &all {
            println!("{}", c.name);
        }
        return;
    }
    let Some(case) = all.iter().find(|c| c.name == name) else {
        println!("TORN-VERDICT {name} INCONCLUSIVE unknown case");
        return;
    };
    let lazyfs_bin = PathBuf::from(std::env::var("LAZYFS_BIN").expect("LAZYFS_BIN"));
    let base = PathBuf::from(std::env::var("TORN_WORK").expect("TORN_WORK"));
    let work = base.join(case.name);
    let _ = std::fs::remove_dir_all(&work);
    std::fs::create_dir_all(&work).expect("work dir");
    let env = Env {
        lazyfs_bin,
        mnt: base.join("mnt"),
        work,
        cache: std::env::var("LAZYFS_CACHE").unwrap_or_else(|_| "0.25GB".into()),
    };
    if env.work.to_string_lossy().to_lowercase().contains("-o") {
        // LazyFS's own argument parser rejects a --config-path containing "-o".
        println!(
            "TORN-VERDICT {name} INCONCLUSIVE the work directory {} contains \"-o\", which LazyFS's argument parsing cannot take",
            env.work.display()
        );
        return;
    }
    let mut report = Report {
        lines: vec![
            format!("### `{}`", case.name),
            String::new(),
            format!("{}.", case.what),
            String::new(),
        ],
    };
    let (verdict, detail) = run_case(&env, case, &mut report);
    let line = format!("TORN-VERDICT {} {} {}", case.name, verdict.word(), detail);
    report.lines.push(format!("- verdict: `{line}`"));
    report.lines.push(String::new());
    let dir = base.join("report");
    let _ = std::fs::create_dir_all(&dir);
    let _ = std::fs::write(
        dir.join(format!("{}.md", case.name)),
        report.lines.join("\n"),
    );
    println!("{line}");
}
