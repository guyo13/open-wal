//! §8.1 step 1a, §12, audit F1 — test **P1** (and, through
//! `scripts/m8/dm-flakey.sh f1`, **P2**): a same-boot reopen after a failed
//! sync must not report as durable what only the page cache holds (D1, D3).
//!
//! The state under test: a write-back fails, the kernel marks the failed pages
//! clean and keeps their new bytes, and reports the error once. A reopen in the
//! same boot would read those bytes from the cache, find them CRC-valid, and
//! its own `fdatasync` (on a new descriptor) would return 0. Since §8.1 step 1a
//! every recovering `open` first asks the kernel to release the segment files'
//! cached pages, so recovery reads the device.
//!
//! **Every test here is `#[ignore]` and driven by the environment.** It needs
//! root, a dedicated file system whose device can be made to refuse writes, and
//! two shell commands that switch that fault on and off. Nothing here runs under
//! a bare `cargo test`. The drivers are `scripts/m8/f1-reopen.sh` (a loop device
//! whose backing file is on a full tmpfs; per PR) and `scripts/m8/dm-flakey.sh
//! f1` (dm-flakey; CI only). Each runs the test binary twice per case: built
//! normally, and built with `--features inject_no_cache_drop` (the negative
//! control: the same commit without the cache drop).
//!
//! The test prints exactly one line
//!
//! ```text
//! F1-VERDICT <case> <fs> <class> failed=<variant>(<errno>) d1=… w=… d2=… [aside=…]
//! ```
//!
//! and the driver compares the class with its table. Classes:
//!
//! - `PASS`: the fault fired and the numbers are those of a build that reads
//!   the device.
//! - `VIOLATION(F1)`: the fault fired and the numbers are those of a build that
//!   read the cache: an acknowledged commit was lost. The test then panics with
//!   a message that starts `AUDIT-F1:`.
//! - `MASKED` (case b only): the cached header was accepted (the file was not
//!   set aside) and nothing was lost, because on that kernel the open-time
//!   rewrite of the failed page was stored.
//! - `INCONCLUSIVE(fault-did-not-fire)`: the call under the fault did not fail
//!   as expected, so the run shows nothing.
//! - `INCONCLUSIVE(fs-damaged)`: an `open` after the fault failed with `EROFS`,
//!   `EUCLEAN` / `EBADMSG` or `EIO`: the fault damaged the file system itself.
//! - `FAIL`: anything else.
//!
//! The verdict uses `d1`, `w`, `d2` and the read-back only, never `tail_state`
//! (in the negative-control build it differs by file system).
//!
//! Environment:
//!
//! - `F1_CASE`: `a` (active segment), `b` (roll), `c` (sealed segment after a
//!   failed `open`), `m` (case a with the segment mapped by another process;
//!   prints `F1-LIMIT`, never a verdict).
//! - `F1_DIR`: the WAL directory, on the file system under test; must not exist.
//! - `F1_FS`: a label for the verdict line.
//! - `F1_FAULT_ON`, `F1_FAULT_OFF`: shell commands. The test runs the first
//!   immediately before the failing call and the second as soon as that call
//!   has returned, so the fault lasts one call.
//! - `F1_HEALTHY_DIR` (case c): a directory on a healthy file system in which
//!   the two-segment source log is built.
//!
//! Between the failed call and the reopen the test issues no `fadvise`, no
//! `drop_caches` and no unmount: each could do the work of the rule under test.

// Linux only: the fault, the eviction (`/proc/sys/vm/drop_caches`) and the
// rule under test (§8.3) do not exist elsewhere.
#![cfg(target_os = "linux")]

use std::fs::{self, File};
use std::io::{Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use open_wal::{Lsn, RecoveryReport, Wal, WalConfig, WalError};

const MAX_RECORD: u32 = 4096;
/// Frames to 4032 bytes: with the 64-byte segment header it ends the first page.
const FIRST_PAYLOAD: usize = 4012;
/// Frames to 1024 bytes.
const PAYLOAD: usize = 1000;

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| {
        panic!("{name} is not set: this test is driven by scripts/m8/f1-reopen.sh")
    })
}

/// The payload of record `lsn`: deterministic, never all zero, different for
/// every LSN, so a read-back can be compared byte for byte.
fn payload(lsn: u64) -> Vec<u8> {
    let len = if lsn == 1 { FIRST_PAYLOAD } else { PAYLOAD };
    let seed = lsn.to_le_bytes();
    (0..len)
        .map(|i| seed[i % 8] ^ (i as u8).wrapping_mul(31) ^ 0xA5)
        .collect()
}

fn sh(what: &str, cmd: &str) {
    let status = Command::new("sh")
        .arg("-c")
        .arg(cmd)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .status()
        .unwrap_or_else(|e| panic!("{what}: cannot run sh: {e}"));
    assert!(status.success(), "{what}: `{cmd}` exited with {status}");
}

fn sync_all_file_systems() {
    // SAFETY: `sync(2)` takes no argument and cannot fail.
    unsafe { libc::sync() };
}

/// Drop every clean cached page in the system (the eviction step; root only).
fn evict() {
    sync_all_file_systems();
    fs::write("/proc/sys/vm/drop_caches", "3\n")
        .expect("write 3 to /proc/sys/vm/drop_caches (the test must run as root)");
}

/// Append records `from..=to` (LSNs are assigned densely, so the payload of
/// each is the one `payload` derives from its LSN).
fn append_range(wal: &mut Wal, from: u64, to: u64) {
    for lsn in from..=to {
        let got = wal.append(&payload(lsn)).expect("append");
        assert_eq!(got, Lsn(lsn), "append assigned an unexpected LSN");
    }
}

/// How one call ended, for the verdict line.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    Ok(u64),
    /// Variant name and, where the error carries one, the errno.
    Err(&'static str, Option<i32>),
}

impl std::fmt::Display for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Outcome::Ok(n) => write!(f, "{n}"),
            Outcome::Err(v, Some(e)) => write!(f, "{v}({e})"),
            Outcome::Err(v, None) => write!(f, "{v}"),
        }
    }
}

/// The errno of an `io::Error`, also when it is the source of a wrapping error
/// (the cache-drop error wraps the OS error).
fn errno_of(e: &std::io::Error) -> Option<i32> {
    if let Some(n) = e.raw_os_error() {
        return Some(n);
    }
    let mut src: Option<&(dyn std::error::Error + 'static)> = e.get_ref().map(|r| r as _);
    while let Some(s) = src {
        if let Some(io) = s.downcast_ref::<std::io::Error>() {
            if let Some(n) = io.raw_os_error() {
                return Some(n);
            }
        }
        src = s.source();
    }
    None
}

fn outcome_of_err(e: &WalError) -> Outcome {
    match e {
        WalError::FsyncFailed(io) => Outcome::Err("FsyncFailed", errno_of(io)),
        WalError::Io(io) => Outcome::Err("Io", errno_of(io)),
        WalError::BadSegmentHeader => Outcome::Err("BadSegmentHeader", None),
        WalError::ContiguityViolation => Outcome::Err("ContiguityViolation", None),
        WalError::TornMidLog { .. } => Outcome::Err("TornMidLog", None),
        WalError::Corruption { .. } => Outcome::Err("Corruption", None),
        WalError::Poisoned => Outcome::Err("Poisoned", None),
        WalError::Locked => Outcome::Err("Locked", None),
        _ => Outcome::Err("Other", None),
    }
}

fn outcome<T>(r: &Result<T, WalError>, ok: impl Fn(&T) -> u64) -> Outcome {
    match r {
        Ok(v) => Outcome::Ok(ok(v)),
        Err(e) => outcome_of_err(e),
    }
}

/// V1: the call under the fault failed with the expected variant and a
/// write-error errno.
fn fault_fired(o: &Outcome, variant: &str) -> bool {
    matches!(o, Outcome::Err(v, Some(e)) if *v == variant && (*e == libc::ENOSPC || *e == libc::EIO))
}

/// An `open` after the fault that failed because the file system itself is
/// damaged (read-only remount, metadata corruption, read error).
fn fs_damaged(o: &Outcome) -> bool {
    matches!(
        o,
        Outcome::Err("Io" | "FsyncFailed", Some(e))
            if [libc::EROFS, libc::EUCLEAN, libc::EBADMSG, libc::EIO].contains(e)
    )
}

struct Verdict {
    case: &'static str,
    class: String,
    failed: Outcome,
    d1: String,
    w: String,
    d2: String,
    extra: String,
}

impl Verdict {
    /// Print the verdict line; panic unless the class is `PASS`.
    fn finish(self) -> ! {
        let line = format!(
            "F1-VERDICT {} {} {} failed={} d1={} w={} d2={}{}",
            self.case,
            env("F1_FS"),
            self.class,
            self.failed,
            self.d1,
            self.w,
            self.d2,
            self.extra
        );
        println!("{line}");
        std::io::stdout().flush().ok();
        match self.class.as_str() {
            "PASS" => std::process::exit(0),
            "VIOLATION(F1)" => panic!(
                "AUDIT-F1: a same-boot reopen after a failed sync reported what only the page \
                 cache held, and an acknowledged commit was lost at eviction (D1, D3): {line}"
            ),
            _ => panic!("not PASS: {line}"),
        }
    }
}

/// Read records `1..=durable` back and compare each with what was appended.
/// `Err` names the first difference.
fn read_back(wal: &Wal, durable: u64) -> Result<(), String> {
    let mut r = wal
        .reader_from(Lsn(0))
        .map_err(|e| format!("reader_from: {e:?}"))?;
    let mut expect = 1u64;
    while let Some(item) = r.next() {
        let (lsn, bytes) = item.map_err(|e| format!("reader at {expect}: {e:?}"))?;
        if lsn.0 != expect {
            return Err(format!("reader yielded {} where {expect} was due", lsn.0));
        }
        if bytes != &payload(lsn.0)[..] {
            return Err(format!("record {} is not byte-identical", lsn.0));
        }
        expect += 1;
    }
    if expect != durable + 1 {
        return Err(format!(
            "reader stopped after {}, durable_lsn is {durable}",
            expect - 1
        ));
    }
    Ok(())
}

/// Informational only, never part of a verdict: does a buffered read of `path`
/// differ from an `O_DIRECT` read, and where. (On ext4 it does in the F1 state;
/// on Btrfs it did not although the state was there, so this is no guard.)
fn report_cache_vs_device(path: &Path, len: usize) {
    use std::os::unix::fs::OpenOptionsExt;
    let Ok(mut cached) = File::open(path) else {
        return;
    };
    let mut a = vec![0u8; len];
    if cached.read_exact(&mut a).is_err() {
        return;
    }
    let Ok(direct) = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(path)
    else {
        println!("F1-INFO cache-vs-device: O_DIRECT open refused");
        return;
    };
    // An aligned buffer: `O_DIRECT` needs block alignment.
    let layout = std::alloc::Layout::from_size_align(len, 4096).expect("layout");
    // SAFETY: `len` is non-zero and the layout is valid; the buffer is freed below.
    let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` is valid for `len` bytes and exclusively ours.
    let b = unsafe { std::slice::from_raw_parts_mut(ptr, len) };
    match direct.read_exact_at(b, 0) {
        Ok(()) => match a.iter().zip(b.iter()).position(|(x, y)| x != y) {
            Some(at) => println!(
                "F1-INFO cache-vs-device: buffered and O_DIRECT reads differ from byte {at}"
            ),
            None => println!("F1-INFO cache-vs-device: buffered and O_DIRECT reads are equal"),
        },
        Err(e) => println!("F1-INFO cache-vs-device: O_DIRECT read failed: {e}"),
    }
    // SAFETY: allocated above with the same layout.
    unsafe { std::alloc::dealloc(ptr, layout) };
}

fn seg_name(base: u64) -> String {
    format!("{base:020}.wal")
}

/// A child process that maps `path` read-only and shared, touches every page
/// and stays alive until its stdin is closed (case m). It lives across the
/// reopen and the commit that follows, and is stopped before the eviction.
struct Mapper {
    child: std::process::Child,
}

impl Mapper {
    fn spawn(path: &Path) -> Mapper {
        let mut child = Command::new(std::env::current_exe().expect("current_exe"))
            .args(["--ignored", "--exact", "f1_mapper_child", "--nocapture"])
            .env("F1_MAP_FILE", path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn the mapper child");
        // Wait until it has touched every page.
        let mut out = child.stdout.take().expect("child stdout");
        let mut seen = Vec::new();
        let mut byte = [0u8; 1];
        while !seen.ends_with(b"F1-MAPPED\n") {
            let n = out.read(&mut byte).expect("read from the mapper child");
            assert!(n == 1, "the mapper child exited before it mapped the file");
            seen.push(byte[0]);
        }
        Mapper { child }
    }

    fn stop(mut self) {
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}

/// The body of the mapper child (see [`Mapper`]). Does nothing unless
/// `F1_MAP_FILE` is set.
#[test]
#[ignore = "helper process of case m; spawned by f1_case"]
fn f1_mapper_child() {
    let Ok(path) = std::env::var("F1_MAP_FILE") else {
        return;
    };
    use std::os::fd::AsRawFd;
    let file = File::open(&path).expect("open the file to map");
    let len = file.metadata().expect("metadata").len() as usize;
    // SAFETY: a read-only shared mapping of a regular file we hold open; the
    // result is checked against MAP_FAILED.
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            0,
        )
    };
    assert!(ptr != libc::MAP_FAILED, "mmap failed");
    let mut sum = 0u64;
    for off in (0..len).step_by(4096) {
        // SAFETY: `off < len`, inside the mapping.
        sum += u64::from(unsafe { std::ptr::read_volatile((ptr as *const u8).add(off)) });
    }
    println!("F1-MAPPED");
    std::io::stdout().flush().ok();
    // Stay alive, with the pages mapped, until the parent closes our stdin.
    let mut sink = Vec::new();
    let _ = std::io::stdin().read_to_end(&mut sink);
    std::hint::black_box(sum);
}

#[test]
#[ignore = "needs root and a faultable file system; run through scripts/m8/f1-reopen.sh"]
fn f1_case() {
    // With `--nocapture` the harness has printed "test f1_case ... " without a
    // newline; end that line so every line of ours starts in column 0 (the
    // driver matches `^F1-VERDICT`).
    println!();
    let case = env("F1_CASE");
    let dir = PathBuf::from(env("F1_DIR"));
    assert!(
        !dir.exists(),
        "F1_DIR {dir:?} already exists: every case needs a new file system and a cold start"
    );
    match case.as_str() {
        "a" => case_a(&dir, false),
        "m" => case_a(&dir, true),
        "b" => case_b(&dir),
        "c" => case_c(&dir),
        other => panic!("unknown F1_CASE {other:?} (a, b, c or m)"),
    }
}

/// P1a (and P1m when `mapped`): the failed sync is `commit`'s, on the active
/// segment. 1 MiB segment; batch A ends at byte 262144, so the failing batch
/// starts on a page boundary, in blocks never written, past 256 KiB.
fn case_a(dir: &Path, mapped: bool) {
    let cfg = WalConfig {
        segment_size: 1 << 20,
        max_record_size: MAX_RECORD,
    };
    // A cold start: a recovering `open` would zero (write) the whole tail and
    // the fault, which fails writes to never-written blocks, could not fire.
    let (mut wal, _) = Wal::open(dir, cfg).expect("cold start");
    append_range(&mut wal, 1, 253);
    assert_eq!(wal.commit().expect("batch A"), Lsn(253));

    // No metadata write may be pending when the fault starts.
    sync_all_file_systems();
    sh("fault on", &env("F1_FAULT_ON"));
    append_range(&mut wal, 254, 259);
    let b = wal.commit();
    sh("fault off", &env("F1_FAULT_OFF"));
    let failed = outcome(&b, |l| l.0);
    let durable_after_failure = wal.durable_lsn();
    drop(wal);

    let case = if mapped { "m" } else { "a" };
    let mut v = Verdict {
        case,
        class: String::new(),
        failed: failed.clone(),
        d1: "-".into(),
        w: "-".into(),
        d2: "-".into(),
        extra: String::new(),
    };
    if !fault_fired(&failed, "FsyncFailed") {
        v.class = "INCONCLUSIVE(fault-did-not-fire)".into();
        v.finish();
    }
    assert_eq!(
        durable_after_failure,
        Lsn(253),
        "durable_lsn() moved past the last synced batch after FsyncFailed (§12)"
    );

    let seg = dir.join(seg_name(1));
    report_cache_vs_device(&seg, 1 << 20);
    let mapper = mapped.then(|| Mapper::spawn(&seg));

    // The reopen §12 prescribes, in the same boot.
    let r1 = Wal::open(dir, cfg);
    let d1 = outcome(&r1, |(_, rep): &(Wal, RecoveryReport)| rep.durable_lsn.0);
    v.d1 = d1.to_string();
    let (mut wal, rep1) = match r1 {
        Ok(x) => x,
        Err(_) => {
            v.class = if fs_damaged(&d1) {
                "INCONCLUSIVE(fs-damaged)".into()
            } else {
                "FAIL".into()
            };
            v.finish();
        }
    };
    println!("F1-INFO first reopen: {rep1:?}");
    let next = rep1.durable_lsn.0 + 1;
    wal.append(&payload(next)).expect("append after the reopen");
    let w = outcome(&wal.commit(), |l| l.0);
    v.w = w.to_string();
    drop(wal);

    // The mapping ends here, before the eviction: a page that is still mapped
    // is not evicted by `drop_caches` either, and `d2` is meant to show what
    // the device holds.
    if let Some(m) = mapper {
        m.stop();
    }
    evict();
    let r2 = Wal::open(dir, cfg);
    let d2 = outcome(&r2, |(_, rep): &(Wal, RecoveryReport)| rep.durable_lsn.0);
    v.d2 = d2.to_string();
    let readable = match &r2 {
        Ok((wal, rep)) => {
            println!("F1-INFO reopen after eviction: {rep:?}");
            read_back(wal, rep.durable_lsn.0)
        }
        Err(e) => Err(format!("open failed: {e:?}")),
    };

    if mapped {
        // Informational: the limit, with its numbers. Never a verdict.
        println!("F1-LIMIT mapped d1={} w={} d2={}", v.d1, v.w, v.d2);
        std::io::stdout().flush().ok();
        std::process::exit(0);
    }

    let nums = (d1, w, d2.clone());
    v.class = if nums == (Outcome::Ok(253), Outcome::Ok(254), Outcome::Ok(254)) {
        match readable {
            Ok(()) => "PASS".into(),
            Err(why) => {
                v.extra = format!(" readback=\"{why}\"");
                "FAIL".into()
            }
        }
    } else if nums == (Outcome::Ok(259), Outcome::Ok(260), Outcome::Ok(253)) {
        "VIOLATION(F1)".into()
    } else if fs_damaged(&d2) {
        "INCONCLUSIVE(fs-damaged)".into()
    } else {
        "FAIL".into()
    };
    v.finish();
}

/// P1b: the failed sync is the one inside `segment::create`, during a roll.
/// 64 KiB segment, filled exactly by batch A.
fn case_b(dir: &Path) {
    let cfg = WalConfig {
        segment_size: 65536,
        max_record_size: MAX_RECORD,
    };
    let (mut wal, _) = Wal::open(dir, cfg).expect("cold start");
    append_range(&mut wal, 1, 61);
    assert_eq!(wal.commit().expect("batch A"), Lsn(61));

    sync_all_file_systems();
    sh("fault on", &env("F1_FAULT_ON"));
    append_range(&mut wal, 62, 67);
    let b = wal.commit();
    sh("fault off", &env("F1_FAULT_OFF"));
    let failed = outcome(&b, |l| l.0);
    drop(wal);

    let mut v = Verdict {
        case: "b",
        class: String::new(),
        failed: failed.clone(),
        d1: "-".into(),
        w: "-".into(),
        d2: "-".into(),
        extra: " aside=-".into(),
    };
    if !fault_fired(&failed, "Io") {
        v.class = "INCONCLUSIVE(fault-did-not-fire)".into();
        v.finish();
    }
    report_cache_vs_device(&dir.join(seg_name(62)), 65536);

    let r1 = Wal::open(dir, cfg);
    let d1 = outcome(&r1, |(_, rep): &(Wal, RecoveryReport)| rep.durable_lsn.0);
    v.d1 = d1.to_string();
    // Was the new segment set aside as an incomplete create (the device holds
    // no header), or was its cached header accepted?
    let aside = dir.join(format!("{}.discarded", seg_name(62))).exists();
    v.extra = format!(" aside={}", if aside { "yes" } else { "no" });
    let (mut wal, rep1) = match r1 {
        Ok(x) => x,
        Err(_) => {
            v.class = if fs_damaged(&d1) {
                "INCONCLUSIVE(fs-damaged)".into()
            } else {
                "FAIL".into()
            };
            v.finish();
        }
    };
    println!("F1-INFO first reopen: {rep1:?}");
    let mut w = Outcome::Ok(rep1.durable_lsn.0);
    for _ in 0..2 {
        let next = wal.last_lsn().0 + 1;
        wal.append(&payload(next)).expect("append after the reopen");
        w = outcome(&wal.commit(), |l| l.0);
        if !matches!(w, Outcome::Ok(_)) {
            break;
        }
    }
    v.w = w.to_string();
    drop(wal);

    evict();
    let r2 = Wal::open(dir, cfg);
    let d2 = outcome(&r2, |(_, rep): &(Wal, RecoveryReport)| rep.durable_lsn.0);
    v.d2 = d2.to_string();
    let readable = match &r2 {
        Ok((wal, rep)) => {
            println!("F1-INFO reopen after eviction: {rep:?}");
            read_back(wal, rep.durable_lsn.0)
        }
        Err(e) => Err(format!("open failed: {e:?}")),
    };

    let head = (d1, w);
    let expected_head = (Outcome::Ok(61), Outcome::Ok(63));
    v.class = if head == expected_head && d2 == Outcome::Ok(63) && readable.is_ok() {
        if aside {
            "PASS".into()
        } else {
            // The cached header was read, and on this kernel the open-time
            // rewrite of that page was stored: nothing was lost.
            "MASKED".into()
        }
    } else if head == expected_head && d2 == Outcome::Ok(61) && !aside {
        "VIOLATION(F1)".into()
    } else if fs_damaged(&d2) {
        "INCONCLUSIVE(fs-damaged)".into()
    } else {
        if let Err(why) = readable {
            v.extra.push_str(&format!(" readback=\"{why}\""));
        }
        "FAIL".into()
    };
    v.finish();
}

/// Copy a file with plain reads and writes; no sync.
fn plain_copy(from: &Path, to: &Path) {
    let bytes = fs::read(from).unwrap_or_else(|e| panic!("read {from:?}: {e}"));
    let mut out = File::create(to).unwrap_or_else(|e| panic!("create {to:?}: {e}"));
    out.write_all(&bytes)
        .unwrap_or_else(|e| panic!("write {to:?}: {e}"));
}

/// P1c: a log restored by copy while the device refuses writes. The highest
/// segment is copied and synced before the fault; only the sealed segment 1 is
/// copied under it. `open` fails; the fault clears; the next `open` must not
/// report the log.
fn case_c(dir: &Path) {
    let cfg = WalConfig {
        segment_size: 65536,
        max_record_size: MAX_RECORD,
    };
    // The source log, on a healthy file system: 61 records fill segment 1, six
    // more are in segment 62.
    let healthy = PathBuf::from(env("F1_HEALTHY_DIR")).join("f1c-source");
    let _ = fs::remove_dir_all(&healthy);
    {
        let (mut wal, _) = Wal::open(&healthy, cfg).expect("cold start of the source log");
        append_range(&mut wal, 1, 61);
        assert_eq!(wal.commit().expect("source batch A"), Lsn(61));
        append_range(&mut wal, 62, 67);
        assert_eq!(wal.commit().expect("source batch B"), Lsn(67));
    }
    assert!(healthy.join(seg_name(1)).exists() && healthy.join(seg_name(62)).exists());

    fs::create_dir(dir).expect("create the WAL directory on the file system under test");
    plain_copy(&healthy.join(seg_name(62)), &dir.join(seg_name(62)));
    sync_all_file_systems();
    sh("fault on", &env("F1_FAULT_ON"));
    plain_copy(&healthy.join(seg_name(1)), &dir.join(seg_name(1)));
    let f = Wal::open(dir, cfg);
    sh("fault off", &env("F1_FAULT_OFF"));
    let failed = outcome(&f, |(_, rep): &(Wal, RecoveryReport)| rep.durable_lsn.0);
    drop(f);

    let mut v = Verdict {
        case: "c",
        class: String::new(),
        failed: failed.clone(),
        d1: "-".into(),
        w: "-".into(),
        d2: "-".into(),
        extra: String::new(),
    };
    // V1 for this case. `BadSegmentHeader` also shows that the fault fired: the
    // write-back of the copy had already failed when `open` ran, the pages were
    // clean, the drop released them and the device holds no header.
    let fired_sync = fault_fired(&failed, "FsyncFailed");
    let fired_header = failed == Outcome::Err("BadSegmentHeader", None);
    if !(fired_sync || fired_header) {
        v.class = "INCONCLUSIVE(fault-did-not-fire)".into();
        v.finish();
    }
    report_cache_vs_device(&dir.join(seg_name(1)), 65536);

    let r1 = Wal::open(dir, cfg);
    let d1 = outcome(&r1, |(_, rep): &(Wal, RecoveryReport)| rep.durable_lsn.0);
    v.d1 = d1.to_string();
    match r1 {
        Err(_) => {
            v.class = if d1 == Outcome::Err("BadSegmentHeader", None) {
                // The device does not hold segment 1, and `open` says so.
                "PASS".into()
            } else if fs_damaged(&d1) {
                "INCONCLUSIVE(fs-damaged)".into()
            } else {
                "FAIL".into()
            };
            v.finish();
        }
        Ok((mut wal, rep1)) => {
            println!("F1-INFO first reopen: {rep1:?}");
            let next = wal.last_lsn().0 + 1;
            wal.append(&payload(next)).expect("append after the reopen");
            let w = outcome(&wal.commit(), |l| l.0);
            v.w = w.to_string();
            drop(wal);
            evict();
            let r2 = Wal::open(dir, cfg);
            let d2 = outcome(&r2, |(_, rep): &(Wal, RecoveryReport)| rep.durable_lsn.0);
            v.d2 = d2.to_string();
            // The reopen reported a log the device does not hold. It is the F1
            // signature when the acknowledged commit is then lost.
            v.class = if fired_sync
                && d1 == Outcome::Ok(67)
                && w == Outcome::Ok(68)
                && d2 == Outcome::Err("BadSegmentHeader", None)
            {
                "VIOLATION(F1)".into()
            } else if fs_damaged(&d2) {
                "INCONCLUSIVE(fs-damaged)".into()
            } else {
                "FAIL".into()
            };
            v.finish();
        }
    }
}
