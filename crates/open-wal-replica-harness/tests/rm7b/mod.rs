//! Shared by the RM7b test binaries (kickoff J): the cell configuration, the
//! shim, the layout and small checks on the driver's observations.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use open_wal::WalConfig;
use open_wal_replica_harness::driver::{Cluster, ClusterConfig, Event, Step, Stop};
use open_wal_replica_harness::files::{LedgerLine, read_ledger};
use open_wal_replica_harness::layout::{Layout, Split, files_with_suffix, segment_name};
use open_wal_replica_harness::shim::{self, Marker};

/// Small segments: a few 8-record batches fill one.
pub const WAL: WalConfig = WalConfig {
    segment_size: 4096,
    max_record_size: 256,
};
/// Records per primary batch.
pub const BATCH: u64 = 8;

/// The run directory for `name`: `target/tmp/rm7b/<name>`.
pub fn root(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("rm7b")
        .join(name)
}

/// The base seed: `RM7B_SEED`, or 5 (the seed the layout was authored with:
/// its first split is not an empty-prefix roll).
pub fn base_seed() -> u64 {
    std::env::var("RM7B_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5)
}

/// The compiled shim. No `cc` is a HARNESS-ERROR.
pub fn shim_so() -> Step<PathBuf> {
    shim::build(&root("shim")).map_err(Stop::Harness)
}

/// The standard RM7b cluster: the small WAL, 8-record batches, no
/// checkpoints.
pub fn cfg(name: &str, seed: u64) -> ClusterConfig {
    let mut c = ClusterConfig::standard(name, &root(name), seed);
    c.wal = WAL;
    c.primary.batch_records = BATCH;
    c.primary.checkpoint_every = 0;
    c
}

/// The layout of an incarnation-1 log of `seed` and its first split batch.
/// An empty-prefix roll (or no second segment) is INCONCLUSIVE at run time.
pub fn layout(name: &str, seed: u64) -> Step<(Layout, Split)> {
    let l = Layout::compute(&root(&format!("{name}.layout")), seed, WAL, BATCH, 16)
        .map_err(Stop::Harness)?;
    match l.first_split() {
        Some(s) => Ok((l, s)),
        None => Err(Stop::Inconclusive(format!(
            "seed {seed}: the first roll is an empty-prefix roll or there is none (bases {:?}); pick another seed",
            l.bases
        ))),
    }
}

/// The name of the first segment of a fresh log.
pub fn first_segment() -> String {
    segment_name(1)
}

/// FAIL unless `cond`.
pub fn require(cond: bool, what: impl FnOnce() -> String) -> Step<()> {
    if cond {
        Ok(())
    } else {
        Err(Stop::Fail(what()))
    }
}

/// The marker must name `mode`, `file` and the per-file `count`.
pub fn check_marker(m: &Marker, mode: &str, file: &str, count: u64) -> Step<()> {
    if m.mode == mode && m.file == file && m.count == count {
        Ok(())
    } else {
        Err(Stop::Harness(format!(
            "the shim fired at the wrong place: {m:?}, expected mode={mode} file={file} count={count}"
        )))
    }
}

/// The last batch the primary announced (`committing first= last=`).
pub fn last_announced(c: &mut Cluster) -> Step<(u64, u64)> {
    c.refresh();
    c.events
        .iter()
        .rev()
        .find_map(|e| match e {
            Event::Committing { first, last } => Some((*first, *last)),
            _ => None,
        })
        .ok_or_else(|| Stop::Inconclusive("no batch was announced".into()))
}

/// The highest `HELLO.d` / `ACK` / heartbeat value in any proxy file so far
/// (after a refresh of every link).
pub fn highest_wire_value(c: &mut Cluster) -> u64 {
    let mut top = 0;
    for i in 0..c.cfg.replicas.len() {
        c.refresh_link(i);
        for l in &c.link_lines[i] {
            let v = match l.kind.as_str() {
                "hello" => l.u64("d"),
                "ack" | "hb" => l.u64("v"),
                _ => None,
            };
            top = top.max(v.unwrap_or(0));
        }
    }
    top
}

/// Whether the ledger holds a `BATCH` line starting at `first`.
pub fn ledgered(c: &Cluster, first: u64) -> Step<bool> {
    let l = read_ledger(&c.path("primary.ledger"))
        .map_err(|e| Stop::Harness(format!("ledger: {e}")))?
        .map_err(Stop::Harness)?;
    Ok(l.iter()
        .any(|x| matches!(x, LedgerLine::Batch { first: f, .. } if *f == first)))
}

/// Whether `file` contains `needle`.
pub fn log_contains(file: &Path, needle: &str) -> bool {
    std::fs::read_to_string(file).is_ok_and(|s| s.contains(needle))
}

/// A deadline for something a healthy node does at once.
pub const SOON: Duration = Duration::from_secs(10);

/// The highest `ACK` value on link `i` so far.
pub fn highest_ack(c: &mut Cluster, i: usize) -> Option<u64> {
    c.refresh_link(i);
    c.link_lines[i]
        .iter()
        .filter(|l| l.kind == "ack")
        .filter_map(|l| l.u64("v"))
        .max()
}

/// Close the poison window on link `i`: drain the link; if, since
/// `poison_armed`, the primary closed the session before the replica sent an
/// `ERR(Poisoned)` or closed its side, the cell is INCONCLUSIVE (the error
/// had nowhere to go) and `poison_done` is not written; otherwise write
/// `poison_done` and let the validator's rule 7 count.
pub fn poison_done(c: &mut Cluster, i: usize) -> Step<()> {
    c.proxies[i].drain(Duration::from_secs(5));
    c.refresh_link(i);
    let lines = &c.link_lines[i];
    let from = lines
        .iter()
        .rposition(|l| l.kind == "poison_armed")
        .ok_or_else(|| Stop::Harness("no poison_armed line".into()))?;
    let first = lines[from..]
        .iter()
        .find(|l| l.kind == "close" || (l.kind == "err" && l.get("code") == Some("Poisoned")));
    if first.is_some_and(|l| l.kind == "close" && l.get("side") == Some("primary")) {
        return Err(Stop::Inconclusive(
            "the primary closed the session before the replica's ERR(Poisoned)".into(),
        ));
    }
    c.link_marker(i, "poison_done")
}

// ---- LazyFS cells -----------------------------------------------------------

use std::sync::OnceLock;

use open_wal_replica_harness::driver::{Bins, LONG, Outcome, Target, run};
use open_wal_replica_harness::exit;
use open_wal_replica_harness::lazyfs::LazyFs;
use open_wal_replica_harness::validate::{Report, Verdict};

/// The node binaries cargo built for this test run.
pub fn bins() -> Bins {
    Bins {
        primary: PathBuf::from(env!("CARGO_BIN_EXE_repl_primary")),
        replica: PathBuf::from(env!("CARGO_BIN_EXE_repl_replica")),
    }
}

/// The LazyFS mount of this test run. A run without the mount environment
/// is NOT EXERCISED and fails.
pub fn lazy() -> LazyFs {
    LazyFs::from_env().unwrap_or_else(|| {
        panic!(
            "NOT EXERCISED: LAZYFS_MNT / LAZYFS_FIFO / LAZYFS_LOG are not set. Run scripts/replica/harness-lazyfs.sh"
        )
    })
}

static PRECONDITION: OnceLock<Result<(), String>> = OnceLock::new();

/// Which node's WAL directory is on the mount.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnMount {
    /// The primary's.
    Primary,
    /// Replica 0's.
    Replica0,
}

/// A cell configuration with one node's WAL directory on the LazyFS mount:
/// `<mount>/<cell>-<pid>/<node>`, in a fresh subdirectory. Every other file
/// of the run is on the ordinary file system.
pub fn lazy_cfg(name: &str, seed: u64, node: OnMount) -> ClusterConfig {
    let l = lazy();
    let cell = l.mnt.join(format!("{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cell);
    std::fs::create_dir_all(&cell).expect("create the cell directory on the mount");
    let mut c = cfg(name, seed);
    match node {
        OnMount::Primary => c.primary_dir = Some(cell.join("primary")),
        OnMount::Replica0 => c.replicas[0].dir = Some(cell.join(&c.replicas[0].name)),
    }
    c.lazyfs = Some(l);
    c
}

/// Run a LazyFS cell: the once-per-run precondition (N11) and the check that
/// the node's directory is on the FUSE mount come first; a failure of either
/// is HARNESS-ERROR. On the expected verdict the caller removes the run
/// directory; the cell's directory on the mount is removed here on PASS.
pub fn lazy_run(cfg: ClusterConfig, body: impl FnOnce(&mut Cluster) -> Step<Report>) -> Outcome {
    let l = cfg.lazyfs.clone().expect("a LazyFS cell");
    let dir = cfg
        .primary_dir
        .clone()
        .or_else(|| cfg.replicas.iter().find_map(|r| r.dir.clone()))
        .expect("a node directory override");
    let pre = PRECONDITION
        .get_or_init(|| l.precondition(&l.mnt.join(format!("precondition-{}", std::process::id()))))
        .clone();
    let on_mount = l.holds(&dir);
    let o = run(&bins(), cfg, |c| {
        pre.map_err(Stop::Harness)?;
        if !on_mount {
            return Err(Stop::Harness(format!(
                "LazyFS precondition: the node directory {} is not on the FUSE mount {}",
                dir.display(),
                l.mnt.display()
            )));
        }
        body(c)
    });
    if o.verdict == Verdict::Pass {
        if let Some(cell) = dir.parent() {
            let _ = std::fs::remove_dir_all(cell);
        }
    }
    o
}

/// INCONCLUSIVE unless the primary's latest status line shows every replica
/// `Streaming`.
pub fn require_streaming(c: &mut Cluster) -> Step<()> {
    c.refresh();
    let ok = c.last_status().is_some_and(|s| {
        s.inc == c.incarnation && s.replicas.iter().all(|r| r.status == "Streaming")
    });
    if ok {
        c.phases
            .push("replicas Streaming (last status line)".into());
        Ok(())
    } else {
        Err(Stop::Inconclusive(
            "the replicas were not all Streaming in the last status line before the fault".into(),
        ))
    }
}

/// The batch interval of the deterministic primary cells: long enough for
/// the replicas to be `Streaming` before the third batch.
pub const SLOW_BATCH_MS: u64 = 100;

/// Which sync of the primary a deterministic cell targets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Aim {
    /// The k-th sync of the first segment, for a batch that does not split
    /// (A1, A4, N6).
    FirstSegment,
    /// The first data sync of the new segment of the split batch.
    SplitData,
    /// The creation sync of the new segment of the split batch.
    SplitCreation,
}

/// What a held or failed primary commit looked like.
#[derive(Clone, Debug)]
pub struct Shot {
    /// First LSN of the batch in flight.
    pub first: u64,
    /// Last LSN of the batch in flight.
    pub last: u64,
    /// The LSN the next recovery must report after a power cut.
    pub expect_after_cut: u64,
    /// The new segment's file name (split aims).
    pub new_segment: Option<String>,
}

/// Start the replicas, then the primary on a fresh directory with the shim
/// armed (`mode` is `hold` or `eio`) at `aim`, `--announce-commits` and a
/// slow batch interval; wait for the marker and check it; check which batch
/// was in flight.
pub fn shoot_primary(
    c: &mut Cluster,
    name: &str,
    mode: &str,
    aim: Aim,
    extra: &[&str],
) -> Step<Shot> {
    let so = shim_so()?;
    let (l, split) = layout(name, c.cfg.seed)?;
    // First segment: creation sync, then one sync per commit. The last batch
    // that lies wholly inside the first segment is the `commits_before`-th.
    let (target, file, count, first, last, expect) = match aim {
        Aim::FirstSegment => {
            let n = split.commits_before;
            if n < 2 {
                return Err(Stop::Inconclusive(format!(
                    "the first segment holds only {n} whole batches (bases {:?}); pick another seed",
                    l.bases
                )));
            }
            let first = (n - 1) * BATCH + 1;
            (
                format!("path:{}:{}", first_segment(), n + 1),
                first_segment(),
                n + 1,
                first,
                first + BATCH - 1,
                first - 1,
            )
        }
        Aim::SplitData => (
            split.data_target(),
            segment_name(split.base),
            2,
            split.first,
            split.last,
            split.split_lsn,
        ),
        Aim::SplitCreation => (
            split.creation_target(),
            segment_name(split.base),
            1,
            split.first,
            split.last,
            split.split_lsn,
        ),
    };
    let marker = c.path("shim.marker");
    for i in 0..c.cfg.replicas.len() {
        c.start_replica(i, &[])?;
    }
    c.cfg.primary.batch_interval_ms = SLOW_BATCH_MS;
    let env = shim::env(&so, &format!("{mode}@{target}"), &marker);
    let mut args = vec!["--announce-commits"];
    args.extend_from_slice(extra);
    c.start_primary_with(&args, &env)?;
    c.cfg.primary.batch_interval_ms = 10;
    let m = c.wait_marker(&marker, LONG)?;
    check_marker(&m, mode, &file, count)?;
    let got = last_announced(c)?;
    if got != (first, last) {
        return Err(Stop::Inconclusive(format!(
            "the batch in flight is {}..={}, the computed one is {first}..={last}",
            got.0, got.1
        )));
    }
    c.phases.push(format!(
        "{mode} at {target}: batch {first}..={last} in flight"
    ));
    Ok(Shot {
        first,
        last,
        expect_after_cut: expect,
        new_segment: (aim != Aim::FirstSegment).then_some(file),
    })
}

/// After a restart of the primary: `START.durable` must be `want`.
pub fn require_start(c: &mut Cluster, want: u64, why: &str) -> Step<()> {
    let s = c.start_info().expect("start line").clone();
    c.phases.push(format!(
        "restart: START.durable={} oldest={} tail={}",
        s.durable, s.oldest, s.tail
    ));
    if s.tail != "Clean" {
        c.notes.push(format!(
            "a recovering open reported tail {} (evidence only; expected Clean under clear-cache)",
            s.tail
        ));
    }
    require(s.durable == want, || {
        format!("START.durable is {} {why}, expected {want}", s.durable)
    })
}

/// Progress after a restart, then the normal end of a run.
pub fn progress_and_finish(c: &mut Cluster, more: u64) -> Step<Report> {
    let d = c.start_info().map_or(0, |s| s.durable);
    c.wait_durable(d + more)?;
    c.finish()
}

/// A1 / A2: a commit in flight on the primary, power cut, restart.
pub fn a_commit_in_flight(name: &str, aim: Aim) -> Outcome {
    let cfg = lazy_cfg(name, base_seed(), OnMount::Primary);
    lazy_run(cfg, |c| {
        let shot = shoot_primary(c, name, "hold", aim, &[])?;
        require_streaming(c)?;
        c.power_cut(Target::Primary)?;
        let top = highest_wire_value(c);
        require(top < shot.first, || {
            format!(
                "a proxy file shows {top}, inside the batch in flight {}..={}, before the restart (R1)",
                shot.first, shot.last
            )
        })?;
        c.start_primary(&["--announce-commits"])?;
        require_start(c, shot.expect_after_cut, "after the power cut")?;
        if aim == Aim::SplitCreation {
            let want = format!("{}.discarded", shot.new_segment.as_deref().unwrap_or(""));
            let have = files_with_suffix(&c.primary_dir(), ".wal.discarded");
            require(have == [want.clone()], || {
                format!(
                    "expected {want} in the primary's directory after the restart, found {have:?}"
                )
            })?;
            c.phases.push(format!(
                "{want} is in the directory: the cut landed between the file's creation and its first sync"
            ));
        }
        progress_and_finish(c, 200)
    })
}

/// C1 (LazyFS, `lazy == true`) and C2 (no LazyFS): a failed `fdatasync` in a
/// split-batch commit of the primary.
pub fn c_failed_commit(name: &str, aim: Aim, lazy: bool) -> Outcome {
    let body = move |c: &mut Cluster| -> Step<Report> {
        let shot = shoot_primary(c, name, "eio", aim, &[])?;
        let (first, last) = (shot.first, shot.last);
        let code = c.wait_primary_exit(LONG)?;
        require(code == exit::PRIMARY_COMMIT_ERR, || {
            format!("the primary exited with code {code}, expected \"commit failed\"")
        })?;
        c.refresh();
        let d = c
            .events
            .iter()
            .find_map(|e| match e {
                Event::CommitErr { durable } => Some(*durable),
                _ => None,
            })
            .ok_or_else(|| Stop::Fail("no commit_err line".into()))?;
        require(d == shot.expect_after_cut, || {
            format!(
                "commit_err durable={d}, expected the split LSN {}",
                shot.expect_after_cut
            )
        })?;
        require(log_contains(&c.path("primary.log"), "os error 5"), || {
            "the primary's log does not show the errno of the failed sync (os error 5)".into()
        })?;
        require(!ledgered(c, first)?, || {
            format!("the failed batch {first}..={last} has a BATCH line")
        })?;
        if lazy {
            c.power_cut(Target::Primary)?;
        } else {
            for p in &c.proxies {
                p.drain(Duration::from_secs(5));
            }
        }
        let top = highest_wire_value(c);
        require(top < first, || {
            format!(
                "a proxy file shows {top}, inside the failed batch {first}..={last}, before the restart (R1)"
            )
        })?;
        c.phases
            .push(format!("commit_err durable={d}; highest wire value {top}"));
        c.start_primary(&[])?;
        // Without a power cut the failed data sync's records are in the page
        // cache and are recovered; the creation target never wrote them.
        let want = if !lazy && aim == Aim::SplitData {
            last
        } else {
            shot.expect_after_cut
        };
        require_start(c, want, "after the failed commit")?;
        if lazy && aim == Aim::SplitCreation {
            let want = format!("{}.discarded", shot.new_segment.as_deref().unwrap_or(""));
            let have = files_with_suffix(&c.primary_dir(), ".wal.discarded");
            require(have == [want.clone()], || {
                format!("expected {want} in the primary's directory, found {have:?}")
            })?;
        }
        progress_and_finish(c, 200)
    };
    if lazy {
        lazy_run(lazy_cfg(name, base_seed(), OnMount::Primary), body)
    } else {
        run(&bins(), cfg(name, base_seed()), body)
    }
}

/// D: a poisoned replica. With `lazy`, its directory is on the mount and a
/// power cut follows its exit.
pub fn d_poisoned_replica(name: &str, lazy: bool) -> Outcome {
    let body = move |c: &mut Cluster| -> Step<Report> {
        let so = shim_so()?;
        let marker = c.path("shim.marker");
        let first = first_segment();
        c.start_replica(1, &[])?;
        c.link_marker(0, "poison_armed")?;
        // The third sync of the first segment: its creation, one commit that
        // succeeds (and is ACKed), then the one that fails.
        let env = shim::env(&so, &format!("eio@path:{first}:3"), &marker);
        c.start_replica_with(0, &[], &env)?;
        c.start_primary(&[])?;
        let m = c.wait_marker(&marker, LONG)?;
        check_marker(&m, "eio", &first, 3)?;
        // The marker proves the replica's commit failed. A receiver that does
        // not then end as poisoned is a real bug: FAIL, not INCONCLUSIVE.
        let code = match c.wait_replica_exit(0, SOON) {
            Ok(code) => code,
            Err(Stop::Inconclusive(e)) => {
                return Err(Stop::Fail(format!(
                    "the replica's commit failed (shim marker: {} count {}) but it did not exit as poisoned: {e}",
                    m.file, m.count
                )));
            }
            Err(e) => return Err(e),
        };
        require(code == exit::REPLICA_POISONED, || {
            format!("the replica exited with code {code}, expected \"poisoned\"")
        })?;
        poison_done(c, 0)?;
        let acked = highest_ack(c, 0);
        if lazy {
            c.power_cut(Target::Replica(0))?;
            let rec = c.powercut_marker(0)?;
            c.phases.push(format!("power cut: recovered {rec}"));
        }
        let mark = c.link_mark(0);
        c.start_replica(0, &[])?;
        let hello = c.wait_link(0, "HELLO after the restart", mark, LONG, |l| {
            l.kind == "hello"
        })?;
        c.wait_link(0, "SERVING after the restart", mark, LONG, |l| {
            l.kind == "serving"
        })?;
        c.phases.push(format!(
            "poisoned: last ACK {acked:?}; HELLO.d after the restart {:?}; served again",
            hello.u64("d")
        ));
        c.refresh();
        let d = c.last_status().map_or(0, |s| s.durable);
        c.wait_durable(d + 200)?;
        c.finish()
    };
    let seed = base_seed() + 1;
    if lazy {
        lazy_run(lazy_cfg(name, seed, OnMount::Replica0), body)
    } else {
        run(&bins(), cfg(name, seed), body)
    }
}

/// How the replica of B1 is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaAim {
    /// The third sync of its first segment.
    FirstSegment,
    /// The first data sync of its second segment (the replica's segment
    /// names equal the primary's).
    SecondSegmentData,
}

/// B1: one replica, on the mount, held inside a commit; power cut; the
/// `powercut recovered=` marker; restart; converge; **quiesced** validation
/// (so only the marker clause of rule 3 can catch an early ACK).
pub fn b1_replica_commit_in_flight(name: &str, aim: ReplicaAim) -> Outcome {
    let mut cfg = lazy_cfg(name, base_seed(), OnMount::Replica0);
    cfg.replicas.truncate(1);
    cfg.replicas[0].archive = false;
    lazy_run(cfg, |c| {
        let so = shim_so()?;
        // `held(durable, last)`: a status line that can only describe the
        // receiver inside (or about to enter) the targeted commit.
        type Held = Box<dyn Fn(u64, u64) -> bool>;
        let (target, file, count, held): (_, _, _, Held) = match aim {
            // Its creation sync, one commit that succeeds, then the target.
            ReplicaAim::FirstSegment => (
                format!("path:{}:3", first_segment()),
                first_segment(),
                3,
                Box::new(|durable, last| durable > 0 && last > durable),
            ),
            // The commit that reaches the second segment (base `B`) has
            // appended at least record `B`.
            ReplicaAim::SecondSegmentData => {
                let (_, split) = layout(name, c.cfg.seed)?;
                let b = split.base;
                (
                    split.data_target(),
                    segment_name(split.base),
                    2,
                    Box::new(move |durable, last| last >= b && last > durable),
                )
            }
        };
        let marker = c.path("shim.marker");
        let env = shim::env(&so, &format!("hold@{target}"), &marker);
        c.start_replica_with(0, &[], &env)?;
        c.start_primary(&[])?;
        let m = c.wait_marker(&marker, LONG)?;
        check_marker(&m, "hold", &file, count)?;
        // The receiver is single-threaded and is inside `commit`: its status
        // thread shows what it appended.
        let line = c.wait_replica_line(0, "last above durable while held", 0, SOON, |l| {
            l.u64("durable")
                .zip(l.u64("last"))
                .is_some_and(|(d, last)| held(d, last))
        })?;
        let last = line.u64("last").unwrap_or(0);
        c.power_cut(Target::Replica(0))?;
        let rec = c.powercut_marker(0)?;
        if last <= rec {
            return Err(Stop::Inconclusive(format!(
                "the replica's status showed last={last} before the cut, not above the recovered durable_lsn {rec}"
            )));
        }
        c.phases.push(format!(
            "held at {target}: status last={last}, recovered durable_lsn {rec}"
        ));
        c.start_replica(0, &[])?;
        c.refresh();
        let d = c.last_status().map_or(0, |s| s.durable);
        c.wait_durable(d + 200)?;
        c.finish()
    })
}
