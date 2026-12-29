//! The RM8b soak's building blocks (kickoff S; replica spec §14 RM8, §15.6,
//! §15.8). The soak itself is `tests/soak.rs`: the multi-process harness run
//! against a wall-clock budget, validated at every round boundary.
//!
//! - [`Kind`] and [`WEIGHTS`]: what a round can do, and how often.
//! - [`ProcSample`], [`dir_bytes`], [`Gates`], [`NodeMonitor`]: the resource
//!   monitors and their bounded-growth gates.
//! - [`snapshot_wal_dir`], [`copy_suffix`], [`copy_dir`]: a **live snapshot**
//!   of a quiesced node's files, which the unchanged validator then reads.
//! - [`archive_check`]: the end-of-run check of the archive replica, written
//!   independently of the validator.
//!
//! # Why a snapshot
//! The validator opens every WAL directory, so it needs directories no node
//! holds. Stopping the nodes at every round would reset what the monitors
//! watch (descriptors, memory and threads of one long-lived process). At a
//! round boundary the primary is quiesced and every replica has acknowledged
//! its durable LSN, so no node writes: sealed segments (immutable, WAL D12)
//! are hard-linked, the active segment is copied, and recovery runs on the
//! copy. A recovering `open` writes only to the active segment (WAL §8.2.1)
//! and to the directory, so the live files are never written through a link.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use open_wal::{Lsn, Wal, WalConfig};

use crate::files::{LedgerLine, read_ledger};
use crate::layout::{bases_in, segment_name};
use crate::payload;

/// What one round of the soak does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// SIGKILL the primary (half of the time inside a burst commit), restart.
    KillPrimary,
    /// SIGKILL a replica, ordinary or archive (half of the time while a burst
    /// is in flight), record what it recovered to, restart.
    KillReplica,
    /// SIGSTOP a node for longer than its peers' timeout, then SIGCONT.
    Pause,
    /// The proxy refuses the link (and cuts it) for a few reconnects.
    Partition,
    /// The proxy delays and throttles the link.
    SlowLink,
    /// The proxy silently discards frames in one or both directions.
    Blackhole,
    /// The proxy cuts the link in the middle of a `RECORD` frame.
    Cut,
    /// The proxy forwards one `RECORD` twice, or not at all.
    DupDrop,
    /// The proxy flips one payload byte of a `RECORD`.
    Corrupt,
    /// One batch longer than the ring: a replica falls back to catch-up.
    Burst,
    /// One checkpoint of the primary, asked for now.
    Checkpoint,
    /// An ordinary replica is stranded on purpose (partitioned past
    /// `max_lag`), answered `RESEED_REQUIRED`, and re-seeded by the driver.
    Reseed,
    /// The archive replica is held behind past `max_lag` while the primary
    /// checkpoints; pinned, it must be served again.
    ArchiveLag,
    /// Nothing: the system runs undisturbed for a moment.
    Quiet,
}

/// The weights of the round kinds. A kind is chosen with probability
/// `weight / sum`. Printed at the start of every run and written to the
/// evidence.
pub const WEIGHTS: [(Kind, u32); 14] = [
    (Kind::KillPrimary, 8),
    (Kind::KillReplica, 12),
    (Kind::Pause, 8),
    (Kind::Partition, 8),
    (Kind::SlowLink, 4),
    (Kind::Blackhole, 6),
    (Kind::Cut, 8),
    (Kind::DupDrop, 8),
    (Kind::Corrupt, 4),
    (Kind::Burst, 8),
    (Kind::Checkpoint, 5),
    (Kind::Reseed, 2),
    (Kind::ArchiveLag, 2),
    (Kind::Quiet, 5),
];

impl Kind {
    /// A stable name (evidence keys, messages).
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Kind::KillPrimary => "kill_primary",
            Kind::KillReplica => "kill_replica",
            Kind::Pause => "pause",
            Kind::Partition => "partition",
            Kind::SlowLink => "slow_link",
            Kind::Blackhole => "blackhole",
            Kind::Cut => "cut",
            Kind::DupDrop => "dup_drop",
            Kind::Corrupt => "corrupt",
            Kind::Burst => "burst",
            Kind::Checkpoint => "checkpoint",
            Kind::Reseed => "reseed",
            Kind::ArchiveLag => "archive_lag",
            Kind::Quiet => "quiet",
        }
    }

    /// The kind that owns `ticket`, a value in `0..` the sum of the weights.
    #[must_use]
    pub fn pick(ticket: u64) -> Kind {
        let mut left = ticket % weight_sum();
        for (k, w) in WEIGHTS {
            if left < u64::from(w) {
                return k;
            }
            left -= u64::from(w);
        }
        unreachable!("ticket is below the sum of the weights")
    }
}

/// The sum of [`WEIGHTS`].
#[must_use]
pub fn weight_sum() -> u64 {
    WEIGHTS.iter().map(|(_, w)| u64::from(*w)).sum()
}

/// The weights, as text (`kill_primary=8 …`).
#[must_use]
pub fn weights_line() -> String {
    WEIGHTS
        .iter()
        .map(|(k, w)| format!("{}={w}", k.name()))
        .collect::<Vec<_>>()
        .join(" ")
}

// ---- monitors ---------------------------------------------------------------

/// One sample of a process, read from `/proc`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProcSample {
    /// Open file descriptors (`/proc/<pid>/fd`).
    pub fds: u64,
    /// Resident memory in bytes (`/proc/<pid>/statm`).
    pub rss: u64,
    /// Threads (`/proc/<pid>/status`).
    pub threads: u64,
}

impl ProcSample {
    /// Sample `pid`. `None` when the process is gone or `/proc` cannot be
    /// read: the caller must not treat that as a pass.
    #[must_use]
    pub fn read(pid: u32) -> Option<ProcSample> {
        let fds = std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?.count() as u64;
        let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
        let pages: u64 = statm.split_ascii_whitespace().nth(1)?.parse().ok()?;
        // SAFETY: `sysconf` with a valid constant name has no preconditions.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        let threads = status
            .lines()
            .find_map(|l| l.strip_prefix("Threads:"))?
            .trim()
            .parse()
            .ok()?;
        Some(ProcSample {
            fds,
            rss: pages * u64::try_from(page).ok()?,
            threads,
        })
    }
}

/// The total size of the regular files directly in `dir` (a WAL directory has
/// no subdirectories). A missing directory is 0 bytes.
#[must_use]
pub fn dir_bytes(dir: &Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return 0;
    };
    rd.flatten()
        .filter_map(|e| e.metadata().ok())
        .filter(std::fs::Metadata::is_file)
        .map(|m| m.len())
        .sum()
}

/// The bounded-growth gates. A process is compared with **its own baseline**:
/// its first sample at a round boundary (quiesced, every session up).
#[derive(Clone, Copy, Debug)]
pub struct Gates {
    /// Descriptors above the baseline.
    pub fd_slack: u64,
    /// Threads above the baseline.
    pub thread_slack: u64,
    /// Resident bytes above the baseline.
    pub rss_slack: u64,
    /// The primary's WAL directory, in bytes, **right after a checkpoint at
    /// a round boundary** (every replica has acknowledged the durable LSN, so
    /// the bound is the durable LSN and only the active segment should
    /// remain). Its size during a round is not gated: a pinned archive that
    /// is down keeps the primary's log by design.
    pub primary_dir: u64,
    /// An ordinary replica's WAL directory, in bytes.
    pub replica_dir: u64,
}

impl Default for Gates {
    fn default() -> Gates {
        Gates {
            fd_slack: 4,
            thread_slack: 2,
            rss_slack: 64 << 20,
            primary_dir: 256 << 10,
            replica_dir: 32 << 20,
        }
    }
}

/// The monitor of one node across its process incarnations.
#[derive(Clone, Debug, Default)]
pub struct NodeMonitor {
    /// The node's name.
    pub name: String,
    pid: u32,
    base: ProcSample,
    /// Process incarnations sampled at least once.
    pub processes: u64,
    /// Samples taken.
    pub samples: u64,
    /// The first baseline of the run.
    pub first_base: ProcSample,
    /// The highest value of each field over the run.
    pub peak: ProcSample,
    /// The largest growth of each field above a process's own baseline.
    pub growth: ProcSample,
    /// The WAL directory's size: first sample, latest, highest.
    pub dir: (u64, u64, u64),
}

impl NodeMonitor {
    /// A monitor for `name`.
    #[must_use]
    pub fn new(name: &str) -> NodeMonitor {
        NodeMonitor {
            name: name.to_owned(),
            ..NodeMonitor::default()
        }
    }

    /// Record one sample of process `pid` and its directory's size. Returns
    /// the breaches of `gates` (`dir_gate`: the directory's ceiling, `None`
    /// for the archive, whose directory grows by design).
    pub fn record(
        &mut self,
        pid: u32,
        s: ProcSample,
        dir: u64,
        gates: &Gates,
        dir_gate: Option<u64>,
    ) -> Vec<String> {
        if pid != self.pid {
            self.pid = pid;
            self.base = s;
            if self.processes == 0 {
                self.first_base = s;
            }
            self.processes += 1;
        }
        if self.samples == 0 {
            self.dir.0 = dir;
        }
        self.samples += 1;
        self.dir.1 = dir;
        self.dir.2 = self.dir.2.max(dir);
        let b = self.base;
        self.peak = ProcSample {
            fds: self.peak.fds.max(s.fds),
            rss: self.peak.rss.max(s.rss),
            threads: self.peak.threads.max(s.threads),
        };
        self.growth = ProcSample {
            fds: self.growth.fds.max(s.fds.saturating_sub(b.fds)),
            rss: self.growth.rss.max(s.rss.saturating_sub(b.rss)),
            threads: self.growth.threads.max(s.threads.saturating_sub(b.threads)),
        };
        let n = &self.name;
        let mut out = Vec::new();
        if s.fds > b.fds + gates.fd_slack {
            out.push(format!(
                "fd gate: {n} (pid {pid}) has {} open descriptors, its baseline was {} (slack {})",
                s.fds, b.fds, gates.fd_slack
            ));
        }
        if s.threads > b.threads + gates.thread_slack {
            out.push(format!(
                "thread gate: {n} (pid {pid}) has {} threads, its baseline was {} (slack {})",
                s.threads, b.threads, gates.thread_slack
            ));
        }
        if s.rss > b.rss + gates.rss_slack {
            out.push(format!(
                "rss gate: {n} (pid {pid}) has {} resident bytes, its baseline was {} (slack {})",
                s.rss, b.rss, gates.rss_slack
            ));
        }
        if let Some(max) = dir_gate {
            if dir > max {
                out.push(format!(
                    "disk gate: {n}'s WAL directory holds {dir} bytes, above the ceiling {max}: checkpointing does not reclaim"
                ));
            }
        }
        out
    }

    /// This monitor as a JSON object.
    #[must_use]
    pub fn json(&self) -> String {
        let p = |s: ProcSample| {
            format!(
                "{{\"fds\":{},\"rss\":{},\"threads\":{}}}",
                s.fds, s.rss, s.threads
            )
        };
        format!(
            "{{\"processes\":{},\"samples\":{},\"baseline\":{},\"peak\":{},\"max_growth_over_own_baseline\":{},\"dir_bytes\":{{\"first\":{},\"last\":{},\"peak\":{}}}}}",
            self.processes,
            self.samples,
            p(self.first_base),
            p(self.peak),
            p(self.growth),
            self.dir.0,
            self.dir.1,
            self.dir.2
        )
    }
}

// ---- live snapshots -----------------------------------------------------------

/// Snapshot the WAL directory `src` of a node that is **not writing** into
/// `dst` (created; must not exist): every segment whose base is at or above
/// the base of the segment that contains `from` (all of them for `from ≤` the
/// first base). Sealed segments are hard-linked, the highest one is copied.
/// Returns the bases in the snapshot.
///
/// # Errors
/// Any I/O error, and `Other` when the directory's segment list changed
/// while it was read (the node was writing after all): retry.
pub fn snapshot_wal_dir(src: &Path, dst: &Path, from: u64) -> io::Result<Vec<u64>> {
    let all = bases_in(src)?;
    let first = all.iter().rposition(|&b| b <= from).unwrap_or(0);
    let bases = &all[first..];
    std::fs::create_dir(dst)?;
    for (i, &b) in bases.iter().enumerate() {
        let name = segment_name(b);
        if i + 1 == bases.len() {
            std::fs::copy(src.join(&name), dst.join(&name))?;
        } else {
            std::fs::hard_link(src.join(&name), dst.join(&name))?;
        }
    }
    if bases_in(src)? != all {
        return Err(io::Error::other(format!(
            "the segments of {} changed during the snapshot",
            src.display()
        )));
    }
    Ok(bases.to_vec())
}

/// Copy every regular file of `src` into `dst` (created).
///
/// # Errors
/// Any I/O error.
pub fn copy_dir(src: &Path, dst: &Path) -> io::Result<()> {
    std::fs::create_dir(dst)?;
    for e in std::fs::read_dir(src)? {
        let e = e?;
        if e.metadata()?.is_file() {
            std::fs::copy(e.path(), dst.join(e.file_name()))?;
        }
    }
    Ok(())
}

/// Copy the complete lines of the append-only file `src` from byte `offset`
/// on into `dst` (replaced). Returns the offset after the last copied line:
/// the next call's `offset`.
///
/// # Errors
/// Any I/O error.
pub fn copy_suffix(src: &Path, offset: u64, dst: &Path) -> io::Result<u64> {
    let mut f = File::open(src)?;
    f.seek(SeekFrom::Start(offset))?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf)?;
    let keep = buf.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
    File::create(dst)?.write_all(&buf[..keep])?;
    Ok(offset + keep as u64)
}

// ---- the archive, at the end ----------------------------------------------------

/// What [`archive_check`] found.
#[derive(Clone, Debug, Default)]
pub struct ArchiveCheck {
    /// The archive's `oldest_lsn`.
    pub first: u64,
    /// The archive's `durable_lsn`.
    pub durable: u64,
    /// Records read and compared.
    pub records: u64,
    /// Violations (empty: the archive is whole).
    pub violations: Vec<String>,
}

/// The end-of-run check of the archive replica (R9, replica spec §11.1), on
/// stopped directories. Independent of the validator: its own reading of the
/// ledger and of the log.
///
/// - the archive's log starts at `first_lsn` (it was never checkpointed, set
///   aside or re-seeded);
/// - it is dense from there to `primary_durable`, the primary's recovered
///   `durable_lsn`: no hole, nothing missing at the end;
/// - every record is the payload of `(seed, incarnation, lsn)`, where the
///   incarnation is the one the primary's ledger gives that LSN.
#[must_use]
pub fn archive_check(
    archive_dir: &Path,
    ledger: &Path,
    seed: u64,
    cfg: WalConfig,
    first_lsn: u64,
    primary_durable: u64,
) -> ArchiveCheck {
    let mut out = ArchiveCheck::default();
    let starts: Vec<(u64, u64)> = match read_ledger(ledger) {
        Ok(Ok(l)) => l
            .iter()
            .filter_map(|l| match *l {
                LedgerLine::Start { inc, durable } => Some((inc, durable)),
                LedgerLine::Batch { .. } => None,
            })
            .collect(),
        Ok(Err(e)) => {
            out.violations.push(format!("archive check: {e}"));
            return out;
        }
        Err(e) => {
            out.violations.push(format!("archive check: ledger: {e}"));
            return out;
        }
    };
    let wal = match Wal::open(archive_dir, cfg) {
        Ok((w, _)) => w,
        Err(e) => {
            out.violations
                .push(format!("archive check: recovery failed: {e}"));
            return out;
        }
    };
    out.first = wal.oldest_lsn().0;
    out.durable = wal.durable_lsn().0;
    if out.first != first_lsn {
        out.violations.push(format!(
            "archive check: the log starts at {}, not at its first LSN {first_lsn}: the head of the archive is gone",
            out.first
        ));
    }
    if out.durable != primary_durable {
        out.violations.push(format!(
            "archive check: the archive's durable_lsn is {}, the primary's is {primary_durable}",
            out.durable
        ));
    }
    let mut rd = match wal.reader_from(Lsn(out.first)) {
        Ok(r) => r,
        Err(e) => {
            out.violations.push(format!("archive check: reader: {e}"));
            return out;
        }
    };
    // The incarnation that owns an LSN: the last START whose recovered
    // durable LSN is below it. `starts` is in file order and its durable
    // values never decrease (validator rule 1), so one cursor follows it.
    let mut owner = 0usize;
    let mut expect = out.first;
    let mut bad = 0u64;
    let mut buf = Vec::new();
    while let Some(rec) = rd.next() {
        let Ok((lsn, bytes)) = rec else {
            out.violations
                .push(format!("archive check: read error at LSN {expect}"));
            break;
        };
        if lsn.0 != expect {
            out.violations.push(format!(
                "archive check: LSN {} where {expect} was expected: a hole",
                lsn.0
            ));
            break;
        }
        while owner + 1 < starts.len() && starts[owner + 1].1 < lsn.0 {
            owner += 1;
        }
        match starts.get(owner) {
            Some(&(inc, durable)) if durable < lsn.0 => {
                payload::fill(seed, inc, lsn.0, cfg.max_record_size, &mut buf);
                if buf != bytes {
                    bad += 1;
                    if bad <= 5 {
                        out.violations.push(format!(
                            "archive check: record {} is not the payload of (seed, incarnation {inc}, lsn)",
                            lsn.0
                        ));
                    }
                }
            }
            _ => {
                bad += 1;
                if bad <= 5 {
                    out.violations.push(format!(
                        "archive check: record {} has no incarnation in the ledger",
                        lsn.0
                    ));
                }
            }
        }
        out.records += 1;
        expect += 1;
    }
    if bad > 5 {
        out.violations
            .push(format!("archive check: {bad} records differ in all"));
    }
    if expect != out.durable + 1 && out.durable >= out.first {
        out.violations.push(format!(
            "archive check: readable {}..={} but durable_lsn is {}: not a dense run",
            out.first,
            expect.saturating_sub(1),
            out.durable
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("rm8b-soak-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let _ = std::fs::remove_file(&d);
        d
    }

    const CFG: WalConfig = WalConfig {
        segment_size: 4096,
        max_record_size: 256,
    };

    /// Write `lsns` of incarnation `inc` through a real WAL, `per` per commit.
    fn write(dir: &Path, seed: u64, inc: u64, n: u64) {
        let (mut w, _) = Wal::open(dir, CFG).unwrap();
        let mut buf = Vec::new();
        for _ in 0..n {
            let lsn = w.last_lsn().0 + 1;
            payload::fill(seed, inc, lsn, CFG.max_record_size, &mut buf);
            w.append(&buf).unwrap();
        }
        w.commit().unwrap();
    }

    #[test]
    fn every_ticket_has_a_kind_and_the_shares_are_the_weights() {
        let mut seen = std::collections::BTreeMap::new();
        for t in 0..weight_sum() {
            *seen.entry(Kind::pick(t)).or_insert(0u32) += 1;
        }
        for (k, w) in WEIGHTS {
            assert_eq!(seen.get(&k), Some(&w), "{}", k.name());
        }
        assert_eq!(Kind::pick(weight_sum()), Kind::pick(0));
        assert!(weights_line().contains("reseed=2"));
    }

    #[test]
    fn a_sample_of_this_process_is_plausible() {
        let s = ProcSample::read(std::process::id()).expect("/proc is readable");
        assert!(s.fds >= 3 && s.threads >= 1 && s.rss > 0, "{s:?}");
        let f = File::open("/proc/self/status").unwrap();
        let more = ProcSample::read(std::process::id()).unwrap();
        assert!(more.fds > s.fds || more.fds >= 4, "{s:?} then {more:?}");
        drop(f);
        assert!(ProcSample::read(u32::MAX - 1).is_none());
    }

    #[test]
    fn each_gate_trips_on_growth_above_the_process_baseline_only() {
        let g = Gates::default();
        let mut m = NodeMonitor::new("r0");
        let base = ProcSample {
            fds: 10,
            rss: 1 << 20,
            threads: 3,
        };
        assert!(m.record(7, base, 100, &g, Some(1000)).is_empty());
        let at = ProcSample {
            fds: 10 + g.fd_slack,
            rss: (1 << 20) + g.rss_slack,
            threads: 3 + g.thread_slack,
        };
        assert!(m.record(7, at, 1000, &g, Some(1000)).is_empty());
        let over = ProcSample {
            fds: at.fds + 1,
            rss: at.rss + 1,
            threads: at.threads + 1,
        };
        let b = m.record(7, over, 1001, &g, Some(1000));
        assert_eq!(b.len(), 4, "{b:?}");
        assert!(b[0].starts_with("fd gate:") && b[3].starts_with("disk gate:"));
        // No ceiling for the archive.
        assert!(m.record(7, base, u64::MAX, &g, None).is_empty());
        // A new process has a new baseline.
        assert!(m.record(8, over, 100, &g, Some(1000)).is_empty());
        assert_eq!((m.processes, m.samples), (2, 5));
        assert_eq!(m.growth.fds, g.fd_slack + 1);
        assert_eq!(m.first_base, base);
    }

    #[test]
    fn a_snapshot_recovers_to_the_same_log_and_leaves_the_source_alone() {
        let src = tmp("snap-src");
        write(&src, 3, 1, 120);
        let before: Vec<(u64, Vec<u8>)> = bases_in(&src)
            .unwrap()
            .iter()
            .map(|&b| (b, std::fs::read(src.join(segment_name(b))).unwrap()))
            .collect();
        assert!(before.len() >= 4, "several segments: {}", before.len());
        let whole = tmp("snap-whole");
        assert_eq!(
            snapshot_wal_dir(&src, &whole, 0).unwrap().len(),
            before.len()
        );
        let (w, _) = Wal::open(&whole, CFG).unwrap();
        assert_eq!((w.oldest_lsn().0, w.durable_lsn().0), (1, 120));
        drop(w);
        // A suffix: from the segment that contains LSN 60.
        let part = tmp("snap-part");
        let bases = snapshot_wal_dir(&src, &part, 60).unwrap();
        assert!(bases[0] <= 60 && bases[0] > 1 && bases.len() < before.len());
        let (w, _) = Wal::open(&part, CFG).unwrap();
        assert_eq!((w.oldest_lsn().0, w.durable_lsn().0), (bases[0], 120));
        drop(w);
        for (b, bytes) in &before {
            assert_eq!(
                &std::fs::read(src.join(segment_name(*b))).unwrap(),
                bytes,
                "segment {b} of the source changed"
            );
        }
        assert!(snapshot_wal_dir(&src, &part, 0).is_err(), "dst exists");
        assert_eq!(
            dir_bytes(&src),
            4096 * before.len() as u64 + dir_bytes_lock(&src)
        );
        for d in [&src, &whole, &part] {
            std::fs::remove_dir_all(d).unwrap();
        }
    }

    fn dir_bytes_lock(dir: &Path) -> u64 {
        std::fs::metadata(dir.join("LOCK")).map_or(0, |m| m.len())
    }

    #[test]
    fn copy_suffix_takes_complete_lines_only() {
        let src = tmp("suffix-src");
        let dst = tmp("suffix-dst");
        std::fs::write(&src, "a 1\nb 2\nc").unwrap();
        let off = copy_suffix(&src, 0, &dst).unwrap();
        assert_eq!(
            (off, std::fs::read(&dst).unwrap()),
            (8, b"a 1\nb 2\n".to_vec())
        );
        std::fs::write(&src, "a 1\nb 2\nc 3\nd 4\n").unwrap();
        let off = copy_suffix(&src, off, &dst).unwrap();
        assert_eq!(
            (off, std::fs::read(&dst).unwrap()),
            (16, b"c 3\nd 4\n".to_vec())
        );
        assert_eq!(copy_suffix(&src, off, &dst).unwrap(), 16);
        assert!(std::fs::read(&dst).unwrap().is_empty());
        std::fs::remove_file(&src).unwrap();
        std::fs::remove_file(&dst).unwrap();
    }

    #[test]
    fn the_archive_check_passes_a_whole_archive_and_names_each_defect() {
        let seed = 9;
        let ledger = tmp("arch-ledger");
        // Incarnation 1 wrote 1..=70, incarnation 2 wrote 71..=120.
        std::fs::write(
            &ledger,
            "START 1 0\nBATCH 1 1 70\nSTART 2 70\nBATCH 2 71 120\n",
        )
        .unwrap();
        let dir = tmp("arch-dir");
        write(&dir, seed, 1, 70);
        write(&dir, seed, 2, 50);
        let ok = archive_check(&dir, &ledger, seed, CFG, 1, 120);
        assert!(ok.violations.is_empty(), "{:?}", ok.violations);
        assert_eq!((ok.first, ok.durable, ok.records), (1, 120, 120));

        // Behind the primary.
        let v = archive_check(&dir, &ledger, seed, CFG, 1, 121).violations;
        assert!(
            v.len() == 1 && v[0].contains("the primary's is 121"),
            "{v:?}"
        );
        // A record of the wrong incarnation.
        let v = archive_check(&dir, &ledger, seed + 1, CFG, 1, 120).violations;
        assert!(v.iter().any(|v| v.contains("is not the payload")), "{v:?}");
        // The head is gone (a checkpoint, or a re-seed).
        let (mut w, _) = Wal::open(&dir, CFG).unwrap();
        w.checkpoint(Lsn(60)).unwrap();
        drop(w);
        let v = archive_check(&dir, &ledger, seed, CFG, 1, 120).violations;
        assert!(
            v.len() == 1 && v[0].contains("the head of the archive is gone"),
            "{v:?}"
        );
        // A hole: a sealed segment in the middle is missing.
        let bases = bases_in(&dir).unwrap();
        std::fs::remove_file(dir.join(segment_name(bases[bases.len() / 2]))).unwrap();
        let v = archive_check(&dir, &ledger, seed, CFG, bases[0], 120).violations;
        assert!(v.iter().any(|v| v.contains("recovery failed")), "{v:?}");
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::remove_file(&ledger).unwrap();
    }
}
