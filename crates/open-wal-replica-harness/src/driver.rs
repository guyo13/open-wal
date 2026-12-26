//! The driver: starts the node processes, waits for phases, injects faults,
//! restarts, quiesces, stops, and calls the validator.
//!
//! - **No sleeps as synchronization.** Every wait is on a status file, a
//!   ledger, a proxy file or a process, with a deadline. The only sleeps are
//!   the polling naps inside those waits and the durations that *are* a fault
//!   (how long a node stays paused, a seeded random kill delay).
//! - **Phases are observed, never assumed.** A phase that was not observed
//!   ends the run INCONCLUSIVE ([`Stop::Inconclusive`]), never PASS.
//! - Children write stdout / stderr to files, are SIGKILLed and reaped on
//!   every exit path ([`Node`]'s `Drop`), and set their own parent-death
//!   signal.
//! - The primary's status file is used for phase detection and coverage
//!   only. The oracle is the validator.

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use open_wal::WalConfig;

use crate::files::{Line, PrimaryStatus, Tail};
use crate::lazyfs::LazyFs;
use crate::proc::{self, now_ms};
use crate::proxy::FaultProxy;
use crate::shim::{self, Marker};
use crate::validate::{Input, ReplicaInput, Report, Verdict, json_str, validate};

/// Paths of the node binaries. Integration tests pass
/// `env!("CARGO_BIN_EXE_repl_primary")` / `env!("CARGO_BIN_EXE_repl_replica")`.
#[derive(Clone, Debug)]
pub struct Bins {
    /// `repl_primary`.
    pub primary: PathBuf,
    /// `repl_replica`.
    pub replica: PathBuf,
}

/// Why a run stopped without a validator verdict.
#[derive(Clone, Debug)]
pub enum Stop {
    /// A phase was not observed, or a deadline passed: the run proves
    /// nothing. Never PASS, never FAIL.
    Inconclusive(String),
    /// The harness failed: a node did not start, a file is missing.
    Harness(String),
    /// A property the cell itself checks (not a validator rule) was violated:
    /// FAIL.
    Fail(String),
    /// A node did not come back after a power cut (RM7b): its recovery
    /// failed, which is the bug a power-loss cell looks for. FAIL; the
    /// validator is still run on what is there (rule 1 or rule 2 names it).
    RecoveryFailed(String),
}

/// The result of one driver step.
pub type Step<T> = Result<T, Stop>;

/// The matrix timing configuration (kickoff I). The crates' defaults (5 s
/// each) would make the matrix take many minutes.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// Shipper heartbeat.
    pub heartbeat_ms: u64,
    /// Shipper `io_timeout`.
    pub io_timeout_ms: u64,
    /// Receiver `idle_timeout`.
    pub idle_timeout_ms: u64,
    /// First reconnect delay.
    pub backoff_ms: u64,
    /// Reconnect delay cap.
    pub max_backoff_ms: u64,
}

impl Default for Timing {
    fn default() -> Timing {
        Timing {
            heartbeat_ms: 50,
            io_timeout_ms: 500,
            idle_timeout_ms: 1000,
            backoff_ms: 10,
            max_backoff_ms: 200,
        }
    }
}

/// The primary's workload, shipper and retention settings.
#[derive(Clone, Debug)]
pub struct PrimaryOpts {
    /// Records per batch (one commit per batch).
    pub batch_records: u64,
    /// Time between batches.
    pub batch_interval_ms: u64,
    /// Idle `poll` period.
    pub poll_interval_ms: u64,
    /// Ring slots (each `max_record_size` bytes).
    pub ring_slots: usize,
    /// `catchup_chunk_records`.
    pub chunk_records: usize,
    /// Checkpoint every this many commits (0: never).
    pub checkpoint_every: u64,
    /// `RetentionPolicy::margin`.
    pub margin: u64,
    /// `RetentionPolicy::max_lag`.
    pub max_lag: Option<u64>,
    /// `RetentionPolicy::pinned`.
    pub pinned: Vec<usize>,
}

impl Default for PrimaryOpts {
    fn default() -> PrimaryOpts {
        PrimaryOpts {
            batch_records: 8,
            batch_interval_ms: 10,
            poll_interval_ms: 5,
            ring_slots: 4096,
            chunk_records: 256,
            checkpoint_every: 20,
            margin: 0,
            max_lag: None,
            pinned: Vec::new(),
        }
    }
}

/// One replica of the cluster.
#[derive(Clone, Debug)]
pub struct ReplicaSpec {
    /// Its name (directory and file names).
    pub name: String,
    /// Whether it is the archive replica (it never checkpoints; rule 4).
    pub archive: bool,
    /// Receiver `batch_records`.
    pub batch_records: usize,
    /// Receiver `batch_interval`.
    pub batch_interval_ms: u64,
    /// Its WAL directory, if not `<root>/<name>` (RM7b: a LazyFS mount).
    pub dir: Option<PathBuf>,
    /// Extra environment for this replica, on every start.
    pub env: Vec<(String, String)>,
}

impl ReplicaSpec {
    /// A replica with the receiver's default batching.
    #[must_use]
    pub fn new(name: &str, archive: bool) -> ReplicaSpec {
        ReplicaSpec {
            name: name.to_owned(),
            archive,
            batch_records: 256,
            batch_interval_ms: 2,
            dir: None,
            env: Vec::new(),
        }
    }
}

/// A cluster's configuration.
#[derive(Clone, Debug)]
pub struct ClusterConfig {
    /// The run's name (evidence, messages).
    pub name: String,
    /// The run's directory: files, logs and (by default) the WAL directories.
    pub root: PathBuf,
    /// The workload seed.
    pub seed: u64,
    /// The WAL configuration of every node.
    pub wal: WalConfig,
    /// Timeouts and heartbeats.
    pub timing: Timing,
    /// The primary's settings.
    pub primary: PrimaryOpts,
    /// The replicas (index = the primary's `ReplicaId`).
    pub replicas: Vec<ReplicaSpec>,
    /// The primary's WAL directory, if not `<root>/primary` (RM7b: a LazyFS
    /// mount).
    pub primary_dir: Option<PathBuf>,
    /// Extra environment for the primary (RM7b: `LD_PRELOAD`).
    pub primary_env: Vec<(String, String)>,
    /// Extra environment for every replica.
    pub replica_env: Vec<(String, String)>,
    /// The LazyFS mount of this run (RM7b). At most one node's WAL directory
    /// is on it; every other file of the run is on the ordinary file system.
    pub lazyfs: Option<LazyFs>,
}

impl ClusterConfig {
    /// One primary, one ordinary replica (`r0`) and one archive replica
    /// (`a1`), with the matrix timing and a small WAL (64 KiB segments,
    /// 512-byte records: rolls and split batches are frequent).
    #[must_use]
    pub fn standard(name: &str, root: &Path, seed: u64) -> ClusterConfig {
        ClusterConfig {
            name: name.to_owned(),
            root: root.to_owned(),
            seed,
            wal: WalConfig {
                segment_size: 64 * 1024,
                max_record_size: 512,
            },
            timing: Timing::default(),
            primary: PrimaryOpts::default(),
            replicas: vec![ReplicaSpec::new("r0", false), ReplicaSpec::new("a1", true)],
            primary_dir: None,
            primary_env: Vec::new(),
            replica_env: Vec::new(),
            lazyfs: None,
        }
    }
}

/// A child process. Dropping it SIGKILLs (which works on a stopped child
/// too) and reaps it.
pub struct Node {
    child: Child,
    /// What it is, for messages.
    pub what: String,
}

impl Node {
    /// The process id.
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    fn signal(&self, sig: libc::c_int) {
        let _ = proc::kill(self.pid(), sig);
    }

    /// Wait for the process to exit, up to `deadline`.
    fn wait(&mut self, deadline: Duration) -> Option<ExitStatus> {
        let end = Instant::now() + deadline;
        loop {
            if let Ok(Some(st)) = self.child.try_wait() {
                return Some(st);
            }
            if Instant::now() >= end {
                return None;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One parsed line of the primary's status file.
#[derive(Clone, Debug)]
pub enum Event {
    /// `start`: an incarnation opened its WAL.
    Start {
        /// The incarnation.
        inc: u64,
        /// `oldest_lsn` after recovery.
        oldest: u64,
    },
    /// `status`.
    Status(PrimaryStatus),
    /// `hold`: the primary is blocked at a hold point.
    Hold {
        /// The point.
        point: String,
        /// The LSN reported there.
        lsn: u64,
    },
    /// `quiesced`.
    Quiesced {
        /// The incarnation.
        inc: u64,
        /// The durable LSN at the quiesce.
        durable: u64,
    },
    /// `stopping`: SIGTERM was seen.
    Stopping,
    /// `committing` (`--announce-commits`): the batch is about to be
    /// committed.
    Committing {
        /// First LSN of the batch.
        first: u64,
        /// Last LSN of the batch.
        last: u64,
    },
    /// `commit_err`: `commit` failed; `durable` is the WAL's `durable_lsn`
    /// after the failure.
    CommitErr {
        /// `durable_lsn` after the failed commit.
        durable: u64,
    },
    /// `reseed`: the control line `reseed <id>` was served; `s` is the
    /// snapshot LSN (the durable LSN at that moment).
    Reseed {
        /// The replica id.
        id: usize,
        /// The snapshot LSN.
        s: u64,
    },
    /// `reseed_err`: `begin_reseed` failed.
    ReseedErr {
        /// The replica id.
        id: usize,
    },
    /// `end_reseed`: the hold was dropped.
    EndReseed {
        /// The replica id.
        id: usize,
    },
    /// `resumed`: the control line `resume` was served.
    Resumed,
    /// Anything else.
    Other(String),
}

/// What kind of fault a matrix cell injects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Clean stop, then restart.
    Sigterm,
    /// Hard kill, then restart.
    Sigkill,
    /// SIGSTOP for longer than the peer's timeout, then SIGCONT.
    Pause,
}

/// Which node a fault hits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// The primary.
    Primary,
    /// Replica `id`.
    Replica(usize),
}

/// One `start` line of the primary, with the fields RM7b added.
#[derive(Clone, Debug)]
pub struct StartInfo {
    /// The incarnation.
    pub inc: u64,
    /// `durable_lsn` after recovery.
    pub durable: u64,
    /// `oldest_lsn` after recovery.
    pub oldest: u64,
    /// The recovering open's `TailState` (`Debug`, without spaces).
    pub tail: String,
}

/// A running cluster: one primary, its replicas and one fault proxy per link.
pub struct Cluster {
    /// The configuration.
    pub cfg: ClusterConfig,
    bins: Bins,
    /// One fault proxy per link, by replica index.
    pub proxies: Vec<FaultProxy>,
    primary: Option<Node>,
    replicas: Vec<Option<Node>>,
    /// The primary's current incarnation (0 before the first start).
    pub incarnation: u64,
    pstatus: Tail,
    /// Every line of the primary's status file read so far.
    pub events: Vec<Event>,
    links: Vec<Tail>,
    /// Every line of each link's proxy file read so far.
    pub link_lines: Vec<Vec<Line>>,
    rstatus: Vec<Tail>,
    rstarts: Vec<Vec<u16>>,
    /// Every `start` line of the primary read so far.
    pub starts: Vec<StartInfo>,
    /// Every line of each replica's status file read so far.
    pub replica_lines: Vec<Vec<Line>>,
    /// Per replica: the LSN of the re-seed snapshot it installed, once the
    /// `reseed_installed` marker was written (validator rule 6).
    pub reseeded: Vec<Option<u64>>,
    /// Per replica: the run drives a re-seed of it (one `RESEED_REQUIRED` is
    /// expected before the marker; validator rule 6).
    pub reseed_driven: Vec<bool>,
    /// Per replica: a re-seed hold `s` the run says is in force at its end
    /// (validator rule 6).
    pub hold_at_end: Vec<Option<u64>>,
    /// A node whose directory is on the LazyFS mount died and no
    /// `clear-cache` followed yet.
    mount_dirty: bool,
    /// N6's no-cut control only: validate without the `clear-cache` a dirty
    /// mount calls for.
    pub skip_cut_at_validate: bool,
    /// The primary / each replica had a power cut since its last start: a
    /// failed start is then a failed recovery (FAIL), not a HARNESS-ERROR.
    cut_primary: bool,
    cut_replica: Vec<bool>,
    /// The steps taken (printed on failure, written to the evidence).
    pub schedule: Vec<String>,
    /// The phases observed.
    pub phases: Vec<String>,
    /// Free-form coverage notes for the evidence.
    pub notes: Vec<String>,
    /// How long a node may take to write its `start` line ([`LONG`] unless a
    /// run changes it). RM8b: an archive replica's recovery reads its whole
    /// log, which grows for hours.
    pub start_deadline: Duration,
}

/// How long to wait for something that must happen on a healthy system.
pub const LONG: Duration = Duration::from_secs(20);

fn harness<T>(what: impl Into<String>) -> Step<T> {
    Err(Stop::Harness(what.into()))
}

fn inconclusive<T>(what: impl Into<String>) -> Step<T> {
    Err(Stop::Inconclusive(what.into()))
}

impl Cluster {
    /// Create the run directory (replacing an old one) and the proxies. No
    /// process is started.
    pub fn new(bins: &Bins, cfg: ClusterConfig) -> Step<Cluster> {
        let _ = std::fs::remove_dir_all(&cfg.root);
        if let Err(e) = std::fs::create_dir_all(&cfg.root) {
            return harness(format!("create {}: {e}", cfg.root.display()));
        }
        let mut proxies = Vec::new();
        let mut links = Vec::new();
        let mut rstatus = Vec::new();
        for r in &cfg.replicas {
            let file = cfg.root.join(format!("{}.proxy", r.name));
            match FaultProxy::start(&file, cfg.wal.max_record_size) {
                Ok(p) => proxies.push(p),
                Err(e) => return harness(format!("proxy for {}: {e}", r.name)),
            }
            links.push(Tail::new(&file));
            rstatus.push(Tail::new(&cfg.root.join(format!("{}.status", r.name))));
        }
        let n = cfg.replicas.len();
        Ok(Cluster {
            pstatus: Tail::new(&cfg.root.join("primary.status")),
            bins: bins.clone(),
            proxies,
            primary: None,
            replicas: (0..n).map(|_| None).collect(),
            incarnation: 0,
            events: Vec::new(),
            links,
            link_lines: vec![Vec::new(); n],
            rstatus,
            rstarts: vec![Vec::new(); n],
            starts: Vec::new(),
            replica_lines: vec![Vec::new(); n],
            reseeded: vec![None; n],
            reseed_driven: vec![false; n],
            hold_at_end: vec![None; n],
            mount_dirty: false,
            skip_cut_at_validate: false,
            cut_primary: false,
            cut_replica: vec![false; n],
            schedule: Vec::new(),
            phases: Vec::new(),
            notes: Vec::new(),
            start_deadline: LONG,
            cfg,
        })
    }

    /// Record a step of the schedule.
    pub fn step(&mut self, what: impl Into<String>) {
        self.schedule.push(what.into());
    }

    /// The primary's WAL directory.
    #[must_use]
    pub fn primary_dir(&self) -> PathBuf {
        self.cfg
            .primary_dir
            .clone()
            .unwrap_or_else(|| self.cfg.root.join("primary"))
    }

    /// Replica `i`'s WAL directory.
    #[must_use]
    pub fn replica_dir(&self, i: usize) -> PathBuf {
        let r = &self.cfg.replicas[i];
        r.dir.clone().unwrap_or_else(|| self.cfg.root.join(&r.name))
    }

    /// A file of the run directory.
    #[must_use]
    pub fn path(&self, name: &str) -> PathBuf {
        self.cfg.root.join(name)
    }

    fn spawn(
        &self,
        bin: &Path,
        log: &str,
        args: &[String],
        env: &[(String, String)],
    ) -> Step<Node> {
        let open = || {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.path(log))
        };
        let (Ok(out), Ok(err)): (std::io::Result<File>, std::io::Result<File>) = (open(), open())
        else {
            return harness(format!("cannot open {log}"));
        };
        let mut cmd = Command::new(bin);
        cmd.args(args)
            .arg("--parent-pid")
            .arg(std::process::id().to_string())
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err);
        for (k, v) in env {
            cmd.env(k, v);
        }
        match cmd.spawn() {
            Ok(child) => Ok(Node {
                child,
                what: log.trim_end_matches(".log").to_owned(),
            }),
            Err(e) => harness(format!("spawn {}: {e}", bin.display())),
        }
    }

    // ---- replicas ---------------------------------------------------------

    /// Start replica `i` and point its proxy at the port it bound.
    pub fn start_replica(&mut self, i: usize, extra: &[&str]) -> Step<()> {
        self.start_replica_with(i, extra, &[])
    }

    /// [`start_replica`](Cluster::start_replica) with extra environment for
    /// this start only (RM7b: the shim).
    pub fn start_replica_with(
        &mut self,
        i: usize,
        extra: &[&str],
        env: &[(String, String)],
    ) -> Step<()> {
        if self.replicas[i].is_some() {
            return harness(format!("replica {i} is already running"));
        }
        let r = self.cfg.replicas[i].clone();
        self.step(format!("start replica {} {extra:?}", r.name));
        let mut args: Vec<String> = [
            ("--dir", self.replica_dir(i).display().to_string()),
            (
                "--status",
                self.path(&format!("{}.status", r.name))
                    .display()
                    .to_string(),
            ),
            ("--segment-size", self.cfg.wal.segment_size.to_string()),
            (
                "--max-record-size",
                self.cfg.wal.max_record_size.to_string(),
            ),
            ("--replica-id", i.to_string()),
            ("--batch-records", r.batch_records.to_string()),
            ("--batch-interval-ms", r.batch_interval_ms.to_string()),
            (
                "--idle-timeout-ms",
                self.cfg.timing.idle_timeout_ms.to_string(),
            ),
        ]
        .into_iter()
        .flat_map(|(k, v)| [k.to_owned(), v])
        .collect();
        args.extend(extra.iter().map(|s| (*s).to_owned()));
        self.poll_replica_status(i);
        let before = self.rstarts[i].len();
        let mut all_env = self.cfg.replica_env.clone();
        all_env.extend(r.env.iter().cloned());
        all_env.extend(env.iter().cloned());
        let mut node = self.spawn(
            &self.bins.replica,
            &format!("{}.log", r.name),
            &args,
            &all_env,
        )?;
        let end = Instant::now() + self.start_deadline;
        loop {
            self.poll_replica_status(i);
            if self.rstarts[i].len() > before {
                break;
            }
            if let Ok(Some(st)) = node.child.try_wait() {
                let what = format!("replica {} exited at start: {st}", r.name);
                if self.cut_replica[i] {
                    return Err(Stop::RecoveryFailed(format!(
                        "recovery failed after a power cut: {what}"
                    )));
                }
                return harness(what);
            }
            if Instant::now() >= end {
                return harness(format!("replica {} did not report its port", r.name));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let port = *self.rstarts[i].last().expect("start line");
        self.proxies[i].set_upstream(port);
        self.replicas[i] = Some(node);
        self.cut_replica[i] = false;
        Ok(())
    }

    /// Spawn replica `i` **without** waiting for its start line and without
    /// pointing its proxy at it: for a kill during its start (RM7b E3). The
    /// only things to do with it are [`kill_replica`](Cluster::kill_replica)
    /// and, after that, a normal [`start_replica`](Cluster::start_replica).
    pub fn spawn_replica_unwatched(&mut self, i: usize, extra: &[&str]) -> Step<()> {
        if self.replicas[i].is_some() {
            return harness(format!("replica {i} is already running"));
        }
        let r = self.cfg.replicas[i].clone();
        self.step(format!("spawn replica {} {extra:?} (not watched)", r.name));
        let mut args: Vec<String> = [
            ("--dir", self.replica_dir(i).display().to_string()),
            (
                "--status",
                self.path(&format!("{}.status", r.name))
                    .display()
                    .to_string(),
            ),
            ("--segment-size", self.cfg.wal.segment_size.to_string()),
            (
                "--max-record-size",
                self.cfg.wal.max_record_size.to_string(),
            ),
            ("--replica-id", i.to_string()),
        ]
        .into_iter()
        .flat_map(|(k, v)| [k.to_owned(), v])
        .collect();
        args.extend(extra.iter().map(|s| (*s).to_owned()));
        let node = self.spawn(&self.bins.replica, &format!("{}.log", r.name), &args, &[])?;
        self.replicas[i] = Some(node);
        Ok(())
    }

    fn poll_replica_status(&mut self, i: usize) {
        for l in self.rstatus[i].poll() {
            if let Some(l) = Line::parse(&l) {
                if l.kind == "start" {
                    if let Some(p) = l.u64("port") {
                        self.rstarts[i].push(p as u16);
                    }
                }
                self.replica_lines[i].push(l);
            }
        }
    }

    /// Replica `i`'s latest status-file line (`start`, `status` or `exit`),
    /// after a refresh: `(durable, last)`. Phase detection only.
    pub fn replica_marks(&mut self, i: usize) -> Option<(u64, u64)> {
        self.poll_replica_status(i);
        let l = self.replica_lines[i].last()?;
        l.u64("durable").zip(l.u64("last"))
    }

    /// Wait until replica `i`'s status file shows a line for which `pred`
    /// holds, among the lines at index `>= from` of
    /// [`replica_lines`](Cluster::replica_lines). A deadline is INCONCLUSIVE.
    pub fn wait_replica_line(
        &mut self,
        i: usize,
        what: &str,
        from: usize,
        deadline: Duration,
        mut pred: impl FnMut(&Line) -> bool,
    ) -> Step<Line> {
        let end = Instant::now() + deadline;
        let mut next = from;
        loop {
            self.poll_replica_status(i);
            while next < self.replica_lines[i].len() {
                if pred(&self.replica_lines[i][next]) {
                    return Ok(self.replica_lines[i][next].clone());
                }
                next += 1;
            }
            if Instant::now() >= end {
                return inconclusive(format!(
                    "replica {}: {what}: not observed within {deadline:?}",
                    self.cfg.replicas[i].name
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The number of replica `i` status lines read so far.
    pub fn replica_mark(&mut self, i: usize) -> usize {
        self.poll_replica_status(i);
        self.replica_lines[i].len()
    }

    fn died(&mut self, t: Target) {
        let dir = match t {
            Target::Primary => self.primary_dir(),
            Target::Replica(i) => self.replica_dir(i),
        };
        if self.cfg.lazyfs.as_ref().is_some_and(|l| l.holds(&dir)) {
            self.mount_dirty = true;
        }
    }

    /// Whether replica `i` is running (as far as the driver knows).
    #[must_use]
    pub fn replica_running(&self, i: usize) -> bool {
        self.replicas[i].is_some()
    }

    /// SIGKILL replica `i` and reap it.
    pub fn kill_replica(&mut self, i: usize) -> Step<()> {
        self.step(format!("SIGKILL replica {}", self.cfg.replicas[i].name));
        match self.replicas[i].take() {
            Some(n) => {
                drop(n);
                self.died(Target::Replica(i));
                Ok(())
            }
            None => harness(format!("replica {i} is not running")),
        }
    }

    /// SIGTERM replica `i` and return its exit code.
    pub fn stop_replica(&mut self, i: usize) -> Step<i32> {
        self.step(format!("SIGTERM replica {}", self.cfg.replicas[i].name));
        let Some(mut n) = self.replicas[i].take() else {
            return harness(format!("replica {i} is not running"));
        };
        n.signal(libc::SIGTERM);
        let st = n.wait(LONG);
        drop(n);
        self.died(Target::Replica(i));
        match st {
            Some(st) => Ok(st.code().unwrap_or(-1)),
            None => harness(format!("replica {i} did not exit on SIGTERM")),
        }
    }

    /// Wait for replica `i` to exit by itself; returns its exit code (`-1` if
    /// it died on a signal).
    pub fn wait_replica_exit(&mut self, i: usize, deadline: Duration) -> Step<i32> {
        let Some(mut n) = self.replicas[i].take() else {
            return harness(format!("replica {i} is not running"));
        };
        match n.wait(deadline) {
            Some(st) => {
                self.died(Target::Replica(i));
                Ok(st.code().unwrap_or(-1))
            }
            None => {
                self.replicas[i] = Some(n);
                inconclusive(format!("replica {i} did not exit within {deadline:?}"))
            }
        }
    }

    // ---- the primary ------------------------------------------------------

    /// Start the primary with the next incarnation.
    pub fn start_primary(&mut self, extra: &[&str]) -> Step<()> {
        self.start_primary_with(extra, &[])
    }

    /// [`start_primary`](Cluster::start_primary) with extra environment for
    /// this start only (RM7b: the shim).
    pub fn start_primary_with(&mut self, extra: &[&str], env: &[(String, String)]) -> Step<()> {
        if self.primary.is_some() {
            return harness("the primary is already running");
        }
        self.incarnation += 1;
        let inc = self.incarnation;
        self.step(format!("start primary incarnation {inc} {extra:?}"));
        let _ = std::fs::remove_file(self.path("primary.control"));
        let p = self.cfg.primary.clone();
        let t = self.cfg.timing;
        let slot = self.cfg.wal.max_record_size.max(1) as usize;
        let mut kv: Vec<(&str, String)> = vec![
            ("--dir", self.primary_dir().display().to_string()),
            ("--seed", self.cfg.seed.to_string()),
            ("--incarnation", inc.to_string()),
            (
                "--ledger",
                self.path("primary.ledger").display().to_string(),
            ),
            (
                "--status",
                self.path("primary.status").display().to_string(),
            ),
            (
                "--control",
                self.path("primary.control").display().to_string(),
            ),
            ("--segment-size", self.cfg.wal.segment_size.to_string()),
            (
                "--max-record-size",
                self.cfg.wal.max_record_size.to_string(),
            ),
            ("--batch-records", p.batch_records.to_string()),
            ("--batch-interval-ms", p.batch_interval_ms.to_string()),
            ("--poll-interval-ms", p.poll_interval_ms.to_string()),
            ("--slot-bytes", slot.to_string()),
            ("--ring-bytes", (p.ring_slots * slot).to_string()),
            ("--chunk-records", p.chunk_records.to_string()),
            ("--checkpoint-every", p.checkpoint_every.to_string()),
            ("--margin", p.margin.to_string()),
            ("--heartbeat-ms", t.heartbeat_ms.to_string()),
            ("--io-timeout-ms", t.io_timeout_ms.to_string()),
            ("--backoff-ms", t.backoff_ms.to_string()),
            ("--max-backoff-ms", t.max_backoff_ms.to_string()),
        ];
        if let Some(m) = p.max_lag {
            kv.push(("--max-lag", m.to_string()));
        }
        for id in &p.pinned {
            kv.push(("--pinned", id.to_string()));
        }
        for px in &self.proxies {
            kv.push(("--replica", px.addr().to_string()));
        }
        let mut args: Vec<String> = kv
            .into_iter()
            .flat_map(|(k, v)| [k.to_owned(), v])
            .collect();
        args.extend(extra.iter().map(|s| (*s).to_owned()));
        let mut all_env = self.cfg.primary_env.clone();
        all_env.extend(env.iter().cloned());
        let mut node = self.spawn(&self.bins.primary, "primary.log", &args, &all_env)?;
        let end = Instant::now() + self.start_deadline;
        loop {
            self.refresh();
            if self
                .events
                .iter()
                .any(|e| matches!(e, Event::Start { inc: i, .. } if *i == inc))
            {
                break;
            }
            if let Ok(Some(st)) = node.child.try_wait() {
                let what = format!("the primary exited at start: {st}");
                if self.cut_primary {
                    return Err(Stop::RecoveryFailed(format!(
                        "recovery failed after a power cut: {what}"
                    )));
                }
                return harness(what);
            }
            if Instant::now() >= end {
                return harness("the primary did not start");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        self.primary = Some(node);
        self.cut_primary = false;
        Ok(())
    }

    /// The `start` line of the current incarnation.
    #[must_use]
    pub fn start_info(&self) -> Option<&StartInfo> {
        self.starts.iter().rev().find(|s| s.inc == self.incarnation)
    }

    /// Append one line to the primary's control file (`quiesce`, `resume`,
    /// `reseed <id>`, `end_reseed <id>`). The file is append-only and its
    /// lines are consumed in order.
    pub fn control(&mut self, line: &str) -> Step<()> {
        self.step(format!("control: {line}"));
        let r = crate::files::open_append(&self.path("primary.control"), false)
            .and_then(|mut f| crate::files::append_line(&mut f, line));
        match r {
            Ok(()) => Ok(()),
            Err(e) => harness(format!("control file: {e}")),
        }
    }

    /// `reseed <id>`: wait for the primary's `reseed id= s=` line and return
    /// `s`. A `reseed_err` line is a FAIL of the cell.
    pub fn reseed(&mut self, id: usize) -> Step<u64> {
        let from = self.mark();
        self.control(&format!("reseed {id}"))?;
        let i = self.wait_event(
            "the reseed line",
            from,
            LONG,
            |e| matches!(e, Event::Reseed { id: k, .. } | Event::ReseedErr { id: k } if *k == id),
        )?;
        match self.events[i] {
            Event::Reseed { s, .. } => Ok(s),
            _ => Err(Stop::Fail(format!("begin_reseed failed for replica {id}"))),
        }
    }

    /// Wait for a shim marker file. A deadline is INCONCLUSIVE.
    pub fn wait_marker(&mut self, path: &Path, deadline: Duration) -> Step<Marker> {
        let end = Instant::now() + deadline;
        loop {
            if let Some(m) = shim::read_marker(path) {
                self.phases.push(format!(
                    "shim fired: mode={} file={} count={} global={}",
                    m.mode, m.file, m.count, m.global
                ));
                return Ok(m);
            }
            if Instant::now() >= end {
                return inconclusive(format!(
                    "the shim marker {} was not written within {deadline:?}",
                    path.display()
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Append a driver marker line to link `i`'s proxy file, after that
    /// link's pumps have drained (so the line is ordered after everything
    /// the dead or stopped node sent).
    pub fn link_marker(&mut self, i: usize, line: &str) -> Step<()> {
        self.step(format!(
            "marker on link {}: {line}",
            self.cfg.replicas[i].name
        ));
        if !self.proxies[i].marker(line, Duration::from_secs(5)) {
            self.notes
                .push("a proxy pump was still blocked at a marker and was cut".into());
        }
        Ok(())
    }

    /// A power cut of `t` (RM7b): SIGKILL it (if it is still running), reap
    /// it, drain its links, `lazyfs::clear-cache`, wait for the log barrier.
    /// Its WAL directory must be on the run's LazyFS mount.
    pub fn power_cut(&mut self, t: Target) -> Step<()> {
        let dir = match t {
            Target::Primary => self.primary_dir(),
            Target::Replica(i) => self.replica_dir(i),
        };
        let Some(lazy) = self.cfg.lazyfs.clone() else {
            return harness("power_cut: this run has no LazyFS mount");
        };
        if !lazy.holds(&dir) {
            return harness(format!(
                "power_cut: {} is not on the LazyFS mount {}",
                dir.display(),
                lazy.mnt.display()
            ));
        }
        self.step(format!("power cut {t:?} (SIGKILL, reap, clear-cache)"));
        let links: Vec<usize> = match t {
            Target::Primary => {
                self.primary = None;
                self.cut_primary = true;
                (0..self.replicas.len()).collect()
            }
            Target::Replica(i) => {
                self.replicas[i] = None;
                self.cut_replica[i] = true;
                vec![i]
            }
        };
        for i in links {
            if !self.proxies[i].drain(Duration::from_secs(5)) {
                self.notes
                    .push("a proxy pump was still blocked at a power cut and was cut".into());
            }
        }
        match lazy.clear_cache() {
            Ok(()) => {
                self.mount_dirty = false;
                Ok(())
            }
            Err(e) => harness(format!("power_cut: {e}")),
        }
    }

    /// After a power cut of replica `i` and before its restart: the driver
    /// opens the replica's directory, reads the recovered `durable_lsn` `c`,
    /// closes it and appends `powercut recovered=<c>` to the link's proxy
    /// file (validator rule 3). Returns `c`. A recovery that fails is FAIL.
    pub fn powercut_marker(&mut self, i: usize) -> Step<u64> {
        if !self.cut_replica[i] || self.mount_dirty {
            return harness("powercut_marker: no power cut of this replica precedes it");
        }
        let dir = self.replica_dir(i);
        let name = self.cfg.replicas[i].name.clone();
        let c = match open_wal::Wal::open(&dir, self.cfg.wal) {
            Ok((w, r)) => {
                let tail: String = format!("{:?}", r.tail_state).split_whitespace().collect();
                self.notes.push(format!(
                    "power cut of {name}: recovered durable_lsn {} tail {tail}",
                    w.durable_lsn().0
                ));
                w.durable_lsn().0
            }
            Err(e) => {
                return Err(Stop::RecoveryFailed(format!(
                    "recovery failed after a power cut: replica {name}: {e}"
                )));
            }
        };
        self.link_marker(i, &format!("powercut recovered={c}"))?;
        Ok(c)
    }

    /// SIGKILL the primary and reap it. Returns the wall-clock time of the
    /// kill.
    pub fn kill_primary(&mut self) -> Step<u64> {
        self.step("SIGKILL primary");
        match self.primary.take() {
            Some(n) => {
                let t = now_ms();
                drop(n);
                self.died(Target::Primary);
                Ok(t)
            }
            None => harness("the primary is not running"),
        }
    }

    /// SIGTERM the primary and return its exit code.
    pub fn stop_primary(&mut self) -> Step<i32> {
        self.step("SIGTERM primary");
        let Some(mut n) = self.primary.take() else {
            return harness("the primary is not running");
        };
        n.signal(libc::SIGTERM);
        let st = n.wait(LONG);
        drop(n);
        self.died(Target::Primary);
        match st {
            Some(st) => Ok(st.code().unwrap_or(-1)),
            None => harness("the primary did not exit on SIGTERM"),
        }
    }

    /// Wait for the primary to exit by itself (a `--die-at` point, or an
    /// error exit). Returns its exit code, `-1` if it died on a signal.
    pub fn wait_primary_exit(&mut self, deadline: Duration) -> Step<i32> {
        let Some(mut n) = self.primary.take() else {
            return harness("the primary is not running");
        };
        match n.wait(deadline) {
            Some(st) => {
                self.died(Target::Primary);
                Ok(st.code().unwrap_or(-1))
            }
            None => {
                self.primary = Some(n);
                inconclusive(format!("the primary did not exit within {deadline:?}"))
            }
        }
    }

    /// Whether the primary is running (as far as the driver knows).
    #[must_use]
    pub fn primary_running(&self) -> bool {
        self.primary.is_some()
    }

    fn node(&self, t: Target) -> Step<&Node> {
        let n = match t {
            Target::Primary => self.primary.as_ref(),
            Target::Replica(i) => self.replicas[i].as_ref(),
        };
        n.ok_or_else(|| Stop::Harness(format!("{t:?} is not running")))
    }

    /// SIGSTOP `t` for `d`, then SIGCONT, then show from the proxy files that
    /// the pause ended the node's sessions
    /// ([`confirm_pause`](Cluster::confirm_pause)). Returns the time of the
    /// SIGSTOP.
    pub fn pause(&mut self, t: Target, d: Duration) -> Step<u64> {
        self.step(format!("pause {t:?} for {d:?}"));
        let n = self.node(t)?;
        let at = now_ms();
        n.signal(libc::SIGSTOP);
        // This sleep IS the fault: how long the node stays stopped.
        std::thread::sleep(d);
        n.signal(libc::SIGCONT);
        self.confirm_pause(t, at)?;
        Ok(at)
    }

    /// Show from the proxy files that a pause did something: on every link
    /// the paused node is an end of, a session that was open at the SIGSTOP
    /// (`t_stop`) ended after it, and the replica said HELLO in a later
    /// session (which can only happen after the SIGCONT). Otherwise the cell
    /// is INCONCLUSIVE.
    pub fn confirm_pause(&mut self, t: Target, t_stop: u64) -> Step<()> {
        let links: Vec<usize> = match t {
            Target::Primary => (0..self.replicas.len()).collect(),
            Target::Replica(i) => vec![i],
        };
        for i in links {
            let name = self.cfg.replicas[i].name.clone();
            self.refresh_link(i);
            // The session open at the stop: the last one started before it.
            let open = self.link_lines[i]
                .iter()
                .filter(|l| l.kind == "session" && l.u64("t").is_some_and(|x| x <= t_stop))
                .filter_map(|l| l.u64("s"))
                .next_back();
            let Some(open) = open else {
                return inconclusive(format!("pause: link {name} had no session at the stop"));
            };
            self.wait_link(
                i,
                "the paused node's session to end after the stop",
                0,
                Duration::from_secs(5),
                |l| {
                    (l.kind == "close" || l.kind == "end")
                        && l.u64("s") == Some(open)
                        && l.u64("t").is_some_and(|x| x >= t_stop)
                },
            )?;
            let ended_before = self.link_lines[i].iter().any(|l| {
                (l.kind == "close" || l.kind == "end")
                    && l.u64("s") == Some(open)
                    && l.u64("t").is_some_and(|x| x < t_stop)
            });
            if ended_before {
                return inconclusive(format!(
                    "pause: link {name}'s session had already ended before the stop"
                ));
            }
            // A later session in which the replica said HELLO. A session
            // number above `open` was connected after the stop; a paused
            // primary cannot connect and a paused replica cannot say HELLO,
            // so this line can only follow the continue. (The proxy may well
            // have accepted the primary's reconnect into a stopped replica's
            // backlog during the pause: that `session` line proves nothing.)
            self.wait_link(i, "a later session's HELLO", 0, LONG, |l| {
                l.kind == "hello" && l.u64("s").is_some_and(|s| s > open)
            })?;
            self.phases.push(format!(
                "pause seen on link {name}: session {open} ended after the stop, HELLO in a later one"
            ));
        }
        Ok(())
    }

    /// How long a pause of `t` must last to be seen by its peers: longer
    /// than `max(3 × heartbeat, io_timeout)` for a replica, longer than the
    /// receivers' `idle_timeout` for the primary.
    #[must_use]
    pub fn pause_for(&self, t: Target) -> Duration {
        let tm = self.cfg.timing;
        let ms = match t {
            Target::Primary => tm.idle_timeout_ms,
            Target::Replica(_) => (3 * tm.heartbeat_ms).max(tm.io_timeout_ms),
        };
        Duration::from_millis(ms + ms / 4 + 50)
    }

    // ---- observation ------------------------------------------------------

    /// Read what the primary has appended to its status file.
    pub fn refresh(&mut self) {
        for raw in self.pstatus.poll() {
            let Some(l) = Line::parse(&raw) else {
                self.events.push(Event::Other(raw));
                continue;
            };
            let ev = match l.kind.as_str() {
                "status" => PrimaryStatus::from_line(&l).map(Event::Status),
                "start" => {
                    if let (Some(inc), Some(durable), Some(oldest)) =
                        (l.u64("inc"), l.u64("durable"), l.u64("oldest"))
                    {
                        self.starts.push(StartInfo {
                            inc,
                            durable,
                            oldest,
                            tail: l.get("tail").unwrap_or("").to_owned(),
                        });
                    }
                    l.u64("inc")
                        .zip(l.u64("oldest"))
                        .map(|(inc, oldest)| Event::Start { inc, oldest })
                }
                "committing" => l
                    .u64("first")
                    .zip(l.u64("last"))
                    .map(|(first, last)| Event::Committing { first, last }),
                "commit_err" => l.u64("durable").map(|durable| Event::CommitErr { durable }),
                "reseed" => l
                    .u64("id")
                    .zip(l.u64("s"))
                    .map(|(id, s)| Event::Reseed { id: id as usize, s }),
                "reseed_err" => l.u64("id").map(|id| Event::ReseedErr { id: id as usize }),
                "end_reseed" => l.u64("id").map(|id| Event::EndReseed { id: id as usize }),
                "resumed" => Some(Event::Resumed),
                "hold" => l
                    .get("point")
                    .zip(l.u64("lsn"))
                    .map(|(p, lsn)| Event::Hold {
                        point: p.to_owned(),
                        lsn,
                    }),
                "quiesced" => l
                    .u64("inc")
                    .zip(l.u64("durable"))
                    .map(|(inc, durable)| Event::Quiesced { inc, durable }),
                "stopping" => Some(Event::Stopping),
                _ => None,
            };
            self.events.push(ev.unwrap_or(Event::Other(raw)));
        }
    }

    /// Read what link `i`'s proxy has appended to its file.
    pub fn refresh_link(&mut self, i: usize) {
        for raw in self.links[i].poll() {
            if let Some(l) = Line::parse(&raw) {
                self.link_lines[i].push(l);
            }
        }
    }

    /// The primary's latest `status` line.
    #[must_use]
    pub fn last_status(&self) -> Option<&PrimaryStatus> {
        self.events.iter().rev().find_map(|e| match e {
            Event::Status(s) => Some(s),
            _ => None,
        })
    }

    /// The primary's last `status` line written at or before `t` (wall-clock
    /// ms) by the current incarnation.
    #[must_use]
    pub fn status_at(&self, t: u64) -> Option<&PrimaryStatus> {
        self.events.iter().rev().find_map(|e| match e {
            Event::Status(s) if s.t <= t && s.inc == self.incarnation => Some(s),
            _ => None,
        })
    }

    fn primary_died(&mut self) -> Option<String> {
        let n = self.primary.as_mut()?;
        match n.child.try_wait() {
            Ok(Some(st)) => Some(format!("the primary exited unexpectedly: {st}")),
            _ => None,
        }
    }

    /// Wait until `pred` holds for an event at index `≥ from` of
    /// [`events`](Cluster::events); returns that index. A deadline is
    /// INCONCLUSIVE; a primary that died meanwhile is a HARNESS-ERROR.
    pub fn wait_event(
        &mut self,
        what: &str,
        from: usize,
        deadline: Duration,
        mut pred: impl FnMut(&Event) -> bool,
    ) -> Step<usize> {
        let end = Instant::now() + deadline;
        let mut next = from;
        loop {
            self.refresh();
            while next < self.events.len() {
                if pred(&self.events[next]) {
                    return Ok(next);
                }
                next += 1;
            }
            if let Some(why) = self.primary_died() {
                return harness(format!("waiting for {what}: {why}"));
            }
            if Instant::now() >= end {
                return inconclusive(format!("{what}: not observed within {deadline:?}"));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// [`wait_event`](Cluster::wait_event) over `status` lines only.
    pub fn wait_status(
        &mut self,
        what: &str,
        from: usize,
        deadline: Duration,
        mut pred: impl FnMut(&PrimaryStatus) -> bool,
    ) -> Step<PrimaryStatus> {
        let i = self.wait_event(what, from, deadline, |e| match e {
            Event::Status(s) => pred(s),
            _ => false,
        })?;
        match &self.events[i] {
            Event::Status(s) => Ok(s.clone()),
            _ => unreachable!("wait_event matched a status line"),
        }
    }

    /// Wait until `pred` holds for a line at index `≥ from` of link `i`'s
    /// proxy file; returns that line. A deadline is INCONCLUSIVE.
    pub fn wait_link(
        &mut self,
        i: usize,
        what: &str,
        from: usize,
        deadline: Duration,
        mut pred: impl FnMut(&Line) -> bool,
    ) -> Step<Line> {
        let end = Instant::now() + deadline;
        let mut next = from;
        loop {
            self.refresh_link(i);
            while next < self.link_lines[i].len() {
                if pred(&self.link_lines[i][next]) {
                    return Ok(self.link_lines[i][next].clone());
                }
                next += 1;
            }
            if Instant::now() >= end {
                return inconclusive(format!(
                    "link {}: {what}: not observed within {deadline:?}",
                    self.cfg.replicas[i].name
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The number of proxy-file lines read so far for link `i` (a mark for
    /// [`wait_link`](Cluster::wait_link)).
    pub fn link_mark(&mut self, i: usize) -> usize {
        self.refresh_link(i);
        self.link_lines[i].len()
    }

    /// The number of status events read so far (a mark for
    /// [`wait_event`](Cluster::wait_event)).
    pub fn mark(&mut self) -> usize {
        self.refresh();
        self.events.len()
    }

    // ---- phases -----------------------------------------------------------

    /// Phase `streaming` for replica `i`: a status line shows it `Streaming`,
    /// and a later one shows it `Streaming` with a higher `acked`.
    pub fn phase_streaming(&mut self, i: usize) -> Step<()> {
        let from = self.mark();
        let inc = self.incarnation;
        let first = self.wait_status("streaming", from.saturating_sub(1), LONG, |s| {
            s.inc == inc && s.replicas[i].status == "Streaming"
        })?;
        let a0 = first.replicas[i].acked;
        self.wait_status("streaming with acked rising", from, LONG, |s| {
            s.inc == inc && s.replicas[i].status == "Streaming" && s.replicas[i].acked > a0
        })?;
        let p = format!("streaming({})", self.cfg.replicas[i].name);
        if !self.phases.contains(&p) {
            self.phases.push(p);
        }
        Ok(())
    }

    /// Reach phase `mid_catch_up` for replica `i`: partition it, let a backlog
    /// of `backlog` records build, heal, and wait for a status line that shows
    /// it `CatchingUp`. The caller injects its fault at once and then calls
    /// [`confirm_catch_up`](Cluster::confirm_catch_up).
    pub fn reach_catch_up(&mut self, i: usize, backlog: u64) -> Step<()> {
        self.phase_streaming(i)?;
        self.step(format!("partition {}", self.cfg.replicas[i].name));
        self.proxies[i].partition();
        let from = self.mark();
        self.wait_status("backlog behind the partition", from, LONG, |s| {
            s.durable.saturating_sub(s.replicas[i].acked) >= backlog
        })?;
        self.step(format!("heal {}", self.cfg.replicas[i].name));
        let from = self.mark();
        self.proxies[i].heal();
        let mut streaming_first = false;
        let r = self.wait_event(
            "CatchingUp after the heal",
            from,
            Duration::from_secs(5),
            |e| match e {
                Event::Status(s) if s.replicas[i].status == "CatchingUp" => true,
                Event::Status(s) if s.replicas[i].status == "Streaming" => {
                    streaming_first = true;
                    true
                }
                _ => false,
            },
        );
        match r {
            Ok(_) if streaming_first => inconclusive(
                "mid_catch_up: the replica went straight to Streaming (the ring held its backlog)",
            ),
            Ok(_) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Confirm phase `mid_catch_up` for replica `i` around a fault injected
    /// at wall-clock `t_fault`: the last status line before the fault shows
    /// `CatchingUp`, and — unless the fault killed the primary — no
    /// `Streaming` line follows before the session ends (the first
    /// `Connecting`, or `Joining` when the reconnect was faster than one
    /// status sample).
    pub fn confirm_catch_up(&mut self, i: usize, t_fault: u64, primary_killed: bool) -> Step<()> {
        self.refresh();
        let name = self.cfg.replicas[i].name.clone();
        // The caller confirms before it restarts the primary, so the current
        // incarnation is the one the fault hit.
        let inc = self.incarnation;
        let Some(idx) = self
            .events
            .iter()
            .rposition(|e| matches!(e, Event::Status(s) if s.t <= t_fault && s.inc == inc))
        else {
            return inconclusive("mid_catch_up: no status line before the fault");
        };
        let Event::Status(s) = &self.events[idx] else {
            unreachable!()
        };
        if s.replicas[i].status != "CatchingUp" {
            return inconclusive(format!(
                "mid_catch_up: the last status line before the fault shows {name} {}",
                s.replicas[i].status
            ));
        }
        if !primary_killed {
            let mut bad = false;
            self.wait_event(
                "Connecting after a fault in catch-up",
                idx + 1,
                LONG,
                |e| match e {
                    Event::Status(s) if s.replicas[i].status == "Streaming" => {
                        bad = true;
                        true
                    }
                    // `Joining` means a new session: the `Connecting` in
                    // between was shorter than one status sample.
                    Event::Status(s) => {
                        matches!(s.replicas[i].status.as_str(), "Connecting" | "Joining")
                    }
                    _ => false,
                },
            )?;
            if bad {
                return inconclusive(format!(
                    "mid_catch_up: {name} reached Streaming before its session ended (the catch-up finished first)"
                ));
            }
        }
        self.phases.push(format!("mid_catch_up({name})"));
        Ok(())
    }

    /// Phase `cutover_storm` for replica `i`: its `catch_up_events` rise by at
    /// least `k` within `window`.
    pub fn phase_storm(&mut self, i: usize, k: u64, window: Duration) -> Step<()> {
        let from = self.mark();
        let inc = self.incarnation;
        let first = self.wait_status("a status line", from.saturating_sub(1), LONG, |s| {
            s.inc == inc
        })?;
        let c0 = first.replicas[i].cue;
        self.wait_status(
            "cutover storm (catch_up_events rising)",
            from,
            window,
            |s| s.inc == inc && s.replicas[i].cue >= c0 + k,
        )?;
        self.phases
            .push(format!("cutover_storm({})", self.cfg.replicas[i].name));
        Ok(())
    }

    /// Wait until the current incarnation reports `durable ≥ n`.
    pub fn wait_durable(&mut self, n: u64) -> Step<PrimaryStatus> {
        let inc = self.incarnation;
        let from = self.mark().saturating_sub(1);
        self.wait_status(&format!("durable >= {n}"), from, LONG, |s| {
            s.inc == inc && s.durable >= n
        })
    }

    /// Wait until the system is working again after a fault: the current
    /// incarnation's durable LSN passed `durable + more`, and every replica's
    /// `acked` rose above the value in `before`.
    pub fn wait_recovered(&mut self, before: &PrimaryStatus, more: u64) -> Step<()> {
        let inc = self.incarnation;
        let from = self.mark().saturating_sub(1);
        let b = before.clone();
        self.wait_status("progress after the fault", from, LONG, |s| {
            s.inc == inc
                && s.durable >= b.durable + more
                && s.replicas
                    .iter()
                    .zip(&b.replicas)
                    .all(|(now, was)| now.acked > was.acked)
        })?;
        Ok(())
    }

    // ---- end of run -------------------------------------------------------

    /// Ask the primary to quiesce and wait for its `quiesced durable=D` line.
    pub fn quiesce(&mut self) -> Step<u64> {
        self.step("quiesce");
        let from = self.mark();
        self.control("quiesce")?;
        let inc = self.incarnation;
        let i = self.wait_event(
            "quiesced",
            from,
            LONG,
            |e| matches!(e, Event::Quiesced { inc: k, .. } if *k == inc),
        )?;
        match self.events[i] {
            Event::Quiesced { durable, .. } => Ok(durable),
            _ => unreachable!(),
        }
    }

    /// Wait until link `i`'s proxy file shows an `ACK` or replica heartbeat
    /// equal to `d`.
    pub fn wait_acked(&mut self, i: usize, d: u64, deadline: Duration) -> Step<()> {
        self.wait_link(i, &format!("ACK or heartbeat == {d}"), 0, deadline, |l| {
            (l.kind == "ack" || l.kind == "hb") && l.u64("v") == Some(d)
        })
        .map(|_| ())
    }

    /// SIGTERM every running node. A node that exits non-zero is a
    /// HARNESS-ERROR unless `tolerate` accepts its code.
    pub fn stop_all(&mut self) -> Step<()> {
        if self.primary.is_some() {
            let code = self.stop_primary()?;
            if code != 0 {
                return harness(format!("the primary exited with code {code} on SIGTERM"));
            }
        }
        for i in 0..self.replicas.len() {
            if self.replicas[i].is_some() {
                let code = self.stop_replica(i)?;
                if code != 0 {
                    return harness(format!("replica {i} exited with code {code} on SIGTERM"));
                }
            }
        }
        Ok(())
    }

    /// SIGKILL every running node (for runs validated without a clean stop).
    pub fn kill_all(&mut self) {
        if self.primary.is_none() && self.replicas.iter().all(Option::is_none) {
            return;
        }
        self.step("SIGKILL every node");
        if self.primary.take().is_some() {
            self.died(Target::Primary);
        }
        for i in 0..self.replicas.len() {
            if self.replicas[i].take().is_some() {
                self.died(Target::Replica(i));
            }
        }
    }

    /// The end of a normal run: heal every link, quiesce the primary, wait
    /// until every link shows an ACK or heartbeat equal to the quiesced `D`,
    /// SIGTERM everything, validate (quiesced).
    pub fn finish(&mut self) -> Step<Report> {
        for p in &self.proxies {
            p.heal();
            p.set_delay(Duration::ZERO);
            p.set_throttle(0);
        }
        let d = self.quiesce()?;
        for i in 0..self.replicas.len() {
            self.wait_acked(i, d, Duration::from_secs(30))?;
        }
        self.stop_all()?;
        Ok(self.validate(true))
    }

    /// Run the validator on the (stopped) directories.
    pub fn validate(&mut self, quiesced: bool) -> Report {
        if self.primary.is_some() || self.replicas.iter().any(Option::is_some) {
            // The validator reads stopped directories only.
            self.kill_all();
        }
        // The nodes are dead: let every proxy pump log its last frames (the
        // last ACKs are the ones most likely to break R4) before the files
        // are read.
        for p in &self.proxies {
            p.end_blackhole();
            if !p.drain(Duration::from_secs(5)) {
                self.notes
                    .push("a proxy pump was still blocked at validation and was cut".into());
            }
        }
        // The validator opens every WAL directory, and since WAL §8.1 step 5
        // an open makes the page cache durable: on a LazyFS run the power
        // must be cut first if the node on the mount died without a cut.
        if self.mount_dirty {
            if self.skip_cut_at_validate {
                self.step("NO clear-cache before validation (the no-cut control)");
            } else if let Some(lazy) = self.cfg.lazyfs.clone() {
                self.step("clear-cache before validation (the node on the mount died without one)");
                if let Err(e) = lazy.clear_cache() {
                    let mut r = validate(&self.input(quiesced));
                    r.verdict = Verdict::HarnessError;
                    r.harness_errors.push(e);
                    return r;
                }
                self.mount_dirty = false;
            }
        }
        self.step(format!("validate (quiesced: {quiesced})"));
        validate(&self.input(quiesced))
    }

    /// The validator's input for this cluster.
    #[must_use]
    pub fn input(&self, quiesced: bool) -> Input {
        Input {
            primary_dir: self.primary_dir(),
            ledger: self.path("primary.ledger"),
            replicas: self
                .cfg
                .replicas
                .iter()
                .enumerate()
                .map(|(i, r)| ReplicaInput {
                    name: r.name.clone(),
                    dir: self.replica_dir(i),
                    proxy_file: self.path(&format!("{}.proxy", r.name)),
                    archive: r.archive,
                    base: 1,
                    reseed_driven: self.reseed_driven[i],
                    reseeded_at: self.reseeded[i],
                    hold_at_end: self.hold_at_end[i],
                })
                .collect(),
            seed: self.cfg.seed,
            wal_config: self.cfg.wal,
            quiesced,
            never_gives_up: self.cfg.primary.max_lag.is_none(),
        }
    }

    // ---- RM8b: the soak -----------------------------------------------------

    /// The process id of `t`, if the driver has it running.
    #[must_use]
    pub fn pid(&self, t: Target) -> Option<u32> {
        match t {
            Target::Primary => self.primary.as_ref(),
            Target::Replica(i) => self.replicas[i].as_ref(),
        }
        .map(Node::pid)
    }

    /// Whether `t`, which the driver believes is running, has exited by
    /// itself: its exit status, as text. `None`: still running, or not
    /// started. The node stays registered (stop or kill it as usual).
    pub fn exited(&mut self, t: Target) -> Option<String> {
        let n = match t {
            Target::Primary => self.primary.as_mut(),
            Target::Replica(i) => self.replicas[i].as_mut(),
        }?;
        match n.child.try_wait() {
            Ok(Some(st)) => Some(st.to_string()),
            _ => None,
        }
    }

    /// After a SIGKILL of replica `i` and before its restart (no LazyFS: a
    /// process crash, the page cache survives): the driver opens the dead
    /// replica's directory, reads the `durable_lsn` `c` it recovers to,
    /// closes it and appends `powercut recovered=<c>` to the link's proxy
    /// file. Validator rule 3 then bounds every value the dead process sent
    /// by `c`: without the marker, a replica that acknowledged a record it
    /// had not committed is healed by its own catch-up before the next
    /// validation. (The marker keeps its RM7b name; what it records — the
    /// `durable_lsn` a node recovered to after it died — is the same.)
    ///
    /// Returns `None`, and writes nothing, when the directory holds no
    /// segment file (an open would cold-start it). A recovery that fails is
    /// FAIL.
    pub fn crash_marker(&mut self, i: usize) -> Step<Option<u64>> {
        if self.replicas[i].is_some() {
            return harness(format!("crash_marker: replica {i} is running"));
        }
        let dir = self.replica_dir(i);
        let name = self.cfg.replicas[i].name.clone();
        if crate::layout::bases_in(&dir).map_or(true, |b| b.is_empty()) {
            return Ok(None);
        }
        let c = match open_wal::Wal::open(&dir, self.cfg.wal) {
            Ok((w, _)) => w.durable_lsn().0,
            Err(e) => {
                return Err(Stop::Fail(format!(
                    "recovery failed after a SIGKILL: replica {name}: {e}"
                )));
            }
        };
        self.link_marker(i, &format!("powercut recovered={c}"))?;
        Ok(Some(c))
    }

    /// Forget most of what was read so far, so that a run of hours does not
    /// keep every line in memory. Call it only at a point where no mark
    /// ([`mark`](Cluster::mark), [`link_mark`](Cluster::link_mark),
    /// [`replica_mark`](Cluster::replica_mark)) is outstanding: every index
    /// taken before is invalid afterwards.
    ///
    /// Kept: the primary's latest `status` event; of each link, every line
    /// that is not an `ack` or `hb` (sessions, answers, faults, closes: what
    /// [`confirm_pause`](Cluster::confirm_pause) reads); each replica's
    /// latest status line. The files themselves are untouched.
    pub fn trim_history(&mut self) {
        self.refresh();
        let last = self
            .events
            .iter()
            .rposition(|e| matches!(e, Event::Status(_)));
        let keep = last.map(|i| self.events.swap_remove(i));
        self.events.clear();
        self.events.extend(keep);
        for i in 0..self.link_lines.len() {
            self.refresh_link(i);
            self.link_lines[i].retain(|l| l.kind != "ack" && l.kind != "hb");
            self.poll_replica_status(i);
            let n = self.replica_lines[i].len();
            self.replica_lines[i].drain(..n.saturating_sub(1));
        }
    }

    /// After a step ended INCONCLUSIVE: was it a real bug? Kill everything
    /// and run the validator on what is there (unquiesced). Its FAIL replaces
    /// the INCONCLUSIVE; anything else leaves it.
    pub fn triage(&mut self) -> Report {
        self.step("triage: a step was inconclusive; validating what is there");
        self.validate(false)
    }
}

/// The result of one run.
#[derive(Clone, Debug)]
pub struct Outcome {
    /// The run's name.
    pub name: String,
    /// Its seed.
    pub seed: u64,
    /// PASS / FAIL / INCONCLUSIVE / HARNESS-ERROR.
    pub verdict: Verdict,
    /// Why, for a verdict that did not come from the validator.
    pub reason: String,
    /// The validator's report, if it ran.
    pub report: Option<Report>,
    /// For an INCONCLUSIVE run: the verdict of the triage validation (which
    /// did not FAIL, or the run would be FAIL).
    pub triage: Option<Verdict>,
    /// The steps taken.
    pub schedule: Vec<String>,
    /// The phases observed.
    pub phases: Vec<String>,
    /// Coverage notes.
    pub notes: Vec<String>,
    /// Wall-clock duration.
    pub elapsed: Duration,
    /// The run directory.
    pub root: PathBuf,
}

impl Outcome {
    /// The numbers of the validator rules that failed.
    #[must_use]
    pub fn failed_rules(&self) -> Vec<u8> {
        self.report.as_ref().map(Report::failed).unwrap_or_default()
    }

    /// Seed, schedule, verdict and the validator's summary.
    #[must_use]
    pub fn describe(&self) -> String {
        let mut s = format!(
            "run '{}' seed {} => {} in {:.2?}\n",
            self.name, self.seed, self.verdict, self.elapsed
        );
        if !self.reason.is_empty() {
            s.push_str(&format!("  reason: {}\n", self.reason));
        }
        if let Some(t) = self.triage {
            s.push_str(&format!("  triage validation (unquiesced): {t}\n"));
        }
        s.push_str(&format!("  phases observed: {:?}\n", self.phases));
        for n in &self.notes {
            s.push_str(&format!("  note: {n}\n"));
        }
        s.push_str("  schedule:\n");
        for st in &self.schedule {
            s.push_str(&format!("    {st}\n"));
        }
        if let Some(r) = &self.report {
            s.push_str(&r.summary());
        }
        s.push_str(&format!("  directory: {}\n", self.root.display()));
        s
    }

    /// The evidence record (JSON).
    #[must_use]
    pub fn evidence(&self) -> String {
        let arr = |v: &[String]| {
            let items: Vec<String> = v.iter().map(|s| json_str(s)).collect();
            format!("[{}]", items.join(","))
        };
        format!(
            "{{\"gate\":\"replica-harness\",\"run\":{},\"seed\":{},\"verdict\":{},\"reason\":{},\"elapsed_ms\":{},\"phases_observed\":{},\"notes\":{},\"schedule\":{},\"rules\":{}}}\n",
            json_str(&self.name),
            self.seed,
            json_str(&self.verdict.to_string()),
            json_str(&self.reason),
            self.elapsed.as_millis(),
            arr(&self.phases),
            arr(&self.notes),
            arr(&self.schedule),
            self.report
                .as_ref()
                .map_or_else(|| "[]".to_owned(), Report::rules_json),
        )
    }

    /// Remove the run directory (call it for runs that ended as expected; a
    /// failure leaves the directories in place).
    pub fn cleanup(&self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Run one scenario: build the cluster, run `body`, turn its result into a
/// verdict, kill whatever is still running, print the seed and schedule, and
/// write the evidence file next to the run directory
/// (`<root>.evidence.json`). The run directory is left in place; call
/// [`Outcome::cleanup`] when the result is the expected one.
pub fn run(
    bins: &Bins,
    cfg: ClusterConfig,
    body: impl FnOnce(&mut Cluster) -> Step<Report>,
) -> Outcome {
    let t0 = Instant::now();
    let (name, seed, root) = (cfg.name.clone(), cfg.seed, cfg.root.clone());
    let mut out = Outcome {
        name,
        seed,
        verdict: Verdict::HarnessError,
        reason: String::new(),
        report: None,
        triage: None,
        schedule: Vec::new(),
        phases: Vec::new(),
        notes: Vec::new(),
        elapsed: Duration::ZERO,
        root: root.clone(),
    };
    match Cluster::new(bins, cfg) {
        Err(Stop::Harness(e) | Stop::Inconclusive(e) | Stop::Fail(e) | Stop::RecoveryFailed(e)) => {
            out.reason = e
        }
        Ok(mut c) => {
            match body(&mut c) {
                Ok(report) => {
                    out.verdict = report.verdict;
                    out.reason = report.harness_errors.join("; ");
                    out.report = Some(report);
                }
                Err(Stop::Inconclusive(e)) => {
                    // A real bug must be FAIL, not INCONCLUSIVE: a deadline
                    // can be the symptom (a stranded replica, a dead node).
                    let report = c.triage();
                    if report.verdict == Verdict::Fail {
                        out.verdict = Verdict::Fail;
                        out.reason = format!("(after an inconclusive step: {e})");
                        out.report = Some(report);
                    } else {
                        out.verdict = Verdict::Inconclusive;
                        out.reason = e;
                        out.triage = Some(report.verdict);
                    }
                }
                Err(Stop::Fail(e)) => {
                    out.verdict = Verdict::Fail;
                    out.reason = e;
                }
                Err(Stop::RecoveryFailed(e)) => {
                    // The recovery that failed is the finding: FAIL. The
                    // validator says which rule (1 or 2).
                    out.report = Some(c.triage());
                    out.verdict = Verdict::Fail;
                    out.reason = e;
                }
                Err(Stop::Harness(e)) => {
                    out.verdict = Verdict::HarnessError;
                    out.reason = e;
                }
            }
            c.kill_all();
            out.schedule = std::mem::take(&mut c.schedule);
            out.phases = std::mem::take(&mut c.phases);
            out.notes = std::mem::take(&mut c.notes);
        }
    }
    out.elapsed = t0.elapsed();
    let mut ev = root.clone().into_os_string();
    ev.push(".evidence.json");
    let _ = std::fs::write(PathBuf::from(ev), out.evidence());
    println!("{}", out.describe());
    out
}

/// A tiny seeded generator for fault schedules (SplitMix64).
#[derive(Clone, Debug)]
pub struct Rng(pub u64);

impl Rng {
    /// The next value.
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value in `0..n` (`n > 0`).
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

/// Sleep for a seeded random delay: the time of a random-time fault. This is
/// the fault schedule, not synchronization.
pub fn random_delay(rng: &mut Rng, max_ms: u64) {
    std::thread::sleep(Duration::from_micros(rng.below(max_ms * 1000 + 1)));
}
