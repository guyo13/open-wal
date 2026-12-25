//! RM6 — the replica model / oracle executor (§15.4 of
//! `docs/replica_design_v1.md`; kickoff H).
//!
//! One executor, [`run`], drives an op-script against the **real** components —
//! one primary (`Wal` + `Shipper`) and two replicas (a real `Receiver` run by
//! [`SeededServer`], each behind a forwarding [`Proxy`]) — and an oracle that
//! is independent of the shipper's own counters. It panics, with the step and
//! the whole op list in the message, on any breach.
//!
//! **Crash model: the process-crash state machine.** A dropped primary handle
//! loses its staged (appended, uncommitted) records and nothing else. A
//! replica restart is always clean (the receiver commits at session end), so a
//! replica losing appended-but-uncommitted records is not modelled. There is
//! no SIGKILL, no power loss and no torn write here, and a receiver that did
//! not really fsync would pass. All of those are RM7 (§15.5, §15.8).
//!
//! **What is checked when.**
//! - After every step, and inside `Settle` and `Burst` (cheap, no receiver is
//!   stopped): R1 in watermark form (each replica's [`DurableTap`] ≤ the
//!   oracle's highest committed LSN); the proxy's wire rules and R4
//!   (`violations()` empty: `SERVING.from == HELLO.d + 1`, dense `RECORD`
//!   LSNs, every ACK ≤ the tap at forwarding time, frame parse + CRC, and no
//!   `ERR` frame in either direction — no op here produces a legal `ERR`);
//!   R6 in both directions on every proxied session that has a first frame.
//! - At each `CheckpointBounded`: `up_to` against the snapshot LSN, the hold
//!   clause and the tap clause (on `up_to` and on `oldest_lsn`), and the
//!   bound's `unprotected` list in both directions (see
//!   [`World::checkpoint_bounded`]).
//! - At each `Reseed`: whether a log was set aside, and where the new log
//!   starts.
//! - **R2, R5 and R9 are checked only when a receiver is stopped** (a replica
//!   restart, a re-seed, a receiver whose `run` returned, and the end of every
//!   script): the replica's log is read back and compared with the oracle
//!   byte for byte. They are not checked after every step.
//!
//! **Independence.** The oracle's state is the executor's own: the records it
//! committed (`committed`, never pruned — replica logs and set-aside
//! directories hold records the primary has checkpointed away), the values
//! `wal.oldest_lsn()` took, the holds it registered, and per replica the first
//! LSN of its current log and its last deep-checked `durable_lsn`. What the
//! replicas did is read from the taps, the proxies' session logs and the
//! replica WALs themselves. Shipper counters (`catch_up_events`,
//! `replica_status`) are used for [`Coverage`] only.
//!
//! **No proptest dependency**: plain `panic!`, so RM8 can drive the identical
//! [`run`] from a fuzz target (include this file and `tests/common/mod.rs`).
//! Everything is torn down before [`run`] returns (shipper dropped, receivers
//! stopped, proxies stopped): thousands of scripts run in one process.

// The fuzz target (RM8) will not use every item.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::net::{SocketAddr, TcpListener};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use open_wal::{Lsn, Wal, WalConfig};
use open_wal_replica::{
    CheckpointBound, Receiver, ReceiverConfig, ReplError, ReplicaStatus, RetentionPolicy, Shipper,
    ShipperConfig,
};

use crate::common::{
    DurableTap, First, Proxy, SeededServer, SessionLog, payload_epoch, read_all, read_dir,
    stale_dirs,
};

/// The system under test has exactly two replicas.
pub const REPLICAS: usize = 2;

/// One step of a script. Replica indices are taken modulo [`REPLICAS`] and
/// lengths are clamped to `max_record_size`, so any decoded script is valid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    /// `wal.append` + `shipper.capture`. Staged only.
    Append(usize),
    /// `wal.commit`; the batch enters the oracle; **then** `on_commit`; `poll`.
    Commit,
    /// `shipper.poll(&wal)` only.
    Poll,
    /// `n` appends, then one `Commit` (more records than the ring holds).
    Burst(usize),
    /// `CheckpointBounded(margin, behind)`: `poll`,
    /// `checkpoint_bound(&wal, durable − behind, {margin})`, `wal.checkpoint`.
    CheckpointBounded(u64, u64),
    /// `wal.checkpoint(durable − k)`, ignoring the replicas: this is how a
    /// replica gets stranded below `oldest_lsn`.
    CheckpointRaw(u64),
    /// Drop the `Shipper` and the `Wal` without committing; reopen both.
    PrimaryCrash,
    /// Stop replica `i`, deep-check its log, start it again.
    ReplicaRestart(usize),
    /// Cut replica `i` off the primary.
    Partition(usize),
    /// Undo `Partition(i)`.
    Heal(usize),
    /// Re-seed replica `i` at a snapshot LSN chosen by [`Pick`].
    Reseed(usize, Pick),
    /// Poll until every reachable replica has converged or gone down (a
    /// replica answered `RESEED_REQUIRED` must stop: its `run` returns).
    Settle,
    /// Sleep (milliseconds). Directed scripts only.
    Wait(u64),
    /// Directed scripts only. Requires both replicas up and reachable (a
    /// hold must have been released by then, or this times out); polls until `checkpoint_bound(&wal, durable, {margin})`
    /// is exactly `up_to == durable − margin` with both lists empty, and
    /// asserts it never exceeds that on the way. (A wait, not a single read:
    /// a replica's last ACK reaches the shipper after its tap moved.)
    ExpectFullBound(u64),
}

/// How `Reseed` picks the snapshot LSN `s` in
/// `[max(oldest − 1, d_i) ..= durable]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pick {
    /// The lowest valid `s` (keeps the log when the replica is not behind
    /// `oldest`).
    Lowest,
    /// `s = durable`.
    Highest,
    /// `lowest + x % span`.
    At(u16),
}

/// The executor's configuration. [`ModelConfig::small`] makes every mechanism
/// fire inside a short script.
#[derive(Clone, Debug)]
pub struct ModelConfig {
    /// The primary's and both replicas' WAL configuration.
    pub wal: WalConfig,
    /// Ring slots (records) and bytes per slot.
    pub ring_slots: usize,
    pub slot_bytes: usize,
    /// Catch-up chunk size in records.
    pub chunk_records: usize,
    pub send_batch: usize,
    /// Receiver group commit.
    pub batch_records: usize,
    pub batch_interval: Duration,
    pub heartbeat: Duration,
    pub reconnect_backoff: Duration,
    pub max_reconnect_backoff: Duration,
    pub io_timeout: Duration,
    /// Longer than any executor stall.
    pub idle_timeout: Duration,
    /// How long `Settle` (and `ExpectFullBound`) may take.
    pub settle_timeout: Duration,
}

impl ModelConfig {
    /// 512-byte segments (5 records of 64 bytes, 18 empty ones), an 8-record
    /// ring, 3-record catch-up chunks, timeouts in the tens of milliseconds.
    pub fn small() -> ModelConfig {
        ModelConfig {
            wal: WalConfig {
                segment_size: 512,
                max_record_size: 64,
            },
            ring_slots: 8,
            slot_bytes: 64,
            chunk_records: 3,
            send_batch: 4,
            batch_records: 4,
            batch_interval: Duration::from_millis(1),
            heartbeat: Duration::from_millis(20),
            reconnect_backoff: Duration::from_millis(2),
            max_reconnect_backoff: Duration::from_millis(20),
            io_timeout: Duration::from_secs(1),
            idle_timeout: Duration::from_secs(60),
            settle_timeout: Duration::from_secs(20),
        }
    }

    fn max_len(&self) -> usize {
        self.wal.max_record_size as usize
    }

    fn rx_cfg(&self, id: usize) -> ReceiverConfig {
        let mut c = ReceiverConfig::new(self.wal);
        c.replica_id = id as u64;
        c.batch_records = self.batch_records;
        c.batch_interval = self.batch_interval;
        c.idle_timeout = Some(self.idle_timeout);
        c
    }

    fn ship_cfg(&self, addrs: Vec<SocketAddr>) -> ShipperConfig {
        let mut c = ShipperConfig::new(addrs);
        c.slot_bytes = self.slot_bytes;
        c.ring_bytes = self.ring_slots * self.slot_bytes;
        c.heartbeat = self.heartbeat;
        c.reconnect_backoff = self.reconnect_backoff;
        c.max_reconnect_backoff = self.max_reconnect_backoff;
        c.io_timeout = self.io_timeout;
        c.send_batch = self.send_batch;
        c.catchup_chunk_records = self.chunk_records;
        c
    }
}

/// Anti-vacuity counters. They are **not** oracles (some read shipper
/// counters, and all are sampled between steps, so they can undercount); a
/// directed script per mechanism asserts its own counter is non-zero.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Coverage {
    /// Script ops executed (the end-of-script sequence is not counted).
    pub ops: u64,
    /// Ops whose precondition did not hold.
    pub noops: u64,
    /// Ops that ran but had nothing to do: a `Commit` with nothing staged, a
    /// `Settle` that was already satisfied.
    pub idle: u64,
    /// Catch-up episodes that began in a session already streaming, with no
    /// new session (a ring overflow served from the log in-session).
    pub in_session_catchups: u64,
    /// Sessions that delivered records with no catch-up episode at all.
    pub ring_only_sessions: u64,
    /// Sessions answered `RESEED_REQUIRED` (proxy).
    pub reseed_required_answers: u64,
    /// Re-seeds completed: the re-seeded replica's `HELLO{s}` was served.
    pub reseeds_served: u64,
    /// Re-seeds that set the old log aside.
    pub set_asides: u64,
    /// Re-seeds that kept the log (`d_i ≥ s`).
    pub reseeds_kept_log: u64,
    /// Primary crashes that lost staged records whose LSNs were later
    /// committed with different bytes.
    pub crashes_lost_rewritten: u64,
    /// Replica restarts that hit a live session.
    pub restarts_with_live_session: u64,
    /// Heals followed by a served session.
    pub heals_resumed: u64,
    /// Bounded checkpoints that advanced `oldest_lsn`.
    pub bounded_ckpt_advanced: u64,
    /// Bounded checkpoints taken with a re-seed hold in place.
    pub bounded_ckpt_with_hold: u64,
}

impl Coverage {
    /// Every counter, by name.
    pub fn counters(&self) -> Vec<(&'static str, u64)> {
        vec![
            ("ops", self.ops),
            ("noops", self.noops),
            ("idle", self.idle),
            ("in_session_catchups", self.in_session_catchups),
            ("ring_only_sessions", self.ring_only_sessions),
            ("reseed_required_answers", self.reseed_required_answers),
            ("reseeds_served", self.reseeds_served),
            ("set_asides", self.set_asides),
            ("reseeds_kept_log", self.reseeds_kept_log),
            ("crashes_lost_rewritten", self.crashes_lost_rewritten),
            (
                "restarts_with_live_session",
                self.restarts_with_live_session,
            ),
            ("heals_resumed", self.heals_resumed),
            ("bounded_ckpt_advanced", self.bounded_ckpt_advanced),
            ("bounded_ckpt_with_hold", self.bounded_ckpt_with_hold),
        ]
    }

    /// Add `other` into `self`.
    pub fn add(&mut self, other: &Coverage) {
        self.ops += other.ops;
        self.noops += other.noops;
        self.idle += other.idle;
        self.in_session_catchups += other.in_session_catchups;
        self.ring_only_sessions += other.ring_only_sessions;
        self.reseed_required_answers += other.reseed_required_answers;
        self.reseeds_served += other.reseeds_served;
        self.set_asides += other.set_asides;
        self.reseeds_kept_log += other.reseeds_kept_log;
        self.crashes_lost_rewritten += other.crashes_lost_rewritten;
        self.restarts_with_live_session += other.restarts_with_live_session;
        self.heals_resumed += other.heals_resumed;
        self.bounded_ckpt_advanced += other.bounded_ckpt_advanced;
        self.bounded_ckpt_with_hold += other.bounded_ckpt_with_hold;
    }
}

/// Run `ops` against the real components and the oracle, then the
/// end-of-script sequence (heal, re-seed whoever needs it, commit, settle,
/// stop and deep-check both receivers, require both converged). Panics on any
/// breach; returns what the script exercised.
pub fn run(cfg: &ModelConfig, ops: &[Op]) -> Coverage {
    let mut w = World::new(cfg);
    let res = catch_unwind(AssertUnwindSafe(|| w.execute(ops)));
    match res {
        Ok(()) => {
            let cov = w.cov.clone();
            drop(w); // tears everything down
            cov
        }
        Err(p) => {
            let msg = p
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "a panic without a message".to_string());
            let at = match ops.get(w.step) {
                Some(op) => format!("step {} ({op:?})", w.step),
                None => "the end-of-script sequence".to_string(),
            };
            let state = w.describe();
            drop(w);
            panic!("replica model breach at {at}: {msg}\n  state: {state}\n  ops = {ops:?}");
        }
    }
}

/// A re-seed hold as the executor knows it.
#[derive(Clone, Copy, Debug)]
struct Hold {
    s: u64,
    /// Only proxy sessions with an index `≥ from` are the re-seeded replica.
    from: usize,
}

/// Coverage bookkeeping for one proxied session.
#[derive(Clone, Copy, Debug)]
struct SessCov {
    /// The shipper's `catch_up_events` before the session existed.
    base: u64,
    /// The same counter once the next session existed (or at close-out).
    end: Option<u64>,
    counted: bool,
}

/// A set-aside directory and what it must still hold.
struct Stale {
    path: PathBuf,
    base: u64,
    d: u64,
}

struct Rep {
    dir: PathBuf,
    listener: Arc<TcpListener>,
    tap: DurableTap,
    proxy: Option<Proxy>,
    /// `None`: the replica is **down** (its `run` returned). It comes back
    /// only through `Reseed`.
    server: Option<SeededServer>,
    /// The integrator's durable `installed` value, passed on every start.
    installed: Option<u64>,
    partitioned: bool,
    /// First LSN of the replica's current log.
    base: u64,
    /// `durable_lsn` at the last deep check.
    d: u64,
    /// The proxy's session count when the current receiver was started.
    start_session: usize,
    /// The proxy's session count at the last `PrimaryCrash`: later sessions
    /// were answered by the current shipper.
    crash_session: usize,
    hold: Option<Hold>,
    stale: Vec<Stale>,
    // ---- R6 bookkeeping, one entry per proxy session ----
    /// Index into `World::oldest_hist` of the value current when the session
    /// was last known to be absent.
    born: Vec<usize>,
    judged: Vec<bool>,
    /// `oldest_hist.len() − 1` at this replica's previous observation.
    hist_seen: usize,
    // ---- coverage ----
    cu_prev: u64,
    /// The session count at the latest sample that saw the replica
    /// `Streaming` (cleared when the catch-up counter moves).
    streaming_mark: Option<usize>,
    sess_cov: Vec<SessCov>,
    heal_from: Option<usize>,
}

impl Rep {
    fn proxy(&self) -> &Proxy {
        self.proxy.as_ref().expect("proxy")
    }

    fn up(&self) -> bool {
        self.server.is_some()
    }

    /// The proxy forwards iff the replica is up and not partitioned.
    fn sync_proxy(&self) {
        if self.up() && !self.partitioned {
            self.proxy().accept_again();
        } else {
            self.proxy().refuse();
        }
    }

    /// The latest session since the current receiver started in which the
    /// primary said anything.
    fn latest_answer(&self) -> Option<First> {
        self.proxy()
            .sessions()
            .iter()
            .skip(self.start_session)
            .rev()
            .find_map(|l| l.first)
    }

    fn told_to_reseed(&self) -> bool {
        matches!(self.latest_answer(), Some(First::Reseed { .. }))
    }
}

enum Stopped {
    /// The replica was already down.
    WasDown,
    /// Stopped by the executor.
    Halted,
    /// Its `run` had returned by itself (`RESEED_REQUIRED`).
    ToldToReseed,
}

struct World<'a> {
    cfg: &'a ModelConfig,
    pdir: PathBuf,
    wal: Option<Wal>,
    shipper: Option<Shipper>,
    reps: Vec<Rep>,
    // ---- the oracle ----
    /// Every record a `commit` returned for. Never pruned.
    committed: BTreeMap<u64, Vec<u8>>,
    /// Appended, not committed.
    staged: Vec<(u64, Vec<u8>)>,
    /// The distinct values `wal.oldest_lsn()` took, in order.
    oldest_hist: Vec<u64>,
    epoch: u8,
    /// Staged records a primary crash lost: `lsn → (bytes, crash number)`.
    lost: BTreeMap<u64, (Vec<u8>, u64)>,
    crashes: u64,
    crashes_counted: BTreeSet<u64>,
    cov: Coverage,
    /// The op being executed (`ops.len()` during the end-of-script sequence).
    step: usize,
    script_len: usize,
    // Dropped last: the directories outlive every handle.
    _tmp: tempfile::TempDir,
}

impl Drop for World<'_> {
    /// Tear everything down, also after a breach (proptest shrinks through
    /// hundreds of failing scripts in one process). Best effort: nothing here
    /// may panic while unwinding.
    fn drop(&mut self) {
        for r in &self.reps {
            if let Some(p) = &r.proxy {
                p.refuse();
                p.cut_all();
            }
        }
        if let Some(sh) = self.shipper.take() {
            sh.shutdown();
        }
        self.wal = None;
        for r in &mut self.reps {
            if let Some(s) = r.server.take() {
                let _ = catch_unwind(AssertUnwindSafe(|| drop(s.stop())));
            }
            if let Some(p) = r.proxy.take() {
                p.cut_all();
                p.stop();
            }
        }
    }
}

impl<'a> World<'a> {
    fn new(cfg: &'a ModelConfig) -> World<'a> {
        let tmp = tempfile::tempdir().expect("tempdir");
        let pdir = tmp.path().join("primary");
        let (wal, _) = Wal::open(&pdir, cfg.wal).expect("open the primary WAL");
        let mut reps = Vec::new();
        for id in 0..REPLICAS {
            let dir = tmp.path().join(format!("replica-{id}"));
            let listener = Arc::new(TcpListener::bind("127.0.0.1:0").expect("bind"));
            let tap = DurableTap::default();
            let proxy = Proxy::start(
                listener.local_addr().unwrap(),
                tap.clone(),
                cfg.wal.max_record_size,
            );
            let server = SeededServer::start_on(
                Arc::clone(&listener),
                &dir,
                cfg.rx_cfg(id),
                None,
                tap.clone(),
            )
            .expect("start the receiver");
            reps.push(Rep {
                dir,
                listener,
                tap,
                proxy: Some(proxy),
                server: Some(server),
                installed: None,
                partitioned: false,
                base: 1,
                d: 0,
                start_session: 0,
                crash_session: 0,
                hold: None,
                stale: Vec::new(),
                born: Vec::new(),
                judged: Vec::new(),
                hist_seen: 0,
                cu_prev: 0,
                streaming_mark: None,
                sess_cov: Vec::new(),
                heal_from: None,
            });
        }
        let addrs = reps.iter().map(|r| r.proxy().addr).collect();
        let shipper = Shipper::new(cfg.ship_cfg(addrs), &wal).expect("start the shipper");
        World {
            cfg,
            pdir,
            wal: Some(wal),
            shipper: Some(shipper),
            reps,
            committed: BTreeMap::new(),
            staged: Vec::new(),
            oldest_hist: vec![1],
            epoch: 0,
            lost: BTreeMap::new(),
            crashes: 0,
            crashes_counted: BTreeSet::new(),
            cov: Coverage::default(),
            step: 0,
            script_len: 0,
            _tmp: tmp,
        }
    }

    fn wal(&self) -> &Wal {
        self.wal.as_ref().expect("primary WAL")
    }

    fn sh(&self) -> &Shipper {
        self.shipper.as_ref().expect("shipper")
    }

    fn durable(&self) -> u64 {
        self.wal().durable_lsn().0
    }

    fn oldest(&self) -> u64 {
        self.wal().oldest_lsn().0
    }

    /// The oracle's highest committed LSN.
    fn max_committed(&self) -> u64 {
        self.committed.keys().next_back().copied().unwrap_or(0)
    }

    fn describe(&self) -> String {
        let reps: Vec<String> = self
            .reps
            .iter()
            .enumerate()
            .map(|(i, r)| {
                format!(
                    "replica {i}: up={} partitioned={} tap={} base={} d={} installed={:?} hold={:?} sessions={}",
                    r.up(),
                    r.partitioned,
                    r.tap.get(),
                    r.base,
                    r.d,
                    r.installed,
                    r.hold.map(|h| h.s),
                    r.proxy.as_ref().map_or(0, Proxy::session_count),
                )
            })
            .collect();
        format!(
            "primary durable={:?} oldest={:?} committed_max={} staged={} oldest_hist={:?}; {}",
            self.wal.as_ref().map(|w| w.durable_lsn().0),
            self.wal.as_ref().map(|w| w.oldest_lsn().0),
            self.max_committed(),
            self.staged.len(),
            self.oldest_hist,
            reps.join("; ")
        )
    }

    // ------------------------------------------------------------------
    // The script
    // ------------------------------------------------------------------

    fn execute(&mut self, ops: &[Op]) {
        self.script_len = ops.len();
        for (k, op) in ops.iter().enumerate() {
            self.step = k;
            self.cov.ops += 1;
            self.apply(op);
            self.check();
        }
        self.step = ops.len();
        self.finish();
    }

    fn apply(&mut self, op: &Op) {
        match *op {
            Op::Append(len) => self.append(len),
            Op::Commit => self.commit(),
            Op::Poll => self.poll(),
            Op::Burst(n) => {
                for _ in 0..n {
                    let next = self.wal().last_lsn().0 + 1;
                    // Mixed lengths, derived from the LSN.
                    self.append((next as usize * 7) % (self.cfg.max_len() + 1));
                    self.check();
                }
                self.commit();
            }
            Op::CheckpointBounded(margin, behind) => self.checkpoint_bounded(margin, behind),
            Op::CheckpointRaw(k) => {
                let up_to = self.durable().saturating_sub(k);
                self.wal
                    .as_mut()
                    .unwrap()
                    .checkpoint(Lsn(up_to))
                    .expect("checkpoint");
                self.note_oldest();
            }
            Op::PrimaryCrash => self.primary_crash(),
            Op::ReplicaRestart(i) => self.replica_restart(i % REPLICAS),
            Op::Partition(i) => {
                let r = &mut self.reps[i % REPLICAS];
                if r.partitioned {
                    self.cov.noops += 1;
                } else {
                    r.partitioned = true;
                    r.proxy().refuse();
                    r.proxy().cut_all();
                }
            }
            Op::Heal(i) => {
                if !self.heal(i % REPLICAS) {
                    self.cov.noops += 1;
                }
            }
            Op::Reseed(i, pick) => self.reseed(i % REPLICAS, pick),
            Op::Settle => self.settle(),
            Op::Wait(ms) => std::thread::sleep(Duration::from_millis(ms)),
            Op::ExpectFullBound(margin) => self.expect_full_bound(margin),
        }
    }

    fn append(&mut self, len: usize) {
        let len = len.min(self.cfg.max_len());
        let expect = self.wal().last_lsn().0 + 1;
        let payload = payload_epoch(self.epoch, expect, len);
        let lsn = self.wal.as_mut().unwrap().append(&payload).expect("append");
        assert_eq!(lsn.0, expect, "the primary assigned an unexpected LSN");
        self.shipper.as_mut().unwrap().capture(lsn, &payload);
        self.staged.push((lsn.0, payload));
    }

    fn commit(&mut self) {
        let want = self
            .staged
            .last()
            .map_or_else(|| self.max_committed(), |(l, _)| *l);
        if self.staged.is_empty() && self.step < self.script_len {
            self.cov.idle += 1;
        }
        let w = self.wal.as_mut().unwrap().commit().expect("commit");
        assert_eq!(w.0, want, "commit returned an unexpected watermark");
        // The batch enters the oracle only now — after `commit` returned and
        // before the shipper is told. (Inserting at `Append` would make the
        // R1 watermark check blind to a shipper that releases on capture:
        // mutation row 12.)
        for (lsn, bytes) in std::mem::take(&mut self.staged) {
            if let Some((old, crash)) = self.lost.get(&lsn) {
                if *old != bytes && self.crashes_counted.insert(*crash) {
                    self.cov.crashes_lost_rewritten += 1;
                }
            }
            self.committed.insert(lsn, bytes);
        }
        self.shipper.as_mut().unwrap().on_commit(w);
        self.poll();
    }

    fn poll(&mut self) {
        let (wal, sh) = (self.wal.as_ref().unwrap(), self.shipper.as_mut().unwrap());
        if let Err(e) = sh.poll(wal) {
            panic!("Shipper::poll returned {e:?}");
        }
    }

    /// Record `wal.oldest_lsn()` in the executor's own history.
    fn note_oldest(&mut self) {
        let o = self.oldest();
        let last = *self.oldest_hist.last().unwrap();
        assert!(
            o >= last,
            "the primary's oldest_lsn went back: {last} → {o}"
        );
        if o != last {
            self.oldest_hist.push(o);
        }
    }

    /// `poll`, `checkpoint_bound`, `checkpoint` — and the §11 oracle.
    ///
    /// With `o0` / `o1` = `wal.oldest_lsn()` before / after, and — read
    /// **after** the checkpoint — each replica's tap `t_i` and the executor's
    /// holds:
    /// - **hold clause:** a replica with a hold `s` that the log has not
    ///   already passed (`s + 1 ≥ o0`) keeps record `s + 1`: `o1 ≤ s + 1`;
    /// - **tap clause:** a replica that is not already below the log
    ///   (`t_i + 1 ≥ o0`) keeps record `t_i + 1`: `o1 ≤ max(o0, t_i + 1)`;
    /// - **`unprotected`** names only replicas that are already below the log
    ///   (`t_i + 1 < o0`): no retention can help those, and nothing else is
    ///   ever given up (`max_lag: None`, nothing excluded).
    ///
    /// Why the taps and holds are read after the call, and why "already below
    /// the log" is the tap and not the proxy's last answer: every assert must
    /// hold in every interleaving. The shipper's `acked` at the moment of the
    /// bound is `≤` the tap at any later moment (R4, checked by the proxy),
    /// but can exceed a tap read earlier. A hold is released by the shipper
    /// when it answers the join, before `SERVING` reaches the proxy; and a
    /// `RESEED_REQUIRED` answer may never reach the proxy at all (the session
    /// was cut). A replica answered `RESEED_REQUIRED` is not served again
    /// before its next join, so its tap is exactly the `d` that answer was
    /// given for.
    fn checkpoint_bounded(&mut self, margin: u64, behind: u64) {
        self.poll();
        let durable = self.durable();
        // The integrator's latest durable snapshot: at or below `durable`.
        let snapshot = durable.saturating_sub(behind);
        let policy = RetentionPolicy {
            margin,
            max_lag: None,
            pinned: Vec::new(),
            excluded: Vec::new(),
        };
        let b: CheckpointBound = self
            .sh()
            .checkpoint_bound(self.wal(), Lsn(snapshot), &policy)
            .expect("checkpoint_bound");
        assert!(
            b.up_to.0 <= snapshot,
            "§11 bound: checkpoint_bound returned {b:?} above the snapshot LSN {snapshot} \
             (durable {durable})"
        );
        // The converse of the `unprotected` clause below, judged from what
        // was on the wire BEFORE the bound was computed: a replica whose
        // latest answer from this shipper is RESEED_REQUIRED, and which the
        // executor has not re-seeded since, is given up — and must be named.
        // (It cannot be served again without a re-seed, and a re-seed sets
        // the executor's hold.)
        for (i, r) in self.reps.iter().enumerate() {
            let told = matches!(
                r.proxy()
                    .sessions()
                    .iter()
                    .skip(r.crash_session)
                    .rev()
                    .find_map(|l| l.first),
                Some(First::Reseed { .. })
            );
            assert!(
                !told || r.hold.is_some() || b.unprotected.contains(&i),
                "§11 bound: replica {i} was answered RESEED_REQUIRED and has not been \
                 re-seeded, but is not listed as unprotected; bound = {b:?}"
            );
        }
        if self.reps.iter().any(|r| r.hold.is_some()) {
            self.cov.bounded_ckpt_with_hold += 1;
        }
        let o0 = self.oldest();
        self.wal
            .as_mut()
            .unwrap()
            .checkpoint(b.up_to)
            .expect("checkpoint");
        let o1 = self.oldest();
        self.note_oldest();
        if o1 > o0 {
            self.cov.bounded_ckpt_advanced += 1;
        }
        // Only now: the holds the proxy has seen served, then the taps.
        for i in 0..REPLICAS {
            self.observe(i);
        }
        for (i, r) in self.reps.iter().enumerate() {
            if let Some(h) = r.hold {
                assert!(
                    h.s + 1 < o0 || o1 <= h.s + 1,
                    "§10.2 hold: replica {i} is being re-seeded at s = {} but the bounded \
                     checkpoint moved oldest_lsn {o0} → {o1} (> s + 1); bound = {b:?}",
                    h.s
                );
            }
        }
        for (i, r) in self.reps.iter().enumerate() {
            let t = r.tap.get();
            if t + 1 >= o0 {
                assert!(
                    o1 <= o0.max(t + 1),
                    "§11 bound: replica {i} is durable to {t} but the bounded checkpoint moved \
                     oldest_lsn {o0} → {o1} (> its next record {}); bound = {b:?}",
                    t + 1
                );
            }
        }
        for &i in &b.unprotected {
            let t = self.reps[i].tap.get();
            assert!(
                t + 1 < o0,
                "§11 bound: replica {i} (durable {t}, oldest_lsn {o0}) is listed as \
                 unprotected but is not below the log; bound = {b:?}"
            );
        }
        // The same two clauses on `up_to` itself (`oldest_lsn` only moves at
        // segment boundaries, so it cannot see an `up_to` that is off by a
        // record or a margin that is ignored).
        for (i, r) in self.reps.iter().enumerate() {
            let t = r.tap.get();
            match r.hold {
                // A hold's term is `s` exactly (no margin).
                Some(h) if h.s + 1 >= o0 => assert!(
                    b.up_to.0 <= h.s,
                    "§10.2 hold: replica {i} is being re-seeded at s = {} but the bound is \
                     {b:?} (> s)",
                    h.s
                ),
                // A hold the log already passed protects nothing.
                Some(_) => {}
                None if t + 1 >= o0 => assert!(
                    b.up_to.0 <= t.saturating_sub(margin),
                    "§11 bound: replica {i} is durable to {t} and the margin is {margin}, but \
                     the bound is {b:?} (> durable − margin)"
                ),
                None => {}
            }
        }
    }

    fn expect_full_bound(&mut self, margin: u64) {
        for (i, r) in self.reps.iter().enumerate() {
            assert!(
                r.up() && !r.partitioned,
                "ExpectFullBound needs replica {i} up and reachable"
            );
        }
        let durable = self.durable();
        let want = CheckpointBound {
            up_to: Lsn(durable.saturating_sub(margin)),
            unprotected: Vec::new(),
            unseen: Vec::new(),
        };
        let policy = RetentionPolicy {
            margin,
            ..RetentionPolicy::default()
        };
        let deadline = Instant::now() + self.cfg.settle_timeout;
        loop {
            self.poll();
            self.check();
            let b = self
                .sh()
                .checkpoint_bound(self.wal(), Lsn(durable), &policy)
                .expect("checkpoint_bound");
            if b == want {
                return;
            }
            assert!(
                b.up_to <= want.up_to && b.unprotected.is_empty(),
                "§11 bound: with both replicas converged the bound must rise to {want:?} and \
                 never pass it, got {b:?}"
            );
            assert!(
                Instant::now() < deadline,
                "§11 bound: both replicas are converged at {durable} but checkpoint_bound \
                 stays at {b:?} (want {want:?})"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn primary_crash(&mut self) {
        // Close out the coverage that reads this shipper's counters.
        for i in 0..REPLICAS {
            self.observe(i);
            self.close_sessions(i);
        }
        if !self.staged.is_empty() {
            let crash = self.crashes;
            self.crashes += 1;
            for (lsn, bytes) in std::mem::take(&mut self.staged) {
                self.lost.insert(lsn, (bytes, crash));
            }
        }
        if let Some(sh) = self.shipper.take() {
            sh.shutdown();
        }
        self.wal = None; // dropped without committing
        let (wal, _) = Wal::open(&self.pdir, self.cfg.wal).expect("reopen the primary WAL");
        assert_eq!(
            (wal.durable_lsn().0, wal.last_lsn().0),
            (self.max_committed(), self.max_committed()),
            "the reopened primary must hold exactly the committed records"
        );
        assert_eq!(
            wal.oldest_lsn().0,
            *self.oldest_hist.last().unwrap(),
            "the reopened primary's oldest_lsn changed"
        );
        let addrs = self.reps.iter().map(|r| r.proxy().addr).collect();
        self.shipper =
            Some(Shipper::new(self.cfg.ship_cfg(addrs), &wal).expect("restart the shipper"));
        self.wal = Some(wal);
        self.epoch = self.epoch.wrapping_add(1);
        for r in &mut self.reps {
            r.hold = None; // holds are not persisted (R7)
            // The old shipper's threads are joined: a session logged after
            // this read was never answered by it.
            r.crash_session = r.proxy().session_count();
            r.cu_prev = 0;
            r.streaming_mark = None;
        }
    }

    fn heal(&mut self, i: usize) -> bool {
        let r = &mut self.reps[i];
        if !r.partitioned {
            return false;
        }
        r.partitioned = false;
        if r.up() {
            // Read before the proxy forwards again.
            r.heal_from = Some(r.proxy().session_count());
        }
        r.sync_proxy();
        true
    }

    fn replica_restart(&mut self, i: usize) {
        let live = matches!(
            self.sh().replica_status(i),
            Some(ReplicaStatus::Streaming | ReplicaStatus::CatchingUp)
        );
        match self.stop_replica(i) {
            Stopped::WasDown => self.cov.noops += 1,
            // It was told to re-seed while we were stopping it: it is down.
            Stopped::ToldToReseed => {}
            Stopped::Halted => {
                if live {
                    self.cov.restarts_with_live_session += 1;
                }
                let d = self.reps[i].d;
                self.start_replica(i);
                let s = self.reps[i].server.as_ref().unwrap();
                assert!(
                    s.report.set_aside.is_none(),
                    "a plain restart of replica {i} (installed {:?}, durable {d}) set its log \
                     aside: {:?}",
                    self.reps[i].installed,
                    s.report
                );
                assert_eq!(s.observer_calls, 1, "one WAL open, one observer");
                assert_eq!(
                    s.watermarks.durable_lsn().0,
                    d,
                    "replica {i} restarted with a different durable_lsn"
                );
            }
        }
    }

    fn reseed(&mut self, i: usize, pick: Pick) {
        self.stop_replica(i);
        let (oldest, durable) = (self.oldest(), self.durable());
        let d = self.reps[i].d;
        let lo = (oldest - 1).max(d);
        assert!(
            lo <= durable,
            "R1: replica {i} is durable to {d}, beyond the primary's {durable}"
        );
        let span = durable - lo + 1;
        let s = match pick {
            Pick::Lowest => lo,
            Pick::Highest => durable,
            Pick::At(x) => lo + u64::from(x) % span,
        };
        let (wal, sh) = (self.wal.as_ref().unwrap(), self.shipper.as_mut().unwrap());
        if let Err(e) = sh.begin_reseed(wal, i, Lsn(s)) {
            panic!("begin_reseed({i}, {s}) with oldest {oldest}, durable {durable}: {e:?}");
        }
        let before = stale_dirs(&self.reps[i].dir);
        let old_base = self.reps[i].base;
        self.reps[i].installed = Some(s);
        self.start_replica(i);
        let r = &mut self.reps[i];
        let srv = r.server.as_ref().unwrap();
        let aside = d < s;
        assert_eq!(
            srv.report.set_aside.is_some(),
            aside,
            "§10.1: re-seeding replica {i} (durable {d}) at s = {s} must {} its log; \
             open_seeded reported {:?}",
            if aside { "set aside" } else { "keep" },
            srv.report
        );
        assert_eq!(
            srv.observer_calls,
            1 + usize::from(aside),
            "one observer per WAL open"
        );
        assert_eq!(
            srv.watermarks.durable_lsn().0,
            d.max(s),
            "§10.1: replica {i} (durable {d}) re-seeded at s = {s} must start at max(d, s)"
        );
        if aside {
            let path = srv.report.set_aside.clone().unwrap();
            let after = stale_dirs(&r.dir);
            assert!(
                !before.contains(&path) && after.len() == before.len() + 1 && after.contains(&path),
                "§10.1: the set-aside directory {path:?} must be new (before {before:?}, \
                 after {after:?})"
            );
            r.stale.push(Stale {
                path,
                base: old_base,
                d,
            });
            r.base = s + 1;
            r.d = s;
            self.cov.set_asides += 1;
            self.check_stale(i, self.reps[i].stale.len() - 1);
        } else {
            self.cov.reseeds_kept_log += 1;
        }
        let r = &mut self.reps[i];
        // `start_session` was read while the proxy still refused: reading the
        // count here would race the re-seeded replica's first session.
        r.hold = Some(Hold {
            s,
            from: r.start_session,
        });
    }

    /// Poll until every replica that is up and not partitioned has its tap at
    /// `wal.durable_lsn()` or went down.
    fn settle(&mut self) {
        let deadline = Instant::now() + self.cfg.settle_timeout;
        let mut first = true;
        loop {
            self.poll();
            self.check();
            let durable = self.durable();
            // A replica answered RESEED_REQUIRED is not "settled" until its
            // `run` has returned (`check` then marks it down). The frame can
            // be lost to a cut after the proxy logged it; the replica is then
            // answered again, so "reachable and told ⇒ eventually down" still
            // holds — and a receiver that does not stop on RESEED_REQUIRED
            // times out here.
            let done = self
                .reps
                .iter()
                .all(|r| !r.up() || r.partitioned || r.tap.get() == durable);
            if done {
                if first {
                    self.cov.idle += 1;
                }
                return;
            }
            first = false;
            if Instant::now() >= deadline {
                for (i, r) in self.reps.iter().enumerate() {
                    assert!(
                        !(r.up() && !r.partitioned && r.told_to_reseed()),
                        "replica {i} was answered RESEED_REQUIRED but its Receiver::run did \
                         not return within {:?}",
                        self.cfg.settle_timeout
                    );
                }
                panic!(
                    "Settle timed out after {:?}: a reachable replica neither converged nor \
                     was told to re-seed",
                    self.cfg.settle_timeout
                );
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The end of every script.
    fn finish(&mut self) {
        for i in 0..REPLICAS {
            self.heal(i);
        }
        let mut converged = false;
        // A replica healed just now may be told to re-seed after this round's
        // look; nothing checkpoints here, so one more round always suffices.
        for _ in 0..4 {
            self.poll();
            self.check();
            for i in 0..REPLICAS {
                if !self.reps[i].up() || self.reps[i].told_to_reseed() {
                    self.reseed(i, Pick::Lowest);
                    self.check();
                }
            }
            self.commit();
            self.check();
            self.settle();
            let durable = self.durable();
            if self
                .reps
                .iter()
                .all(|r| r.up() && r.tap.get() == durable && !r.told_to_reseed())
            {
                converged = true;
                break;
            }
        }
        assert!(converged, "the replicas did not converge at the end");
        let durable = self.durable();
        assert_eq!(durable, self.max_committed());
        for i in 0..REPLICAS {
            match self.stop_replica(i) {
                Stopped::Halted => {}
                _ => panic!("replica {i} went down after it had converged"),
            }
            assert_eq!(
                self.reps[i].d, durable,
                "replica {i} must end with the primary's durable_lsn"
            );
            for k in 0..self.reps[i].stale.len() {
                self.check_stale(i, k);
            }
        }
        // One last look at the wire.
        for i in 0..REPLICAS {
            if std::env::var_os("MODEL_DEBUG").is_some() {
                eprintln!(
                    "replica {i}: hist {:?} sessions {:#?}",
                    self.oldest_hist,
                    self.reps[i].proxy().sessions()
                );
            }
            self.observe(i);
            self.close_sessions(i);
            self.cov.reseed_required_answers += self.reps[i]
                .proxy()
                .sessions()
                .iter()
                .filter(|l| matches!(l.first, Some(First::Reseed { .. })))
                .count() as u64;
        }
    }

    // ------------------------------------------------------------------
    // Replica lifecycle
    // ------------------------------------------------------------------

    fn start_replica(&mut self, i: usize) {
        let cfg = self.cfg.rx_cfg(i);
        let r = &mut self.reps[i];
        let server = SeededServer::start_on(
            Arc::clone(&r.listener),
            &r.dir,
            cfg,
            r.installed.map(Lsn),
            r.tap.clone(),
        )
        .unwrap_or_else(|e| panic!("open_seeded for replica {i}: {e:?}"));
        // The proxy has refused since the stop: the count is stable.
        r.start_session = r.proxy().session_count();
        r.server = Some(server);
        r.sync_proxy();
    }

    /// Stop replica `i` for real (no new session, the current one cut, `run`
    /// returned) and deep-check its log.
    fn stop_replica(&mut self, i: usize) -> Stopped {
        let r = &mut self.reps[i];
        let Some(server) = r.server.take() else {
            return Stopped::WasDown;
        };
        let tap_before = r.tap.get();
        r.proxy().refuse();
        r.proxy().cut_all();
        let (rx, res) = server.stop();
        let how = match res {
            // `stop` makes `accept` fail.
            Err(ReplError::Io(_)) => Stopped::Halted,
            Err(ReplError::ReseedRequired { .. }) => {
                self.check_told_to_reseed(i);
                Stopped::ToldToReseed
            }
            other => panic!("replica {i}: Receiver::run ended with {other:?}"),
        };
        self.deep_check(i, rx, tap_before);
        how
    }

    /// A receiver whose `run` has returned is down: refuse at once, collect
    /// it, deep-check its log.
    fn reap(&mut self, i: usize) {
        let r = &mut self.reps[i];
        if !r.server.as_ref().is_some_and(SeededServer::finished) {
            return;
        }
        let tap_before = r.tap.get();
        r.proxy().refuse();
        r.proxy().cut_all();
        let (rx, res) = r.server.take().unwrap().join();
        match res {
            Err(ReplError::ReseedRequired { .. }) => self.check_told_to_reseed(i),
            other => panic!("replica {i}: Receiver::run returned by itself with {other:?}"),
        }
        self.deep_check(i, rx, tap_before);
    }

    /// A receiver stops by itself only because the primary said so, on the
    /// wire: the proxy logged the frame before it forwarded it.
    fn check_told_to_reseed(&self, i: usize) {
        assert!(
            self.reps[i].told_to_reseed(),
            "replica {i}'s run ended with ReseedRequired but the proxy's latest answer is {:?}",
            self.reps[i].latest_answer()
        );
    }

    /// The deep check, on a stopped receiver: R5 (the log is exactly the
    /// dense run `base ..= d`), R2 + R9 (every record equals the oracle's
    /// committed record at that LSN, byte for byte; an LSN the oracle never
    /// committed is an R1 breach), and the watermarks.
    fn deep_check(&mut self, i: usize, rx: Receiver<DurableTap>, tap_before: u64) {
        let r = &mut self.reps[i];
        let d = rx.durable_lsn().0;
        assert_eq!(
            rx.last_lsn().0,
            d,
            "replica {i}: a stopped receiver has uncommitted records"
        );
        assert!(
            d >= r.d && d >= tap_before,
            "replica {i}: durable_lsn went back (deep-checked {}, tap {tap_before}, now {d})",
            r.d
        );
        assert_eq!(
            r.tap.get(),
            d,
            "replica {i}: the tap (the R4 oracle) disagrees with the stopped WAL"
        );
        assert_eq!(
            rx.wal().oldest_lsn().0,
            r.base,
            "replica {i}: its log does not start where the model says"
        );
        let log = read_all(rx.wal());
        drop(rx);
        self.check_log(&format!("replica {i}"), &log, self.reps[i].base, d);
        self.reps[i].d = d;
    }

    /// `log` is exactly `base ..= d`, each record equal to `committed[lsn]`.
    fn check_log(&self, who: &str, log: &[(Lsn, Vec<u8>)], base: u64, d: u64) {
        let lsns: Vec<u64> = log.iter().map(|(l, _)| l.0).collect();
        let want: Vec<u64> = (base..=d).collect();
        assert_eq!(
            lsns, want,
            "R5: {who}'s log is not the dense run {base}..={d}"
        );
        for (lsn, bytes) in log {
            match self.committed.get(&lsn.0) {
                None => panic!(
                    "R1: {who} holds record {} which the primary never committed",
                    lsn.0
                ),
                Some(c) => assert!(
                    c == bytes,
                    "R2/R9: {who}'s record {} differs from the committed one \
                     (replica {bytes:?}, committed {c:?})",
                    lsn.0
                ),
            }
        }
    }

    /// A set-aside directory still holds the old log.
    fn check_stale(&self, i: usize, k: usize) {
        let st = &self.reps[i].stale[k];
        let (durable, log) = read_dir(&st.path, self.cfg.wal);
        assert_eq!(
            durable.0, st.d,
            "replica {i}: the set-aside log {:?} changed its durable_lsn",
            st.path
        );
        self.check_log(
            &format!("replica {i}'s set-aside log {:?}", st.path),
            &log,
            st.base,
            st.d,
        );
    }

    // ------------------------------------------------------------------
    // The cheap checks: after every step, and inside Settle and Burst
    // ------------------------------------------------------------------

    fn check(&mut self) {
        let top = self.max_committed();
        for i in 0..REPLICAS {
            self.reap(i);
            let tap = self.reps[i].tap.get();
            assert!(
                tap <= top,
                "R1: replica {i} is durable to {tap} but the primary has committed only up to \
                 {top}"
            );
            let v = self.reps[i].proxy().violations();
            assert!(v.is_empty(), "replica {i}: proxy oracle violations: {v:#?}");
            self.observe(i);
        }
    }

    /// Look at replica `i`'s proxy sessions: R6 on every session that has a
    /// first frame, the holds the proxy has seen served, and the coverage
    /// samples.
    fn observe(&mut self, i: usize) {
        let hist_now = self.oldest_hist.len() - 1;
        // Coverage reads the counter BEFORE the session list (see below).
        let (cu, streaming) = match &self.shipper {
            Some(sh) => (
                sh.catch_up_events(i),
                sh.replica_status(i) == Some(ReplicaStatus::Streaming),
            ),
            None => (self.reps[i].cu_prev, false),
        };
        let r = &mut self.reps[i];
        let sessions: Vec<SessionLog> = r.proxy().sessions();
        let n = sessions.len();

        // ---- R6, both directions ----
        while r.born.len() < n {
            // Absent at the previous observation: its answer was decided no
            // earlier than that.
            r.born.push(r.hist_seen);
            r.judged.push(false);
        }
        r.hist_seen = hist_now;
        for (k, l) in sessions.iter().enumerate() {
            if r.judged[k] {
                continue;
            }
            let Some(first) = l.first else { continue };
            r.judged[k] = true;
            let window = &self.oldest_hist[r.born[k]..];
            let hello = l.hello.unwrap_or_else(|| {
                panic!("replica {i} session {k}: the primary answered {first:?} before any HELLO")
            });
            match first {
                First::Serving { oldest, .. } => {
                    assert!(
                        hello + 1 >= oldest,
                        "R6: replica {i} session {k} said HELLO{{{hello}}} and was SERVED \
                         although the primary's oldest_lsn is {oldest}"
                    );
                    assert!(
                        window.contains(&oldest),
                        "replica {i} session {k}: SERVING.primary_oldest {oldest} is not a \
                         value oldest_lsn had during the session ({window:?})"
                    );
                }
                First::Reseed { oldest } => {
                    assert!(
                        hello + 1 < oldest,
                        "R6: replica {i} session {k} said HELLO{{{hello}}} and was answered \
                         RESEED_REQUIRED although the primary's oldest_lsn is {oldest}"
                    );
                    assert!(
                        window.contains(&oldest),
                        "replica {i} session {k}: RESEED_REQUIRED.primary_oldest {oldest} is \
                         not a value oldest_lsn had during the session ({window:?})"
                    );
                }
                // The proxy records this as a violation too.
                First::Err(code) => {
                    panic!("replica {i} session {k}: proxy oracle: ERR({code:?}) from the primary")
                }
                other => panic!(
                    "replica {i} session {k}: the primary's first frame was {other:?}, not \
                     SERVING or RESEED_REQUIRED"
                ),
            }
        }

        // ---- the executor's hold: released once HELLO{s} was served ----
        if let Some(h) = r.hold {
            let served = sessions
                .iter()
                .skip(h.from)
                .any(|l| l.hello == Some(h.s) && matches!(l.first, Some(First::Serving { .. })));
            if served {
                r.hold = None;
                self.cov.reseeds_served += 1;
            }
        }

        // ---- coverage (counters, not oracles) ----
        if let Some(from) = r.heal_from {
            if sessions
                .iter()
                .skip(from)
                .any(|l| matches!(l.first, Some(First::Serving { .. })))
            {
                r.heal_from = None;
                self.cov.heals_resumed += 1;
            }
        }
        // A catch-up episode that began after the replica was seen streaming,
        // with no new session since: a ring overflow served in-session.
        if cu > r.cu_prev {
            if r.streaming_mark == Some(n) {
                self.cov.in_session_catchups += cu - r.cu_prev;
            }
            r.streaming_mark = None;
        }
        if streaming {
            r.streaming_mark = Some(n);
        }
        // A session's catch-up episodes lie between the counter before the
        // session existed and the counter once its successor exists. (The
        // second can include the successor's own episode: an undercount.)
        while r.sess_cov.len() < n {
            if let Some(prev) = r.sess_cov.last_mut() {
                prev.end.get_or_insert(cu);
            }
            r.sess_cov.push(SessCov {
                base: r.cu_prev,
                end: None,
                counted: false,
            });
        }
        for (k, c) in r.sess_cov.iter_mut().enumerate() {
            if !c.counted && c.end.is_some() {
                c.counted = true;
                if c.end == Some(c.base) && sessions[k].records > 0 {
                    self.cov.ring_only_sessions += 1;
                }
            }
        }
        r.cu_prev = cu;
    }

    /// Close out the session coverage (before the shipper's counters go away,
    /// and at the end). Call right after [`observe`](Self::observe).
    fn close_sessions(&mut self, i: usize) {
        let r = &mut self.reps[i];
        let cu = r.cu_prev;
        if let Some(last) = r.sess_cov.last_mut() {
            last.end.get_or_insert(cu);
        }
        let sessions = r.proxy().sessions();
        for (k, c) in r.sess_cov.iter_mut().enumerate() {
            if !c.counted && c.end.is_some() {
                c.counted = true;
                if c.end == Some(c.base) && sessions[k].records > 0 {
                    self.cov.ring_only_sessions += 1;
                }
            }
        }
        // Sessions the next shipper opens start from its own counter.
        for c in &mut r.sess_cov {
            c.counted = true;
        }
    }
}
