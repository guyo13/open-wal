//! `repl_primary` — the harness's primary node (kickoff I; replica spec §15.8).
//!
//! Opens a WAL, runs a `Shipper`, and appends a seeded workload whose payloads
//! are a pure function of `(seed, incarnation, lsn)`. Per batch, in this order:
//! `append` + `capture` each record, `commit()`, **then** the ledger line
//! `BATCH <incarnation> <first> <last>` (fdatasynced), **then**
//! `shipper.on_commit(w)`, then `poll`. Test-only; not part of any library.
//!
//! The status file is for phase detection and coverage only, never an oracle.

use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use open_wal::{Lsn, Wal, WalConfig};
use open_wal_replica::{ReplicaStatus, RetentionPolicy, Shipper, ShipperConfig};
use open_wal_replica_harness::cli::{self, Args};
use open_wal_replica_harness::files::{Tail, append_line, open_append};
use open_wal_replica_harness::{exit, payload, proc};

const POINTS: [&str; 6] = [
    "after_append",
    "after_commit_before_ledger",
    "after_ledger_before_on_commit",
    "after_on_commit",
    "at_cutover",
    // Reached only with `--inject-on-commit-after-failed-commit` (N8), where it
    // always holds.
    "after_failed_commit",
];

struct Node {
    wal: Wal,
    shipper: Option<Shipper>,
    status: File,
    inc: u64,
    die_at: Option<(String, u64)>,
    hold_at: Option<(String, u64)>,
    counts: [u64; POINTS.len()],
    checkpoints: u64,
    prev: Vec<ReplicaStatus>,
    last_line: String,
    last_write: Instant,
    last_nums: (u64, Vec<u64>),
    n: usize,
}

fn ms(a: &Args, name: &str, default: u64) -> Result<Duration, String> {
    Ok(Duration::from_millis(a.get(name, default)?))
}

fn fail(code: i32, what: &str) -> ! {
    eprintln!("repl_primary: {what}");
    std::process::exit(code)
}

impl Node {
    fn line(&mut self, s: &str) {
        if append_line(&mut self.status, s).is_err() {
            fail(exit::PRIMARY_FILE_ERR, "cannot write the status file");
        }
    }

    /// A kill / hold point was reached.
    fn reach(&mut self, point: &str, lsn: Lsn) {
        let i = POINTS
            .iter()
            .position(|p| *p == point)
            .expect("known point");
        self.counts[i] += 1;
        let hit = |at: &Option<(String, u64)>| {
            at.as_ref()
                .is_some_and(|(p, n)| p == point && *n == self.counts[i])
        };
        if hit(&self.die_at) {
            std::process::abort();
        }
        if hit(&self.hold_at) || point == "after_failed_commit" {
            self.line(&format!(
                "hold t={} point={point} lsn={}",
                proc::now_ms(),
                lsn.0
            ));
            // Block here until killed. The shipper's network threads keep
            // running (they are what a mis-built primary would leak through).
            loop {
                std::thread::sleep(Duration::from_secs(3600));
            }
        }
    }

    /// `poll`, then sample the replicas' states into the status file.
    fn poll(&mut self) {
        let sh = self.shipper.as_mut().expect("shipper");
        if let Err(e) = sh.poll(&self.wal) {
            let l = format!("poll_err t={} inc={}", proc::now_ms(), self.inc);
            self.line(&l);
            fail(exit::PRIMARY_POLL_ERR, &format!("poll: {e}"));
        }
        self.sample();
    }

    /// One checkpoint, bounded by `checkpoint_bound`.
    fn checkpoint(&mut self, policy: &RetentionPolicy) {
        self.poll();
        // The harness has no application snapshot: the snapshot LSN is the
        // durable LSN (the replica terms are what is under test).
        let snapshot = self.wal.durable_lsn();
        let sh = self.shipper.as_ref().expect("shipper");
        let res = sh
            .checkpoint_bound(&self.wal, snapshot, policy)
            .map_err(|e| e.to_string())
            .and_then(|b| self.wal.checkpoint(b.up_to).map_err(|e| e.to_string()));
        if let Err(e) = res {
            fail(exit::PRIMARY_CHECKPOINT_ERR, &format!("checkpoint: {e}"));
        }
        self.checkpoints += 1;
        self.sample();
    }

    /// The status line that answers the control line `checkpoint`.
    fn checkpoint_done(&mut self) {
        let l = format!(
            "checkpoint_done t={} inc={} oldest={}",
            proc::now_ms(),
            self.inc,
            self.wal.oldest_lsn().0
        );
        self.line(&l);
    }

    fn sample(&mut self) {
        let sh = self.shipper.as_ref().expect("shipper");
        let mut now = Vec::with_capacity(self.n);
        let mut key = format!(
            "inc={} oldest={} checkpoints={}",
            self.inc,
            self.wal.oldest_lsn().0,
            self.checkpoints
        );
        let mut nums = Vec::with_capacity(self.n);
        let mut tail = String::new();
        for id in 0..self.n {
            let st = sh.replica_status(id).expect("replica id");
            let acked = sh.replica_acked_lsn(id).expect("replica id").0;
            let cue = sh.catch_up_events(id);
            key.push_str(&format!(" r{id}.status={st:?} r{id}.cue={cue}"));
            tail.push_str(&format!(" r{id}.acked={acked}"));
            nums.push(acked);
            now.push(st);
        }
        let durable = self.wal.durable_lsn().0;
        let changed = key != self.last_line;
        let moved = (durable, &nums) != (self.last_nums.0, &self.last_nums.1);
        if changed || (moved && self.last_write.elapsed() >= Duration::from_millis(10)) {
            let l = format!("status t={} durable={durable} {key}{tail}", proc::now_ms());
            self.line(&l);
            self.last_line = key;
            self.last_nums = (durable, nums);
            self.last_write = Instant::now();
        }
        let cutover = (0..self.n).any(|id| {
            self.prev[id] == ReplicaStatus::CatchingUp && now[id] == ReplicaStatus::Streaming
        });
        self.prev = now;
        if cutover {
            self.reach("at_cutover", Lsn(durable));
        }
    }
}

fn run() -> Result<i32, String> {
    let a = Args::parse(
        std::env::args().skip(1),
        &[
            "inject-release-on-capture",
            "inject-on-commit-after-failed-commit",
            "inject-no-reseed-hold",
            "announce-commits",
            "start-idle",
        ],
    )?;
    a.only(&[
        "dir",
        "replica",
        "seed",
        "incarnation",
        "ledger",
        "status",
        "control",
        "parent-pid",
        "batch-records",
        "batch-interval-ms",
        "poll-interval-ms",
        "segment-size",
        "max-record-size",
        "ring-bytes",
        "slot-bytes",
        "heartbeat-ms",
        "io-timeout-ms",
        "backoff-ms",
        "max-backoff-ms",
        "send-batch",
        "chunk-bytes",
        "chunk-records",
        "checkpoint-every",
        "margin",
        "max-lag",
        "pinned",
        "die-at",
        "hold-at",
        "inject-release-on-capture",
        "inject-on-commit-after-failed-commit",
        "inject-no-reseed-hold",
        "announce-commits",
        "start-idle",
    ])?;
    let dir = PathBuf::from(a.req("dir")?);
    let ledger_path = PathBuf::from(a.req("ledger")?);
    let status_path = PathBuf::from(a.req("status")?);
    let control = PathBuf::from(a.req("control")?);
    let seed: u64 = a.get("seed", 0)?;
    let inc: u64 = a.opt("incarnation")?.ok_or("--incarnation is required")?;
    let replicas: Vec<SocketAddr> = a
        .all("replica")
        .iter()
        .map(|s| {
            s.parse()
                .map_err(|_| format!("--replica: bad address '{s}'"))
        })
        .collect::<Result<_, _>>()?;
    if replicas.is_empty() {
        return Err("at least one --replica is required".into());
    }
    let n = replicas.len();
    let wal_cfg = WalConfig {
        segment_size: a.get("segment-size", 64 * 1024)?,
        max_record_size: a.get("max-record-size", 512)?,
    };
    let batch_records: u64 = a.get("batch-records", 8)?;
    let batch_interval = ms(&a, "batch-interval-ms", 10)?;
    let poll_interval = ms(&a, "poll-interval-ms", 5)?;
    let ckpt_every: u64 = a.get("checkpoint-every", 0)?;
    let policy = RetentionPolicy {
        margin: a.get("margin", 0)?,
        max_lag: a.opt("max-lag")?,
        pinned: a
            .all("pinned")
            .iter()
            .map(|s| s.parse().map_err(|_| format!("--pinned: bad id '{s}'")))
            .collect::<Result<_, _>>()?,
        excluded: Vec::new(),
    };
    let point = |name: &str| -> Result<Option<(String, u64)>, String> {
        match a.str(name) {
            None => Ok(None),
            Some(s) => {
                let (p, k) = cli::point(s)?;
                if !POINTS.contains(&p.as_str()) {
                    return Err(format!("--{name}: unknown point '{p}'"));
                }
                Ok(Some((p, k)))
            }
        }
    };
    let die_at = point("die-at")?;
    let hold_at = point("hold-at")?;
    let inject = a.flag("inject-release-on-capture");
    let inject_failed_commit = a.flag("inject-on-commit-after-failed-commit");
    let inject_no_hold = a.flag("inject-no-reseed-hold");
    let announce = a.flag("announce-commits");
    let mut idle = a.flag("start-idle");
    let mut sc = ShipperConfig::new(replicas);
    sc.slot_bytes = a.get("slot-bytes", wal_cfg.max_record_size.max(1) as usize)?;
    sc.ring_bytes = a.get("ring-bytes", 4096 * sc.slot_bytes)?;
    sc.heartbeat = ms(&a, "heartbeat-ms", 50)?;
    sc.io_timeout = ms(&a, "io-timeout-ms", 500)?;
    sc.reconnect_backoff = ms(&a, "backoff-ms", 10)?;
    sc.max_reconnect_backoff = ms(&a, "max-backoff-ms", 200)?;
    sc.send_batch = a.get("send-batch", 256)?;
    sc.catchup_chunk_bytes = a.get("chunk-bytes", 16 * 1024 * 1024)?;
    sc.catchup_chunk_records = a.get("chunk-records", 16_384)?;

    proc::die_with_parent(a.opt("parent-pid")?);
    proc::install_sigterm_flag();

    let (wal, tail) = match Wal::open(&dir, wal_cfg) {
        // No spaces: the status file is `key=value` tokens.
        Ok((w, r)) => {
            let t: String = format!("{:?}", r.tail_state).split_whitespace().collect();
            (w, t)
        }
        Err(e) => fail(exit::OPEN_ERR, &format!("Wal::open: {e}")),
    };
    let file_err = |what: &str, e: std::io::Error| -> ! {
        fail(exit::PRIMARY_FILE_ERR, &format!("{what}: {e}"))
    };
    // START, durably, before the first append.
    let mut ledger = open_append(&ledger_path, true).unwrap_or_else(|e| file_err("ledger", e));
    append_line(&mut ledger, &format!("START {inc} {}", wal.durable_lsn().0))
        .and_then(|()| ledger.sync_data())
        .unwrap_or_else(|e| file_err("ledger", e));
    let shipper = match Shipper::new(sc, &wal) {
        Ok(s) => s,
        Err(e) => fail(exit::OPEN_ERR, &format!("Shipper::new: {e}")),
    };
    let status = open_append(&status_path, false).unwrap_or_else(|e| file_err("status", e));
    let mut node = Node {
        wal,
        shipper: Some(shipper),
        status,
        inc,
        die_at,
        hold_at,
        counts: [0; POINTS.len()],
        checkpoints: 0,
        prev: vec![ReplicaStatus::Connecting; n],
        last_line: String::new(),
        last_write: Instant::now(),
        last_nums: (u64::MAX, Vec::new()),
        n,
    };
    let l = format!(
        "start t={} inc={inc} durable={} oldest={} tail={tail}",
        proc::now_ms(),
        node.wal.durable_lsn().0,
        node.wal.oldest_lsn().0
    );
    node.line(&l);
    node.sample();

    let mut buf = Vec::new();
    let mut next_batch = Instant::now();
    let mut commits = 0u64;
    let mut quiesced = false;
    // RM8b (the soak): `burst <n>` makes the next batch `n` records long and
    // due at once; `checkpoint` asks for one checkpoint now.
    let mut burst = 0u64;
    let mut checkpoint_now = false;
    // The control file: append-only lines, consumed in order, each
    // acknowledged by a status line.
    let mut control = Tail::new(&control);
    loop {
        if proc::term_requested() {
            // Nothing is ever left staged between iterations: an empty commit
            // returns the durable watermark, and there is no new ledger line.
            let l = format!("stopping t={} inc={inc}", proc::now_ms());
            node.line(&l);
            match node.wal.commit() {
                Ok(w) => node.shipper.as_mut().expect("shipper").on_commit(w),
                Err(e) => fail(exit::PRIMARY_COMMIT_ERR, &format!("commit: {e}")),
            }
            node.poll();
            node.shipper.take().expect("shipper").shutdown();
            return Ok(exit::CLEAN);
        }
        for cmd in control.poll() {
            let words: Vec<&str> = cmd.split_ascii_whitespace().collect();
            let id = |w: &[&str]| w.get(1).and_then(|s| s.parse::<usize>().ok());
            match words.as_slice() {
                ["quiesce"] if !quiesced => {
                    match node.wal.commit() {
                        Ok(w) => node.shipper.as_mut().expect("shipper").on_commit(w),
                        Err(e) => fail(exit::PRIMARY_COMMIT_ERR, &format!("commit: {e}")),
                    }
                    node.poll();
                    let l = format!(
                        "quiesced t={} inc={inc} durable={}",
                        proc::now_ms(),
                        node.wal.durable_lsn().0
                    );
                    node.line(&l);
                    quiesced = true;
                }
                ["quiesce"] => {}
                // RM8b: leave the quiesced state (`resume` only ends
                // `--start-idle`).
                ["unquiesce"] => {
                    quiesced = false;
                    next_batch = Instant::now();
                    let l = format!("unquiesced t={} inc={inc}", proc::now_ms());
                    node.line(&l);
                }
                ["burst", n] if n.parse::<u64>().is_ok_and(|n| n > 0) => {
                    burst = n.parse().expect("checked");
                }
                // While quiesced there is no next commit: checkpoint at once.
                ["checkpoint"] if quiesced => {
                    node.checkpoint(&policy);
                    node.checkpoint_done();
                }
                ["checkpoint"] => checkpoint_now = true,
                ["resume"] => {
                    idle = false;
                    next_batch = Instant::now();
                    let l = format!("resumed t={} inc={inc}", proc::now_ms());
                    node.line(&l);
                }
                ["reseed", _] if id(&words).is_some() => {
                    let id = id(&words).expect("checked");
                    let s = node.wal.durable_lsn();
                    // NEGATIVE CONTROL N9: report `s` without registering the
                    // hold. Never correct.
                    let res = if inject_no_hold {
                        Ok(())
                    } else {
                        node.shipper
                            .as_mut()
                            .expect("shipper")
                            .begin_reseed(&node.wal, id, s)
                    };
                    let l = match res {
                        Ok(()) => {
                            format!("reseed t={} inc={inc} id={id} s={}", proc::now_ms(), s.0)
                        }
                        Err(e) => format!(
                            "reseed_err t={} inc={inc} id={id} what={}",
                            proc::now_ms(),
                            e.to_string().replace(char::is_whitespace, "_")
                        ),
                    };
                    node.line(&l);
                }
                ["end_reseed", _] if id(&words).is_some() => {
                    let id = id(&words).expect("checked");
                    node.shipper.as_mut().expect("shipper").end_reseed(id);
                    let l = format!("end_reseed t={} inc={inc} id={id}", proc::now_ms());
                    node.line(&l);
                }
                _ => {
                    let l = format!(
                        "control_err t={} inc={inc} line={}",
                        proc::now_ms(),
                        cmd.replace(char::is_whitespace, "_")
                    );
                    node.line(&l);
                    fail(exit::BAD_ARGS, &format!("unknown control line '{cmd}'"));
                }
            }
        }
        let now = Instant::now();
        if !quiesced && !idle && (now >= next_batch || burst > 0) {
            let mut first = None;
            let mut last = Lsn(0);
            let burst_now = std::mem::take(&mut burst);
            let records = if burst_now > 0 {
                burst_now
            } else {
                batch_records
            };
            for _ in 0..records {
                let Some(next) = node.wal.last_lsn().checked_next() else {
                    fail(exit::PRIMARY_APPEND_ERR, "LSN space exhausted");
                };
                payload::fill(seed, inc, next.0, wal_cfg.max_record_size, &mut buf);
                let lsn = match node.wal.append(&buf) {
                    Ok(l) => l,
                    Err(e) => fail(exit::PRIMARY_APPEND_ERR, &format!("append: {e}")),
                };
                assert_eq!(lsn, next, "append returned an unexpected LSN");
                let sh = node.shipper.as_mut().expect("shipper");
                sh.capture(lsn, &buf);
                if inject {
                    // NEGATIVE CONTROL N1: release on capture. Never correct.
                    sh.on_commit(lsn);
                }
                first.get_or_insert(lsn);
                last = lsn;
            }
            node.reach("after_append", last);
            if announce {
                if let Some(first) = first {
                    let l = format!(
                        "committing t={} inc={inc} first={} last={}",
                        proc::now_ms(),
                        first.0,
                        last.0
                    );
                    node.line(&l);
                }
            }
            let w = match node.wal.commit() {
                Ok(w) => w,
                Err(e) => {
                    // Poisoned: NO on_commit.
                    let l = format!(
                        "commit_err t={} inc={inc} durable={}",
                        proc::now_ms(),
                        node.wal.durable_lsn().0
                    );
                    node.line(&l);
                    if inject_failed_commit {
                        eprintln!("repl_primary: commit: {e}");
                        // NEGATIVE CONTROL N8: release after a failed commit,
                        // then block (the network threads keep shipping).
                        // Never correct.
                        let last = node.wal.last_lsn();
                        node.shipper.as_mut().expect("shipper").on_commit(last);
                        node.reach("after_failed_commit", last);
                    }
                    fail(exit::PRIMARY_COMMIT_ERR, &format!("commit: {e}"));
                }
            };
            node.reach("after_commit_before_ledger", w);
            if let Some(first) = first {
                append_line(&mut ledger, &format!("BATCH {inc} {} {}", first.0, last.0))
                    .and_then(|()| ledger.sync_data())
                    .unwrap_or_else(|e| file_err("ledger", e));
            }
            node.reach("after_ledger_before_on_commit", w);
            node.shipper.as_mut().expect("shipper").on_commit(w);
            node.reach("after_on_commit", w);
            node.poll();
            if burst_now > 0 {
                let l = format!(
                    "burst_done t={} inc={inc} first={} last={}",
                    proc::now_ms(),
                    first.map_or(0, |f| f.0),
                    last.0
                );
                node.line(&l);
            }
            commits += 1;
            let forced = std::mem::take(&mut checkpoint_now);
            if forced || (ckpt_every > 0 && commits % ckpt_every == 0) {
                node.checkpoint(&policy);
                if forced {
                    node.checkpoint_done();
                }
            }
            next_batch += batch_interval;
            let now = Instant::now();
            if next_batch < now {
                next_batch = now;
            }
        } else {
            node.poll();
        }
        let now = Instant::now();
        let mut nap = poll_interval;
        if quiesced || idle {
            if node.shipper.as_ref().expect("shipper").catching_up() > 0 {
                nap = nap.min(Duration::from_millis(1));
            }
        } else {
            nap = nap.min(next_batch.saturating_duration_since(now));
        }
        if !nap.is_zero() {
            std::thread::sleep(nap);
        }
    }
}

fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err(e) => {
            eprintln!("repl_primary: {e}");
            std::process::exit(exit::BAD_ARGS);
        }
    }
}
