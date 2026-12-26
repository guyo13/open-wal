//! RM8b — the soak (kickoff S; replica spec §14 RM8, §15.6, §15.8): the
//! multi-process harness run against a wall-clock budget. `#[ignore]`d; run it
//! through `scripts/replica/soak.sh`, or by hand:
//!
//! ```text
//! REPL_SOAK_SECONDS=60 REPL_SOAK_SEED=1 cargo test -p open-wal-replica-harness \
//!     --test soak -- --ignored --nocapture
//! ```
//!
//! One primary, two ordinary replicas (`r0`, `r1`, which checkpoint their own
//! logs) and one archive replica (`a2`: pinned, never checkpoints). The
//! primary checkpoints with `checkpoint_bound` under `max_lag`.
//!
//! A seeded schedule repeats **rounds** until the budget is used. A round is
//! one fault (`soak::WEIGHTS`), observed progress, and then the boundary:
//! quiesce, wait until every link shows an ACK of the quiesced LSN, sample
//! the monitors, snapshot every node's files, run the validator on the
//! snapshot, resume. The nodes are **not** stopped at a boundary: a process
//! lives until a round kills it, so descriptors, memory and threads are
//! watched over many rounds.
//!
//! # What a boundary validates
//! Rules 1–7 of `validate`, unchanged, on the snapshot, as a quiesced run.
//! What the soak tells the validator, and why:
//! - the proxy files are read from the last boundary that passed (an
//!   **epoch**): everything before it was validated then. A boundary that
//!   does not pass leaves the epoch open;
//! - the ordinary replicas checkpoint (`validate::Options::may_checkpoint`);
//! - a re-seed that a boundary validated (marker, set-aside log, rule 6) is
//!   then **retired**: the set-aside directory is removed and the replica's
//!   base becomes `s + 1`, so the same replica can be re-seeded again later;
//! - the archive's snapshot holds only the segments from the last validated
//!   boundary on (its log grows for hours); that its head is still LSN 1 is
//!   checked from the file names at every boundary, and the **whole** log is
//!   read at the end (the validator on the stopped directories, then
//!   `soak::archive_check`);
//! - after every SIGKILL of a replica the driver records what the dead
//!   process's log recovers to (`Cluster::crash_marker`): rule 3 bounds what
//!   it had acknowledged.
//!
//! # Verdict
//! FAIL if any round is FAIL (a validator rule, a monitor gate, a node that
//! exited by itself, a property a round checks), if the final validation or
//! the archive check fails. INCONCLUSIVE (also a failure of the test) if more
//! than [`INCONCLUSIVE_PERCENT`] percent of the rounds were inconclusive, or
//! [`CONSECUTIVE_INCONCLUSIVE`] in a row. Never PASS without the final
//! validation.

mod common;

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use open_wal_replica_harness::driver::{
    Cluster, ClusterConfig, Event, LONG, ReplicaSpec, Rng, Step, Stop, Target, random_delay,
};
use open_wal_replica_harness::exit;
use open_wal_replica_harness::files::{Line, PrimaryStatus, append_line};
use open_wal_replica_harness::layout::bases_in;
use open_wal_replica_harness::soak::{
    ArchiveCheck, Gates, Kind, NodeMonitor, ProcSample, WEIGHTS, archive_check, copy_dir,
    copy_suffix, dir_bytes, snapshot_wal_dir, weight_sum, weights_line,
};
use open_wal_replica_harness::validate::{
    Input, Options, ReplicaInput, Report, Verdict, json_str, validate_with,
};

/// The replicas: `r0`, `r1` ordinary, `a2` the archive.
const NAMES: [&str; 3] = ["r0", "r1", "a2"];
const ARCHIVE: usize = 2;
/// `RetentionPolicy::max_lag`, in records: about 15 s of the base workload
/// (800 records a second). The faults of the other rounds keep a replica out
/// of its session for at most a few seconds, so a replica passes it only
/// when a round means it to. (A machine that stalls a node for 15 s would
/// strand an ordinary replica: the run then FAILs on that replica's exit
/// "told to re-seed", and says so.)
const MAX_LAG: u64 = 12_000;
/// An ordinary replica checkpoints up to `durable_lsn - KEEP` after every
/// session.
const KEEP: u64 = 2_000;
/// The records of one catch-up burst while a replica is held behind (well
/// below `MAX_LAG`: the other replicas fall back to catch-up, not out).
const HOLD_BURST: u64 = 2_000;
/// A replica can checkpoint only between sessions. If a link saw no new
/// session for this many rounds, or the replica's directory was above
/// [`RECYCLE_BYTES`] at the last boundary, the next round cuts that link.
const RECYCLE_ROUNDS: u64 = 8;
/// See [`RECYCLE_ROUNDS`]. Well below the disk gate: one more round adds at
/// most one hold (`MAX_LAG` records, about 4 MiB) and a few seconds of the
/// base workload (about 200 KiB a second).
const RECYCLE_BYTES: u64 = 12 << 20;
/// The release gate's duration (replica spec §15.6): shorter is a smoke.
const GATE_SECONDS: u64 = 4 * 3600;
/// At most this share of the rounds may be INCONCLUSIVE (one is always
/// allowed). An inconclusive round injected a fault whose effect could not
/// be shown (a phase not observed before its deadline); the boundary after
/// it is still validated. The harness's own cells are inconclusive this
/// seldom on a quiet machine; a higher share means the run did not exercise
/// what it lists.
const INCONCLUSIVE_PERCENT: u64 = 5;
/// This many INCONCLUSIVE rounds in a row end the run: it is not converging.
const CONSECUTIVE_INCONCLUSIVE: u64 = 3;

fn env_u64(name: &str, default: u64) -> u64 {
    match std::env::var(name) {
        Ok(s) if !s.trim().is_empty() => s
            .trim()
            .parse()
            .unwrap_or_else(|_| panic!("{name}: '{s}' is not a number")),
        _ => default,
    }
}

fn root(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("rm8b")
        .join(name)
}

fn inconclusive<T>(what: impl Into<String>) -> Step<T> {
    Err(Stop::Inconclusive(what.into()))
}

fn fail<T>(what: impl Into<String>) -> Step<T> {
    Err(Stop::Fail(what.into()))
}

fn ms(t: Instant) -> u64 {
    t.elapsed().as_millis() as u64
}

/// Count, first, last, highest and mean of a series of milliseconds.
fn series_json(v: &[u64]) -> String {
    if v.is_empty() {
        return "{\"count\":0}".to_owned();
    }
    format!(
        "{{\"count\":{},\"first_ms\":{},\"last_ms\":{},\"max_ms\":{},\"mean_ms\":{}}}",
        v.len(),
        v[0],
        v[v.len() - 1],
        v.iter().max().expect("not empty"),
        v.iter().sum::<u64>() / v.len() as u64
    )
}

struct Soak {
    rng: Rng,
    gates: Gates,
    /// The validator's base of each replica (1; `s + 1` after a retired
    /// re-seed).
    base: Vec<u64>,
    /// Where the open epoch starts in each proxy file.
    proxy_off: Vec<u64>,
    /// The archive's snapshot starts at the segment that contains this LSN.
    archive_from: u64,
    /// The primary, then the replicas.
    mon: Vec<NodeMonitor>,
    /// Wall time of each start after the first, per node (primary first).
    restarts: Vec<Vec<u64>>,
    kinds: BTreeMap<&'static str, u64>,
    forced_cuts: u64,
    passed: u64,
    inconclusive: u64,
    reseeds: u64,
    archive_lags: u64,
    crash_markers: u64,
    /// Rounds since each link last saw a new session, and the count then.
    idle_rounds: Vec<u64>,
    sessions: Vec<usize>,
    /// Catch-up episodes per replica: the total, and the `(incarnation,
    /// catch_up_events)` last seen.
    cue: Vec<u64>,
    cue_seen: Vec<(u64, u64)>,
    highest: u64,
    validate_ms: Vec<u64>,
    /// The first start of each node has happened.
    started: Vec<bool>,
}

impl Soak {
    fn new(seed: u64) -> Soak {
        let mut mon = vec![NodeMonitor::new("primary")];
        mon.extend(NAMES.iter().map(|n| NodeMonitor::new(n)));
        Soak {
            rng: Rng(seed),
            gates: Gates::default(),
            base: vec![1; 3],
            proxy_off: vec![0; 3],
            archive_from: 0,
            mon,
            restarts: vec![Vec::new(); 4],
            kinds: BTreeMap::new(),
            forced_cuts: 0,
            passed: 0,
            inconclusive: 0,
            reseeds: 0,
            archive_lags: 0,
            crash_markers: 0,
            idle_rounds: vec![0; 3],
            sessions: vec![0; 3],
            cue: vec![0; 3],
            cue_seen: vec![(0, 0); 3],
            highest: 0,
            validate_ms: Vec::new(),
            started: vec![false; 4],
        }
    }

    fn start_primary(&mut self, c: &mut Cluster) -> Step<()> {
        let t = Instant::now();
        c.start_primary(&[])?;
        if std::mem::replace(&mut self.started[0], true) {
            self.restarts[0].push(ms(t));
        }
        Ok(())
    }

    /// Start replica `i` (`installed`: with a re-seed snapshot at that LSN).
    fn start_replica(&mut self, c: &mut Cluster, i: usize, installed: Option<u64>) -> Step<()> {
        let keep = KEEP.to_string();
        let s = installed.map(|s| s.to_string());
        let mut extra: Vec<&str> = Vec::new();
        if i != ARCHIVE {
            extra.extend(["--checkpoint-keep", &keep]);
        }
        if let Some(s) = &s {
            extra.extend(["--installed", s]);
        }
        let t = Instant::now();
        c.start_replica(i, &extra)?;
        if std::mem::replace(&mut self.started[i + 1], true) {
            self.restarts[i + 1].push(ms(t));
        }
        Ok(())
    }

    /// The kind of the next round, and the link a forced cut is for.
    fn choose(&mut self, c: &Cluster) -> (Kind, Option<usize>) {
        for i in 0..ARCHIVE {
            let now = c.proxies[i].sessions();
            if now != self.sessions[i] {
                self.sessions[i] = now;
                self.idle_rounds[i] = 0;
            } else {
                self.idle_rounds[i] += 1;
            }
        }
        self.sessions[ARCHIVE] = c.proxies[ARCHIVE].sessions();
        // Drawn even when it is overridden: the schedule after a forced cut
        // does not depend on it.
        let drawn = Kind::pick(self.rng.below(weight_sum()));
        let due = |i: usize| {
            self.idle_rounds[i] >= RECYCLE_ROUNDS || self.mon[i + 1].dir.1 > RECYCLE_BYTES
        };
        if let Some(i) = (0..ARCHIVE).find(|&i| due(i)) {
            self.idle_rounds[i] = 0;
            self.forced_cuts += 1;
            return (Kind::Cut, Some(i));
        }
        (drawn, None)
    }
}

fn status(c: &mut Cluster) -> Step<PrimaryStatus> {
    c.refresh();
    c.last_status()
        .cloned()
        .ok_or_else(|| Stop::Inconclusive("no status line yet".into()))
}

/// Wait for a status-file line of a kind the driver does not parse.
fn wait_other(c: &mut Cluster, kind: &str, from: usize, deadline: Duration) -> Step<Line> {
    let prefix = format!("{kind} ");
    let i = c.wait_event(
        kind,
        from,
        deadline,
        |e| matches!(e, Event::Other(raw) if raw.starts_with(&prefix)),
    )?;
    match &c.events[i] {
        Event::Other(raw) => {
            Line::parse(raw).ok_or_else(|| Stop::Harness(format!("malformed line '{raw}'")))
        }
        _ => unreachable!("wait_event matched an Other line"),
    }
}

/// One batch of `n` records, at once.
fn burst(c: &mut Cluster, n: u64) -> Step<()> {
    let from = c.mark();
    c.control(&format!("burst {n}"))?;
    wait_other(c, "burst_done", from, LONG).map(|_| ())
}

/// One checkpoint of the primary, now (after its next commit).
fn checkpoint_now(c: &mut Cluster) -> Step<u64> {
    let from = c.mark();
    c.control("checkpoint")?;
    let l = wait_other(c, "checkpoint_done", from, LONG)?;
    Ok(l.u64("oldest").unwrap_or(0))
}

/// Partition replica `i` and feed bursts until it is more than `MAX_LAG`
/// behind and out of its session, then run two checkpoints in that state.
/// The other replicas are allowed to catch up between bursts.
fn hold_behind(c: &mut Cluster, i: usize) -> Step<PrimaryStatus> {
    c.step(format!("partition {} and hold it behind", NAMES[i]));
    c.proxies[i].partition();
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let s = status(c)?;
        let lag = s.durable.saturating_sub(s.replicas[i].acked);
        if lag > MAX_LAG + 1500 && s.replicas[i].status == "Connecting" {
            break;
        }
        if Instant::now() >= end {
            return inconclusive(format!(
                "{} was not {} records behind within 60 s (lag {lag}, {})",
                NAMES[i],
                MAX_LAG + 1500,
                s.replicas[i].status
            ));
        }
        let others_close = (0..3)
            .filter(|&j| j != i)
            .all(|j| s.durable.saturating_sub(s.replicas[j].acked) < HOLD_BURST / 2);
        if others_close {
            burst(c, HOLD_BURST)?;
        } else {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    checkpoint_now(c)?;
    checkpoint_now(c)?;
    let s = status(c)?;
    c.phases.push(format!(
        "{} held {} records behind (max_lag {MAX_LAG}) across two checkpoints",
        NAMES[i],
        s.durable.saturating_sub(s.replicas[i].acked)
    ));
    Ok(s)
}

/// The fault of one round. Returns a short description of what it hit.
fn fault(c: &mut Cluster, st: &mut Soak, kind: Kind, forced: Option<usize>) -> Step<String> {
    let before = status(c)?;
    let link = forced.unwrap_or(st.rng.below(3) as usize);
    let mut what = NAMES[link].to_owned();
    match kind {
        Kind::KillPrimary => {
            let in_burst = st.rng.below(2) == 0;
            if in_burst {
                c.control(&format!("burst {}", 200 + st.rng.below(600)))?;
                random_delay(&mut st.rng, 15);
            } else {
                random_delay(&mut st.rng, 40);
            }
            c.kill_primary()?;
            st.start_primary(c)?;
            what = format!("primary{}", if in_burst { ", in a burst" } else { "" });
        }
        Kind::KillReplica => {
            let in_burst = st.rng.below(2) == 0;
            if in_burst {
                c.control(&format!("burst {}", 200 + st.rng.below(600)))?;
                random_delay(&mut st.rng, 25);
            } else {
                random_delay(&mut st.rng, 40);
            }
            c.kill_replica(link)?;
            if c.crash_marker(link)?.is_some() {
                st.crash_markers += 1;
            }
            st.start_replica(c, link, None)?;
            if in_burst {
                what.push_str(", in a burst");
            }
        }
        Kind::Pause => {
            let t = if st.rng.below(4) == 0 {
                what = "primary".to_owned();
                Target::Primary
            } else {
                Target::Replica(link)
            };
            let d = c.pause_for(t);
            c.pause(t, d)?;
        }
        Kind::Partition => {
            let mark = c.link_mark(link);
            let n = 1 + st.rng.below(8) as usize;
            c.step(format!("partition link {link} for {n} refused reconnects"));
            c.proxies[link].partition();
            let mut refused = 0;
            c.wait_link(link, "refused reconnects", mark, LONG, |l| {
                refused += usize::from(l.kind == "refused");
                refused >= n
            })?;
            c.step(format!("heal link {link}"));
            c.proxies[link].heal();
        }
        Kind::SlowLink => {
            let d = 200 + st.rng.below(800);
            c.step(format!("slow link {link} for {d} ms"));
            c.proxies[link].set_delay(Duration::from_millis(1));
            c.proxies[link].set_throttle(48 * 1024);
            // The duration of the fault, not synchronization.
            std::thread::sleep(Duration::from_millis(d));
            c.proxies[link].set_delay(Duration::ZERO);
            c.proxies[link].set_throttle(0);
        }
        Kind::Blackhole => {
            let mark = c.link_mark(link);
            let (p2r, r2p) = [(true, true), (false, true), (true, false)][st.rng.below(3) as usize];
            let d = 700 + st.rng.below(900);
            c.step(format!(
                "blackhole link {link} (p2r {p2r}, r2p {r2p}) for {d} ms"
            ));
            c.proxies[link].blackhole(p2r, r2p);
            // The duration of the fault, not synchronization.
            std::thread::sleep(Duration::from_millis(d));
            c.proxies[link].end_blackhole();
            c.wait_link(
                link,
                "a served session after the blackhole",
                mark,
                LONG,
                |l| l.kind == "serving" && l.u64("t").is_none(),
            )?;
        }
        Kind::Cut => {
            let mark = c.link_mark(link);
            c.step(format!("mid-frame cut on link {link}"));
            c.proxies[link].cut_next_record();
            c.wait_link(link, "a mid-frame cut", mark, LONG, |l| l.kind == "cut")?;
            if forced.is_some() {
                what.push_str(", forced (so that the replica can checkpoint)");
            }
        }
        Kind::DupDrop => {
            let mark = c.link_mark(link);
            let dup = st.rng.below(2) == 0;
            c.step(format!(
                "{} one RECORD on link {link}",
                if dup { "duplicate" } else { "drop" }
            ));
            if dup {
                c.proxies[link].duplicate_next_record();
            } else {
                c.proxies[link].drop_next_record();
            }
            c.wait_link(link, "the fault applied", mark, LONG, |l| {
                l.kind == "dup" || l.kind == "drop"
            })?;
            c.wait_link(link, "ERR(Contiguity)", mark, LONG, |l| l.kind == "err")?;
            what.push_str(if dup { ", duplicate" } else { ", drop" });
        }
        Kind::Corrupt => {
            let mark = c.link_mark(link);
            let n = 1 + st.rng.below(20);
            c.step(format!(
                "corrupt the {n}-th non-empty RECORD on link {link}"
            ));
            c.proxies[link].corrupt_nth_record(n);
            c.wait_link(link, "a corrupted RECORD", mark, LONG, |l| {
                l.kind == "corrupt"
            })?;
            c.wait_link(link, "ERR(WireCrc)", mark, LONG, |l| l.kind == "err")?;
        }
        Kind::Burst => {
            let n = 200 + st.rng.below(600);
            let from = c.mark();
            burst(c, n)?;
            // The batch is longer than the ring (64 slots): some replica must
            // have fallen back to the log.
            let inc = before.inc;
            let r = c.wait_status(
                "a catch-up episode after the burst",
                from,
                Duration::from_secs(5),
                |s| {
                    s.inc == inc
                        && s.replicas
                            .iter()
                            .zip(&before.replicas)
                            .any(|(now, was)| now.cue > was.cue)
                },
            );
            if let Err(Stop::Inconclusive(_)) = r {
                return inconclusive(format!(
                    "a burst of {n} records did not make any replica fall back to catch-up"
                ));
            }
            r?;
            what = format!("{n} records");
        }
        Kind::Checkpoint => {
            let oldest = checkpoint_now(c)?;
            what = format!("oldest {} -> {oldest}", before.oldest);
        }
        Kind::Reseed => {
            // An ordinary replica with no re-seed open in this epoch.
            let i = (st.rng.below(2) as usize..)
                .take(2)
                .map(|i| i % 2)
                .find(|&i| c.reseeded[i].is_none() && !c.reseed_driven[i]);
            let Some(i) = i else {
                return inconclusive("both ordinary replicas have a re-seed open in this epoch");
            };
            what = NAMES[i].to_owned();
            reseed(c, st, i)?;
        }
        Kind::ArchiveLag => {
            what = NAMES[ARCHIVE].to_owned();
            hold_behind(c, ARCHIVE)?;
            let mark = c.link_mark(ARCHIVE);
            c.step("heal the archive");
            c.proxies[ARCHIVE].heal();
            let l = c.wait_link(
                ARCHIVE,
                "the archive's first answer after the heal",
                mark,
                LONG,
                |l| l.kind == "serving" || l.kind == "reseed",
            )?;
            if l.kind == "reseed" {
                return fail(
                    "the pinned archive was more than max_lag behind while the primary checkpointed and was answered RESEED_REQUIRED (§11.1)",
                );
            }
            st.archive_lags += 1;
        }
        Kind::Quiet => {
            let d = 300 + st.rng.below(1200);
            // The length of the quiet period, not synchronization.
            std::thread::sleep(Duration::from_millis(d));
            what = format!("{d} ms");
        }
    }
    let more = 50 + st.rng.below(400);
    c.wait_recovered(&before, more)?;
    Ok(what)
}

/// Strand ordinary replica `i` on purpose and re-seed it (replica spec §10;
/// the RM7b control lines).
fn reseed(c: &mut Cluster, st: &mut Soak, i: usize) -> Step<()> {
    c.reseed_driven[i] = true;
    hold_behind(c, i)?;
    // Not pinned: the log must pass it.
    let end = Instant::now() + LONG;
    let stranded = loop {
        let s = status(c)?;
        if s.oldest > s.replicas[i].acked + 1 {
            break s;
        }
        if Instant::now() >= end {
            return inconclusive(format!(
                "{} is beyond max_lag but the log did not pass it (oldest {}, acked {})",
                NAMES[i], s.oldest, s.replicas[i].acked
            ));
        }
        checkpoint_now(c)?;
    };
    let mark = c.link_mark(i);
    c.step(format!("heal {}", NAMES[i]));
    c.proxies[i].heal();
    let hello = c.wait_link(i, "HELLO after the heal", mark, LONG, |l| l.kind == "hello")?;
    let d = hello.u64("d").unwrap_or(0);
    if d + 1 >= stranded.oldest {
        return inconclusive(format!(
            "the healed replica said HELLO{{{d}}}, not below oldest {}",
            stranded.oldest
        ));
    }
    // Below `oldest` and not told to re-seed is a real bug (R6).
    match c.wait_link(i, "RESEED_REQUIRED", mark, Duration::from_secs(10), |l| {
        l.kind == "reseed"
    }) {
        Ok(_) => {}
        Err(Stop::Inconclusive(_)) => {
            return fail(format!(
                "{} said HELLO{{{d}}}, below oldest {}, and was not answered RESEED_REQUIRED within 10 s (R6)",
                NAMES[i], stranded.oldest
            ));
        }
        Err(e) => return Err(e),
    }
    let code = c.wait_replica_exit(i, LONG)?;
    if code != exit::REPLICA_RESEED {
        return fail(format!(
            "{} exited with code {code} after RESEED_REQUIRED, expected {}",
            NAMES[i],
            exit::REPLICA_RESEED
        ));
    }
    let s = c.reseed(i)?;
    // What makes the hold matter: the log moves on and a checkpoint runs
    // before the replica comes back at `s`.
    burst(c, HOLD_BURST / 2)?;
    checkpoint_now(c)?;
    c.link_marker(i, &format!("reseed_installed s={s}"))?;
    c.reseeded[i] = Some(s);
    let mark = c.link_mark(i);
    st.start_replica(c, i, Some(s))?;
    let hello = c.wait_link(i, "HELLO after the install", mark, LONG, |l| {
        l.kind == "hello"
    })?;
    let answer = c.wait_link(i, "the answer to that HELLO", mark, LONG, |l| {
        l.kind == "serving" || l.kind == "reseed"
    })?;
    if answer.kind != "serving" {
        return fail(format!(
            "{} was re-seeded at s = {s} under a hold and was answered RESEED_REQUIRED again (§10.2)",
            NAMES[i]
        ));
    }
    if hello.u64("d") != Some(s) {
        return fail(format!(
            "the re-seeded {} said HELLO{{{:?}}}, not HELLO{{{s}}}, and was served",
            NAMES[i],
            hello.u64("d")
        ));
    }
    c.phases.push(format!(
        "{} stranded, RESEED_REQUIRED, re-seeded at s = {s}, HELLO{{{s}}} served",
        NAMES[i]
    ));
    st.reseeds += 1;
    Ok(())
}

/// Undo what an inconclusive round may have left: every link open, every
/// node running.
fn heal(c: &mut Cluster, st: &mut Soak) -> Step<()> {
    for p in &c.proxies {
        p.heal();
        p.end_blackhole();
        p.set_delay(Duration::ZERO);
        p.set_throttle(0);
    }
    if !c.primary_running() {
        st.start_primary(c)?;
    }
    for i in 0..3 {
        if !c.replica_running(i) {
            if c.crash_marker(i)?.is_some() {
                st.crash_markers += 1;
            }
            st.start_replica(c, i, None)?;
        }
    }
    Ok(())
}

/// A node that exited by itself, outside a round that expects it.
fn exited(c: &mut Cluster) -> Option<String> {
    let mut all = vec![(Target::Primary, "primary")];
    all.extend((0..3).map(|i| (Target::Replica(i), NAMES[i])));
    all.into_iter().find_map(|(t, name)| {
        c.exited(t).map(|st| {
            let told = st.ends_with(&format!(": {}", exit::REPLICA_RESEED)) && name != "primary";
            format!(
                "{name} exited by itself ({st}){}; its output is {name}.log in the run directory",
                if told {
                    format!(
                        ": it was answered RESEED_REQUIRED outside a re-seed round. Either the primary gave it up wrongly, or it was out of its session for more than max_lag ({MAX_LAG} records, about 15 s of workload: a stalled machine)"
                    )
                } else {
                    String::new()
                }
            )
        })
    })
}

fn stale_dirs(dir: &Path) -> Vec<PathBuf> {
    let (Some(parent), Some(name)) = (dir.parent(), dir.file_name()) else {
        return Vec::new();
    };
    let prefix = format!("{}.stale.", name.to_string_lossy());
    let mut out: Vec<PathBuf> = std::fs::read_dir(parent)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
        .map(|e| e.path())
        .collect();
    out.sort();
    out
}

fn options() -> Options {
    Options {
        may_checkpoint: vec![true, true, false],
    }
}

struct Snapshot {
    input: Input,
    /// The end of what was copied from each proxy file.
    proxy_end: Vec<u64>,
    /// The base of the archive's active segment.
    archive_top: u64,
}

/// Snapshot every node's files under `<root>/snap` and build the validator's
/// input for it. The nodes must be quiesced and drained.
fn snapshot(c: &Cluster, st: &Soak) -> std::io::Result<Snapshot> {
    let snap = c.path("snap");
    let _ = std::fs::remove_dir_all(&snap);
    std::fs::create_dir(&snap)?;
    // The proxy files first: what a replica acknowledged before its
    // directory is read.
    let mut proxy_end = Vec::new();
    for (i, n) in NAMES.iter().enumerate() {
        let f = format!("{n}.proxy");
        proxy_end.push(copy_suffix(&c.path(&f), st.proxy_off[i], &snap.join(&f))?);
    }
    snapshot_wal_dir(&c.primary_dir(), &snap.join("primary"), 0)?;
    let mut replicas = Vec::new();
    let mut archive_top = 0;
    for (i, n) in NAMES.iter().enumerate() {
        let from = if i == ARCHIVE { st.archive_from } else { 0 };
        let bases = snapshot_wal_dir(&c.replica_dir(i), &snap.join(n), from)?;
        let mut base = st.base[i];
        if i == ARCHIVE {
            let (Some(first), Some(top)) = (bases.first(), bases.last()) else {
                return Err(std::io::Error::other("the archive has no segment"));
            };
            base = *first;
            archive_top = *top;
        }
        for stale in stale_dirs(&c.replica_dir(i)) {
            let name = stale.file_name().expect("a stale directory has a name");
            copy_dir(&stale, &snap.join(name))?;
        }
        replicas.push(ReplicaInput {
            name: (*n).to_owned(),
            dir: snap.join(n),
            proxy_file: snap.join(format!("{n}.proxy")),
            archive: i == ARCHIVE,
            base,
            reseed_driven: c.reseed_driven[i],
            reseeded_at: c.reseeded[i],
            hold_at_end: None,
        });
    }
    Ok(Snapshot {
        input: Input {
            primary_dir: snap.join("primary"),
            ledger: c.path("primary.ledger"),
            replicas,
            seed: c.cfg.seed,
            wal_config: c.cfg.wal,
            quiesced: true,
            never_gives_up: false,
        },
        proxy_end,
        archive_top,
    })
}

/// Sample every node and its directory. Returns the breaches.
fn sample(c: &Cluster, st: &mut Soak) -> Step<Vec<String>> {
    let mut breaches = Vec::new();
    for k in 0..4 {
        let (t, dir, gate) = match k {
            0 => (Target::Primary, c.primary_dir(), Some(st.gates.primary_dir)),
            _ if k - 1 == ARCHIVE => (Target::Replica(k - 1), c.replica_dir(k - 1), None),
            _ => (
                Target::Replica(k - 1),
                c.replica_dir(k - 1),
                Some(st.gates.replica_dir),
            ),
        };
        let name = st.mon[k].name.clone();
        let Some(pid) = c.pid(t) else {
            return Err(Stop::Harness(format!(
                "{name} is not running at a boundary"
            )));
        };
        let Some(s) = ProcSample::read(pid) else {
            // Never a silent pass: without a sample there is no gate.
            return Err(Stop::Harness(format!(
                "cannot sample {name} (pid {pid}) from /proc"
            )));
        };
        breaches.extend(st.mon[k].record(pid, s, dir_bytes(&dir), &st.gates, gate));
    }
    Ok(breaches)
}

/// The quiesced part of a boundary: drain, sample, snapshot, validate.
fn drained(c: &mut Cluster, st: &mut Soak, d: u64) -> Step<Report> {
    for i in 0..3 {
        c.wait_acked(i, d, Duration::from_secs(30))?;
    }
    st.highest = d;
    // Every replica has acknowledged `d`: a checkpoint now is bounded by `d`
    // and must leave the primary little more than its active segment.
    checkpoint_now(c)?;
    let breaches = sample(c, st)?;
    if !breaches.is_empty() {
        return fail(format!("monitor breach: {}", breaches.join("; ")));
    }
    // The archive's head, from the file names (the whole log is read at the
    // end of the run).
    let head = bases_in(&c.replica_dir(ARCHIVE))
        .ok()
        .and_then(|b| b.first().copied());
    if head != Some(1) {
        return fail(format!(
            "the archive's first segment is {head:?}, not LSN 1: the head of the archive is gone (§11.1)"
        ));
    }
    let t = Instant::now();
    let mut snap = None;
    let mut why = String::new();
    for _ in 0..3 {
        match snapshot(c, st) {
            Ok(s) => {
                snap = Some(s);
                break;
            }
            Err(e) => {
                why = e.to_string();
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
    let Some(snap) = snap else {
        return inconclusive(format!("no stable snapshot in three attempts: {why}"));
    };
    let report = validate_with(&snap.input, &options());
    st.validate_ms.push(ms(t));
    if report.verdict == Verdict::Pass {
        // The epoch is validated: start the next one.
        st.proxy_off = snap.proxy_end;
        st.archive_from = snap.archive_top;
        for i in 0..ARCHIVE {
            if let Some(s) = c.reseeded[i].take() {
                for stale in stale_dirs(&c.replica_dir(i)) {
                    let _ = std::fs::remove_dir_all(stale);
                }
                st.base[i] = s + 1;
            }
            c.reseed_driven[i] = false;
        }
        let _ = std::fs::remove_dir_all(c.path("snap"));
    }
    Ok(report)
}

/// A round boundary: quiesce, drain, sample, snapshot, validate, resume.
fn boundary(c: &mut Cluster, st: &mut Soak) -> Step<Report> {
    if let Some(why) = exited(c) {
        return fail(why);
    }
    let d = c.quiesce()?;
    let report = drained(c, st, d);
    let from = c.mark();
    c.control("unquiesce")?;
    let resumed = wait_other(c, "unquiesced", from, LONG);
    let report = report?;
    resumed?;
    // Catch-up episodes, for the evidence (the status file is not an oracle).
    if let Ok(s) = status(c) {
        for i in 0..3 {
            let (inc, was) = st.cue_seen[i];
            let now = s.replicas[i].cue;
            st.cue[i] += if inc == s.inc {
                now.saturating_sub(was)
            } else {
                now
            };
            st.cue_seen[i] = (s.inc, now);
        }
    }
    if report.verdict == Verdict::Pass {
        c.trim_history();
    }
    Ok(report)
}

/// The validator on the real, stopped directories: every log whole, the
/// proxy files from the open epoch on.
fn validate_stopped(c: &Cluster, st: &Soak, quiesced: bool) -> Report {
    let dir = c.path("final");
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::create_dir(&dir);
    let replicas = NAMES
        .iter()
        .enumerate()
        .map(|(i, n)| {
            let f = format!("{n}.proxy");
            // A copy error leaves a missing file: the validator reports it.
            let _ = copy_suffix(&c.path(&f), st.proxy_off[i], &dir.join(&f));
            ReplicaInput {
                name: (*n).to_owned(),
                dir: c.replica_dir(i),
                proxy_file: dir.join(&f),
                archive: i == ARCHIVE,
                base: st.base[i],
                reseed_driven: c.reseed_driven[i],
                reseeded_at: c.reseeded[i],
                hold_at_end: None,
            }
        })
        .collect();
    validate_with(
        &Input {
            primary_dir: c.primary_dir(),
            ledger: c.path("primary.ledger"),
            replicas,
            seed: c.cfg.seed,
            wal_config: c.cfg.wal,
            quiesced,
            never_gives_up: false,
        },
        &options(),
    )
}

/// Let every proxy pump log its last frames; the nodes are dead.
fn drain_proxies(c: &Cluster) {
    for p in &c.proxies {
        p.end_blackhole();
        let _ = p.drain(Duration::from_secs(5));
    }
}

struct End {
    verdict: Verdict,
    reason: String,
    report: Option<Report>,
    archive: Option<ArchiveCheck>,
}

/// The end of a run that had no failing round: heal, quiesce, drain, stop
/// every node cleanly, validate the stopped directories, check the archive.
fn finish(c: &mut Cluster, st: &Soak) -> Step<(Report, ArchiveCheck)> {
    for p in &c.proxies {
        p.heal();
        p.set_delay(Duration::ZERO);
        p.set_throttle(0);
    }
    let d = c.quiesce()?;
    for i in 0..3 {
        c.wait_acked(i, d, Duration::from_secs(30))?;
    }
    c.stop_all()?;
    drain_proxies(c);
    let report = validate_stopped(c, st, true);
    let archive = archive_check(
        &c.replica_dir(ARCHIVE),
        &c.path("primary.ledger"),
        c.cfg.seed,
        c.cfg.wal,
        1,
        report.primary_durable.unwrap_or(0),
    );
    Ok((report, archive))
}

#[test]
#[ignore = "the RM8b soak: scripts/replica/soak.sh, or see the module docs"]
fn soak() {
    let secs = env_u64("REPL_SOAK_SECONDS", 60);
    let seed = env_u64("REPL_SOAK_SEED", 0x0527_A5EE_D000_8B01);
    let name = format!("soak-{seed}");
    let dir = root(&name);
    let mut cfg = ClusterConfig::standard(&name, &dir, seed);
    cfg.replicas = vec![
        ReplicaSpec::new(NAMES[0], false),
        ReplicaSpec::new(NAMES[1], false),
        ReplicaSpec::new(NAMES[2], true),
    ];
    // A ring that holds about 80 ms of workload: short outages are served
    // from it, longer ones (and every burst) from the log.
    cfg.primary.ring_slots = 64;
    cfg.primary.chunk_records = 256;
    cfg.primary.checkpoint_every = 20;
    cfg.primary.max_lag = Some(MAX_LAG);
    cfg.primary.pinned = vec![ARCHIVE];

    println!(
        "replica soak: seed {seed}, budget {secs} s, directory {}",
        dir.display()
    );
    println!(
        "replica soak: weights (of {}): {}",
        weight_sum(),
        weights_line()
    );
    if secs < GATE_SECONDS {
        println!(
            "replica soak: SHORT RUN ({secs} s < {GATE_SECONDS} s): a smoke of the driver, the monitors and the validator. NOT the release gate (replica spec §15.6)."
        );
    }
    let mut st = Soak::new(seed);
    let mut rounds_path = dir.clone().into_os_string();
    rounds_path.push(".rounds.jsonl");
    let rounds_path = PathBuf::from(rounds_path);
    let t0 = Instant::now();
    let mut c = Cluster::new(&common::bins(), cfg).unwrap_or_else(|e| panic!("cluster: {e:?}"));
    // The archive's recovery reads its whole log, which grows for hours.
    c.start_deadline = Duration::from_secs(300);
    let mut rounds_log = File::create(&rounds_path).expect("the rounds log");
    let mut rounds = 0u64;
    let mut consecutive = 0u64;
    // A failing round: the run's verdict and why.
    let mut failed: Option<(Verdict, String, Option<Report>)> = None;

    let started = (|| -> Step<()> {
        for i in 0..3 {
            st.start_replica(&mut c, i, None)?;
        }
        st.start_primary(&mut c)?;
        for i in 0..3 {
            c.phase_streaming(i)?;
        }
        Ok(())
    })();
    if let Err(e) = started {
        failed = Some((Verdict::HarnessError, format!("start: {e:?}"), None));
    }

    let end = t0 + Duration::from_secs(secs);
    while failed.is_none() && Instant::now() < end {
        rounds += 1;
        let t = Instant::now();
        let (kind, forced) = st.choose(&c);
        *st.kinds.entry(kind.name()).or_default() += 1;
        let mut verdict = Verdict::Pass;
        let mut reason = String::new();
        let mut what = String::new();
        let faulted = match fault(&mut c, &mut st, kind, forced) {
            Ok(w) => {
                what = w;
                Ok(())
            }
            Err(Stop::Inconclusive(e)) => {
                verdict = Verdict::Inconclusive;
                reason = e;
                heal(&mut c, &mut st)
            }
            Err(e) => Err(e),
        };
        let fault_ms = ms(t);
        let mut rules = Vec::new();
        match faulted.and_then(|()| boundary(&mut c, &mut st)) {
            Ok(r) if r.verdict == Verdict::Pass => {}
            Ok(r) => {
                verdict = r.verdict;
                rules = r.failed();
                reason = format!("validation at the round boundary:\n{}", r.summary());
                failed = Some((r.verdict, reason.clone(), Some(r)));
            }
            Err(Stop::Inconclusive(e)) => {
                verdict = Verdict::Inconclusive;
                if !reason.is_empty() {
                    reason.push_str("; ");
                }
                reason.push_str(&e);
                if let Err(e) = heal(&mut c, &mut st) {
                    failed = Some((Verdict::HarnessError, format!("heal: {e:?}"), None));
                }
            }
            Err(Stop::Fail(e) | Stop::RecoveryFailed(e)) => {
                verdict = Verdict::Fail;
                reason = e.clone();
                failed = Some((Verdict::Fail, e, None));
            }
            Err(Stop::Harness(e)) => {
                // A node that died by itself is a finding, not a harness
                // problem.
                let (v, e) = match exited(&mut c) {
                    Some(why) => (Verdict::Fail, format!("{why} ({e})")),
                    None => (Verdict::HarnessError, e),
                };
                verdict = v;
                reason = e.clone();
                failed = Some((v, e, None));
            }
        }
        let schedule = std::mem::take(&mut c.schedule);
        c.phases.clear();
        c.notes.clear();
        if verdict == Verdict::Inconclusive {
            st.inconclusive += 1;
            consecutive += 1;
            if consecutive >= CONSECUTIVE_INCONCLUSIVE && failed.is_none() {
                failed = Some((
                    Verdict::Inconclusive,
                    format!(
                        "{CONSECUTIVE_INCONCLUSIVE} INCONCLUSIVE rounds in a row; the last: {reason}"
                    ),
                    None,
                ));
            }
        } else if verdict == Verdict::Pass {
            st.passed += 1;
            consecutive = 0;
        }
        let sessions: Vec<String> = c.proxies.iter().map(|p| p.sessions().to_string()).collect();
        let cue: Vec<String> = st.cue.iter().map(u64::to_string).collect();
        let dirs: Vec<String> = st.mon.iter().map(|m| m.dir.1.to_string()).collect();
        println!(
            "round {rounds} {} [{what}] {verdict} {:.2} s (fault {fault_ms} ms, validate {} ms) D={} sessions=[{}] catch-ups=[{}]{}",
            kind.name(),
            t.elapsed().as_secs_f64(),
            st.validate_ms.last().copied().unwrap_or(0),
            st.highest,
            sessions.join(","),
            cue.join(","),
            if reason.is_empty() {
                String::new()
            } else {
                format!("\n  {reason}")
            }
        );
        if verdict != Verdict::Pass {
            for s in &schedule {
                println!("    {s}");
            }
        }
        let last = |v: &[u64]| v.last().map_or_else(|| "null".to_owned(), u64::to_string);
        let line = format!(
            "{{\"round\":{rounds},\"kind\":{},\"what\":{},\"verdict\":{},\"reason\":{},\"failed_rules\":{rules:?},\"ms\":{},\"fault_ms\":{fault_ms},\"validate_ms\":{},\"highest_lsn\":{},\"sessions\":[{}],\"catch_up_episodes\":[{}],\"reseeds\":{},\"dir_bytes\":[{}],\"last_restart_ms\":[{},{},{},{}]}}",
            json_str(kind.name()),
            json_str(&what),
            json_str(&verdict.to_string()),
            json_str(&reason),
            ms(t),
            st.validate_ms.last().copied().unwrap_or(0),
            st.highest,
            sessions.join(","),
            cue.join(","),
            st.reseeds,
            dirs.join(","),
            last(&st.restarts[0]),
            last(&st.restarts[1]),
            last(&st.restarts[2]),
            last(&st.restarts[3]),
        );
        let _ = append_line(&mut rounds_log, &line);
    }
    let run_secs = t0.elapsed().as_secs_f64();

    // ---- the end ----------------------------------------------------------
    let allowed = (rounds * INCONCLUSIVE_PERCENT / 100).max(1);
    let end = match failed {
        None => match finish(&mut c, &st) {
            Ok((report, archive)) => {
                let (verdict, reason) = if report.verdict != Verdict::Pass {
                    (
                        report.verdict,
                        format!("the final validation:\n{}", report.summary()),
                    )
                } else if !archive.violations.is_empty() {
                    (Verdict::Fail, archive.violations.join("; "))
                } else if st.inconclusive > allowed {
                    (
                        Verdict::Inconclusive,
                        format!(
                            "{} of {rounds} rounds were INCONCLUSIVE, more than the {allowed} allowed ({INCONCLUSIVE_PERCENT} %)",
                            st.inconclusive
                        ),
                    )
                } else {
                    (Verdict::Pass, String::new())
                };
                End {
                    verdict,
                    reason,
                    report: Some(report),
                    archive: Some(archive),
                }
            }
            Err(e) => {
                // A deadline at the end can be the symptom of a real bug:
                // validate what is there.
                c.kill_all();
                drain_proxies(&c);
                let report = validate_stopped(&c, &st, false);
                let verdict = match (&e, report.verdict) {
                    (_, Verdict::Fail) | (Stop::Fail(_) | Stop::RecoveryFailed(_), _) => {
                        Verdict::Fail
                    }
                    (Stop::Inconclusive(_), _) => Verdict::Inconclusive,
                    (Stop::Harness(_), _) => Verdict::HarnessError,
                };
                End {
                    verdict,
                    reason: format!("the end of the run: {e:?}\n{}", report.summary()),
                    report: Some(report),
                    archive: None,
                }
            }
        },
        Some((verdict, reason, _)) => {
            // For the record: what the whole logs look like after a failing
            // round (unquiesced: rule 5 does not apply).
            c.kill_all();
            drain_proxies(&c);
            let report = validate_stopped(&c, &st, false);
            let archive = archive_check(
                &c.replica_dir(ARCHIVE),
                &c.path("primary.ledger"),
                c.cfg.seed,
                c.cfg.wal,
                1,
                report.primary_durable.unwrap_or(0),
            );
            println!(
                "replica soak: after the failing round, the stopped directories (unquiesced):\n{}  archive check: first {} durable {} records {} violations {:?}",
                report.summary(),
                archive.first,
                archive.durable,
                archive.records,
                archive.violations
            );
            let verdict = if report.verdict == Verdict::Fail {
                Verdict::Fail
            } else {
                verdict
            };
            End {
                verdict,
                reason,
                report: Some(report),
                archive: Some(archive),
            }
        }
    };
    c.kill_all();

    // ---- the evidence -----------------------------------------------------
    let kinds: Vec<String> = WEIGHTS
        .iter()
        .map(|(k, _)| {
            format!(
                "{}:{}",
                json_str(k.name()),
                st.kinds.get(k.name()).copied().unwrap_or(0)
            )
        })
        .collect();
    let weights: Vec<String> = WEIGHTS
        .iter()
        .map(|(k, w)| format!("{}:{w}", json_str(k.name())))
        .collect();
    let monitors: Vec<String> = st
        .mon
        .iter()
        .map(|m| format!("{}:{}", json_str(&m.name), m.json()))
        .collect();
    let restarts: Vec<String> = st
        .mon
        .iter()
        .zip(&st.restarts)
        .map(|(m, v)| format!("{}:{}", json_str(&m.name), series_json(v)))
        .collect();
    let per_replica = |v: &[u64]| {
        NAMES
            .iter()
            .zip(v)
            .map(|(n, x)| format!("{}:{x}", json_str(n)))
            .collect::<Vec<_>>()
            .join(",")
    };
    let sessions: Vec<u64> = c.proxies.iter().map(|p| p.sessions() as u64).collect();
    let archive_json = end.archive.as_ref().map_or_else(
        || "null".to_owned(),
        |a| {
            let v: Vec<String> = a.violations.iter().map(|s| json_str(s)).collect();
            format!(
                "{{\"first_lsn\":{},\"durable_lsn\":{},\"records_compared\":{},\"violations\":[{}]}}",
                a.first,
                a.durable,
                a.records,
                v.join(",")
            )
        },
    );
    let g = st.gates;
    let summary = format!(
        "{{\"gate\":\"replica-soak\",\"seed\":{seed},\"seconds_requested\":{secs},\"seconds_run\":{},\"gate_seconds\":{GATE_SECONDS},\"short_run\":{},\"rounds\":{rounds},\"rounds_per_minute\":{:.1},\"verdict\":{},\"reason\":{},\"round_verdicts\":{{\"pass\":{},\"inconclusive\":{},\"fail\":{},\"inconclusive_allowed\":{allowed}}},\"weights\":{{{}}},\"rounds_per_kind\":{{{}}},\"forced_cuts\":{},\"reseeds\":{},\"archive_lag_rounds\":{},\"crash_markers\":{},\"highest_lsn\":{},\"sessions\":{{{}}},\"catch_up_episodes\":{{{}}},\"validate_ms\":{},\"restart_recovery\":{{{}}},\"gates\":{{\"fd_slack\":{},\"thread_slack\":{},\"rss_slack_bytes\":{},\"primary_dir_bytes\":{},\"replica_dir_bytes\":{},\"archive_dir_bytes\":null}},\"monitors\":{{{}}},\"final_validation\":{{\"verdict\":{},\"failed_rules\":{:?},\"primary_durable\":{},\"archive\":{}}}}}",
        run_secs as u64,
        secs < GATE_SECONDS,
        rounds as f64 * 60.0 / run_secs.max(1.0),
        json_str(&end.verdict.to_string()),
        json_str(&end.reason),
        st.passed,
        st.inconclusive,
        rounds - st.passed - st.inconclusive,
        weights.join(","),
        kinds.join(","),
        st.forced_cuts,
        st.reseeds,
        st.archive_lags,
        st.crash_markers,
        st.highest,
        per_replica(&sessions),
        per_replica(&st.cue),
        series_json(&st.validate_ms),
        restarts.join(","),
        g.fd_slack,
        g.thread_slack,
        g.rss_slack,
        g.primary_dir,
        g.replica_dir,
        monitors.join(","),
        end.report
            .as_ref()
            .map_or_else(|| "null".to_owned(), |r| json_str(&r.verdict.to_string())),
        end.report.as_ref().map(Report::failed).unwrap_or_default(),
        end.report
            .as_ref()
            .and_then(|r| r.primary_durable)
            .map_or_else(|| "null".to_owned(), |d| d.to_string()),
        archive_json,
    );
    let mut summary_path = dir.clone().into_os_string();
    summary_path.push(".summary.json");
    let _ = std::fs::write(PathBuf::from(summary_path), format!("{summary}\n"));
    println!("replica soak summary: {summary}");
    if secs < GATE_SECONDS {
        println!(
            "replica soak: SHORT RUN ({secs} s < {GATE_SECONDS} s): NOT the release gate (replica spec §15.6)."
        );
    }
    drop(c);
    if end.verdict == Verdict::Pass {
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert_eq!(
        end.verdict,
        Verdict::Pass,
        "the soak did not PASS (seed {seed}, {rounds} rounds, directory {}):\n{}",
        dir.display(),
        end.reason
    );
}
