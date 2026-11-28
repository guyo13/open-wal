//! RM5 — checkpoint bound, promotion, former-primary rejection (§11, §11.1,
//! §12 of `docs/replica_design_v1.md`; kickoff G tests G1–G5).
//!
//! **What each group observes that a broken build would change:**
//! - **G1** compares `Shipper::checkpoint_bound`'s whole answer (`up_to`,
//!   `unprotected`, `unseen`) with values the test computes from what its own
//!   fake replicas said on the wire (`HELLO.d`), one row per §11 rule. The
//!   helper is the subject here; `replica_status` / `request_pending` are used
//!   for sequencing only.
//! - **G2–G5** judge by things the shipper does not report: the replica's own
//!   WAL read back with a plain `Wal`, the primary's `oldest_lsn`, the
//!   forwarding [`Proxy`]'s per-session log, and the test's own record model.
//!
//! Passing `wal.durable_lsn()` as `snapshot_lsn` is a **test-only** shortcut
//! for "checkpoint as much as the replicas allow". It is not a policy (WAL §9).
#![cfg(not(loom))]

mod common;

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{
    DurableTap, Fake, FakeConn, First, Proxy, RunOutcome, SMALL, Saw, SeededServer, SessionLog,
    payload_epoch, read_all, read_dir, segment_bases, wait_until,
};
use open_wal::{Lsn, Wal};
use open_wal_replica::wire::ErrCode;
use open_wal_replica::{
    CheckpointBound, Receiver, ReceiverConfig, ReplError, ReplicaStatus, RetentionPolicy, Shipper,
    ShipperConfig,
};

const HB: Duration = Duration::from_millis(50);
/// 100-byte payloads: 120 framed bytes, 33 records per 4 KiB segment.
const LEN: usize = 100;
/// 16-byte payloads: 100 records per 4 KiB segment.
const TINY: usize = 16;

fn ship_cfg(addrs: Vec<SocketAddr>) -> ShipperConfig {
    let mut c = ShipperConfig::new(addrs);
    c.ring_bytes = 64 * 256;
    c.slot_bytes = 256;
    c.heartbeat = HB;
    c.reconnect_backoff = Duration::from_millis(5);
    c.max_reconnect_backoff = Duration::from_millis(50);
    // Fake replicas stay silent for a whole test; an absent replica's pending
    // connection must outlive it too.
    c.io_timeout = Duration::from_secs(30);
    c
}

fn rx_cfg() -> ReceiverConfig {
    let mut c = ReceiverConfig::new(SMALL);
    c.batch_records = 8;
    c.batch_interval = Duration::from_millis(1);
    c.idle_timeout = Some(Duration::from_secs(30));
    c
}

type Log = Vec<(Lsn, Vec<u8>)>;

/// A primary: a WAL directory opened as the writer, optionally a shipper, and
/// the test's own model of the log (the byte-fidelity oracle).
struct Prim {
    dir: PathBuf,
    wal: Wal,
    sh: Option<Shipper>,
    addrs: Vec<SocketAddr>,
    /// Mixed into every payload this primary writes.
    epoch: u8,
    /// Every record in the log: what was there at `open` (a promoted
    /// replica's own log), then everything appended since.
    model: BTreeMap<u64, Vec<u8>>,
}

impl Prim {
    /// Open `dir` as the writer (it may already hold a log: a promotion).
    fn open(dir: &Path, epoch: u8) -> Prim {
        let (wal, _) = Wal::open(dir, SMALL).unwrap();
        let model = read_all(&wal).into_iter().map(|(l, p)| (l.0, p)).collect();
        Prim {
            dir: dir.to_path_buf(),
            wal,
            sh: None,
            addrs: Vec::new(),
            epoch,
            model,
        }
    }

    /// Start a shipper for `addrs` (replacing a running one).
    fn start(&mut self, addrs: Vec<SocketAddr>) {
        self.stop();
        self.addrs = addrs.clone();
        self.sh = Some(Shipper::new(ship_cfg(addrs), &self.wal).unwrap());
    }

    fn stop(&mut self) {
        if let Some(sh) = self.sh.take() {
            sh.shutdown();
        }
    }

    /// A primary restart: drop the shipper and the WAL handle, reopen both.
    /// Nothing about the replicas survives it (R7).
    fn restart(mut self) -> Prim {
        self.stop();
        let Prim {
            dir,
            wal,
            addrs,
            epoch,
            model,
            ..
        } = self;
        let durable = wal.durable_lsn();
        drop(wal);
        let (wal, _) = Wal::open(&dir, SMALL).unwrap();
        assert_eq!(wal.durable_lsn(), durable, "a clean restart loses nothing");
        let sh = Shipper::new(ship_cfg(addrs.clone()), &wal).unwrap();
        Prim {
            dir,
            wal,
            sh: Some(sh),
            addrs,
            epoch,
            model,
        }
    }

    fn sh(&self) -> &Shipper {
        self.sh.as_ref().unwrap()
    }

    fn append(&mut self, len: usize) -> u64 {
        let next = self.wal.last_lsn().0 + 1;
        let p = payload_epoch(self.epoch, next, len);
        let lsn = self.wal.append(&p).unwrap();
        assert_eq!(lsn.0, next);
        if let Some(sh) = &mut self.sh {
            sh.capture(lsn, &p);
        }
        self.model.insert(lsn.0, p);
        lsn.0
    }

    fn poll(&mut self) {
        if let Some(sh) = &mut self.sh {
            sh.poll(&self.wal).unwrap();
        }
    }

    /// The §9.1 cadence: `commit`, `on_commit`, `poll`.
    fn commit(&mut self) {
        let w = self.wal.commit().unwrap();
        if let Some(sh) = &mut self.sh {
            sh.on_commit(w);
            sh.poll(&self.wal).unwrap();
        }
    }

    /// Append `n` records of `len` bytes, committing every `batch`.
    fn fill(&mut self, n: u64, len: usize, batch: u64) {
        for i in 1..=n {
            self.append(len);
            if i % batch == 0 {
                self.commit();
            }
        }
        self.commit();
    }

    /// Append (8 records per commit) until the log has rolled one more segment.
    fn roll_once(&mut self) {
        let top = |p: &Prim| *segment_bases(&p.dir).last().unwrap();
        let before = top(self);
        while top(self) == before {
            for _ in 0..8 {
                self.append(LEN);
            }
            self.commit();
        }
    }

    fn durable(&self) -> u64 {
        self.wal.durable_lsn().0
    }

    fn oldest(&self) -> u64 {
        self.wal.oldest_lsn().0
    }

    fn acked(&self, id: usize) -> u64 {
        self.sh().replica_acked_lsn(id).unwrap().0
    }

    fn status(&self, id: usize) -> ReplicaStatus {
        self.sh().replica_status(id).unwrap()
    }

    fn seen(&self, id: usize) -> bool {
        self.sh().replica_seen(id).unwrap()
    }

    /// The model's records with `from ≤ lsn ≤ to`.
    fn expect(&self, from: u64, to: u64) -> Log {
        self.model
            .range(from..=to)
            .map(|(l, p)| (Lsn(*l), p.clone()))
            .collect()
    }

    /// §11 cadence: `poll` immediately before `checkpoint_bound`.
    fn bound_at(&mut self, snapshot: u64, policy: &RetentionPolicy) -> CheckpointBound {
        self.poll();
        self.sh()
            .checkpoint_bound(&self.wal, Lsn(snapshot), policy)
            .unwrap()
    }

    /// The bound with "checkpoint as much as the replicas allow" (test-only:
    /// `snapshot_lsn = durable_lsn`).
    fn bound(&mut self, policy: &RetentionPolicy) -> CheckpointBound {
        let d = self.durable();
        self.bound_at(d, policy)
    }

    /// `poll`, `checkpoint_bound`, `wal.checkpoint(up_to)`.
    fn checkpoint_with(&mut self, policy: &RetentionPolicy) -> CheckpointBound {
        let b = self.bound(policy);
        self.wal.checkpoint(b.up_to).unwrap();
        b
    }

    /// Wait until replica `id` has posted a request, then poll until a poll
    /// has taken it (see `tests/reseed.rs`: one poll can miss a request whose
    /// flag is raised one statement after the slot goes `PENDING`).
    fn answer_request(&mut self, id: usize) {
        wait_until(10, "a pending request", || self.sh().request_pending(id));
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.sh().request_pending(id) {
            self.poll();
            assert!(Instant::now() < deadline, "the request was never answered");
        }
    }

    /// Keep polling until `f` holds.
    fn poll_until(&mut self, secs: u64, what: &str, mut f: impl FnMut(&Prim) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            self.poll();
            if f(self) {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn bound(up_to: u64, unprotected: &[usize], unseen: &[usize]) -> CheckpointBound {
    CheckpointBound {
        up_to: Lsn(up_to),
        unprotected: unprotected.to_vec(),
        unseen: unseen.to_vec(),
    }
}

fn policy() -> RetentionPolicy {
    RetentionPolicy::default()
}

// ===========================================================================
// G1 — the bound table (real WAL, fake replicas)
// ===========================================================================

const N: u64 = 300;

/// A primary with `N` durable records whose log starts above 1, and a shipper
/// for `fakes`. Returns it with its `oldest_lsn`.
fn g1_primary(fakes: &[&Fake]) -> (tempfile::TempDir, Prim, u64) {
    let root = tempfile::tempdir().unwrap();
    let mut p = Prim::open(&root.path().join("primary"), 0);
    p.fill(N, TINY, 10);
    p.wal.checkpoint(Lsn(N / 2)).unwrap();
    let oldest = p.oldest();
    assert!(oldest > 60 && oldest <= N / 2, "oldest = {oldest}");
    assert_eq!(p.durable(), N, "precondition: durable > 0");
    p.start(fakes.iter().map(|f| f.addr()).collect());
    (root, p, oldest)
}

/// Replica `id` says `HELLO{d}` and the join is answered; returns its first
/// frame. The caller's next statement runs right after the poll that answered.
fn hello(p: &mut Prim, id: usize, fake: &Fake, d: u64) -> (FakeConn, Saw) {
    let mut c = fake.hello(d);
    p.answer_request(id);
    let first = c.next_data(Duration::from_secs(5));
    (c, first)
}

/// Replica `id` says `HELLO{d}` and is served: from here on it is seen, in a
/// session, and its `acked` is exactly `d` (the fake never acks).
fn serve(p: &mut Prim, id: usize, fake: &Fake, d: u64) -> FakeConn {
    let (c, first) = hello(p, id, fake, d);
    assert!(
        matches!(first, Saw::Serving { from, .. } if from == d + 1),
        "replica {id}: HELLO{{{d}}} must be served, got {first:?}"
    );
    assert_eq!(p.acked(id), d);
    c
}

/// Drop a fake replica's connection and wait until the primary noticed: the
/// replica is then seen, **not** in a session, and its `acked` is unchanged.
fn hang_up(p: &Prim, id: usize, c: FakeConn) {
    drop(c);
    wait_until(10, "the session to end", || {
        p.status(id) == ReplicaStatus::Connecting
    });
}

/// End a G1 test: shut the shipper down while closing whatever connections
/// it still has queued on the fakes' listeners. (A network thread waiting for
/// a HELLO that never comes would otherwise hold `shutdown` for `io_timeout`.)
fn finish(mut p: Prim, fakes: &[&Fake]) {
    let sh = p.sh.take().unwrap();
    let h = std::thread::spawn(move || sh.shutdown());
    while !h.is_finished() {
        for f in fakes {
            f.pending_connections();
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    h.join().unwrap();
}

fn in_session(p: &Prim, id: usize) -> bool {
    matches!(
        p.status(id),
        ReplicaStatus::Joining | ReplicaStatus::CatchingUp | ReplicaStatus::Streaming
    )
}

/// Row 1: a hold's term is `s` exactly, and it comes before rows 2 and 4.
#[test]
fn g1_a_hold_is_exact_and_comes_first() {
    let (f0, f1) = (Fake::new(256), Fake::new(256));
    let (_root, mut p, oldest) = g1_primary(&[&f0, &f1]);
    let _c0 = serve(&mut p, 0, &f0, N);
    let margin = RetentionPolicy {
        margin: 7,
        ..policy()
    };
    let s = 200;
    assert!(s + 1 >= oldest && s < N - 7);

    // Replica 1 has not said HELLO: without a hold it pins the log at 0.
    assert_eq!(p.bound(&margin), bound(0, &[], &[1]));

    // A hold on an unseen replica: `s`, not 0, and not in `unseen` (row 1
    // over row 4); the margin does not apply to it.
    p.sh.as_mut()
        .unwrap()
        .begin_reseed(&p.wal, 1, Lsn(s))
        .unwrap();
    assert_eq!(
        p.bound(&margin),
        bound(s, &[], &[]),
        "a hold on an unseen replica is s exactly"
    );

    // A hold on an excluded replica: still `s` (row 1 over row 2).
    let excluded = RetentionPolicy {
        excluded: vec![1],
        ..margin.clone()
    };
    assert_eq!(
        p.bound(&excluded),
        bound(s, &[], &[]),
        "a hold protects its snapshot even for an excluded replica"
    );

    // A hold on a replica that is seen and being served above `s` (its old
    // incarnation): still `s` exactly — not `acked − margin`, not `s − margin`.
    let c1 = serve(&mut p, 1, &f1, 250);
    assert_eq!(
        p.bound(&margin),
        bound(s, &[], &[]),
        "a hold on a served replica is s exactly"
    );

    // Without the hold the same replica's term is `acked − margin`: the hold
    // was what the three rows above measured.
    p.sh.as_mut().unwrap().end_reseed(1);
    assert_eq!(p.bound(&margin), bound(250 - 7, &[], &[]));

    // A hold on a replica that is seen and being served BELOW `s`: still `s`
    // exactly — not its `acked`, not `min(s, acked)` (§11 row 1: "that
    // session may be cut").
    hang_up(&p, 1, c1);
    let below = 150;
    assert!(below + 1 >= oldest && below < s - 7);
    let _c1 = serve(&mut p, 1, &f1, below);
    assert_eq!(p.bound(&margin), bound(below - 7, &[], &[]));
    p.sh.as_mut()
        .unwrap()
        .begin_reseed(&p.wal, 1, Lsn(s))
        .unwrap();
    assert_eq!(p.acked(1), below, "precondition: served below s");
    assert_eq!(
        p.bound(&margin),
        bound(s, &[], &[]),
        "a hold on a replica served below s is s exactly"
    );
    finish(p, &[&f0, &f1]);
}

/// Rows 2 and 3: an excluded replica and one that needs a re-seed have no
/// term; row 3 comes before row 5.
#[test]
fn g1_b_excluded_and_needs_reseed_have_no_term() {
    let (f0, f1, f2) = (Fake::new(256), Fake::new(256), Fake::new(256));
    let (_root, mut p, oldest) = g1_primary(&[&f0, &f1, &f2]);
    let _c0 = serve(&mut p, 0, &f0, N);
    let _c1 = serve(&mut p, 1, &f1, 250);
    // Replica 2 is below the primary's log: RESEED_REQUIRED.
    let d2 = 50;
    assert!(d2 + 1 < oldest);
    let (_c2, first) = hello(&mut p, 2, &f2, d2);
    assert_eq!(first, Saw::Reseed { oldest });
    assert_eq!(p.sh().replica_needs_reseed(2), Some(true));

    let margin = RetentionPolicy {
        margin: 7,
        ..policy()
    };
    // needs_reseed, no hold ⇒ no term (it would have been ≤ 50), listed.
    assert_eq!(
        p.bound(&margin),
        bound(250 - 7, &[2], &[]),
        "a replica that needs a re-seed has no term"
    );
    // … also when pinned (row 3 over row 5).
    let pinned = RetentionPolicy {
        pinned: vec![2],
        ..margin.clone()
    };
    assert_eq!(
        p.bound(&pinned),
        bound(250 - 7, &[2], &[]),
        "a pinned replica that needs a re-seed has no term"
    );

    // Excluded ⇒ no term, listed: replica 1's 243 no longer bounds.
    let excluded = RetentionPolicy {
        excluded: vec![1],
        ..margin.clone()
    };
    assert_eq!(
        p.bound(&excluded),
        bound(N - 7, &[1, 2], &[]),
        "an excluded replica has no term"
    );

    // Every replica unprotected ⇒ `up_to == snapshot_lsn`, whatever it is.
    let all = RetentionPolicy {
        excluded: vec![0, 1],
        ..margin
    };
    for snapshot in [N, 280, 1, 0] {
        assert_eq!(
            p.bound_at(snapshot, &all),
            bound(snapshot, &[0, 1, 2], &[]),
            "no term at all: up_to is the snapshot LSN ({snapshot})"
        );
    }
    finish(p, &[&f0, &f1, &f2]);
}

/// Row 4: a replica that has not been seen pins the log at 0, whatever
/// `max_lag` and `pinned` say; a rejected join does not make it seen.
#[test]
fn g1_c_an_unseen_replica_pins_the_log() {
    let (f0, f1) = (Fake::new(256), Fake::new(256));
    let (_root, mut p, _) = g1_primary(&[&f0, &f1]);
    let _c0 = serve(&mut p, 0, &f0, N);
    assert!(!p.seen(1));

    let lag0 = RetentionPolicy {
        max_lag: Some(0),
        ..policy()
    };
    let lag0_pinned = RetentionPolicy {
        pinned: vec![1],
        ..lag0.clone()
    };
    for (what, pol) in [
        ("default", policy()),
        ("max_lag = Some(0)", lag0.clone()),
        ("max_lag = Some(0), pinned", lag0_pinned.clone()),
    ] {
        assert_eq!(
            p.bound(&pol),
            bound(0, &[], &[1]),
            "an unseen replica pins the log and is named in `unseen` ({what})"
        );
    }

    // Its join is rejected (`d > durable`, §9 step 2): still unseen.
    let (_c1, first) = hello(&mut p, 1, &f1, N + 5);
    assert!(
        matches!(first, Saw::Err(ErrCode::Contiguity, _)),
        "HELLO above durable must be rejected, got {first:?}"
    );
    assert!(!p.seen(1), "a rejected join does not make a replica seen");
    for (what, pol) in [
        ("default", policy()),
        ("max_lag = Some(0)", lag0),
        ("max_lag = Some(0), pinned", lag0_pinned),
    ] {
        assert_eq!(
            p.bound(&pol),
            bound(0, &[], &[1]),
            "a replica whose join was rejected still pins the log ({what})"
        );
    }
    finish(p, &[&f0, &f1]);
}

/// Rows 5–7: `max_lag` gives up a replica that is far behind and not in a
/// session — unless it is pinned, and never while it is connected.
#[test]
fn g1_d_max_lag_pinned_and_sessions() {
    let (f0, f1) = (Fake::new(256), Fake::new(256));
    let (_root, mut p, _) = g1_primary(&[&f0, &f1]);
    let _c0 = serve(&mut p, 0, &f0, N);
    let a = 280; // replica 1's acked LSN: 20 behind
    let c1 = serve(&mut p, 1, &f1, a);
    hang_up(&p, 1, c1);
    let lag = N - a;
    assert!(p.seen(1) && !in_session(&p, 1) && p.acked(1) == a);

    let with = |m: u64, pinned: &[usize]| RetentionPolicy {
        max_lag: Some(m),
        pinned: pinned.to_vec(),
        ..policy()
    };
    // Boundary, session ended.
    assert_eq!(
        p.bound(&with(lag, &[])),
        bound(a, &[], &[]),
        "durable − acked == max_lag is still protected"
    );
    assert_eq!(
        p.bound(&with(lag - 1, &[])),
        bound(N, &[1], &[]),
        "durable − acked == max_lag + 1 is given up and listed"
    );
    // Pinned, far behind, session ended: still protected.
    assert_eq!(
        p.bound(&with(1, &[1])),
        bound(a, &[], &[]),
        "a pinned replica is never given up for lag"
    );

    // Far behind but in a session: protected.
    let c1 = serve(&mut p, 1, &f1, a);
    let b = p.bound(&with(1, &[]));
    assert!(in_session(&p, 1), "precondition: replica 1 is in a session");
    assert_eq!(
        b,
        bound(a, &[], &[]),
        "a replica in a session is protected however far behind"
    );
    // The same replica after its session ended: given up.
    hang_up(&p, 1, c1);
    assert_eq!(
        p.bound(&with(1, &[])),
        bound(N, &[1], &[]),
        "the same replica, once disconnected, is given up"
    );
    // `max_lag: None` never gives up.
    assert_eq!(p.bound(&policy()), bound(a, &[], &[]));
    finish(p, &[&f0, &f1]);
}

/// The bound without a `poll` first. Only for rows that must observe a
/// replica in a state the next `poll` would move it out of.
fn bound_without_poll(p: &Prim, policy: &RetentionPolicy) -> CheckpointBound {
    p.sh()
        .checkpoint_bound(&p.wal, p.wal.durable_lsn(), policy)
        .unwrap()
}

/// Row 6, "in a session", one deterministic row per status. Each brings a
/// seen, far-behind replica to exactly that status, holds it there, and
/// asserts it is protected under a `max_lag` it exceeds.
#[test]
fn g1_i_each_session_status_protects_a_lagging_replica() {
    let (f0, f1) = (Fake::new(256), Fake::new(256));
    let (_root, mut p, _) = g1_primary(&[&f0, &f1]);
    let _c0 = serve(&mut p, 0, &f0, N);
    let a = 280;
    let lag1 = RetentionPolicy {
        max_lag: Some(1),
        ..policy()
    };
    // Replica 1 becomes seen at `a`, then its session ends: given up.
    let c1 = serve(&mut p, 1, &f1, a);
    hang_up(&p, 1, c1);
    assert_eq!(
        p.bound(&lag1),
        bound(N, &[1], &[]),
        "precondition: given up"
    );

    // Joining — HELLO read, join posted, NOT yet answered: no poll from here
    // until the assertion (a poll would answer the join and the network
    // thread would then leave Joining).
    let c1 = f1.hello(a);
    wait_until(10, "replica 1 to be Joining", || {
        p.status(1) == ReplicaStatus::Joining
    });
    let b = bound_without_poll(&p, &lag1);
    assert_eq!(p.status(1), ReplicaStatus::Joining, "held: nothing polled");
    assert_eq!(
        b,
        bound(a, &[], &[]),
        "Joining: a far-behind replica whose HELLO was read is protected"
    );
    hang_up_joining(&mut p, 1, c1);

    // CatchingUp — the join is answered NeedChunk (cursor 281 is below the
    // ring, which starts at N + 1), the network thread posts its first chunk
    // request, and nothing polls again: it stays CatchingUp.
    let mut c1 = f1.hello(a);
    wait_until(10, "a pending join", || p.sh().request_pending(1));
    while p.status(1) == ReplicaStatus::Joining {
        if p.sh().request_pending(1) && p.status(1) == ReplicaStatus::Joining {
            // Answers the join only: the chunk request is posted after it.
            p.poll();
        }
        std::thread::yield_now();
    }
    assert!(matches!(
        c1.next_data(Duration::from_secs(5)),
        Saw::Serving { from, .. } if from == a + 1
    ));
    wait_until(10, "the first chunk request", || p.sh().request_pending(1));
    let b = bound_without_poll(&p, &lag1);
    assert_eq!(
        (p.status(1), p.sh().request_pending(1)),
        (ReplicaStatus::CatchingUp, true),
        "held: the chunk request is still unanswered"
    );
    assert_eq!(
        b,
        bound(a, &[], &[]),
        "CatchingUp: a far-behind replica being caught up is protected"
    );
    hang_up(&p, 1, c1);

    // Streaming — attached to the ring at the tip, then the primary appends
    // 30 records the replica never acks: it stays Streaming and falls behind.
    let _c1 = serve(&mut p, 1, &f1, N);
    wait_until(10, "replica 1 to be Streaming", || {
        p.status(1) == ReplicaStatus::Streaming
    });
    p.fill(30, TINY, 10);
    let end = N + 30;
    assert_eq!((p.durable(), p.acked(1)), (end, N));
    // Replica 0 is in the same position (connected, silent, 30 behind).
    let b = p.bound(&lag1);
    assert_eq!(p.status(1), ReplicaStatus::Streaming, "held: no overflow");
    assert_eq!(
        b,
        bound(N, &[], &[]),
        "Streaming: a connected replica that stopped acking is protected"
    );
    finish(p, &[&f0, &f1]);
}

/// End a session that is still `Joining` (its join unanswered): drop the
/// connection, then poll so the abandoned request is taken back.
fn hang_up_joining(p: &mut Prim, id: usize, c: FakeConn) {
    drop(c);
    p.poll_until(10, "the joining session to end", |p| {
        p.status(id) == ReplicaStatus::Connecting
    });
}

/// Row 6: the lag is `durable − acked`, measured before the margin.
#[test]
fn g1_j_lag_is_measured_before_the_margin() {
    let (f0, f1) = (Fake::new(256), Fake::new(256));
    let (_root, mut p, _) = g1_primary(&[&f0, &f1]);
    let _c0 = serve(&mut p, 0, &f0, N);
    let a = 280;
    let c1 = serve(&mut p, 1, &f1, a);
    hang_up(&p, 1, c1);
    let lag = N - a;
    let with = |m: u64| RetentionPolicy {
        margin: 10,
        max_lag: Some(m),
        ..policy()
    };
    assert_eq!(
        p.bound(&with(lag)),
        bound(a - 10, &[], &[]),
        "durable − acked == max_lag is protected whatever the margin"
    );
    assert_eq!(p.bound(&with(lag - 1)), bound(N - 10, &[1], &[]));
    finish(p, &[&f0, &f1]);
}

/// Row 6: `Rejected`, `NeedsReseed` and `Failed` outlive their session but
/// are NOT "in a session": a seen, far-behind replica in one of them is given
/// up like a disconnected one.
#[test]
fn g1_k_ended_session_statuses_are_not_sessions() {
    let (f0, f1, f2) = (Fake::new(256), Fake::new(256), Fake::new(256));
    let (_root, mut p, oldest) = g1_primary(&[&f0, &f1, &f2]);
    let _c0 = serve(&mut p, 0, &f0, N);
    let c2 = serve(&mut p, 2, &f2, N);
    let a = 280;
    let lag1 = RetentionPolicy {
        max_lag: Some(1),
        ..policy()
    };

    // Rejected: seen at `a`, then its next HELLO claims more than durable.
    let c1 = serve(&mut p, 1, &f1, a);
    hang_up(&p, 1, c1);
    let (_c1, first) = hello(&mut p, 1, &f1, N + 5);
    assert!(
        matches!(first, Saw::Err(ErrCode::Contiguity, _)),
        "{first:?}"
    );
    wait_until(10, "replica 1 to be Rejected", || {
        p.status(1) == ReplicaStatus::Rejected
    });
    assert!(
        p.seen(1) && p.acked(1) == a,
        "seen, and still at its old acked"
    );
    let b = p.bound(&lag1);
    assert_eq!(p.status(1), ReplicaStatus::Rejected);
    assert_eq!(
        b,
        bound(N, &[1], &[]),
        "Rejected is not a session: the far-behind replica is given up"
    );

    // NeedsReseed: seen, then its next HELLO is below the log. (Row 3
    // already gives this replica up, so this row cannot tell a build that
    // wrongly counts NeedsReseed as a session; it pins the outcome.)
    hang_up(&p, 2, c2);
    let (_c2, first) = hello(&mut p, 2, &f2, 10);
    assert_eq!(first, Saw::Reseed { oldest });
    wait_until(10, "replica 2 to be NeedsReseed", || {
        p.status(2) == ReplicaStatus::NeedsReseed
    });
    assert_eq!(p.bound(&lag1), bound(N, &[1, 2], &[]));
    finish(p, &[&f0, &f1, &f2]);
}

/// Row 6, `Failed`: a session the primary ended on its own failure (here: the
/// shipper left the ring's LSN domain) is not a session either.
#[test]
fn g1_l_a_failed_session_is_not_a_session() {
    let (f0, f1) = (Fake::new(256), Fake::new(256));
    let (_root, mut p, _) = g1_primary(&[&f0, &f1]);
    let _c0 = serve(&mut p, 0, &f0, N);
    let a = 280;
    let _c1 = serve(&mut p, 1, &f1, a);
    let lag1 = RetentionPolicy {
        max_lag: Some(1),
        ..policy()
    };
    assert_eq!(
        p.bound(&lag1),
        bound(a, &[], &[]),
        "in a session: protected"
    );

    // Make the shipper terminal (§9.2): every session ends as `Failed`.
    p.sh.as_mut()
        .unwrap()
        .capture(Lsn(open_wal_replica::ring::MAX_LSN + 1), b"");
    wait_until(10, "both sessions to fail", || {
        p.status(0) == ReplicaStatus::Failed && p.status(1) == ReplicaStatus::Failed
    });
    let sh = p.sh.as_mut().unwrap();
    assert!(matches!(
        sh.poll(&p.wal),
        Err(ReplError::LsnDomainExhausted)
    ));
    let b = bound_without_poll(&p, &lag1);
    assert_eq!(p.status(1), ReplicaStatus::Failed);
    assert_eq!((p.acked(1), p.seen(1)), (a, true));
    assert_eq!(
        b,
        bound(N, &[1], &[]),
        "Failed is not a session: the far-behind replica is given up"
    );
    finish(p, &[&f0, &f1]);
}

/// Rows 5/7 arithmetic, the minimum over replicas, and the snapshot bound.
#[test]
fn g1_e_margin_minimum_and_snapshot() {
    let (f0, f1) = (Fake::new(256), Fake::new(256));
    let (_root, mut p, _) = g1_primary(&[&f0, &f1]);
    let c0 = serve(&mut p, 0, &f0, 200);
    let c1 = serve(&mut p, 1, &f1, 260);
    let margin = |m: u64| RetentionPolicy {
        margin: m,
        ..policy()
    };

    assert_eq!(p.bound(&policy()), bound(200, &[], &[]), "term == acked");
    assert_eq!(
        p.bound(&margin(30)),
        bound(170, &[], &[]),
        "0 < margin < acked: acked − margin, of the smaller replica"
    );
    assert_eq!(
        p.bound(&margin(200)),
        bound(0, &[], &[]),
        "margin == acked: 0"
    );
    assert_eq!(
        p.bound(&margin(250)),
        bound(0, &[], &[]),
        "margin > acked saturates at 0"
    );
    assert_eq!(p.bound(&margin(u64::MAX)), bound(0, &[], &[]));

    // Swap which replica is the smaller one.
    hang_up(&p, 0, c0);
    hang_up(&p, 1, c1);
    let _c0 = serve(&mut p, 0, &f0, 290);
    let _c1 = serve(&mut p, 1, &f1, 220);
    assert_eq!(
        p.bound(&margin(30)),
        bound(190, &[], &[]),
        "the smaller term wins whichever replica holds it"
    );

    // The snapshot bound: `up_to` never exceeds `snapshot_lsn`.
    for (snapshot, want) in [(150, 150), (219, 219), (220, 220), (221, 220), (N, 220)] {
        assert_eq!(
            p.bound_at(snapshot, &policy()),
            bound(want, &[], &[]),
            "snapshot_lsn = {snapshot}"
        );
    }
    assert_eq!(p.bound_at(0, &policy()), bound(0, &[], &[]));
    finish(p, &[&f0, &f1]);
}

/// The two lists: validation, precedence, order.
#[test]
fn g1_f_policy_lists() {
    let fakes: Vec<Fake> = (0..4).map(|_| Fake::new(256)).collect();
    let (_root, mut p, _) = g1_primary(&fakes.iter().collect::<Vec<_>>());
    // 1 and 3 are seen; 0 and 2 never say HELLO.
    let _c1 = serve(&mut p, 1, &fakes[1], N);
    let _c3 = serve(&mut p, 3, &fakes[3], N);

    // Ascending, no duplicate, whatever the lists look like.
    let messy = RetentionPolicy {
        excluded: vec![3, 1, 3, 1],
        pinned: vec![2, 0, 2],
        ..policy()
    };
    assert_eq!(p.bound(&messy), bound(0, &[1, 3], &[0, 2]));

    // An id in both lists is excluded.
    let both = RetentionPolicy {
        excluded: vec![1],
        pinned: vec![1],
        max_lag: Some(1),
        ..policy()
    };
    assert_eq!(p.bound(&both), bound(0, &[1], &[0, 2]));
    let both_unseen = RetentionPolicy {
        excluded: vec![0, 2],
        pinned: vec![0, 2],
        ..policy()
    };
    assert_eq!(
        p.bound(&both_unseen),
        bound(N, &[0, 2], &[]),
        "excluding the unseen replicas releases the log"
    );

    // An unknown id in either list.
    for (pinned, excluded, id) in [
        (vec![4], vec![], 4),
        (vec![], vec![9], 9),
        (vec![1, usize::MAX], vec![0], usize::MAX),
    ] {
        let pol = RetentionPolicy {
            pinned,
            excluded,
            ..policy()
        };
        p.poll();
        let got = p.sh().checkpoint_bound(&p.wal, Lsn(N), &pol);
        assert!(
            matches!(got, Err(ReplError::UnknownReplica { id: got_id }) if got_id == id),
            "expected UnknownReplica {{ id: {id} }}, got {got:?}"
        );
    }
    finish(p, &fakes.iter().collect::<Vec<_>>());
}

/// `replica_seen`: Serve and RESEED_REQUIRED set it; a rejection does not.
#[test]
fn g1_g_replica_seen() {
    let fakes: Vec<Fake> = (0..4).map(|_| Fake::new(256)).collect();
    let (_root, mut p, oldest) = g1_primary(&fakes.iter().collect::<Vec<_>>());
    let seen = |p: &Prim| (0..5).map(|id| p.sh().replica_seen(id)).collect::<Vec<_>>();
    let f = Some(false);
    let t = Some(true);
    assert_eq!(seen(&p), [f, f, f, f, None], "false before any join");

    let _c0 = serve(&mut p, 0, &fakes[0], N);
    assert_eq!(seen(&p), [t, f, f, f, None], "true after Serve");

    let (_c1, first) = hello(&mut p, 1, &fakes[1], 10);
    assert_eq!(first, Saw::Reseed { oldest });
    assert_eq!(seen(&p), [t, t, f, f, None], "true after RESEED_REQUIRED");

    let (_c2, first) = hello(&mut p, 2, &fakes[2], N + 1);
    assert!(
        matches!(first, Saw::Err(ErrCode::Contiguity, _)),
        "{first:?}"
    );
    assert_eq!(
        seen(&p),
        [t, t, f, f, None],
        "still false after a rejected join"
    );
    finish(p, &fakes.iter().collect::<Vec<_>>());
}

/// Off-by-one, end to end: with `acked` on the last LSN of a sealed segment,
/// `checkpoint(up_to)` deletes exactly through it and the replica's next
/// HELLO is still served.
#[test]
fn g1_h_checkpointing_at_the_bound_keeps_the_replica_servable() {
    let f0 = Fake::new(256);
    let root = tempfile::tempdir().unwrap();
    let mut p = Prim::open(&root.path().join("primary"), 0);
    p.fill(N, TINY, 10);
    let bases = segment_bases(&p.dir);
    assert!(bases.len() >= 3 && bases[0] == 1, "bases = {bases:?}");
    // The last LSN of the second sealed segment.
    let acked = bases[2] - 1;
    p.start(vec![f0.addr()]);
    let c0 = serve(&mut p, 0, &f0, acked);

    let b = p.checkpoint_with(&policy());
    assert_eq!(b, bound(acked, &[], &[]), "up_to == acked");
    assert_eq!(
        p.oldest(),
        acked + 1,
        "precondition: the checkpoint deleted everything through acked"
    );
    assert_eq!(segment_bases(&p.dir)[0], acked + 1);

    hang_up(&p, 0, c0);
    let (mut c0, first) = hello(&mut p, 0, &f0, acked);
    assert_eq!(
        first,
        Saw::Serving {
            from: acked + 1,
            oldest: acked + 1
        },
        "the replica the bound protected must be served, not told to re-seed"
    );
    // And it really gets the next record.
    let deadline = Instant::now() + Duration::from_secs(10);
    let rec = loop {
        p.poll();
        match c0.next_data(Duration::from_millis(5)) {
            Saw::Timeout => assert!(Instant::now() < deadline, "no record arrived"),
            other => break other,
        }
    };
    assert_eq!(rec, Saw::Record(acked + 1, p.model[&(acked + 1)].clone()));
    finish(p, &[&f0]);
}

// ===========================================================================
// Real replicas: a `Receiver::run` behind the forwarding proxy
// ===========================================================================

/// One real replica: its WAL directory, a fixed listener, the R4 tap and the
/// proxy the primary connects to.
struct Site {
    dir: PathBuf,
    listener: Arc<TcpListener>,
    tap: DurableTap,
    proxy: Proxy,
}

impl Site {
    fn new(dir: PathBuf) -> Site {
        let listener = Arc::new(TcpListener::bind("127.0.0.1:0").unwrap());
        let tap = DurableTap::default();
        let proxy = Proxy::start(
            listener.local_addr().unwrap(),
            tap.clone(),
            SMALL.max_record_size,
        );
        Site {
            dir,
            listener,
            tap,
            proxy,
        }
    }

    /// Start the receiver (`open_seeded(.., installed, ..)` + `run`) and let
    /// the proxy forward again.
    fn start_seeded(&self, installed: Option<u64>) -> SeededServer {
        let srv = SeededServer::start_on(
            Arc::clone(&self.listener),
            &self.dir,
            rx_cfg(),
            installed.map(Lsn),
            self.tap.clone(),
        )
        .expect("open_seeded");
        self.proxy.accept_again();
        srv
    }

    fn start(&self) -> SeededServer {
        self.start_seeded(None)
    }

    /// Stop the receiver for real: no new session can start (the proxy drops
    /// every connection, so not even a HELLO reaches the primary), the
    /// current one is cut without delivering what is buffered, and `run`
    /// returns. The receiver is handed back, stopped.
    fn halt(&self, srv: SeededServer) -> Receiver<DurableTap> {
        // `refuse` then `cut_all` leaves no live connection, including one the
        // proxy was accepting concurrently (see `Proxy::cut_all`).
        self.proxy.refuse();
        self.proxy.cut_all();
        srv.stop().0
    }

    /// Point this replica at another primary: a new proxy (a new address, an
    /// empty session log) in front of the same listener. The old proxy keeps
    /// refusing.
    fn reproxy(&mut self) {
        self.proxy = Proxy::start(
            self.listener.local_addr().unwrap(),
            self.tap.clone(),
            SMALL.max_record_size,
        );
    }

    /// After a wipe: a fresh tap (a reused one keeps the old, higher value)
    /// and a fresh proxy.
    fn fresh(&mut self) {
        self.tap = DurableTap::default();
        self.reproxy();
    }

    /// The sessions in which the primary said anything.
    fn answered(&self) -> Vec<SessionLog> {
        self.proxy
            .sessions()
            .into_iter()
            .filter(|l| l.first.is_some())
            .collect()
    }

    fn assert_never_told_to_reseed(&self, who: &str) {
        for l in self.proxy.sessions() {
            assert!(
                !matches!(l.first, Some(First::Reseed { .. })),
                "{who} was answered RESEED_REQUIRED: {l:?}"
            );
        }
    }
}

/// Poll the primary until the receiver's `run` returns by itself.
fn join_polling(p: &mut Prim, srv: SeededServer) -> RunOutcome {
    p.poll_until(20, "Receiver::run to return", |_| srv.finished());
    srv.join()
}

/// Poll until replica `id` has acked everything and its own WAL says so too.
/// A `run` that ends first is a failure, reported with what it ended with
/// (the receiver's view of the wire).
fn converge(p: &mut Prim, id: usize, site: &Site, srv: SeededServer, who: &str) -> SeededServer {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        p.poll();
        let end = p.durable();
        if p.acked(id) == end && site.tap.get() == end {
            return srv;
        }
        if srv.finished() {
            let (_, res) = srv.join();
            panic!("{who} never converged: its run ended with {res:?}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out: {who} never converged (acked {}, want {end})",
            p.acked(id)
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn wait_acked(p: &mut Prim, ids: &[usize]) {
    p.poll_until(20, "the replicas to ack everything", |p| {
        ids.iter().all(|&id| p.acked(id) == p.durable())
    });
}

// ===========================================================================
// G2 — an archive replica keeps the whole log
// ===========================================================================

/// Several times the largest commit batch (8).
const MAX_LAG: u64 = 40;

fn g2_run(pinned: bool) {
    let root = tempfile::tempdir().unwrap();
    let a = Site::new(root.path().join("archive"));
    let b = Site::new(root.path().join("ordinary"));
    let srv_a = a.start();
    let srv_b = b.start();
    let mut p = Prim::open(&root.path().join("primary"), 1);
    p.start(vec![a.proxy.addr, b.proxy.addr]);
    let pol = RetentionPolicy {
        max_lag: Some(MAX_LAG),
        pinned: if pinned { vec![0] } else { vec![] },
        ..policy()
    };
    // B's fate, both runs: never listed, never told to re-seed.
    let check_b = |bd: &CheckpointBound| {
        assert!(
            !bd.unprotected.contains(&1) && !bd.unseen.contains(&1),
            "B is connected throughout and must stay protected: {bd:?}"
        );
    };

    // Phase 1 — both connected: the policy really reclaims.
    let mut advances = 0;
    let mut rolls = 0;
    while advances < 3 {
        p.roll_once();
        wait_acked(&mut p, &[0, 1]);
        let before = p.oldest();
        let bd = p.checkpoint_with(&pol);
        assert_eq!(bd, bound(p.durable(), &[], &[]));
        if p.oldest() > before {
            advances += 1;
        }
        rolls += 1;
        assert!(
            rolls < 20,
            "phase 1: oldest_lsn advanced only {advances} times"
        );
    }

    // Phase 2 — A is really gone: receiver stopped, session cut.
    let rx_a = a.halt(srv_a);
    let a_durable = rx_a.durable_lsn().0;
    drop(rx_a);
    wait_until(10, "A's session to end", || {
        p.status(0) == ReplicaStatus::Connecting
    });
    let a_acked = p.acked(0);
    assert!(a_acked >= 1 && a_acked <= a_durable);
    let a_sessions = a.proxy.session_count();
    // What the primary's own state said about the archive. Collected here
    // and asserted at the very end, so that the wire (A's receiver, A's
    // proxy) is what a broken build fails on first.
    let mut away: Vec<String> = Vec::new();
    let mut late_steps = 0;
    for _ in 0..5 {
        p.roll_once();
        wait_acked(&mut p, &[1]);
        let bd = p.checkpoint_with(&pol);
        check_b(&bd);
        assert!(bd.unseen.is_empty());
        assert_eq!(p.acked(0), a_acked, "A is away: its acked LSN cannot move");
        assert!(!in_session(&p, 0), "A is away: it cannot be in a session");
        if p.durable() - a_acked <= MAX_LAG {
            continue;
        }
        late_steps += 1;
        if pinned {
            if bd.unprotected.contains(&0) {
                away.push(format!(
                    "the pinned archive was listed in unprotected: {bd:?}"
                ));
            }
            if p.oldest() > a_acked + 1 {
                away.push(format!(
                    "the primary checkpointed past the archive: oldest {} > acked {a_acked} + 1",
                    p.oldest()
                ));
            }
        } else {
            assert_eq!(
                bd.unprotected,
                [0],
                "control: A is more than max_lag behind and away, so it is given up"
            );
        }
    }
    assert!(
        late_steps >= 3,
        "precondition: A was more than max_lag behind for {late_steps} checkpoints"
    );
    assert_eq!(a.proxy.session_count(), a_sessions, "A never reconnected");
    if pinned {
        // The pin is what holds the log: B alone would have allowed more.
        assert!(
            p.acked(1) > a_acked + 2 * 33,
            "precondition: B is segments ahead of A"
        );
        if segment_bases(&p.dir).len() < 4 {
            away.push("the log did not grow while the archive was away".into());
        }
    } else {
        assert!(
            p.oldest() > a_acked + 1,
            "control: the primary must have checkpointed past A before A returns"
        );
    }

    // Phase 3 — the primary restarts while A is still away.
    let mut p = p.restart();
    p.poll_until(20, "B to be seen again", |p| p.seen(1));
    assert!(!p.seen(0));
    let oldest = p.oldest();
    p.roll_once();
    let bd = p.checkpoint_with(&pol);
    assert_eq!(
        (bd.up_to, &bd.unseen[..]),
        (Lsn(0), &[0][..]),
        "after a restart the absent replica is unseen and pins the log"
    );
    check_b(&bd);
    assert_eq!(p.oldest(), oldest);

    // A returns.
    let srv_a = a.start();
    if !pinned {
        let (rx_a, res) = join_polling(&mut p, srv_a);
        assert!(
            matches!(res, Err(ReplError::ReseedRequired { oldest }) if oldest.0 == p.oldest()),
            "control: A's next HELLO must be answered RESEED_REQUIRED, got {res:?}"
        );
        let last = a.answered().pop().unwrap();
        assert_eq!(last.hello, Some(a_durable));
        assert_eq!(last.first, Some(First::Reseed { oldest: p.oldest() }));
        assert_eq!(rx_a.durable_lsn().0, a_durable);
        p.stop();
        b.assert_never_told_to_reseed("B");
        b.proxy.assert_clean();
        drop(srv_b.stop());
        return;
    }
    for _ in 0..3 {
        p.roll_once();
        let bd = p.checkpoint_with(&pol);
        check_b(&bd);
        if bd.unprotected.contains(&0) {
            away.push(format!(
                "the returned archive was listed in unprotected: {bd:?}"
            ));
        }
    }
    // The wire first: a `run` that ended (RESEED_REQUIRED) fails here.
    let srv_a = converge(&mut p, 0, &a, srv_a, "the archive");
    wait_acked(&mut p, &[0, 1]);
    // The policy is live again once the archive has caught up.
    let bd = p.checkpoint_with(&pol);
    assert_eq!(bd, bound(p.durable(), &[], &[]));
    assert!(
        p.oldest() > a_acked + 1,
        "the policy reclaims after catch-up"
    );
    let end = p.durable();
    p.stop();

    // The wire, as A's receiver and A's proxy saw it.
    let (rx_a, _) = srv_a.stop();
    a.assert_never_told_to_reseed("the archive");
    a.proxy.assert_clean();
    b.assert_never_told_to_reseed("B");
    b.proxy.assert_clean();
    // A's own WAL: the whole log, from 1, byte-identical.
    assert_eq!(
        rx_a.wal().oldest_lsn(),
        Lsn(1),
        "the archive's log starts at 1"
    );
    assert_eq!(rx_a.wal().durable_lsn().0, end);
    assert_eq!(
        read_all(rx_a.wal()),
        p.expect(1, end),
        "the archive holds every record the test appended, byte-identical"
    );
    assert!(p.oldest() > 1, "…which the primary itself no longer has");
    assert!(away.is_empty(), "while the archive was away: {away:#?}");
    let (rx_b, _) = srv_b.stop();
    assert_eq!(read_all(rx_b.wal()), p.expect(1, end));
}

#[test]
fn g2_a_pinned_archive_keeps_the_whole_log() {
    g2_run(true);
}

#[test]
fn g2_negative_control_an_unpinned_archive_is_given_up() {
    g2_run(false);
}

// ===========================================================================
// G3 — a primary restart does not strand healthy replicas
// ===========================================================================

#[test]
fn g3_a_primary_restart_does_not_strand_healthy_replicas() {
    let root = tempfile::tempdir().unwrap();
    let a = Site::new(root.path().join("a"));
    let b = Site::new(root.path().join("b"));
    let (srv_a, srv_b) = (a.start(), b.start());
    let mut p = Prim::open(&root.path().join("primary"), 1);
    p.start(vec![a.proxy.addr, b.proxy.addr]);
    let pol = RetentionPolicy {
        max_lag: Some(8),
        ..policy()
    };
    p.fill(60, LEN, 8);
    wait_acked(&mut p, &[0, 1]);
    p.checkpoint_with(&pol);

    // Both receivers stop; then the primary restarts.
    let d = p.durable();
    let rx_a = a.halt(srv_a);
    let rx_b = b.halt(srv_b);
    assert_eq!((rx_a.durable_lsn().0, rx_b.durable_lsn().0), (d, d));
    drop((rx_a, rx_b));
    let sessions = (a.proxy.session_count(), b.proxy.session_count());
    let mut p = p.restart();
    let oldest = p.oldest();

    for step in 0..4 {
        p.roll_once();
        let bd = p.checkpoint_with(&pol);
        assert_eq!(
            bd,
            bound(0, &[], &[0, 1]),
            "step {step}: unseen replicas pin the log; they are not lagging"
        );
        assert_eq!(p.oldest(), oldest, "step {step}: nothing may be deleted");
    }
    // Preconditions: the replicas really were unseen, absent and far behind.
    assert!(!p.seen(0) && !p.seen(1));
    assert_eq!(
        (a.proxy.session_count(), b.proxy.session_count()),
        sessions,
        "neither replica reached the restarted primary"
    );
    assert!(
        p.durable() - d > 8 * 10,
        "they are far more than max_lag behind"
    );
    assert!(
        segment_bases(&p.dir).len() >= 4,
        "there was something to delete"
    );

    // Both receivers come back: both are served.
    let (srv_a, srv_b) = (a.start(), b.start());
    let srv_a = converge(&mut p, 0, &a, srv_a, "replica A");
    let srv_b = converge(&mut p, 1, &b, srv_b, "replica B");
    wait_acked(&mut p, &[0, 1]);
    let bd = p.checkpoint_with(&pol);
    assert_eq!(
        bd,
        bound(p.durable(), &[], &[]),
        "unseen empties, the bound rises"
    );
    assert!(
        p.oldest() > oldest,
        "a later checkpoint advances oldest_lsn"
    );
    let end = p.durable();
    p.stop();

    for (site, srv, n, who) in [(&a, srv_a, sessions.0, "A"), (&b, srv_b, sessions.1, "B")] {
        let (rx, _) = srv.stop();
        site.assert_never_told_to_reseed(who);
        site.proxy.assert_clean();
        let new: Vec<_> = site.proxy.sessions().split_off(n);
        let first = new
            .iter()
            .find(|l| l.first.is_some())
            .expect("a new session");
        assert_eq!(
            first.hello,
            Some(d),
            "{who} resumes from its own durable LSN"
        );
        assert_eq!(first.serving.map(|(from, _)| from), Some(d + 1));
        assert_eq!(read_all(rx.wal()), p.expect(1, end), "{who} converges");
    }
}

// ===========================================================================
// G4 / G5 — promotion and the former primary
// ===========================================================================

const OLD: u8 = 1;
const NEW: u8 = 2;

/// The state right after a primary was lost (§12.1 steps 1–2 done): primary
/// P with replicas A and B, all stopped, `P.durable > A.durable > B.durable`.
struct Fx {
    root: tempfile::TempDir,
    p_dir: PathBuf,
    p_durable: u64,
    p_log: Log,
    a: Site,
    a_durable: u64,
    a_log: Log,
    b: Site,
    b_durable: u64,
    b_log: Log,
}

fn fixture() -> Fx {
    let root = tempfile::tempdir().unwrap();
    let a = Site::new(root.path().join("a"));
    let b = Site::new(root.path().join("b"));
    let (srv_a, srv_b) = (a.start(), b.start());
    let mut p = Prim::open(&root.path().join("p"), OLD);
    p.start(vec![a.proxy.addr, b.proxy.addr]);

    p.fill(60, LEN, 8);
    wait_acked(&mut p, &[0, 1]);
    // B's session ends and its receiver stops; P keeps committing to A.
    let rx_b = b.halt(srv_b);
    p.fill(40, LEN, 8);
    wait_acked(&mut p, &[0]);
    // A the same way; P commits a tail neither replica has.
    let rx_a = a.halt(srv_a);
    p.fill(30, LEN, 8);
    // P is lost. Its directory stays.
    p.stop();
    let p_dir = p.dir.clone();
    let p_model = p.expect(1, u64::MAX);
    drop(p);

    // Read the three durable LSNs after both receivers are stopped (§12.1
    // step 2), each from the node's own WAL.
    let (a_durable, a_log) = (rx_a.durable_lsn().0, read_all(rx_a.wal()));
    let (b_durable, b_log) = (rx_b.durable_lsn().0, read_all(rx_b.wal()));
    drop((rx_a, rx_b));
    let (p_durable, p_log) = read_dir(&p_dir, SMALL);
    let p_durable = p_durable.0;
    assert_eq!(p_log, p_model);

    assert!(
        p_durable > a_durable && a_durable > b_durable && b_durable >= 1,
        "precondition: P {p_durable} > A {a_durable} > B {b_durable}"
    );
    assert_eq!(a_log.len() as u64, a_durable);
    assert_eq!(b_log.len() as u64, b_durable);
    assert_eq!(
        a_log[..],
        p_log[..a_log.len()],
        "A is a byte-identical prefix of P"
    );
    assert_eq!(
        b_log[..],
        a_log[..b_log.len()],
        "B is a byte-identical prefix of A"
    );
    Fx {
        root,
        p_dir,
        p_durable,
        p_log,
        a,
        a_durable,
        a_log,
        b,
        b_durable,
        b_log,
    }
}

/// §12.1 end to end: promote the highest replica; the other catches up
/// without truncation; the old primary's un-shipped tail is lost.
#[test]
fn g4_promote_the_highest_replica() {
    let mut fx = fixture();
    // Step 3: A's directory, opened as the writer, is the new primary.
    let mut n = Prim::open(&fx.a.dir, NEW);
    assert_eq!(n.durable(), fx.a_durable);
    assert_eq!(n.oldest(), 1);
    // Step 4: B is pointed at it.
    fx.b.reproxy();
    n.start(vec![fx.b.proxy.addr]);
    n.fill(50, LEN, 8);
    assert!(
        n.durable() > fx.p_durable,
        "the new primary passes the old one"
    );
    let srv_b = fx.b.start();
    let srv_b = converge(&mut n, 0, &fx.b, srv_b, "B");
    let end = n.durable();
    n.stop();
    let (rx_b, _) = srv_b.stop();

    // The wire: B's durable LSN did not move between the reading and the new
    // SERVING, and it is served from the next record. No re-seed, no ERR.
    let answered = fx.b.answered();
    assert_eq!(answered[0].hello, Some(fx.b_durable));
    assert_eq!(
        answered[0].first,
        Some(First::Serving {
            from: fx.b_durable + 1,
            oldest: 1
        })
    );
    assert_eq!(answered[0].first_record, Some(fx.b_durable + 1));
    fx.b.assert_never_told_to_reseed("B");
    fx.b.proxy.assert_clean();

    // The logs: B equals A; nothing B had was rewritten.
    let a_now = read_all(&n.wal);
    let b_now = read_all(rx_b.wal());
    assert_eq!(a_now.len() as u64, end);
    assert_eq!(b_now, a_now, "B's log equals the new primary's");
    assert_eq!(rx_b.wal().oldest_lsn(), Lsn(1));
    assert_eq!(
        b_now[..fx.b_log.len()],
        fx.b_log[..],
        "B's records up to its pre-promotion durable LSN are unchanged"
    );
    assert_eq!(a_now[..fx.a_log.len()], fx.a_log[..]);

    // The lost tail: at those LSNs both nodes hold the new primary's records,
    // and the old primary's directory holds different bytes.
    let tail = fx.a_durable + 1..=fx.p_durable;
    assert!(!tail.is_empty());
    for lsn in tail {
        let i = (lsn - 1) as usize;
        let new = payload_epoch(NEW, lsn, LEN);
        assert_eq!(
            a_now[i],
            (Lsn(lsn), new.clone()),
            "A at lost-tail lsn {lsn}"
        );
        assert_eq!(
            b_now[i],
            (Lsn(lsn), new.clone()),
            "B at lost-tail lsn {lsn}"
        );
        assert_eq!(fx.p_log[i].0, Lsn(lsn));
        assert_ne!(
            fx.p_log[i].1, new,
            "precondition: the old primary's record at {lsn} differs"
        );
    }
}

/// Promoting the LOWER replica: the higher one is refused while it is ahead.
///
/// This is §9 step 2 — a **tripwire, not a guard**. It fires only while the
/// promoted node is still behind the other replica; once it has appended past
/// it, that replica would be served on top of records the new primary never
/// had (`g5_the_tripwire_ends_once_the_new_primary_is_ahead`). Choosing the
/// highest replica (§12.1 step 2) is the operator's job.
#[test]
fn g4_promoting_the_lower_replica_trips_the_wire() {
    let mut fx = fixture();
    let mut n = Prim::open(&fx.b.dir, NEW);
    fx.a.reproxy();
    n.start(vec![fx.a.proxy.addr]);
    n.fill(5, LEN, 8);
    assert!(
        n.durable() < fx.a_durable,
        "precondition: B is still behind A"
    );
    let srv_a = fx.a.start();
    n.poll_until(20, "A's HELLO to be answered", |_| {
        !fx.a.answered().is_empty()
    });
    assert!(n.durable() < fx.a_durable);
    assert!(!n.seen(0));
    let rx_a = fx.a.halt(srv_a);
    n.stop();

    let answered = fx.a.answered();
    assert!(!answered.is_empty());
    for l in &answered {
        assert_eq!(l.hello, Some(fx.a_durable));
        assert_eq!(
            l.first,
            Some(First::Err(ErrCode::Contiguity)),
            "a replica ahead of the promoted node is answered ERR(Contiguity): {l:?}"
        );
        assert_eq!(l.records, 0, "and receives no record: {l:?}");
    }
    assert_eq!(rx_a.durable_lsn().0, fx.a_durable);
    assert_eq!(read_all(rx_a.wal()), fx.a_log, "A's log is untouched");
}

/// §12.1 step 2's second comparison: a promoted node that has checkpointed
/// past what a replica needs answers it RESEED_REQUIRED.
#[test]
fn g4_a_promoted_node_that_checkpointed_asks_for_a_reseed() {
    let mut fx = fixture();
    {
        // A's own integrator had checkpointed before the failover.
        let (mut wal, _) = Wal::open(&fx.a.dir, SMALL).unwrap();
        wal.checkpoint(Lsn(fx.a_durable)).unwrap();
        assert!(
            wal.oldest_lsn().0 > fx.b_durable + 1,
            "precondition: A.oldest {} > B.durable {} + 1",
            wal.oldest_lsn().0,
            fx.b_durable
        );
    }
    let mut n = Prim::open(&fx.a.dir, NEW);
    let oldest = n.oldest();
    fx.b.reproxy();
    n.start(vec![fx.b.proxy.addr]);
    n.fill(50, LEN, 8);
    let srv_b = fx.b.start();
    let (rx_b, res) = join_polling(&mut n, srv_b);
    assert!(
        matches!(res, Err(ReplError::ReseedRequired { oldest: o }) if o.0 == oldest),
        "B must be told to re-seed, got {res:?}"
    );
    n.stop();
    let answered = fx.b.answered();
    assert_eq!(answered.len(), 1);
    assert_eq!(answered[0].hello, Some(fx.b_durable));
    assert_eq!(answered[0].first, Some(First::Reseed { oldest }));
    assert_eq!(answered[0].records, 0);
    assert_eq!(read_all(rx_b.wal()), fx.b_log, "B's log is untouched");
}

/// G5's start: A is promoted and appends `appended` records; then the old
/// primary's directory is opened as a replica of it (the operator did NOT
/// wipe it) behind a fresh proxy.
fn former_primary_returns(appended: u64) -> (Fx, Prim, Site, SeededServer) {
    let fx = fixture();
    let mut n = Prim::open(&fx.a.dir, NEW);
    n.fill(appended, LEN, 8);
    let old = Site::new(fx.p_dir.clone());
    n.start(vec![old.proxy.addr]);
    let srv = old.start();
    (fx, n, old, srv)
}

/// The rejected state: the former primary is ahead and its HELLO is refused.
/// Returns after every observable of the rejection has been asserted, with
/// the former primary's receiver stopped.
fn rejected_while_ahead() -> (Fx, Prim, Site) {
    let (fx, mut n, old, srv) = former_primary_returns(10);
    assert!(
        fx.p_durable > n.durable(),
        "precondition: the former primary is ahead ({} > {})",
        fx.p_durable,
        n.durable()
    );
    n.poll_until(20, "the former primary's HELLO to be answered", |_| {
        !old.answered().is_empty()
    });
    assert!(fx.p_durable > n.durable(), "still ahead at HELLO time");
    // The wire first.
    assert_eq!(
        old.answered()[0].first,
        Some(First::Err(ErrCode::Contiguity)),
        "a former primary that is ahead must be answered ERR(Contiguity)"
    );

    // On the new primary: never seen, so it pins the checkpoint bound at 0.
    assert_eq!(n.sh().replica_seen(0), Some(false));
    for pol in [
        policy(),
        RetentionPolicy {
            max_lag: Some(0),
            ..policy()
        },
    ] {
        assert_eq!(
            n.bound(&pol),
            bound(0, &[], &[0]),
            "a rejected former primary is unseen and pins the log"
        );
    }

    let rx = old.halt(srv);
    // On the wire: ERR(Contiguity), and not one record. (The proxy counts
    // that ERR as a violation by design, so `assert_clean` is not used here.)
    let answered = old.answered();
    assert!(!answered.is_empty());
    for l in &answered {
        assert_eq!(l.hello, Some(fx.p_durable));
        assert_eq!(
            l.first,
            Some(First::Err(ErrCode::Contiguity)),
            "a former primary that is ahead must be rejected: {l:?}"
        );
        assert_eq!(l.records, 0, "no record may reach it: {l:?}");
    }
    assert_eq!(n.sh().replica_seen(0), Some(false));
    // Its log is exactly what it was.
    assert_eq!(rx.durable_lsn().0, fx.p_durable);
    assert_eq!(read_all(rx.wal()), fx.p_log);
    drop(rx);
    (fx, n, old)
}

#[test]
fn g5_a_former_primary_is_rejected_while_ahead() {
    let (_fx, mut n, _old) = rejected_while_ahead();
    n.stop();
}

/// §12.2: wiped and re-seeded, the former primary joins cleanly.
#[test]
fn g5_a_wiped_former_primary_is_reseeded() {
    let (fx, mut n, mut old) = rejected_while_ahead();
    // The operator's wipe (the receiver is already stopped).
    n.stop();
    std::fs::remove_dir_all(&fx.p_dir).unwrap();
    old.fresh();
    n.start(vec![old.proxy.addr]);

    // The re-seed, primary side (§10.2). Before the hold the replica is
    // unseen (bound 0); with it the bound is `s`.
    let s = n.durable();
    assert_eq!(n.bound(&policy()), bound(0, &[], &[0]));
    n.sh.as_mut()
        .unwrap()
        .begin_reseed(&n.wal, 0, Lsn(s))
        .unwrap();
    n.fill(20, LEN, 8);
    assert_eq!(
        n.bound(&policy()),
        bound(s, &[], &[]),
        "the bound becomes s"
    );

    // Replica side (§10.1): the snapshot at `s` is "installed", then the
    // seeded open.
    let srv = old.start_seeded(Some(s));
    let srv = converge(&mut n, 0, &old, srv, "the re-seeded former primary");
    let end = n.durable();
    assert_eq!(
        n.bound(&policy()),
        bound(end, &[], &[]),
        "the hold is released"
    );
    n.stop();
    let (rx, _) = srv.stop();

    let answered = old.answered();
    assert_eq!(answered[0].hello, Some(s));
    assert_eq!(
        answered[0].first,
        Some(First::Serving {
            from: s + 1,
            oldest: 1
        })
    );
    old.assert_never_told_to_reseed("the re-seeded former primary");
    old.proxy.assert_clean();
    assert_eq!(rx.wal().oldest_lsn().0, s + 1);
    assert_eq!(rx.wal().durable_lsn().0, end);
    assert_eq!(
        read_all(rx.wal()),
        n.expect(s + 1, end),
        "it converges on the new primary"
    );
    drop(fx);
}

/// **The tripwire's limit (the §12.2 hazard), pinned.** An un-wiped former
/// primary that returns after the new primary's `durable_lsn` has passed its
/// own is indistinguishable from an honest replica: it is **served**, on top
/// of a tail the new primary never had, and the two logs then differ at the
/// lost-tail LSNs — silently. Nothing in v1 detects this; only the operator's
/// fence-and-wipe prevents it. If a later change makes the primary detect it
/// (§16), this test must be updated deliberately.
#[test]
fn g5_the_tripwire_ends_once_the_new_primary_is_ahead() {
    let (fx, mut n, old, srv) = former_primary_returns(50);
    assert!(
        n.durable() > fx.p_durable,
        "precondition: the new primary has passed the former one"
    );
    let srv = converge(&mut n, 0, &old, srv, "the un-wiped former primary");
    let end = n.durable();
    n.stop();
    let (rx, _) = srv.stop();

    // Served like any replica: no ERR, no re-seed.
    let answered = old.answered();
    assert_eq!(answered[0].hello, Some(fx.p_durable));
    assert_eq!(
        answered[0].first,
        Some(First::Serving {
            from: fx.p_durable + 1,
            oldest: 1
        }),
        "today the former primary is served once the new primary is ahead"
    );
    old.proxy.assert_clean();

    // And the result is divergence.
    let new_log = read_all(&n.wal);
    let old_log = read_all(rx.wal());
    assert_eq!((new_log.len() as u64, old_log.len() as u64), (end, end));
    let a = fx.a_durable as usize;
    let pd = fx.p_durable as usize;
    assert_eq!(old_log[..a], new_log[..a], "the common prefix");
    assert_eq!(old_log[pd..], new_log[pd..], "what it was served");
    assert!(pd > a);
    for i in a..pd {
        assert_eq!(old_log[i], fx.p_log[i], "its own old tail is still there");
        assert_ne!(
            old_log[i].1,
            new_log[i].1,
            "the §12.2 hazard: lsn {} differs between the two nodes",
            i + 1
        );
    }
    drop(fx.root);
}
