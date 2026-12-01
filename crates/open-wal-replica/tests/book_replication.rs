//! G6 — compiled mirrors of the code blocks in `book/src/replication.md`
//! (same discipline as the WAL's `tests/book_examples*.rs`: the book's
//! `rust,ignore` blocks cannot link the crates, so THIS file is their
//! compile-and-behaviour check). If you edit a snippet here, update the book,
//! and vice versa.
#![cfg(not(loom))]

mod common;

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::time::Duration;

use common::{Fake, SMALL, Saw, wait_until};
use open_wal::{Lsn, NullObserver, Wal};
use open_wal_replica::{
    Receiver, ReceiverConfig, ReplError, ReplicaId, RetentionPolicy, Shipper, ShipperConfig,
};

/// A primary log with `n` committed records (several 4 KiB segments).
fn log(dir: &Path, n: u64) -> Wal {
    let (mut wal, _) = Wal::open(dir, SMALL).unwrap();
    for i in 0..n {
        wal.append(&[i as u8; 100]).unwrap();
        if i % 8 == 7 {
            wal.commit().unwrap();
        }
    }
    wal.commit().unwrap();
    wal
}

fn ship_cfg(fakes: &[&Fake]) -> ShipperConfig {
    let mut c = ShipperConfig::new(fakes.iter().map(|f| f.addr()).collect());
    c.heartbeat = Duration::from_millis(20);
    // Bounds how long `Shipper`'s drop waits for a replica that never spoke.
    c.io_timeout = Duration::from_secs(1);
    c
}

/// Replica `id` says `HELLO{d}`; poll until the primary answered.
fn hello(sh: &mut Shipper, wal: &Wal, id: ReplicaId, fake: &Fake, d: u64) -> Saw {
    let mut c = fake.hello(d);
    wait_until(10, "a pending request", || sh.request_pending(id));
    while sh.request_pending(id) {
        sh.poll(wal).unwrap();
    }
    let first = c.next_data(Duration::from_secs(5));
    std::mem::forget(c); // keep the session open for the rest of the test
    first
}

/// "Checkpointing the primary": the policy, the bound, the two lists, and
/// excluding a dead replica.
#[test]
fn checkpoint_policy() -> Result<(), ReplError> {
    const ARCHIVE: ReplicaId = 0;
    const DEAD: ReplicaId = 2;
    let tmp = tempfile::tempdir().unwrap();
    let mut wal = log(tmp.path(), 200);
    let fakes = [Fake::new(256), Fake::new(256), Fake::new(256)];
    let mut shipper = Shipper::new(ship_cfg(&fakes.iter().collect::<Vec<_>>()), &wal)?;
    // The archive and replica 1 are connected at 150 and 180; DEAD never is.
    assert!(matches!(
        hello(&mut shipper, &wal, ARCHIVE, &fakes[0], 150),
        Saw::Serving { from: 151, .. }
    ));
    assert!(matches!(
        hello(&mut shipper, &wal, 1, &fakes[1], 180),
        Saw::Serving { from: 181, .. }
    ));
    // The application's latest durable snapshot (NOT `wal.durable_lsn()`).
    let snapshot_lsn = Lsn(170);
    let (mut unseen, mut unprotected) = (Vec::new(), Vec::new());
    let mut alert_unseen = |id: ReplicaId| unseen.push(id);
    let mut alert_unprotected = |id: ReplicaId| unprotected.push(id);
    let oldest_before = wal.oldest_lsn();

    // --- mirrored snippet: the checkpoint policy ---
    let policy = RetentionPolicy {
        margin: 10_000,           // keep 10k records behind every protected replica
        max_lag: Some(5_000_000), // give up a disconnected replica this far behind…
        pinned: vec![ARCHIVE],    // …but never this one
        excluded: vec![],
    };

    // On the writer thread, once a snapshot at `snapshot_lsn` is durable:
    shipper.poll(&wal)?; // always immediately before
    let bound = shipper.checkpoint_bound(&wal, snapshot_lsn, &policy)?;
    for id in &bound.unseen {
        // Replica `id` has not connected since this process started. It holds
        // `up_to` at 0 until it does, or until you list it in `excluded`.
        alert_unseen(*id);
    }
    for id in &bound.unprotected {
        // Replica `id` is not protected by this bound: it will be told
        // RESEED_REQUIRED when it next connects.
        alert_unprotected(*id);
    }
    wal.checkpoint(bound.up_to)?;
    // --- end snippet ---

    // The prose around it: the replica that never connected is `unseen` and
    // holds the bound at 0, so nothing was deleted.
    assert_eq!(bound.up_to, Lsn(0));
    assert_eq!((unseen, unprotected), (vec![DEAD], vec![]));
    assert_eq!(wal.oldest_lsn(), oldest_before);

    let mut policy = policy;
    // --- mirrored snippet: excluding a replica ---
    // Replica DEAD was decommissioned: stop letting it hold the log.
    policy.excluded.push(DEAD);
    // --- end snippet ---
    shipper.poll(&wal)?;
    let bound = shipper.checkpoint_bound(&wal, snapshot_lsn, &policy)?;
    // The margin (10 000) is larger than anything acked: the replicas keep
    // the whole log. With a margin of 0 the archive's 150 is the bound.
    assert_eq!((bound.up_to, &bound.unprotected[..]), (Lsn(0), &[DEAD][..]));
    policy.margin = 0;
    let bound = shipper.checkpoint_bound(&wal, snapshot_lsn, &policy)?;
    assert_eq!(bound.up_to, Lsn(150));
    assert!(bound.unseen.is_empty());
    wal.checkpoint(bound.up_to)?;
    assert!(wal.oldest_lsn() > oldest_before && wal.oldest_lsn() <= Lsn(151));

    // "A begin_reseed hold is honoured … even for an excluded replica."
    shipper.begin_reseed(&wal, DEAD, Lsn(160))?;
    let bound = shipper.checkpoint_bound(
        &wal,
        Lsn(200),
        &RetentionPolicy {
            excluded: vec![ARCHIVE, 1, DEAD],
            ..RetentionPolicy::default()
        },
    )?;
    assert_eq!(bound.up_to, Lsn(160), "only the hold bounds");
    shipper.end_reseed(DEAD);
    let bound = shipper.checkpoint_bound(
        &wal,
        Lsn(200),
        &RetentionPolicy {
            excluded: vec![ARCHIVE, 1, DEAD],
            ..RetentionPolicy::default()
        },
    )?;
    assert_eq!(bound.up_to, Lsn(200));

    // "An id … that is not a configured replica is an error."
    policy.pinned.push(7);
    assert!(matches!(
        shipper.checkpoint_bound(&wal, snapshot_lsn, &policy),
        Err(ReplError::UnknownReplica { id: 7 })
    ));
    Ok(())
}

/// "Re-seeding a replica": `begin_reseed` on the primary, `open_seeded` on
/// the replica.
#[test]
fn reseed_both_sides() -> Result<(), ReplError> {
    let tmp = tempfile::tempdir().unwrap();
    let wal = log(&tmp.path().join("primary"), 200);
    let fake = Fake::new(256);
    let mut shipper = Shipper::new(ship_cfg(&[&fake]), &wal)?;
    let replica: ReplicaId = 0;
    let s = Lsn(120);

    // --- mirrored snippet: the primary side ---
    // Writer thread. From now on `checkpoint_bound` keeps `s + 1` in the log
    // until the re-seeded replica has connected.
    shipper.begin_reseed(&wal, replica, s)?;
    // --- end snippet ---

    shipper.poll(&wal)?;
    let bound = shipper.checkpoint_bound(&wal, wal.durable_lsn(), &RetentionPolicy::default())?;
    assert_eq!(bound.up_to, s, "the hold keeps s + 1");
    // "It fails with InvalidSnapshotLsn if s is above the primary's durable_lsn."
    assert!(matches!(
        shipper.begin_reseed(&wal, replica, Lsn(201)),
        Err(ReplError::InvalidSnapshotLsn { .. })
    ));

    // The replica: a directory that already holds an older log.
    let dir_buf: PathBuf = tmp.path().join("replica");
    drop(log(&dir_buf, 40));
    let dir: &Path = &dir_buf;
    let cfg = ReceiverConfig::new(SMALL);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    // Makes `run` return at once instead of serving (this is a compile-and-
    // behaviour mirror, not a session test).
    listener.set_nonblocking(true).unwrap();
    let mut stale = Vec::new();
    let mut note_stale_log = |p: &PathBuf| stale.push(p.clone());

    let res = (|| -> Result<Receiver, ReplError> {
        // --- mirrored snippet: the replica side ---
        let (mut receiver, report) = Receiver::open_seeded(dir, cfg, Some(s), || NullObserver)?;
        if let Some(old_log) = &report.set_aside {
            // The replica's previous log, renamed to `<dir>.stale.<k>`. Never
            // deleted by the crate: remove it when you no longer want it.
            note_stale_log(old_log);
        }
        receiver.run(&listener)?;
        // --- end snippet ---
        Ok(receiver)
    })();
    assert!(
        matches!(&res, Err(ReplError::Io(e)) if e.kind() == std::io::ErrorKind::WouldBlock),
        "run must have been reached"
    );
    // The old log was set aside, intact, and the new one starts at s + 1.
    assert_eq!(stale, [tmp.path().join("replica.stale.0")]);
    let (old, _) = Wal::open(&stale[0], SMALL).unwrap();
    assert_eq!(old.durable_lsn(), Lsn(40));
    let (new, _) = Wal::open(dir, SMALL).unwrap();
    assert_eq!((new.oldest_lsn(), new.durable_lsn()), (Lsn(121), s));
    drop(new);
    // "open_seeded is safe to repeat": nothing more is set aside.
    let (rx, report) =
        Receiver::open_seeded(dir, ReceiverConfig::new(SMALL), Some(s), || NullObserver)?;
    assert_eq!((report.set_aside, rx.durable_lsn()), (None, s));
    Ok(())
}

/// "Promotion": read each stopped replica, choose, compare, start as primary.
#[test]
fn promotion_steps() -> Result<(), ReplError> {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = SMALL;
    // Two stopped replicas: one at 200 that has checkpointed, one at 90.
    let high = tmp.path().join("high");
    let low = tmp.path().join("low");
    {
        let mut w = log(&high, 200);
        w.checkpoint(Lsn(150)).unwrap();
        assert!(w.oldest_lsn() > Lsn(91));
    }
    drop(log(&low, 90));

    let read = |replica_dir: &Path| -> Result<(Lsn, Lsn), ReplError> {
        // --- mirrored snippet: read a stopped replica ---
        // With the receiver stopped, the replica's directory is an ordinary WAL.
        let (wal, _) = Wal::open(replica_dir, cfg)?;
        let (durable, oldest) = (wal.durable_lsn(), wal.oldest_lsn());
        drop(wal);
        // --- end snippet ---
        Ok((durable, oldest))
    };
    let (high_durable, high_oldest) = read(&high)?;
    let (low_durable, low_oldest) = read(&low)?;
    assert_eq!(
        (high_durable, low_durable, low_oldest),
        (Lsn(200), Lsn(90), Lsn(1))
    );

    // The highest durable_lsn is the candidate.
    let (candidate_dir, candidate_oldest, other_durable) = (&high, high_oldest, low_durable);
    // --- mirrored snippet: can the other replica continue? ---
    let can_continue = other_durable
        .checked_next()
        .is_some_and(|next| next >= candidate_oldest);
    // --- end snippet ---
    assert!(
        !can_continue,
        "the candidate checkpointed past the other replica"
    );
    // A replica exactly one record below the candidate's oldest can continue.
    let other_durable = Lsn(candidate_oldest.0 - 1);
    let can_continue = other_durable
        .checked_next()
        .is_some_and(|next| next >= candidate_oldest);
    assert!(can_continue);
    let other_durable = low_durable;

    let fake = Fake::new(256);
    let remaining_replicas = vec![fake.addr()];
    // --- mirrored snippet: start as primary ---
    let (mut wal, _) = Wal::open(candidate_dir, cfg)?;
    let mut shipper = Shipper::new(ShipperConfig::new(remaining_replicas), &wal)?;
    // --- end snippet ---

    // "Until every remaining replica has connected, the new primary's
    // checkpoint_bound is 0 (they are unseen)": before any HELLO.
    shipper.poll(&wal)?;
    let bound = shipper.checkpoint_bound(&wal, Lsn(200), &RetentionPolicy::default())?;
    assert_eq!(
        (bound.up_to, &bound.unseen[..], &bound.unprotected[..]),
        (Lsn(0), &[0][..], &[][..])
    );
    // … whatever `max_lag` says.
    let lagging = RetentionPolicy {
        max_lag: Some(0),
        ..RetentionPolicy::default()
    };
    let bound = shipper.checkpoint_bound(&wal, Lsn(200), &lagging)?;
    assert_eq!((bound.up_to, &bound.unseen[..]), (Lsn(0), &[0][..]));

    // "It is already a valid primary log": it appends at the next LSN.
    assert_eq!(wal.append(b"first record of the new primary")?, Lsn(201));
    shipper.capture(Lsn(201), b"first record of the new primary");
    shipper.on_commit(wal.commit()?);
    // The prediction above is what the new primary answers: RESEED_REQUIRED.
    let first = hello(&mut shipper, &wal, 0, &fake, other_durable.0);
    assert_eq!(
        first,
        Saw::Reseed {
            oldest: candidate_oldest.0
        }
    );
    // A replica told to re-seed is reported, not silently dropped; it no
    // longer holds the bound.
    let bound = shipper.checkpoint_bound(&wal, Lsn(201), &RetentionPolicy::default())?;
    assert_eq!(
        (bound.up_to, &bound.unseen[..], &bound.unprotected[..]),
        (Lsn(201), &[][..], &[0][..])
    );
    Ok(())
}
