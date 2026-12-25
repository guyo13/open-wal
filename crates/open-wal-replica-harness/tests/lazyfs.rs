//! RM7b on LazyFS (kickoff J; replica spec §15.5): power loss on the primary
//! (A1–A4), on a replica (B1, B2), a failed `fdatasync` followed by a power
//! cut (C1), a poisoned replica followed by one (D), and the negative
//! controls N6, N7 (its own build), N8, N11.
//!
//! Every test is `#[ignore]`: they need a LazyFS mount and run through
//! `scripts/replica/harness-lazyfs.sh` (serial, `--test-threads=1`: a
//! `clear-cache` is global to the mount). A run without `LAZYFS_MNT` /
//! `LAZYFS_FIFO` / `LAZYFS_LOG` panics with "NOT EXERCISED".
//!
//! A power cut is: SIGKILL the node, reap it, `lazyfs::clear-cache`, wait for
//! the log barrier. `clear-cache` reverts every file to its last synced
//! content; torn writes are not modelled.

// The N7 build compiles only the N7 test: the other cells' helpers are unused there.
#![cfg_attr(feature = "inject_ack_before_commit", allow(dead_code, unused_imports))]

mod common;
mod rm7b;

use common::serial;
use open_wal_replica_harness::driver::{
    Cluster, Event, LONG, Outcome, Rng, Step, Stop, Target, random_delay,
};
use open_wal_replica_harness::layout::bases_in;
use open_wal_replica_harness::proc::now_ms;
use open_wal_replica_harness::shim;
use open_wal_replica_harness::validate::{Report, Verdict};
use rm7b::{Aim, OnMount, ReplicaAim, lazy_cfg, lazy_run};

/// Power cuts per run of a random cell. A node's log only grows during a
/// run and every restart recovers all of it, so a run is kept this short.
const CUTS_PER_RUN: u64 = 30;

/// The runs of a random cell: `RM7B_CUTS` power cuts in all (default 30), in
/// runs of [`CUTS_PER_RUN`] on consecutive seeds. Yields `(run index, cuts)`.
fn cut_runs() -> Vec<(u64, u64)> {
    let total: u64 = std::env::var("RM7B_CUTS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(CUTS_PER_RUN);
    let mut v = Vec::new();
    let mut left = total;
    while left > 0 {
        let n = left.min(CUTS_PER_RUN);
        v.push((v.len() as u64, n));
        left -= n;
    }
    v
}

fn expect_pass(o: &Outcome) {
    assert_eq!(
        o.verdict,
        Verdict::Pass,
        "run '{}' must PASS:\n{}",
        o.name,
        o.describe()
    );
    o.cleanup();
}

fn expect_fail(o: &Outcome, rule: u8, needle: &str) {
    assert_eq!(
        o.verdict,
        Verdict::Fail,
        "run '{}' must FAIL:\n{}",
        o.name,
        o.describe()
    );
    let r = o.report.as_ref().expect("a validator report");
    assert!(
        r.violations(rule).iter().any(|v| v.contains(needle)),
        "run '{}' must fail rule {rule} with '{needle}':\n{}",
        o.name,
        o.describe()
    );
    println!("{}: rule {rule}: {}", o.name, r.violations(rule)[0]);
    o.cleanup();
}

// ---- N11 --------------------------------------------------------------------

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn n11_a_node_directory_off_the_mount_is_a_harness_error() {
    let _g = serial();
    let l = rm7b::lazy();
    // The precondition itself refuses a directory on an ordinary file system.
    let off = rm7b::root("n11-off-mount-dir");
    let e = l.precondition(&off).expect_err("must refuse");
    assert!(e.contains("is not on the FUSE mount"), "{e}");
    // A cell whose node directory is not on the mount is HARNESS-ERROR, and
    // its body does not run.
    let name = "n11-off-mount";
    let mut cfg = lazy_cfg(name, rm7b::base_seed(), OnMount::Primary);
    cfg.primary_dir = Some(rm7b::root(name).join("primary-off-mount"));
    let mut ran = false;
    let o = lazy_run(cfg, |c| {
        ran = true;
        common::start_all(c, &[])?;
        c.finish()
    });
    assert_eq!(o.verdict, Verdict::HarnessError, "{}", o.describe());
    assert!(!ran, "the cell body must not run");
    assert!(
        o.reason.contains("is not on the FUSE mount"),
        "{}",
        o.reason
    );
    println!("N11: {}", o.reason);
    o.cleanup();
    let _ = std::fs::remove_dir_all(l.mnt.join(format!("{name}-{}", std::process::id())));
}

// ---- A ----------------------------------------------------------------------

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn a1_power_loss_with_a_commit_in_flight() {
    let _g = serial();
    expect_pass(&rm7b::a_commit_in_flight("a1", Aim::FirstSegment));
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn a2_power_loss_with_a_split_batch_in_flight_data_sync() {
    let _g = serial();
    expect_pass(&rm7b::a_commit_in_flight("a2-data", Aim::SplitData));
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn a2_power_loss_with_a_split_batch_in_flight_creation_sync() {
    let _g = serial();
    expect_pass(&rm7b::a_commit_in_flight("a2-creation", Aim::SplitCreation));
}

fn zero_length_segments(dir: &std::path::Path) -> usize {
    bases_in(dir)
        .unwrap_or_default()
        .iter()
        .filter(|b| {
            std::fs::metadata(dir.join(open_wal_replica_harness::layout::segment_name(**b)))
                .is_ok_and(|m| m.len() == 0)
        })
        .count()
}

fn a3(name: &str, seed: u64, n: u64) -> Outcome {
    let mut cfg = lazy_cfg(name, seed, OnMount::Primary);
    cfg.primary.batch_interval_ms = 0;
    cfg.primary.checkpoint_every = 20;
    lazy_run(cfg, |c| {
        let so = rm7b::shim_so()?;
        let env = shim::env(&so, "delay:5@all", &c.path("shim.marker"));
        let mut rng = Rng(seed);
        for i in 0..c.cfg.replicas.len() {
            c.start_replica(i, &[])?;
        }
        let (mut lossy, mut zero_len) = (0u64, 0u64);
        c.start_primary_with(&["--announce-commits"], &env)?;
        for _ in 0..n {
            let from = c.mark();
            random_delay(&mut rng, 150);
            c.power_cut(Target::Primary)?;
            c.refresh();
            let announced = c.events[from.saturating_sub(1)..]
                .iter()
                .rev()
                .find_map(|e| match e {
                    Event::Committing { last, .. } => Some(*last),
                    _ => None,
                });
            // No `Wal::open` here: only `stat`.
            zero_len += u64::from(zero_length_segments(&c.primary_dir()) > 0);
            // The next START says what survived.
            c.start_primary_with(&["--announce-commits"], &env)?;
            let d = c.start_info().expect("start line").durable;
            if announced.is_some_and(|last| d < last) {
                lossy += 1;
            }
        }
        c.phases.push(format!(
            "{n} power cuts under load ({} incarnations): {lossy} lossy (START.durable below the last announced batch), {zero_len} left a zero-length new segment",
            c.incarnation
        ));
        if lossy * 3 < n {
            return Err(Stop::Inconclusive(format!(
                "only {lossy} of {n} power cuts were lossy"
            )));
        }
        rm7b::progress_and_finish(c, 300)
    })
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn a3_random_power_cuts_of_the_primary_under_load() {
    let _g = serial();
    for (k, n) in cut_runs() {
        expect_pass(&a3(&format!("a3-{k}"), rm7b::base_seed() + 30 + k, n));
    }
}

/// A4 (WAL kickoff K at the replication level): process crash, an **idle**
/// restart, the replicas ACK what that restart reported durable, then power
/// loss.
#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn a4_process_crash_then_restart_then_power_loss() {
    let _g = serial();
    let name = "a4";
    let o = lazy_run(lazy_cfg(name, rm7b::base_seed(), OnMount::Primary), |c| {
        let shot = rm7b::shoot_primary(c, name, "hold", Aim::FirstSegment, &[])?;
        // SIGKILL only: no clear-cache, and no open by the driver.
        c.kill_primary()?;
        c.start_primary(&["--start-idle", "--announce-commits"])?;
        let d = c.start_info().expect("start line").durable;
        if d < shot.last {
            return Err(Stop::Inconclusive(format!(
                "the restart after the process crash reports START.durable {d}, which does not include the held batch {}..={}",
                shot.first, shot.last
            )));
        }
        c.phases.push(format!(
            "process crash, idle restart: START.durable={d} includes the held batch {}..={}",
            shot.first, shot.last
        ));
        // A replica is durable up to what the open reported. With the
        // primary idle, nothing but that open can have synced those records.
        let last = shot.last;
        let ack = c.wait_link(0, "an ACK >= the held batch", 0, LONG, |l| {
            l.kind == "ack" && l.u64("v").is_some_and(|v| v >= last)
        })?;
        c.phases.push(format!(
            "replica ACK {} >= {last} on the wire while the primary is idle",
            ack.u64("v").unwrap_or(0)
        ));
        c.power_cut(Target::Primary)?;
        c.start_primary(&["--start-idle", "--announce-commits"])?;
        let s = c.start_info().expect("start line").clone();
        c.phases.push(format!(
            "after the power cut: START.durable={} tail={}",
            s.durable, s.tail
        ));
        // The verdict on that START is the validator's (rule 1, rule 2).
        let from = c.mark();
        c.control("resume")?;
        c.wait_event("resumed", from, LONG, |e| matches!(e, Event::Resumed))?;
        rm7b::progress_and_finish(c, 200)
    });
    expect_pass(&o);
}

// ---- B ----------------------------------------------------------------------

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn b1_power_loss_with_a_replica_commit_in_flight_first_segment() {
    let _g = serial();
    expect_pass(&rm7b::b1_replica_commit_in_flight(
        "b1-first",
        ReplicaAim::FirstSegment,
    ));
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn b1_power_loss_with_a_replica_commit_in_flight_second_segment() {
    let _g = serial();
    expect_pass(&rm7b::b1_replica_commit_in_flight(
        "b1-second",
        ReplicaAim::SecondSegmentData,
    ));
}

/// The replica's extra arguments in B2: a 1 ms status sampler, so that the
/// last status line before a cut shows a commit in flight.
const B2_REPLICA: [&str; 2] = ["--status-interval-ms", "1"];

/// One replica power cut: the cut, the status `last=` before it, the marker.
/// Returns whether the cut was lossy (`last` above the recovered value).
fn cut_replica(c: &mut Cluster) -> Step<bool> {
    c.power_cut(Target::Replica(0))?;
    // The replica is dead: its status file is final.
    let last = c.replica_marks(0).map_or(0, |(_, last)| last);
    let rec = c.powercut_marker(0)?;
    Ok(last > rec)
}

fn b2(name: &str, seed: u64, n: u64, catch_up: bool) -> Outcome {
    let mut cfg = lazy_cfg(name, seed, OnMount::Replica0);
    cfg.replicas.truncate(1);
    cfg.replicas[0].archive = false;
    // Larger segments than the deterministic cells: every open syncs each
    // retained segment, and this run reopens the replica's log 60 times.
    cfg.wal = open_wal::WalConfig {
        segment_size: 64 * 1024,
        max_record_size: 512,
    };
    if catch_up {
        cfg.primary.batch_interval_ms = 2;
        cfg.primary.ring_slots = 32;
        cfg.primary.chunk_records = 6;
    }
    lazy_run(cfg, |c| {
        let so = rm7b::shim_so()?;
        let env = shim::env(&so, "delay:5@all", &c.path("shim.marker"));
        let mut rng = Rng(seed);
        c.start_replica_with(0, &B2_REPLICA, &env)?;
        c.start_primary(&[])?;
        c.phase_streaming(0)?;
        let mut lossy = 0u64;
        let (mut observed, mut attempts) = (0u64, 0u64);
        while observed < n {
            attempts += 1;
            if attempts > 2 * n {
                return Err(Stop::Inconclusive(format!(
                    "only {observed} of {attempts} power cuts landed in the phase"
                )));
            }
            if catch_up {
                if c.replica_running(0) {
                    lossy += u64::from(cut_replica(c)?);
                }
                // Down until it is further behind than the ring holds.
                let from = c.mark();
                c.wait_status("a backlog behind the dead replica", from, LONG, |s| {
                    s.durable.saturating_sub(s.replicas[0].acked) >= 300
                })?;
                let from = c.mark();
                c.start_replica_with(0, &B2_REPLICA, &env)?;
                c.wait_status("CatchingUp after the restart", from, LONG, |s| {
                    s.replicas[0].status == "CatchingUp"
                })?;
                random_delay(&mut rng, 80);
                let t = now_ms();
                let was_lossy = cut_replica(c)?;
                c.refresh();
                if c.status_at(t)
                    .is_some_and(|s| s.replicas[0].status == "CatchingUp")
                {
                    observed += 1;
                    lossy += u64::from(was_lossy);
                }
            } else {
                c.phase_streaming(0)?;
                random_delay(&mut rng, 30);
                lossy += u64::from(cut_replica(c)?);
                observed += 1;
                c.start_replica_with(0, &B2_REPLICA, &env)?;
            }
        }
        let phase = if catch_up { "CatchingUp" } else { "Streaming" };
        c.phases.push(format!(
            "{observed} power cuts of the replica observed {phase} ({attempts} attempts): {lossy} lossy (status last= above the recovered durable_lsn)"
        ));
        if lossy * 3 < n {
            return Err(Stop::Inconclusive(format!(
                "only {lossy} of {n} replica power cuts were lossy"
            )));
        }
        if !c.replica_running(0) {
            c.start_replica(0, &[])?;
        }
        let before = common::status(c)?;
        c.wait_recovered(&before, 300)?;
        c.finish()
    })
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn b2_random_power_cuts_of_a_replica_while_streaming() {
    let _g = serial();
    for (k, n) in cut_runs() {
        expect_pass(&b2(
            &format!("b2-streaming-{k}"),
            rm7b::base_seed() + 1000 + k,
            n,
            false,
        ));
    }
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn b2_random_power_cuts_of_a_replica_while_catching_up() {
    let _g = serial();
    for (k, n) in cut_runs() {
        expect_pass(&b2(
            &format!("b2-catchup-{k}"),
            rm7b::base_seed() + 2000 + k,
            n,
            true,
        ));
    }
}

// ---- C1, D ------------------------------------------------------------------

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn c1_a_failed_data_sync_of_a_split_batch_then_power_loss() {
    let _g = serial();
    expect_pass(&rm7b::c_failed_commit("c1-data", Aim::SplitData, true));
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn c1_a_failed_creation_sync_of_a_split_batch_then_power_loss() {
    let _g = serial();
    expect_pass(&rm7b::c_failed_commit(
        "c1-creation",
        Aim::SplitCreation,
        true,
    ));
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn d_a_poisoned_replica_then_power_loss() {
    let _g = serial();
    expect_pass(&rm7b::d_poisoned_replica("d-poison-lazyfs", true));
}

// ---- N6, N7, N8 -------------------------------------------------------------

/// N6: release on capture, in A1's cell. The cut comes only after a proxy
/// value inside the held batch; the primary is NOT restarted. With
/// `cut == false` the `clear-cache` is skipped (the control that shows the
/// cut is what is tested).
fn n6(name: &str, cut: bool) -> Outcome {
    lazy_run(lazy_cfg(name, rm7b::base_seed(), OnMount::Primary), |c| {
        let shot = rm7b::shoot_primary(
            c,
            name,
            "hold",
            Aim::FirstSegment,
            &["--inject-release-on-capture"],
        )?;
        let first = shot.first;
        let mut seen = 0;
        for i in 0..c.cfg.replicas.len() {
            let l = c.wait_link(i, "a value inside the held batch", 0, rm7b::SOON, |l| {
                (l.kind == "ack" || l.kind == "hb") && l.u64("v").is_some_and(|v| v >= first)
            })?;
            seen = seen.max(l.u64("v").unwrap_or(0));
        }
        c.phases.push(format!(
            "ACK {seen} >= {first} on the wire while the primary is held inside its commit"
        ));
        if cut {
            c.power_cut(Target::Primary)?;
        } else {
            c.skip_cut_at_validate = true;
            c.kill_primary()?;
        }
        for i in 0..c.cfg.replicas.len() {
            c.stop_replica(i)?;
        }
        // Validated WITHOUT restarting the primary.
        let report: Report = c.validate(false);
        Ok(report)
    })
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn n6_release_on_capture_fails_rule_2_after_a_power_cut() {
    let _g = serial();
    expect_fail(&n6("n6", true), 2, "> the primary's durable_lsn");
}

#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn n6_control_without_the_power_cut_the_same_cell_passes() {
    let _g = serial();
    expect_pass(&n6("n6-no-cut", false));
}

/// N7: a receiver that ACKs before it commits, in B1 run in full. Only the
/// `powercut recovered=` clause of rule 3 can catch it: the run converges
/// and is validated quiesced.
#[cfg(feature = "inject_ack_before_commit")]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn n7_ack_before_commit_fails_rule_3_on_the_powercut_marker() {
    let _g = serial();
    let o = rm7b::b1_replica_commit_in_flight("n7", ReplicaAim::FirstSegment);
    // Only the marker clause of rule 3: the run converged and was validated
    // quiesced, so every other rule holds.
    assert_eq!(o.failed_rules(), [3], "{}", o.describe());
    expect_fail(&o, 3, "it recovered after power cut #1");
}

/// N8: `on_commit` after a failed commit, in C1's cell.
#[cfg(not(feature = "inject_ack_before_commit"))]
#[test]
#[ignore = "needs a LazyFS mount: scripts/replica/harness-lazyfs.sh"]
fn n8_on_commit_after_a_failed_commit_fails_rule_2() {
    let _g = serial();
    let name = "n8";
    let o = lazy_run(lazy_cfg(name, rm7b::base_seed(), OnMount::Primary), |c| {
        let shot = rm7b::shoot_primary(
            c,
            name,
            "eio",
            Aim::SplitData,
            &["--inject-on-commit-after-failed-commit"],
        )?;
        c.wait_event(
            "the hold after the failed commit",
            0,
            LONG,
            |e| matches!(e, Event::Hold { point, .. } if point == "after_failed_commit"),
        )?;
        rm7b::require_streaming(c)?;
        let split = shot.expect_after_cut;
        let mut seen = 0;
        for i in 0..c.cfg.replicas.len() {
            let l = c.wait_link(i, "an ACK above the split LSN", 0, rm7b::SOON, |l| {
                l.kind == "ack" && l.u64("v").is_some_and(|v| v > split)
            })?;
            seen = seen.max(l.u64("v").unwrap_or(0));
        }
        c.phases.push(format!(
            "ACK {seen} > the split LSN {split} on the wire after the failed commit"
        ));
        c.power_cut(Target::Primary)?;
        for i in 0..c.cfg.replicas.len() {
            c.stop_replica(i)?;
        }
        Ok(c.validate(false))
    });
    expect_fail(&o, 2, "> the primary's durable_lsn");
}
