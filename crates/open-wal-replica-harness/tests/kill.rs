//! Run B — the SIGKILL matrices (kickoff I; replica spec §15.5).
//!
//! - Primary: every `--die-at` point at an early and a late count; 30 seeded
//!   random-time SIGKILLs while streaming ("mid-send"); 30 while it
//!   checkpoints a log of many small segments ("mid checkpoint").
//! - Replica: `on_durable` at an early and a late count; 30 seeded
//!   random-time SIGKILLs while streaming and 30 while catching up.
//!
//! "Before / after append" and "mid-commit" on the replica are reached
//! statistically by the random kills, not by a hook: those points are inside
//! `Receiver`, and RM7a adds no hook to `src/`.
//!
//! Every run ends healed and quiesced and is validated once: the validator
//! covers the whole history (every incarnation in the ledger, every session
//! in the proxy files), and a replica never truncates, so a divergence at any
//! kill is still there at the end.

mod common;

use std::time::Duration;

use common::{expect_pass, start_all, status};
use open_wal::WalConfig;
use open_wal_replica_harness::driver::{ClusterConfig, Event, LONG, Rng, Stop, random_delay, run};
use open_wal_replica_harness::proc::now_ms;
use open_wal_replica_harness::validate::Verdict;

const KILLS: usize = 30;

fn cfg(name: &str, k: u64) -> ClusterConfig {
    ClusterConfig::standard(name, &common::root(name), common::base_seed() + 1000 + k)
}

#[test]
fn b_primary_dies_at_every_point_early_and_late() {
    let _g = common::serial();
    let mut bad = Vec::new();
    let mut k = 0;
    for point in [
        "after_append",
        "after_commit_before_ledger",
        "after_ledger_before_on_commit",
        "after_on_commit",
        "at_cutover",
    ] {
        for n in [2u64, 45] {
            k += 1;
            let name = format!("kill-primary-{point}-{n}");
            let mut cfg = cfg(&name, k);
            if point == "at_cutover" {
                // Cutovers need catch-ups: a ring smaller than one batch.
                cfg.primary.ring_slots = 4;
            }
            let at = format!("{point}:{n}");
            let o = run(&common::bins(), cfg, |c| {
                start_all(c, &["--die-at", &at])?;
                let code = c.wait_primary_exit(LONG)?;
                if code != -1 {
                    return Err(Stop::Inconclusive(format!(
                        "the primary exited with code {code} instead of dying at {at}"
                    )));
                }
                c.phases.push(format!("primary died at {at} (SIGABRT)"));
                let before = status(c)?;
                c.start_primary(&[])?;
                c.wait_recovered(&before, 300)?;
                c.finish()
            });
            if o.verdict == Verdict::Pass {
                o.cleanup();
            } else {
                bad.push(format!("{}: {} ({})", o.name, o.verdict, o.reason));
            }
        }
    }
    assert!(bad.is_empty(), "non-PASS runs:\n{}", bad.join("\n"));
}

#[test]
fn b_primary_random_kills_while_streaming() {
    let _g = common::serial();
    let name = "kill-primary-random-streaming";
    let cfg = cfg(name, 20);
    let seed = cfg.seed;
    let o = run(&common::bins(), cfg, |c| {
        let mut rng = Rng(seed);
        start_all(c, &[])?;
        for round in 0..KILLS {
            c.phase_streaming(round % 2)?;
            random_delay(&mut rng, 30);
            c.kill_primary()?;
            c.start_primary(&[])?;
        }
        c.notes.push(format!(
            "{KILLS} random-time SIGKILLs of the primary, each with a replica observed Streaming"
        ));
        let before = status(c)?;
        c.wait_recovered(&before, 300)?;
        c.finish()
    });
    expect_pass(&o);
}

#[test]
fn b_primary_random_kills_while_checkpointing() {
    let _g = common::serial();
    let name = "kill-primary-random-checkpoint";
    let mut cfg = cfg(name, 21);
    // Many small segments (about 11 records each) and a checkpoint every 40
    // commits: each checkpoint unlinks a few dozen segments.
    cfg.wal = WalConfig {
        segment_size: 2048,
        max_record_size: 256,
    };
    cfg.primary.batch_interval_ms = 5;
    cfg.primary.checkpoint_every = 40;
    let period = cfg.primary.batch_interval_ms * cfg.primary.checkpoint_every;
    let seed = cfg.seed;
    let o = run(&common::bins(), cfg, |c| {
        let mut rng = Rng(seed);
        start_all(c, &[])?;
        let mut moved = 0usize;
        for _ in 0..KILLS {
            // Aim at the next checkpoint: one period after the last one seen,
            // give or take a seeded few milliseconds.
            let from = c.mark();
            let inc = c.incarnation;
            let mut base = None;
            let seen = c.wait_status("a checkpoint that advanced oldest_lsn", from, LONG, |s| {
                if s.inc != inc {
                    return false;
                }
                let (c0, o0) = *base.get_or_insert((s.checkpoints, s.oldest));
                s.checkpoints > c0 && s.oldest > o0
            })?;
            let target = seen.t + period - 4 + rng.below(9);
            let now = now_ms();
            if target > now {
                // The time of a seeded random-time fault, not synchronization.
                std::thread::sleep(Duration::from_millis(target - now));
            }
            c.kill_primary()?;
            let last_oldest = status(c)?.oldest;
            c.start_primary(&[])?;
            // Coverage only: did recovery find the log shorter at the front
            // than the dead incarnation last reported? Then the kill landed
            // inside a checkpoint, or right after one.
            let inc = c.incarnation;
            let recovered = c.events.iter().rev().find_map(|e| match e {
                Event::Start { inc: k, oldest } if *k == inc => Some(*oldest),
                _ => None,
            });
            if recovered.is_some_and(|o| o > last_oldest) {
                moved += 1;
            }
        }
        c.phases
            .push(format!("{KILLS} SIGKILLs aimed at a checkpoint"));
        c.notes.push(format!(
            "{moved} of {KILLS} kills landed inside or right after a checkpoint (recovered oldest_lsn above the last reported one)"
        ));
        let before = status(c)?;
        c.wait_recovered(&before, 300)?;
        c.finish()
    });
    expect_pass(&o);
    println!("mid-checkpoint coverage: {:?}", o.notes);
}

#[test]
fn b_replica_dies_in_on_durable_early_and_late() {
    let _g = common::serial();
    for (k, n) in [1u64, 80].into_iter().enumerate() {
        let name = format!("kill-replica-on_durable-{n}");
        let at = format!("on_durable:{n}");
        let o = run(&common::bins(), cfg(&name, 30 + k as u64), |c| {
            c.start_replica(0, &["--die-at", &at])?;
            c.start_replica(1, &[])?;
            c.start_primary(&[])?;
            let code = c.wait_replica_exit(0, LONG)?;
            if code != -1 {
                return Err(Stop::Inconclusive(format!(
                    "the replica exited with code {code} instead of dying at {at}"
                )));
            }
            c.phases.push(format!("replica died at {at} (SIGABRT)"));
            let before = status(c)?;
            c.start_replica(0, &[])?;
            c.wait_recovered(&before, 300)?;
            c.finish()
        });
        expect_pass(&o);
    }
}

#[test]
fn b_replica_random_kills_while_streaming() {
    let _g = common::serial();
    let name = "kill-replica-random-streaming";
    let cfg = cfg(name, 40);
    let seed = cfg.seed;
    let o = run(&common::bins(), cfg, |c| {
        let mut rng = Rng(seed);
        start_all(c, &[])?;
        for round in 0..KILLS {
            let i = round % 2;
            c.phase_streaming(i)?;
            random_delay(&mut rng, 30);
            c.kill_replica(i)?;
            c.start_replica(i, &[])?;
        }
        c.notes.push(format!(
            "{KILLS} random-time SIGKILLs of a replica observed Streaming"
        ));
        let before = status(c)?;
        c.wait_recovered(&before, 300)?;
        c.finish()
    });
    expect_pass(&o);
}

#[test]
fn b_replica_random_kills_while_catching_up() {
    let _g = common::serial();
    let name = "kill-replica-random-catchup";
    let mut cfg = cfg(name, 41);
    cfg.primary.ring_slots = 32;
    cfg.primary.chunk_records = 6;
    let seed = cfg.seed;
    let o = run(&common::bins(), cfg, |c| {
        let mut rng = Rng(seed);
        start_all(c, &[])?;
        c.phase_streaming(0)?;
        c.phase_streaming(1)?;
        let mut observed = 0;
        let mut attempts = 0;
        while observed < KILLS {
            attempts += 1;
            if attempts > 2 * KILLS {
                return Err(Stop::Inconclusive(format!(
                    "only {observed} of {attempts} kills landed in a catch-up"
                )));
            }
            let i = attempts % 2;
            if c.replica_running(i) {
                c.kill_replica(i)?;
            }
            // Down until it is further behind than the ring holds.
            let from = c.mark();
            c.wait_status("a backlog behind the dead replica", from, LONG, |s| {
                s.durable.saturating_sub(s.replicas[i].acked) >= 300
            })?;
            let from = c.mark();
            c.start_replica(i, &[])?;
            c.wait_status("CatchingUp after the restart", from, LONG, |s| {
                s.replicas[i].status == "CatchingUp"
            })?;
            random_delay(&mut rng, 80);
            let t = now_ms();
            c.kill_replica(i)?;
            c.refresh();
            if c.status_at(t)
                .is_some_and(|s| s.replicas[i].status == "CatchingUp")
            {
                observed += 1;
            }
        }
        c.phases.push(format!(
            "{observed} SIGKILLs with the replica CatchingUp in the last status line before the kill ({attempts} attempts)"
        ));
        for i in 0..2 {
            if !c.replica_running(i) {
                c.start_replica(i, &[])?;
            }
        }
        let before = status(c)?;
        c.wait_recovered(&before, 300)?;
        c.finish()
    });
    expect_pass(&o);
}
