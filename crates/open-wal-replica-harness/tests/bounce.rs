//! Run A — the bounce matrix (kickoff I; replica spec §15.8), and negative
//! control N5.
//!
//! One primary, one ordinary replica (`r0`), one archive replica (`a1`),
//! `max_lag: None`. Target {primary, replica, archive} × fault {SIGTERM,
//! SIGKILL, pause} × phase {streaming, mid catch-up, cutover storm}. Each
//! cell: reach the phase (observed, never assumed), inject, restart, heal,
//! quiesce, validate. The cells run serially in one test.
//!
//! `RM7A_CELL=<substring>` runs only the cells whose name contains it (e.g.
//! `RM7A_CELL=primary-sigkill-streaming`); `RM7A_SEED` changes the seed.

mod common;

use std::time::{Duration, Instant};

use open_wal_replica_harness::driver::{Cluster, ClusterConfig, Fault, Outcome, Step, Target, run};
use open_wal_replica_harness::proc::now_ms;
use open_wal_replica_harness::validate::{Report, Verdict};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Streaming,
    CatchUp,
    Storm,
}

const BACKLOG: u64 = 800;
const WARMUP: u64 = 400;

fn config(name: &str, seed: u64, phase: Phase) -> ClusterConfig {
    let mut cfg = ClusterConfig::standard(name, &common::root(name), seed);
    match phase {
        Phase::Streaming => {}
        // A ring far smaller than the backlog, and chunks small enough that
        // the episode lasts well over a second: about 200 polls per second,
        // 6 records each, against 800 appended per second.
        Phase::CatchUp => {
            cfg.primary.ring_slots = 32;
            cfg.primary.chunk_records = 6;
        }
        // A ring smaller than one batch: every commit evicts every replica.
        Phase::Storm => cfg.primary.ring_slots = 4,
    }
    cfg
}

/// Inject `fault` on `target`; returns the wall-clock time of the fault.
fn inject(c: &mut Cluster, target: Target, fault: Fault) -> Step<u64> {
    match (target, fault) {
        (_, Fault::Pause) => {
            let d = c.pause_for(target);
            c.pause(target, d)
        }
        (Target::Primary, Fault::Sigkill) => c.kill_primary(),
        (Target::Primary, Fault::Sigterm) => {
            let t = now_ms();
            let code = c.stop_primary()?;
            if code != 0 {
                return Err(open_wal_replica_harness::driver::Stop::Harness(format!(
                    "the primary exited with code {code} on SIGTERM"
                )));
            }
            Ok(t)
        }
        (Target::Replica(i), Fault::Sigkill) => {
            let t = now_ms();
            c.kill_replica(i)?;
            Ok(t)
        }
        (Target::Replica(i), Fault::Sigterm) => {
            let t = now_ms();
            let code = c.stop_replica(i)?;
            if code != 0 {
                return Err(open_wal_replica_harness::driver::Stop::Harness(format!(
                    "replica {i} exited with code {code} on SIGTERM"
                )));
            }
            Ok(t)
        }
    }
}

fn restart(c: &mut Cluster, target: Target, fault: Fault) -> Step<()> {
    match (target, fault) {
        (_, Fault::Pause) => Ok(()),
        (Target::Primary, _) => c.start_primary(&[]),
        (Target::Replica(i), _) => c.start_replica(i, &[]),
    }
}

fn body(c: &mut Cluster, target: Target, fault: Fault, phase: Phase) -> Step<Report> {
    c.start_replica(0, &[])?;
    c.start_replica(1, &[])?;
    c.start_primary(&[])?;
    // The replica the phase is observed on: the target, or the ordinary
    // replica when the target is the primary.
    let subject = match target {
        Target::Replica(i) => i,
        Target::Primary => 0,
    };
    let primary_killed = target == Target::Primary && fault != Fault::Pause;
    // Some history first: a few segments, a checkpoint or two.
    c.wait_durable(WARMUP)?;
    match phase {
        Phase::Streaming => {
            c.phase_streaming(subject)?;
            inject(c, target, fault)?;
        }
        Phase::CatchUp => {
            c.reach_catch_up(subject, BACKLOG)?;
            let t = inject(c, target, fault)?;
            c.confirm_catch_up(subject, t, primary_killed)?;
        }
        Phase::Storm => {
            c.phase_storm(subject, 5, Duration::from_secs(2))?;
            inject(c, target, fault)?;
        }
    }
    c.refresh();
    let before = c.last_status().expect("a status line").clone();
    restart(c, target, fault)?;
    c.wait_recovered(&before, WARMUP)?;
    c.finish()
}

fn cell_name(target: Target, fault: Fault, phase: Phase) -> String {
    let t = match target {
        Target::Primary => "primary",
        Target::Replica(0) => "replica",
        Target::Replica(_) => "archive",
    };
    format!("bounce-{t}-{fault:?}-{phase:?}").to_lowercase()
}

fn run_cell(target: Target, fault: Fault, phase: Phase, seed: u64) -> Outcome {
    let name = cell_name(target, fault, phase);
    run(&common::bins(), config(&name, seed, phase), |c| {
        body(c, target, fault, phase)
    })
}

#[test]
fn bounce_matrix() {
    let _g = common::serial();
    let filter = std::env::var("RM7A_CELL").unwrap_or_default();
    let t0 = Instant::now();
    let mut results = Vec::new();
    let mut k = 0u64;
    for target in [Target::Primary, Target::Replica(0), Target::Replica(1)] {
        for fault in [Fault::Sigterm, Fault::Sigkill, Fault::Pause] {
            for phase in [Phase::Streaming, Phase::CatchUp, Phase::Storm] {
                k += 1;
                if !cell_name(target, fault, phase).contains(&filter) {
                    continue;
                }
                let o = run_cell(target, fault, phase, common::base_seed() + k);
                if o.verdict == Verdict::Pass {
                    o.cleanup();
                }
                results.push(o);
            }
        }
    }
    assert!(!results.is_empty(), "RM7A_CELL={filter} matches no cell");
    println!(
        "bounce matrix: {} cells in {:.1?}",
        results.len(),
        t0.elapsed()
    );
    for o in &results {
        println!(
            "  {:<40} {:<13} {:>6.2?}  phases {:?}",
            o.name,
            o.verdict.to_string(),
            o.elapsed,
            o.phases
        );
    }
    let bad: Vec<String> = results
        .iter()
        .filter(|o| o.verdict != Verdict::Pass)
        .map(|o| format!("{}: {} ({})", o.name, o.verdict, o.reason))
        .collect();
    assert!(bad.is_empty(), "non-PASS cells:\n{}", bad.join("\n"));
    // Anti-vacuity: every cell names the phase it observed.
    for o in &results {
        assert!(!o.phases.is_empty(), "{}: no phase recorded", o.name);
    }
}

/// N5 — phase detection. A catch-up cell whose ring holds the whole backlog,
/// with no primary restart: no catch-up happens, so the cell must be
/// INCONCLUSIVE, not PASS.
#[test]
fn n5_a_phase_that_did_not_happen_is_inconclusive() {
    let _g = common::serial();
    let name = "n5-catch-up-that-never-happens";
    let mut cfg = config(name, common::base_seed() + 500, Phase::CatchUp);
    cfg.primary.ring_slots = 1 << 16;
    let o = run(&common::bins(), cfg, |c| {
        body(c, Target::Replica(0), Fault::Sigkill, Phase::CatchUp)
    });
    assert_eq!(
        o.verdict,
        Verdict::Inconclusive,
        "N5: a catch-up that never happened must be INCONCLUSIVE:\n{}",
        o.describe()
    );
    assert!(o.reason.contains("mid_catch_up"), "reason: {}", o.reason);
    // The triage validation ran (a deadline can hide a real bug) and did not
    // fail; the cell is still INCONCLUSIVE, never PASS.
    assert_eq!(o.triage, Some(Verdict::Pass), "{}", o.describe());
    assert!(o.report.is_none());
    o.cleanup();
}
