//! Shared by the harness's integration tests.
#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard};

use open_wal_replica_harness::driver::{Bins, Outcome};
use open_wal_replica_harness::validate::Verdict;

/// The node binaries cargo built for this test run.
pub fn bins() -> Bins {
    Bins {
        primary: PathBuf::from(env!("CARGO_BIN_EXE_repl_primary")),
        replica: PathBuf::from(env!("CARGO_BIN_EXE_repl_replica")),
    }
}

/// The run directory for `name`: `target/tmp/rm7a/<name>`. Its evidence file
/// is written next to it (`<name>.evidence.json`) and is kept.
pub fn root(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("rm7a")
        .join(name)
}

/// The base seed: `RM7A_SEED`, or a fixed default. Every run prints its own.
pub fn base_seed() -> u64 {
    std::env::var("RM7A_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x0527_A5EE_D000_0001)
}

static SERIAL: Mutex<()> = Mutex::new(());

/// Runs are serial inside a test binary: small timeouts under parallel
/// `fdatasync` load cause session churn.
pub fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// Require PASS; clean the run directory up on PASS, leave it on anything
/// else.
pub fn expect_pass(o: &Outcome) {
    assert_eq!(
        o.verdict,
        Verdict::Pass,
        "run '{}' must PASS:\n{}",
        o.name,
        o.describe()
    );
    o.cleanup();
}

use open_wal_replica_harness::driver::{
    Cluster, ClusterConfig, ReplicaSpec, Rng, Step, Stop, random_delay, run,
};
use open_wal_replica_harness::validate::Report;

/// Start every replica, then the primary.
pub fn start_all(c: &mut Cluster, primary_extra: &[&str]) -> Step<()> {
    for i in 0..c.cfg.replicas.len() {
        c.start_replica(i, &[])?;
    }
    c.start_primary(primary_extra)
}

/// The latest status line (after a refresh), or INCONCLUSIVE.
pub fn status(c: &mut Cluster) -> Step<open_wal_replica_harness::files::PrimaryStatus> {
    c.refresh();
    c.last_status()
        .cloned()
        .ok_or_else(|| Stop::Inconclusive("no status line yet".into()))
}

/// One N2 trial (also the normal-build control): a single replica with a
/// huge `batch_records` and a 250 ms `batch_interval`, SIGKILLed at a seeded
/// random time while streaming; everything else is then killed and the
/// directories validated as they are.
pub fn ack_before_commit_trial(name: &str, seed: u64) -> Outcome {
    let mut cfg = ClusterConfig::standard(name, &root(name), seed);
    let mut r = ReplicaSpec::new("r0", false);
    r.batch_records = 1_000_000;
    r.batch_interval_ms = 250;
    cfg.replicas = vec![r];
    cfg.primary.checkpoint_every = 0;
    run(&bins(), cfg, |c| {
        let mut rng = Rng(seed);
        start_all(c, &[])?;
        // Streaming, observed on the wire: an ACK well past the start.
        c.wait_link(
            0,
            "an ACK >= 50",
            0,
            open_wal_replica_harness::driver::LONG,
            |l| l.kind == "ack" && l.u64("v").is_some_and(|v| v >= 50),
        )?;
        c.phases.push("streaming(r0, ACK >= 50 on the wire)".into());
        random_delay(&mut rng, 400);
        c.kill_replica(0)?;
        c.kill_all();
        let report: Report = c.validate(false);
        Ok(report)
    })
}
