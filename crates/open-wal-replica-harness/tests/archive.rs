//! Run E — an archive replica under a lag policy (kickoff I; replica spec
//! §11.1) — and its negative control N3.
//!
//! `max_lag: Some(m)`. The archive is seen, then partitioned (no primary
//! restart). The driver waits until the archive is more than `m` behind and
//! several segments have rolled, and until the primary has checkpointed in
//! that state; then it heals.
//!
//! - **E** (archive in `pinned`): the archive is served again, never told
//!   `RESEED_REQUIRED`, and passes rule 4.
//! - **N3** (archive not pinned): the validator must FAIL on rule 6
//!   (`RESEED_REQUIRED`) and rule 4.

mod common;

use common::{expect_pass, start_all};
use open_wal_replica_harness::driver::{Cluster, ClusterConfig, LONG, Step, Stop, run};
use open_wal_replica_harness::exit;
use open_wal_replica_harness::validate::{Report, Verdict};

const MAX_LAG: u64 = 200;
const ARCHIVE: usize = 1;

fn cfg(name: &str, k: u64, pinned: bool) -> ClusterConfig {
    let mut cfg =
        ClusterConfig::standard(name, &common::root(name), common::base_seed() + 3000 + k);
    cfg.primary.max_lag = Some(MAX_LAG);
    cfg.primary.checkpoint_every = 10;
    if pinned {
        cfg.primary.pinned = vec![ARCHIVE];
    }
    cfg
}

/// Up to the heal. Anti-vacuity: the status file must show a checkpoint
/// while the archive was partitioned and beyond the lag.
fn partition_and_checkpoint(c: &mut Cluster, stranded: bool) -> Step<()> {
    start_all(c, &[])?;
    c.phase_streaming(ARCHIVE)?; // the archive is seen
    c.wait_durable(300)?;
    c.step("partition the archive");
    c.proxies[ARCHIVE].partition();
    let from = c.mark();
    // More than `m` behind, and several segments (about 230 records each)
    // rolled since.
    let s1 = c.wait_status("the archive beyond the lag", from, LONG, |s| {
        s.replicas[ARCHIVE].status == "Connecting"
            && s.durable.saturating_sub(s.replicas[ARCHIVE].acked) > MAX_LAG + 1200
    })?;
    let from = c.mark();
    let s2 = c.wait_status("a checkpoint beyond the lag", from, LONG, |s| {
        s.checkpoints >= s1.checkpoints + 2
            && s.replicas[ARCHIVE].status == "Connecting"
            && s.durable.saturating_sub(s.replicas[ARCHIVE].acked) > MAX_LAG
    })?;
    c.phases.push(format!(
        "checkpoints {} -> {} while the archive was partitioned and {} behind (max_lag {MAX_LAG})",
        s1.checkpoints,
        s2.checkpoints,
        s2.durable - s2.replicas[ARCHIVE].acked
    ));
    if stranded {
        // N3's anti-vacuity: the log really was checkpointed past the archive.
        let from = c.mark().saturating_sub(1);
        let s3 = c.wait_status("oldest > acked[archive] + 1", from, LONG, |s| {
            s.oldest > s.replicas[ARCHIVE].acked + 1
        })?;
        c.phases.push(format!(
            "oldest_lsn {} > acked[archive] + 1 = {} before the heal",
            s3.oldest,
            s3.replicas[ARCHIVE].acked + 1
        ));
    }
    c.step("heal the archive");
    Ok(())
}

#[test]
fn e_a_pinned_archive_survives_a_lag_policy() {
    let _g = common::serial();
    let o = run(&common::bins(), cfg("archive-pinned", 1, true), |c| {
        partition_and_checkpoint(c, false)?;
        let mark = c.link_mark(ARCHIVE);
        c.proxies[ARCHIVE].heal();
        let l = c.wait_link(
            ARCHIVE,
            "the archive's first answer after the heal",
            mark,
            LONG,
            |l| l.kind == "serving" || l.kind == "reseed",
        )?;
        c.phases.push(format!(
            "after the heal the archive was answered '{}'",
            l.kind
        ));
        if l.kind == "reseed" {
            // A stranded archive cannot converge: validate what is there
            // (rules 4 and 6 fail) rather than wait for a deadline.
            c.kill_all();
            return Ok(c.validate(false));
        }
        c.finish()
    });
    expect_pass(&o);
    assert!(
        o.phases.iter().any(|p| p.contains("answered 'serving'")),
        "{:?}",
        o.phases
    );
}

/// N3: the same run with the archive left out of `pinned`.
#[test]
fn n3_an_unpinned_archive_is_stranded_and_the_validator_fails() {
    let _g = common::serial();
    let o = run(
        &common::bins(),
        cfg("n3-archive-not-pinned", 2, false),
        |c| {
            partition_and_checkpoint(c, true)?;
            let mark = c.link_mark(ARCHIVE);
            c.proxies[ARCHIVE].heal();
            c.wait_link(
                ARCHIVE,
                "RESEED_REQUIRED for the archive",
                mark,
                LONG,
                |l| l.kind == "reseed",
            )?;
            let code = c.wait_replica_exit(ARCHIVE, LONG)?;
            if code != exit::REPLICA_RESEED {
                return Err(Stop::Harness(format!(
                    "the archive exited with code {code}, expected {} (told to re-seed)",
                    exit::REPLICA_RESEED
                )));
            }
            c.phases.push(
                "the archive was answered RESEED_REQUIRED and exited 'told to re-seed'".into(),
            );
            let d = c.quiesce()?;
            c.wait_acked(0, d, LONG)?;
            c.stop_all()?;
            // Not validated as a quiesced run: the archive cannot converge, and
            // the control is about rules 4 and 6, not rule 5.
            let report: Report = c.validate(false);
            Ok(report)
        },
    );
    assert_eq!(o.verdict, Verdict::Fail, "N3 must FAIL:\n{}", o.describe());
    assert_eq!(
        o.failed_rules(),
        [4, 6],
        "N3 must fail rules 4 and 6:\n{}",
        o.describe()
    );
    assert_eq!(
        o.phases.len(),
        4,
        "N3: every anti-vacuity phase observed: {:?}",
        o.phases
    );
    o.cleanup();
}
