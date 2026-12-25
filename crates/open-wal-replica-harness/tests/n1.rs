//! N1 — release on capture (kickoff I; the §15.5 headline's negative control,
//! process-crash form).
//!
//! `repl_primary --inject-release-on-capture` calls `on_commit(lsn)` right
//! after each `capture`. The primary is held at `after_append` (records
//! appended and captured, `commit` not called), the driver waits until a
//! proxy file shows an ACK ≥ the held LSN, SIGKILLs the primary and validates
//! **without restarting it**: the replica is durable past the primary
//! (rule 2). The same cell on the correct build must show no such ACK for
//! the whole wait, then PASS.

mod common;

use std::time::Duration;

use common::start_all;
use open_wal_replica_harness::driver::{ClusterConfig, Event, LONG, Outcome, Stop, run};
use open_wal_replica_harness::validate::{Report, Verdict};

const WAIT: Duration = Duration::from_secs(2);

fn cell(name: &str, k: u64, inject: bool) -> (Outcome, Option<u64>) {
    let cfg = ClusterConfig::standard(name, &common::root(name), common::base_seed() + 4000 + k);
    let mut acked_past_hold = None;
    let o = run(&common::bins(), cfg, |c| {
        let mut args = vec!["--hold-at", "after_append:60"];
        if inject {
            args.push("--inject-release-on-capture");
        }
        start_all(c, &args)?;
        let i = c.wait_event("the primary held at after_append", 0, LONG, |e| {
            matches!(e, Event::Hold { .. })
        })?;
        let Event::Hold { lsn, .. } = c.events[i] else {
            unreachable!()
        };
        // Replicas Streaming, observed: the last status line before the hold.
        let streaming = c
            .last_status()
            .is_some_and(|s| s.replicas.iter().all(|r| r.status == "Streaming"));
        if !streaming {
            return Err(Stop::Inconclusive(
                "the replicas were not Streaming when the primary was held".into(),
            ));
        }
        c.phases.push(format!(
            "held at after_append, LSN {lsn}, replicas Streaming"
        ));
        // An ACK >= the held LSN on either link, within the whole wait.
        let end = std::time::Instant::now() + WAIT;
        'wait: while std::time::Instant::now() < end {
            for link in 0..2 {
                c.refresh_link(link);
                if let Some(v) = c.link_lines[link]
                    .iter()
                    .filter(|l| l.kind == "ack")
                    .filter_map(|l| l.u64("v"))
                    .find(|v| *v >= lsn)
                {
                    acked_past_hold = Some(v);
                    break 'wait;
                }
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        match (inject, acked_past_hold) {
            (true, None) => {
                return Err(Stop::Inconclusive(format!(
                    "no ACK >= the held LSN {lsn} within {WAIT:?}"
                )));
            }
            (true, Some(v)) => c
                .phases
                .push(format!("ACK {v} >= the held LSN {lsn} on the wire")),
            (false, None) => c
                .phases
                .push(format!("no ACK >= the held LSN {lsn} for {WAIT:?}")),
            (false, Some(_)) => {}
        }
        c.kill_primary()?;
        c.stop_replica(0)?;
        c.stop_replica(1)?;
        // Validated WITHOUT restarting the primary.
        let report: Report = c.validate(false);
        Ok(report)
    });
    (o, acked_past_hold)
}

#[test]
fn n1_release_on_capture_fails_rule_2() {
    let _g = common::serial();
    let (o, acked) = cell("n1-release-on-capture", 1, true);
    assert_eq!(o.verdict, Verdict::Fail, "N1 must FAIL:\n{}", o.describe());
    assert!(acked.is_some());
    let report = o.report.as_ref().unwrap();
    assert!(
        report
            .violations(2)
            .iter()
            .any(|v| v.contains("> the primary's durable_lsn")),
        "N1 must fail rule 2 on durable_r > primary durable:\n{}",
        o.describe()
    );
    o.cleanup();
}

#[test]
fn n1_the_correct_build_ships_nothing_before_commit() {
    let _g = common::serial();
    let (o, acked) = cell("n1-correct-build", 2, false);
    assert_eq!(
        acked,
        None,
        "R1: an ACK at or past the held LSN:\n{}",
        o.describe()
    );
    common::expect_pass(&o);
}
