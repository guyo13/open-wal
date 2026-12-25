//! N2 — ACK before commit (kickoff I). Compiled only with
//! `--features inject_ack_before_commit`, which builds `open-wal-replica`
//! with a receiver that sends `ACK{last_lsn}` right after each `append`:
//!
//! ```text
//! cargo test -p open-wal-replica-harness --features inject_ack_before_commit --test n2
//! ```
//!
//! 30 seeded SIGKILLs of a replica with a huge `batch_records` and a 250 ms
//! `batch_interval`, while streaming. The validator must FAIL rule 3 (an ACK
//! above the replica's recovered `durable_lsn`); at least 25 of the 30 must.
#![cfg(feature = "inject_ack_before_commit")]

mod common;

use open_wal_replica_harness::validate::Verdict;

#[test]
fn n2_ack_before_commit_fails_rule_3() {
    let _g = common::serial();
    let mut failed = 0;
    let mut other = Vec::new();
    let mut sample = String::new();
    for k in 0..30u64 {
        let o = common::ack_before_commit_trial(
            &format!("n2-trial-{k}"),
            common::base_seed() + 5000 + k,
        );
        if o.verdict == Verdict::Fail && o.failed_rules().contains(&3) {
            failed += 1;
            if sample.is_empty() {
                sample = o.report.as_ref().unwrap().violations(3)[0].clone();
            }
        } else {
            other.push(format!(
                "{}: {} {:?} {}",
                o.name,
                o.verdict,
                o.failed_rules(),
                o.reason
            ));
        }
        o.cleanup();
    }
    println!("N2: {failed} of 30 kills made the validator FAIL rule 3; e.g. {sample}");
    for o in &other {
        println!("N2: not a rule-3 FAIL: {o}");
    }
    assert!(failed >= 25, "N2: only {failed} of 30 kills failed rule 3");
}
