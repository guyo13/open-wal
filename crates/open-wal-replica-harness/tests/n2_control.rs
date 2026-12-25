//! The normal-build side of N2: the `inject_ack_before_commit` feature is
//! off, and the very scenario N2 runs (a replica with a huge `batch_records`
//! and a 250 ms `batch_interval`, SIGKILLed while streaming) passes — no ACK
//! is ever above the replica's recovered `durable_lsn`.
#![cfg(not(feature = "inject_ack_before_commit"))]

mod common;

#[test]
fn n2_control_the_feature_is_off_and_the_scenario_passes() {
    let _g = common::serial();
    // The negative-control feature must be off in a normal build (checked at
    // compile time; the scenario below is the behavioural half).
    const { assert!(!cfg!(feature = "inject_ack_before_commit")) };
    for k in 0..5u64 {
        let o = common::ack_before_commit_trial(
            &format!("n2-control-{k}"),
            common::base_seed() + 5000 + k,
        );
        common::expect_pass(&o);
    }
}
