//! RM6 — the replica model / oracle test (§15.4 of
//! `docs/replica_design_v1.md`; kickoff H).
//!
//! Three things drive the shared, proptest-free executor in `mod model`
//! (see its header for the system under test, the oracle and the crash
//! model — the process-crash state machine, **not** SIGKILL or power loss):
//!
//! - **`model_random_scripts`** — proptest-generated op-scripts (≤ 40 ops).
//!   24 cases per PR; `PROPTEST_CASES` overrides it (the scheduled
//!   `replica-model.yml` workflow runs 2,000). Shrinking is on: a failure
//!   prints a minimal `Vec<Op>`.
//! - **Directed scripts** — one hand-written script per mechanism, each
//!   asserting that its own [`Coverage`] counter is non-zero, so a mechanism
//!   that silently stopped firing is a test failure. These are also the
//!   scripts the kickoff's mutation rows are shown failing on.
//! - **`model_corpus_covers_every_mechanism`** — a fixed-seed run of the same
//!   generator: every counter must be non-zero across the corpus and no-ops
//!   must stay under half of all ops (the generator itself is not vacuous).
#![cfg(not(loom))]

mod common;
mod model;

use std::time::Instant;

use model::{Coverage, ModelConfig, Op, Pick, REPLICAS, run};
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};

// ===========================================================================
// The generator
// ===========================================================================

/// Lengths biased to the boundaries: 0, 1, 8 (alignment), `max_record_size`.
fn len_strategy(max: usize) -> impl Strategy<Value = usize> {
    prop_oneof![
        1 => Just(0usize),
        1 => Just(1usize),
        1 => Just(8usize),
        1 => Just(max),
        3 => 0..=max,
    ]
}

fn pick_strategy() -> impl Strategy<Value = Pick> {
    prop_oneof![
        2 => Just(Pick::Lowest),
        2 => Just(Pick::Highest),
        3 => any::<u16>().prop_map(Pick::At),
    ]
}

/// Weighted ops. No `Wait` and no `ExpectFullBound` (directed scripts only).
fn op_strategy(max: usize) -> impl Strategy<Value = Op> {
    prop_oneof![
        7 => len_strategy(max).prop_map(Op::Append),
        6 => Just(Op::Commit),
        2 => Just(Op::Poll),
        // More records than the 8-slot ring holds.
        3 => (9usize..=24).prop_map(Op::Burst),
        3 => (0u64..=4, prop_oneof![3 => Just(0u64), 2 => 0u64..=6])
            .prop_map(|(m, b)| Op::CheckpointBounded(m, b)),
        2 => (0u64..=12).prop_map(Op::CheckpointRaw),
        1 => Just(Op::PrimaryCrash),
        2 => (0..REPLICAS).prop_map(Op::ReplicaRestart),
        2 => (0..REPLICAS).prop_map(Op::Partition),
        2 => (0..REPLICAS).prop_map(Op::Heal),
        2 => ((0..REPLICAS), pick_strategy()).prop_map(|(i, p)| Op::Reseed(i, p)),
        5 => Just(Op::Settle),
    ]
}

fn script_strategy() -> impl Strategy<Value = Vec<Op>> {
    let max = ModelConfig::small().wal.max_record_size as usize;
    prop::collection::vec(op_strategy(max), 1..=40)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    /// §15.4: a random program against the real primary + two real replicas;
    /// the executor panics on any oracle breach.
    #[test]
    fn model_random_scripts(ops in script_strategy()) {
        run(&ModelConfig::small(), &ops);
    }
}

// ===========================================================================
// The corpus coverage test
// ===========================================================================

/// A fixed-seed run of the generator. Every mechanism must fire somewhere in
/// the corpus, and no-ops must be under half of all ops. `MODEL_CORPUS`
/// overrides the script count (default 300).
#[test]
fn model_corpus_covers_every_mechanism() {
    let n: usize = std::env::var("MODEL_CORPUS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let mut runner = TestRunner::new_with_rng(
        Config::default(),
        TestRng::from_seed(RngAlgorithm::ChaCha, &[0x52; 32]),
    );
    let strategy = script_strategy();
    let cfg = ModelConfig::small();
    let mut total = Coverage::default();
    let t0 = Instant::now();
    for _ in 0..n {
        let ops = strategy.new_tree(&mut runner).unwrap().current();
        total.add(&run(&cfg, &ops));
    }
    eprintln!(
        "model corpus: {n} scripts in {:.1?}: {:?}",
        t0.elapsed(),
        total.counters()
    );
    for (name, v) in total.counters() {
        assert!(v > 0, "the corpus never exercised `{name}`: {total:?}");
    }
    // No-ops (precondition false) and idle ops (a `Commit` with nothing
    // staged, a `Settle` already satisfied) together.
    let dead = total.noops + total.idle;
    eprintln!(
        "model corpus: {} no-ops + {} idle of {} ops ({:.0}%)",
        total.noops,
        total.idle,
        total.ops,
        100.0 * dead as f64 / total.ops as f64
    );
    assert!(
        dead * 2 < total.ops,
        "no-ops ({}) and idle ops ({}) are half or more of {} ops: the generator is mostly idle",
        total.noops,
        total.idle,
        total.ops
    );
}

// ===========================================================================
// Directed scripts: one per mechanism, each asserting its own counter
// ===========================================================================

use Op::{
    Append, Burst, CheckpointBounded, CheckpointRaw, Commit, ExpectFullBound, Heal, Partition,
    Poll, PrimaryCrash, ReplicaRestart, Reseed, Settle, Wait,
};

/// One 8-byte record.
const A: Op = Append(8);

fn directed(ops: &[Op]) -> Coverage {
    run(&ModelConfig::small(), ops)
}

/// Pure ring streaming: a session delivers records with no catch-up episode.
#[test]
fn d01_ring_streaming() {
    let c = directed(&[A, Commit, Settle, A, A, Commit, Settle]);
    assert!(c.ring_only_sessions > 0, "{c:?}");
}

/// A burst larger than the ring overflows a streaming replica, which is then
/// served from the log **inside its session**.
#[test]
fn d02_ring_overflow_falls_back_in_session() {
    let c = directed(&[A, Commit, Settle, Burst(20), Settle, A, Commit, Settle]);
    assert!(c.in_session_catchups > 0, "{c:?}");
}

/// A replica stranded by a raw checkpoint is answered `RESEED_REQUIRED` (R6),
/// re-seeded above its log (set aside), and served from `s + 1`.
/// Mutation rows 4 and 8.
#[test]
fn d03_stranded_replica_is_reseeded_and_its_log_set_aside() {
    let c = directed(&[
        A,
        Commit,
        Settle,
        Partition(1),
        Burst(20),
        Burst(20),
        Settle, // replica 0 only
        CheckpointRaw(0),
        Heal(1),
        Settle,
        Reseed(1, Pick::Highest),
        A,
        Commit,
        Settle,
    ]);
    assert!(c.reseed_required_answers > 0, "{c:?}");
    assert!(c.set_asides > 0, "{c:?}");
    assert!(c.reseeds_served > 0, "{c:?}");
}

/// A re-seed at an LSN the replica already has keeps its log.
#[test]
fn d04_reseed_at_or_below_durable_keeps_the_log() {
    let c = directed(&[
        A,
        Commit,
        Settle,
        Reseed(0, Pick::Lowest),
        A,
        Commit,
        Settle,
    ]);
    assert!(c.reseeds_kept_log > 0, "{c:?}");
    assert!(c.reseeds_served > 0, "{c:?}");
}

/// Re-seeding exactly at `s = oldest − 1` (the R6 boundary: `d + 1 ==
/// oldest` is served). Mutation row 5.
#[test]
fn d05_reseed_at_the_retention_boundary_is_served() {
    let c = directed(&[
        A,
        Commit,
        Settle,
        Partition(1),
        Burst(20),
        Burst(20),
        Settle, // replica 0 only
        CheckpointRaw(0),
        Reseed(1, Pick::Lowest),
        Heal(1),
        A,
        Commit,
        Settle,
    ]);
    assert!(c.set_asides > 0, "{c:?}");
    assert!(c.reseeds_served > 0, "{c:?}");
    assert_eq!(c.reseed_required_answers, 0, "{c:?}");
}

/// A primary crash loses staged records; their LSNs are then committed with
/// different bytes, and the replicas hold the committed ones.
#[test]
fn d06_primary_crash_loses_staged_records_only() {
    let c = directed(&[A, Commit, Settle, A, A, PrimaryCrash, A, Commit, Settle]);
    assert!(c.crashes_lost_rewritten > 0, "{c:?}");
}

/// A replica restart in the middle of a live session.
#[test]
fn d07_replica_restart_with_a_live_session() {
    let c = directed(&[A, Commit, Settle, ReplicaRestart(0), A, Commit, Settle]);
    assert!(c.restarts_with_live_session > 0, "{c:?}");
}

/// A partition, then a heal: the session resumes.
#[test]
fn d08_partition_and_heal() {
    let c = directed(&[A, Commit, Settle, Partition(0), A, Commit, Heal(0), Settle]);
    assert!(c.heals_resumed > 0, "{c:?}");
}

/// With both replicas converged and no hold, the bound is exactly
/// `durable − margin` with both lists empty (a bound that always returned 0
/// would not pass), and a bounded checkpoint then advances `oldest_lsn`.
#[test]
fn d09_bounded_checkpoint_with_converged_replicas() {
    let c = directed(&[
        Burst(20),
        Burst(20),
        Settle,
        ExpectFullBound(3),
        ExpectFullBound(0),
        CheckpointBounded(0, 0),
        A,
        Commit,
        Settle,
    ]);
    assert!(c.bounded_ckpt_advanced > 0, "{c:?}");
}

/// A re-seed hold pins the bounded checkpoint at `s` while the re-seeded
/// replica is unreachable. Mutation row 9.
#[test]
fn d10_reseed_hold_pins_the_bounded_checkpoint() {
    let c = directed(&[
        A,
        Commit,
        Settle,
        Partition(1),
        Burst(20),
        Burst(20),
        Settle, // replica 0 only
        CheckpointRaw(0),
        Heal(1),
        Settle, // replica 1 is answered RESEED_REQUIRED
        Partition(1),
        Reseed(1, Pick::Highest),
        Burst(20),
        Burst(20),
        Settle, // replica 0 only
        Wait(50),
        Poll,
        CheckpointBounded(0, 0),
        Heal(1),
        Settle,
    ]);
    assert!(c.bounded_ckpt_with_hold > 0, "{c:?}");
    assert!(c.reseed_required_answers > 0, "{c:?}");
}

/// A stranded replica that has not been re-seeded is given up by the bound
/// **and named**: `unprotected` lists it, and the other replica alone decides
/// `up_to`. Review row R3.
#[test]
fn d17_stranded_replica_is_reported_unprotected() {
    let c = directed(&[
        A,
        Commit,
        Settle,
        Partition(1),
        Burst(20),
        Burst(20),
        Settle, // replica 0 only
        CheckpointRaw(0),
        Heal(1),
        Settle, // replica 1 is answered RESEED_REQUIRED and goes down
        Burst(20),
        Settle,
        Wait(50),
        Poll,
        CheckpointBounded(0, 0),
        A,
        Commit,
        Settle,
    ]);
    assert!(c.reseed_required_answers > 0, "{c:?}");
    assert!(c.bounded_ckpt_advanced > 0, "{c:?}");
}

/// A re-seed hold is released once the re-seeded replica is served, and the
/// bound then recovers to `durable − margin`. Review row R5.
#[test]
fn d18_reseed_hold_is_released_and_the_bound_recovers() {
    let c = directed(&[
        A,
        Commit,
        Settle,
        Reseed(0, Pick::Lowest),
        Burst(20),
        Settle,
        ExpectFullBound(2),
        ExpectFullBound(0),
    ]);
    assert!(c.reseeds_served > 0, "{c:?}");
}

/// The bound never passes the snapshot LSN it was given, even when every
/// replica is far ahead of it.
#[test]
fn d19_bound_is_capped_by_the_snapshot_lsn() {
    let c = directed(&[
        Burst(20),
        Burst(20),
        Settle,
        ExpectFullBound(0),
        CheckpointBounded(0, 30),
        CheckpointBounded(3, 0),
        A,
        Commit,
        Settle,
    ]);
    assert!(c.bounded_ckpt_advanced > 0, "{c:?}");
}

/// A partitioned replica that was served before pins the bounded checkpoint
/// at what it acked. Mutation row 10.
#[test]
fn d11_absent_replica_pins_the_bounded_checkpoint() {
    let c = directed(&[
        A,
        Commit,
        Settle,
        Partition(1),
        Burst(20),
        Burst(20),
        Settle,
        Wait(50),
        Poll,
        CheckpointBounded(0, 0),
        Heal(1),
        Settle,
    ]);
    assert_eq!(c.bounded_ckpt_advanced, 0, "{c:?}");
    assert!(c.heals_resumed > 0, "{c:?}");
}

/// Ops whose precondition does not hold are counted no-ops, never errors.
#[test]
fn d12_noops_are_counted() {
    let c = directed(&[
        Heal(0),
        Partition(1),
        Partition(1),
        A,
        Commit,
        Settle,
        Heal(1),
        Heal(1),
        Settle,
    ]);
    assert_eq!(c.noops, 3, "{c:?}");
}

/// A staged record is never shipped: the replicas stay at the committed
/// watermark while it waits. Mutation rows 1a and 12.
#[test]
fn d13_a_staged_record_is_not_shipped() {
    directed(&[A, Commit, Settle, A, Wait(50), Commit, Settle]);
}

/// A staged record that a primary crash loses was never on a replica: no
/// replica is ahead of the reopened primary. Mutation row 1b.
#[test]
fn d14_a_lost_staged_record_was_never_on_a_replica() {
    directed(&[
        A,
        Commit,
        Settle,
        A,
        Wait(50),
        PrimaryCrash,
        Wait(30),
        Poll,
        Wait(30),
        Poll,
        Settle,
    ]);
}

/// Many one-record commits against a receiver that commits every record:
/// every ACK the proxy forwards is covered by the replica WAL's own tap (R4).
/// Mutation row 3 (a race: run it 20 times).
#[test]
fn d15_every_ack_is_covered_by_the_replica_wal() {
    let mut cfg = ModelConfig::small();
    cfg.batch_records = 1;
    let mut ops = vec![A, Commit, Settle];
    for _ in 0..40 {
        ops.push(A);
        ops.push(Commit);
    }
    ops.push(Settle);
    run(&cfg, &ops);
}

/// Catch-up from the log, the cutover to the ring, then live records — with
/// payloads of every boundary length. Mutation rows 6, 7, 11a and 11b.
#[test]
fn d16_log_catch_up_then_live_cutover() {
    let c = directed(&[
        A,
        Commit,
        Settle,
        Partition(1),
        Burst(20),
        Heal(1),
        Settle,
        A,
        Commit,
        Settle,
        Append(64),
        Append(1),
        Append(0),
        Commit,
        Settle,
    ]);
    assert!(c.heals_resumed > 0, "{c:?}");
}
