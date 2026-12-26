//! R-F3 — the RM6 model executor as a fuzz target (replica spec §15.4, §15.6;
//! kickoff R).
//!
//! The fuzzer's bytes decode (`src/mscript.rs`) into an op-script, which is
//! run by the **same** proptest-free executor the RM6 tests use:
//! `tests/model/mod.rs::run`, included by `#[path]` together with
//! `tests/common/mod.rs` — no copy, no change to either file. The executor
//! drives one real primary (`Wal` + `Shipper`) and two real `Receiver`s behind
//! forwarding proxies, and panics on any breach of its oracle (R1 in watermark
//! form, the wire rules and R4 at every step; R2 / R5 / R9 whenever a receiver
//! is stopped; the §11 checkpoint-bound clauses; the §10 set-aside rule). Its
//! header says exactly what is checked when.
//!
//! **Crash model: the process-crash state machine**, as in RM6. A dropped
//! primary handle loses its staged records and nothing else; no SIGKILL, no
//! power loss, no torn write. A green run here says nothing about those.
//!
//! **Slow, by construction.** One script starts three WALs, a shipper, two
//! receivers, two proxies and their threads over real loopback sockets, and
//! every script ends with a settle and a deep check. See the README for the
//! measured rate. The executor is not rewritten for speed; the per-PR smoke
//! count is small instead.
//!
//! The executor's timing-based steps (`Settle` polls until the replicas
//! converge, 20 s at most) make a heavily loaded machine a possible source of
//! a timeout that is not a defect. A crash here is triaged by re-running the
//! reproducer; one that does not reproduce on an idle machine is reported with
//! that fact, not discarded.

#![no_main]

use libfuzzer_sys::fuzz_target;
use open_wal_replica_fuzz::mscript::{self, MOp, MPick};

#[path = "../../tests/common/mod.rs"]
mod common;
#[path = "../../tests/model/mod.rs"]
mod model;

use model::{ModelConfig, Op, Pick};

fn op(m: MOp) -> Op {
    match m {
        MOp::Append(n) => Op::Append(n),
        MOp::Commit => Op::Commit,
        MOp::Poll => Op::Poll,
        MOp::Burst(n) => Op::Burst(n),
        MOp::CheckpointBounded(margin, behind) => Op::CheckpointBounded(margin, behind),
        MOp::CheckpointRaw(k) => Op::CheckpointRaw(k),
        MOp::PrimaryCrash => Op::PrimaryCrash,
        MOp::ReplicaRestart(i) => Op::ReplicaRestart(i),
        MOp::Partition(i) => Op::Partition(i),
        MOp::Heal(i) => Op::Heal(i),
        MOp::Reseed(i, p) => Op::Reseed(
            i,
            match p {
                MPick::Lowest => Pick::Lowest,
                MPick::Highest => Pick::Highest,
                MPick::At(x) => Pick::At(x),
            },
        ),
        MOp::Settle => Op::Settle,
        MOp::Wait(ms) => Op::Wait(ms),
    }
}

fuzz_target!(|data: &[u8]| {
    let cfg = ModelConfig::small();
    // The script format clamps lengths to this; a changed model config must
    // change the format with it.
    assert_eq!(cfg.wal.max_record_size as usize, mscript::MAX_LEN);
    assert_eq!(model::REPLICAS, 2);
    let ops: Vec<Op> = mscript::decode(data).into_iter().map(op).collect();
    if ops.is_empty() {
        return;
    }
    model::run(&cfg, &ops);
});
