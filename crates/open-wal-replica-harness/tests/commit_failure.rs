//! RM7b C2 and D (kickoff J), per PR, no LazyFS.
//!
//! - **C2**: a failed `fdatasync` in a split-batch commit of the primary
//!   (shim `eio`), without a power cut. Data target: the failed segment's
//!   records are in the page cache and are recovered, so the restart reports
//!   `START.durable == last`. Creation target: the records were never
//!   written, so it reports the split LSN. Both must PASS.
//! - **D**: a poisoned replica (shim `eio` on a data sync of its first
//!   segment): exactly one `ERR(Poisoned)` between `poison_armed` and
//!   `poison_done`, exit code "poisoned"; restarted without the shim it is
//!   served again and converges. Without a power cut the failed batch is in
//!   the page cache and the restart recovers it.
//!
//! The same cells on LazyFS (C1, D with a power cut) are in `tests/lazyfs.rs`.

mod common;
mod rm7b;

use rm7b::Aim;

#[test]
fn c2_a_failed_data_sync_of_a_split_batch_without_power_loss() {
    let _g = common::serial();
    common::expect_pass(&rm7b::c_failed_commit("c2-data", Aim::SplitData, false));
}

#[test]
fn c2_a_failed_creation_sync_of_a_split_batch_without_power_loss() {
    let _g = common::serial();
    common::expect_pass(&rm7b::c_failed_commit(
        "c2-creation",
        Aim::SplitCreation,
        false,
    ));
}

#[test]
fn d_a_poisoned_replica_says_so_once_and_converges_after_a_restart() {
    let _g = common::serial();
    common::expect_pass(&rm7b::d_poisoned_replica("d-poison", false));
}
