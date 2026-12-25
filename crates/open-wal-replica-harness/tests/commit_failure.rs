//! RM7b C2 and D (kickoff J), per PR, no LazyFS.
//!
//! - **C2**: a failed `fdatasync` in a split-batch commit of the primary
//!   (shim `eio`), without a power cut. Data target: the failed segment's
//!   records are in the page cache and are recovered, so the restart reports
//!   `START.durable == last`. Creation target: the records were never
//!   written, so it reports the split LSN. Both must PASS.
//! - **D**: a poisoned replica (shim `eio` on its first data sync): exactly
//!   one `ERR(Poisoned)` between `poison_armed` and `poison_done`, exit code
//!   "poisoned"; restarted without the shim it is served again and converges.

mod common;
mod rm7b;

use common::start_all;
use open_wal_replica_harness::driver::{Event, LONG, Outcome, Stop, run};
use open_wal_replica_harness::exit;
use open_wal_replica_harness::shim;
use rm7b::{SOON, check_marker, require};

fn c2(name: &str, creation: bool) -> Outcome {
    let seed = rm7b::base_seed();
    let cfg = rm7b::cfg(name, seed);
    run(&common::bins(), cfg, |c| {
        let so = rm7b::shim_so()?;
        let (_, split) = rm7b::layout(name, seed)?;
        let (target, count) = if creation {
            (split.creation_target(), 1)
        } else {
            (split.data_target(), 2)
        };
        let marker = c.path("shim.marker");
        for i in 0..c.cfg.replicas.len() {
            c.start_replica(i, &[])?;
        }
        let env = shim::env(&so, &format!("eio@{target}"), &marker);
        c.start_primary_with(&["--announce-commits"], &env)?;
        let code = c.wait_primary_exit(LONG)?;
        require(code == exit::PRIMARY_COMMIT_ERR, || {
            format!("the primary exited with code {code}, expected \"commit failed\"")
        })?;
        let m = c.wait_marker(&marker, SOON)?;
        let file = open_wal_replica_harness::layout::segment_name(split.base);
        check_marker(&m, "eio", &file, count)?;
        let (first, last) = rm7b::last_announced(c)?;
        if (first, last) != (split.first, split.last) {
            return Err(Stop::Inconclusive(format!(
                "the failed batch is {first}..={last}, the computed split is {}..={}",
                split.first, split.last
            )));
        }
        let d = c
            .events
            .iter()
            .find_map(|e| match e {
                Event::CommitErr { durable } => Some(*durable),
                _ => None,
            })
            .ok_or_else(|| Stop::Fail("no commit_err line".into()))?;
        require(d == split.split_lsn, || {
            format!(
                "commit_err durable={d}, expected the split LSN {}",
                split.split_lsn
            )
        })?;
        require(
            rm7b::log_contains(&c.path("primary.log"), "os error 5"),
            || "the primary's log does not show the errno of the failed sync (os error 5)".into(),
        )?;
        require(!rm7b::ledgered(c, first)?, || {
            format!("the failed batch {first}..={last} has a BATCH line")
        })?;
        for p in &c.proxies {
            p.drain(std::time::Duration::from_secs(5));
        }
        let top = rm7b::highest_wire_value(c);
        require(top < first, || {
            format!("a proxy file shows {top}, inside the failed batch {first}..={last}, before the restart")
        })?;
        c.phases.push(format!(
            "commit of {first}..={last} failed at {target}; commit_err durable={d}; highest wire value {top}"
        ));
        // Restart without the shim. No power cut: the page cache survives.
        c.start_primary(&[])?;
        let start = c.start_info().expect("start line").clone();
        let want = if creation { split.split_lsn } else { last };
        require(start.durable == want, || {
            format!(
                "START.durable is {} after the restart, expected {want}",
                start.durable
            )
        })?;
        c.phases.push(format!(
            "restart: START.durable={} tail={}",
            start.durable, start.tail
        ));
        let st = c.wait_durable(start.durable + 200)?;
        let _ = st;
        c.finish()
    })
}

#[test]
fn c2_a_failed_data_sync_of_a_split_batch_without_power_loss() {
    let _g = common::serial();
    common::expect_pass(&c2("c2-data", false));
}

#[test]
fn c2_a_failed_creation_sync_of_a_split_batch_without_power_loss() {
    let _g = common::serial();
    common::expect_pass(&c2("c2-creation", true));
}

#[test]
fn d_a_poisoned_replica_says_so_once_and_converges_after_a_restart() {
    let _g = common::serial();
    let name = "d-poison";
    let cfg = rm7b::cfg(name, rm7b::base_seed() + 1);
    let o = run(&common::bins(), cfg, |c| {
        let so = rm7b::shim_so()?;
        let marker = c.path("shim.marker");
        let first = rm7b::first_segment();
        c.start_replica(1, &[])?;
        c.link_marker(0, "poison_armed")?;
        let env = shim::env(&so, &format!("eio@path:{first}:2"), &marker);
        c.start_replica_with(0, &[], &env)?;
        c.start_primary(&[])?;
        let code = c.wait_replica_exit(0, LONG)?;
        require(code == exit::REPLICA_POISONED, || {
            format!("the replica exited with code {code}, expected \"poisoned\"")
        })?;
        let m = c.wait_marker(&marker, SOON)?;
        check_marker(&m, "eio", &first, 2)?;
        rm7b::poison_done(c, 0)?;
        let acked = rm7b::highest_ack(c, 0);
        let mark = c.link_mark(0);
        // Restarted without the shim: no power cut, so the failed batch is
        // in the page cache and is recovered.
        c.start_replica(0, &[])?;
        let hello = c.wait_link(0, "HELLO after the restart", mark, LONG, |l| {
            l.kind == "hello"
        })?;
        c.wait_link(0, "SERVING after the restart", mark, LONG, |l| {
            l.kind == "serving"
        })?;
        c.phases.push(format!(
            "poisoned: last ACK {acked:?}; HELLO.d after the restart {:?}; served again",
            hello.u64("d")
        ));
        c.finish()
    });
    common::expect_pass(&o);
}
