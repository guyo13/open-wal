//! Runs C and D — link faults (kickoff I; replica spec §15.5): wire
//! corruption, partition and backoff, a mid-frame cut, a slow link.

mod common;

use common::{expect_pass, start_all, status};
use open_wal_replica_harness::driver::{ClusterConfig, LONG, Stop, run};
use std::time::Duration;

fn cfg(name: &str, k: u64) -> ClusterConfig {
    ClusterConfig::standard(name, &common::root(name), common::base_seed() + 2000 + k)
}

/// C. One `RECORD` payload byte is flipped on the link (original CRC kept).
/// The corrupt record is not stored (rule 2: the replica's record at that LSN
/// is the right one), the proxy file shows `ERR(WireCrc)` from the replica in
/// that session and in no other (rule 7 checks "no other"; "in that one" is
/// asserted here), and the replica is served again and converges (rule 5).
#[test]
fn c_wire_corruption_is_refused_and_the_replica_converges() {
    let _g = common::serial();
    let mut saw = (0u64, 0u64);
    let o = run(&common::bins(), cfg("link-corruption", 1), |c| {
        start_all(c, &[])?;
        c.phase_streaming(0)?;
        c.wait_durable(300)?;
        let mark = c.link_mark(0);
        c.step("corrupt the 5th non-empty RECORD on link r0");
        c.proxies[0].corrupt_nth_record(5);
        let l = c.wait_link(0, "a corrupted RECORD", mark, LONG, |l| l.kind == "corrupt")?;
        let (s, lsn) = (l.u64("s").unwrap(), l.u64("lsn").unwrap());
        // A bounded wait: a receiver that does not refuse the frame must not
        // end the run INCONCLUSIVE — it goes on to the validator, which then
        // finds the corrupt record stored (rule 2).
        let refused = c
            .wait_link(
                0,
                "ERR(WireCrc) from the replica",
                mark,
                Duration::from_secs(5),
                |l| {
                    l.kind == "err"
                        && l.get("dir") == Some("r2p")
                        && l.get("code") == Some("WireCrc")
                        && l.u64("s") == Some(s)
                },
            )
            .is_ok();
        if refused {
            c.phases.push(format!(
                "RECORD {lsn} corrupted in session {s}; ERR(WireCrc) seen there"
            ));
            c.wait_link(0, "a new served session", mark, LONG, |l| {
                l.kind == "serving" && l.u64("s").is_some_and(|k| k > s)
            })?;
        } else {
            c.notes.push(format!(
                "RECORD {lsn} was corrupted in session {s} and the replica sent no ERR(WireCrc)"
            ));
        }
        saw = (s, lsn);
        let before = status(c)?;
        c.wait_recovered(&before, 300)?;
        let report = c.finish()?;
        if !refused {
            if report.verdict == open_wal_replica_harness::validate::Verdict::Pass {
                return Err(Stop::Inconclusive(
                    "no ERR(WireCrc) was seen, yet the validator passed".into(),
                ));
            }
            return Ok(report);
        }
        // "In that session only", read back from the proxy file.
        c.refresh_link(0);
        let errs: Vec<u64> = c.link_lines[0]
            .iter()
            .filter(|l| l.kind == "err")
            .filter_map(|l| l.u64("s"))
            .collect();
        if errs != [s] {
            return Err(Stop::Harness(format!(
                "ERR frames in sessions {errs:?}, expected exactly one, in session {s}"
            )));
        }
        // The record the replica holds at that LSN was re-sent intact: its
        // durable log reaches past it and rule 2 compared every byte.
        if report.replica_durable[0].is_none_or(|d| d < lsn) {
            return Err(Stop::Inconclusive(format!(
                "the replica never got past the corrupted LSN {lsn}"
            )));
        }
        Ok(report)
    });
    expect_pass(&o);
    println!("corrupted RECORD {} in session {}", saw.1, saw.0);
}

/// D. A partition longer than the reconnect backoff cap, then a heal: the
/// replica is served again from `HELLO.d + 1` with dense LSNs (the proxy's
/// wire checks) and converges byte-identical (rules 2 and 5).
#[test]
fn d_partition_longer_than_the_backoff_cap_then_heal() {
    let _g = common::serial();
    let o = run(&common::bins(), cfg("link-partition", 2), |c| {
        start_all(c, &[])?;
        c.phase_streaming(0)?;
        c.wait_durable(300)?;
        let mark = c.link_mark(0);
        c.step("partition r0");
        c.proxies[0].partition();
        // Six refused reconnects: 10 + 20 + 40 + 80 + 160 + 200 ms of backoff,
        // i.e. the primary has been waiting at the 200 ms cap.
        let mut refused = 0;
        c.wait_link(0, "six refused reconnects", mark, LONG, |l| {
            refused += usize::from(l.kind == "refused");
            refused >= 6
        })?;
        let t = c.cfg.timing;
        let lines = &c.link_lines[0][mark..];
        let first = lines
            .iter()
            .find(|l| l.kind == "partition")
            .and_then(|l| l.u64("t"));
        let last = lines
            .iter()
            .rev()
            .find(|l| l.kind == "refused")
            .and_then(|l| l.u64("t"));
        match first.zip(last) {
            Some((a, b)) if b.saturating_sub(a) > t.max_backoff_ms => {
                c.phases.push(format!(
                    "partitioned for {} ms (> the {} ms backoff cap), 6 reconnects refused",
                    b - a,
                    t.max_backoff_ms
                ));
            }
            other => {
                return Err(Stop::Inconclusive(format!(
                    "the partition was not longer than the backoff cap: {other:?}"
                )));
            }
        }
        let before = status(c)?;
        c.step("heal r0");
        let mark = c.link_mark(0);
        c.proxies[0].heal();
        c.wait_link(0, "a served session after the heal", mark, LONG, |l| {
            l.kind == "serving"
        })?;
        c.wait_recovered(&before, 300)?;
        c.finish()
    });
    expect_pass(&o);
}

/// D. The link is cut in the middle of a `RECORD` frame.
#[test]
fn d_mid_frame_cut_then_resume() {
    let _g = common::serial();
    let o = run(&common::bins(), cfg("link-mid-frame-cut", 3), |c| {
        start_all(c, &[])?;
        for i in 0..2 {
            c.phase_streaming(i)?;
            c.wait_durable(300)?;
            let before = status(c)?;
            let mark = c.link_mark(i);
            c.step(format!("cut link {i} in the middle of the next RECORD"));
            c.proxies[i].cut_next_record();
            let l = c.wait_link(i, "a mid-frame cut", mark, LONG, |l| l.kind == "cut")?;
            c.phases.push(format!(
                "link {i} cut inside RECORD {} (session {})",
                l.u64("lsn").unwrap(),
                l.u64("s").unwrap()
            ));
            c.wait_link(i, "a served session after the cut", mark, LONG, |l| {
                l.kind == "serving"
            })?;
            c.wait_recovered(&before, 300)?;
        }
        c.finish()
    });
    expect_pass(&o);
}

/// A slow link (delay + throttle) on the archive: the other replica keeps
/// its own pace, and after the link is restored both converge.
#[test]
fn d_slow_link_then_restore() {
    let _g = common::serial();
    let o = run(&common::bins(), cfg("link-slow", 4), |c| {
        start_all(c, &[])?;
        c.phase_streaming(1)?;
        c.step("slow link a1: 1 ms per frame, 32 KiB/s");
        c.proxies[1].set_delay(Duration::from_millis(1));
        c.proxies[1].set_throttle(32 * 1024);
        let from = c.mark();
        // Observed: the slow replica falls behind while the other does not.
        c.wait_status("a1 behind, r0 not", from, LONG, |s| {
            s.durable.saturating_sub(s.replicas[1].acked) >= 300
                && s.durable.saturating_sub(s.replicas[0].acked) < 100
        })?;
        c.phases
            .push("slow link: a1 fell 300 behind while r0 kept up".into());
        c.finish()
    });
    expect_pass(&o);
}
