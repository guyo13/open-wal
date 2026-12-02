//! Runs C and D — link faults (kickoff I; replica spec §15.5): wire
//! corruption, partition and backoff, a mid-frame cut, a slow link — and the
//! cells added at review round 1: a duplicated and a dropped `RECORD` (R3),
//! the two timeouts under a blackhole, and heartbeat values over uncommitted
//! records (R4).

mod common;

use common::{expect_pass, start_all, status};
use open_wal_replica_harness::driver::{
    Cluster, ClusterConfig, LONG, Outcome, ReplicaSpec, Step, Stop, run,
};
use open_wal_replica_harness::validate::Verdict;
use std::time::Duration;

fn cfg(name: &str, k: u64) -> ClusterConfig {
    ClusterConfig::standard(name, &common::root(name), common::base_seed() + 2000 + k)
}

/// One frame-level fault on link `r0` that the replica must refuse with
/// `ERR(code)`: the fault is armed, seen in the proxy file, and the replica's
/// `ERR` is awaited for a bounded time. A replica that does not refuse goes
/// straight to the validator (it must then FAIL: the wrong record is stored,
/// rule 2, and rule 7 misses its `ERR`); one that does is served again and
/// the run ends quiesced (rules 2, 5 and 7's "exactly one, in that session").
fn refused_frame(name: &str, k: u64, kind: &'static str, code: &'static str) -> Outcome {
    run(&common::bins(), cfg(name, k), |c| {
        start_all(c, &[])?;
        c.phase_streaming(0)?;
        c.wait_durable(300)?;
        let mark = c.link_mark(0);
        c.step(format!("{kind} one RECORD on link r0"));
        match kind {
            "corrupt" => c.proxies[0].corrupt_nth_record(5),
            "dup" => c.proxies[0].duplicate_next_record(),
            _ => c.proxies[0].drop_next_record(),
        }
        let l = c.wait_link(0, "the fault applied to a RECORD", mark, LONG, |l| {
            l.kind == kind
        })?;
        let (s, lsn) = (l.u64("s").unwrap(), l.u64("lsn").unwrap());
        let refused = c
            .wait_link(0, "the replica's ERR", mark, Duration::from_secs(5), |l| {
                l.kind == "err"
                    && l.get("dir") == Some("r2p")
                    && l.get("code") == Some(code)
                    && l.u64("s") == Some(s)
            })
            .is_ok();
        if !refused {
            c.notes.push(format!(
                "{kind} of RECORD {lsn} in session {s}: the replica sent no ERR({code})"
            ));
            c.kill_all();
            let report = c.validate(false);
            if report.verdict == Verdict::Pass {
                return Err(Stop::Inconclusive(format!(
                    "no ERR({code}) was seen, yet the validator passed"
                )));
            }
            return Ok(report);
        }
        c.phases.push(format!(
            "{kind} of RECORD {lsn} in session {s}; ERR({code}) seen there"
        ));
        c.wait_link(0, "a new served session", mark, LONG, |l| {
            l.kind == "serving" && l.u64("s").is_some_and(|k| k > s)
        })?;
        let before = status(c)?;
        c.wait_recovered(&before, 300)?;
        let report = c.finish()?;
        // The replica's durable log reaches past the faulted LSN, and rule 2
        // compared every byte of it.
        if report.replica_durable[0].is_none_or(|d| d < lsn) {
            return Err(Stop::Inconclusive(format!(
                "the replica never got past the faulted LSN {lsn}"
            )));
        }
        Ok(report)
    })
}

/// C. One `RECORD` payload byte is flipped on the link (original CRC kept):
/// `ERR(WireCrc)`, nothing wrong stored, served again, converges.
#[test]
fn c_wire_corruption_is_refused_and_the_replica_converges() {
    let _g = common::serial();
    expect_pass(&refused_frame("link-corruption", 1, "corrupt", "WireCrc"));
}

/// R3. One `RECORD` is forwarded twice: the replica answers
/// `ERR(Contiguity)`, stores nothing twice, is served again and converges.
#[test]
fn r3_a_duplicated_record_is_refused() {
    let _g = common::serial();
    expect_pass(&refused_frame("link-duplicate", 5, "dup", "Contiguity"));
}

/// R3. One `RECORD` is not forwarded (the next one is): the replica answers
/// `ERR(Contiguity)`, never appends across the gap, is served again and
/// converges.
#[test]
fn r3_a_dropped_record_is_refused() {
    let _g = common::serial();
    expect_pass(&refused_frame("link-drop", 6, "drop", "Contiguity"));
}

/// The current session on link `i` and the time a blackhole began.
fn blackhole(c: &mut Cluster, i: usize, p2r: bool, r2p: bool) -> Step<(u64, u64)> {
    c.refresh_link(i);
    let open = c.link_lines[i]
        .iter()
        .rev()
        .find(|l| l.kind == "session")
        .and_then(|l| l.u64("s"))
        .ok_or_else(|| Stop::Inconclusive("no session on the link".into()))?;
    let mark = c.link_mark(i);
    c.step(format!("blackhole link {i} (p2r: {p2r}, r2p: {r2p})"));
    c.proxies[i].blackhole(p2r, r2p);
    let l = c.wait_link(i, "the blackhole line", mark, LONG, |l| {
        l.kind == "blackhole"
    })?;
    Ok((open, l.u64("t").unwrap()))
}

/// The session `open` must be closed by `side` between `0.8 × timeout` and
/// `timeout + 1 s` after the blackhole began at `t0`, **while the blackhole
/// is still on**. Not closed at all is a FAIL of the property; closed too
/// early means something else ended the session (INCONCLUSIVE).
fn closed_by_timeout(
    c: &mut Cluster,
    i: usize,
    open: u64,
    t0: u64,
    side: &'static str,
    timeout_ms: u64,
    what: &str,
) -> Step<()> {
    let wait = Duration::from_millis(3 * timeout_ms + 1000);
    let Ok(l) = c.wait_link(i, what, 0, wait, |l| {
        l.kind == "close" && l.u64("s") == Some(open) && l.get("side") == Some(side)
    }) else {
        return Err(Stop::Fail(format!(
            "{what}: the {side} did not close session {open} within {wait:?} of silence (timeout {timeout_ms} ms)"
        )));
    };
    let after = l.u64("t").unwrap().saturating_sub(t0);
    if after < timeout_ms * 8 / 10 {
        return Err(Stop::Inconclusive(format!(
            "{what}: session {open} was closed {after} ms after the blackhole began, before the {timeout_ms} ms timeout could fire"
        )));
    }
    if after > timeout_ms + 1000 {
        return Err(Stop::Fail(format!(
            "{what}: the {side} closed session {open} only {after} ms after the silence began (timeout {timeout_ms} ms)"
        )));
    }
    c.phases.push(format!(
        "{what}: the {side} closed session {open} {after} ms into the silence (timeout {timeout_ms} ms), blackhole still on"
    ));
    Ok(())
}

/// R7 / dead-primary detection. The link goes silent in both directions
/// without closing; the primary's own close is not passed on. The replica
/// must drop the session by its `idle_timeout` (and so be free to serve the
/// primary's next connection).
#[test]
fn t_the_receiver_drops_a_silent_primary_within_idle_timeout() {
    let _g = common::serial();
    let o = run(
        &common::bins(),
        cfg("link-blackhole-idle-timeout", 7),
        |c| {
            start_all(c, &[])?;
            c.phase_streaming(0)?;
            c.wait_durable(300)?;
            let before = status(c)?;
            let (open, t0) = blackhole(c, 0, true, true)?;
            let idle = c.cfg.timing.idle_timeout_ms;
            closed_by_timeout(c, 0, open, t0, "replica", idle, "receiver idle_timeout")?;
            let mark = c.link_mark(0);
            c.step("end the blackhole");
            c.proxies[0].end_blackhole();
            c.wait_link(0, "a served session after the blackhole", mark, LONG, |l| {
                l.kind == "serving"
            })?;
            c.wait_recovered(&before, 300)?;
            c.finish()
        },
    );
    expect_pass(&o);
}

/// Dead-replica detection. Nothing from the replica reaches the primary
/// (records still reach the replica): the shipper must drop the session by
/// its ACK timeout, `max(3 × heartbeat, io_timeout)`.
#[test]
fn t_the_shipper_drops_a_silent_replica_within_its_ack_timeout() {
    let _g = common::serial();
    let o = run(&common::bins(), cfg("link-blackhole-ack-timeout", 8), |c| {
        start_all(c, &[])?;
        c.phase_streaming(0)?;
        c.wait_durable(300)?;
        let before = status(c)?;
        let (open, t0) = blackhole(c, 0, false, true)?;
        let t = c.cfg.timing;
        let ack = (3 * t.heartbeat_ms).max(t.io_timeout_ms);
        closed_by_timeout(c, 0, open, t0, "primary", ack, "shipper ACK timeout")?;
        let mark = c.link_mark(0);
        c.step("end the blackhole");
        c.proxies[0].end_blackhole();
        c.wait_link(0, "a served session after the blackhole", mark, LONG, |l| {
            l.kind == "serving"
        })?;
        c.wait_recovered(&before, 300)?;
        c.finish()
    });
    expect_pass(&o);
}

/// R4 on heartbeat values. A replica with a long `batch_interval` holds
/// uncommitted records while a quiesced primary keeps heartbeating; the
/// replica is SIGKILLed inside that batch window and the directories are
/// validated as they are. Every heartbeat it answered must carry its
/// durable LSN, not `last_lsn` (rule 3).
#[test]
fn r4_heartbeats_answered_with_uncommitted_records_carry_durable() {
    let _g = common::serial();
    let name = "link-heartbeat-uncommitted";
    let mut cfg = cfg(name, 9);
    let mut r = ReplicaSpec::new("r0", false);
    r.batch_records = 1_000_000;
    r.batch_interval_ms = 1500;
    cfg.replicas = vec![r];
    cfg.primary.checkpoint_every = 0;
    // The shipper ends a session when the replica sends nothing for
    // `max(3 × heartbeat, io_timeout)`, and a busy primary sends no heartbeat
    // for the replica to answer: a `batch_interval` at or above that timeout
    // would churn sessions. Keep the ACK timeout above the batch window.
    cfg.timing.io_timeout_ms = 4000;
    let o = run(&common::bins(), cfg, |c| {
        start_all(c, &[])?;
        // The replica's first commit: a new batch window starts with the
        // next record, 1.5 s long.
        c.wait_link(0, "the replica's first ACK", 0, LONG, |l| l.kind == "ack")?;
        let window = c.link_mark(0);
        let st = status(c)?;
        c.wait_durable(st.durable + 40)?;
        let d = c.quiesce()?;
        let mark = c.link_mark(0);
        let mut n = 0;
        c.wait_link(
            0,
            "three heartbeats answered after the quiesce",
            mark,
            LONG,
            |l| {
                n += usize::from(l.kind == "hb");
                n >= 3
            },
        )?;
        c.kill_replica(0)?;
        c.kill_all();
        let report = c.validate(false);
        if report.verdict != Verdict::Pass {
            return Ok(report);
        }
        // Anti-vacuity, from the proxy file: inside the window the replica
        // never reported the quiesced LSN `d` — so it answered those
        // heartbeats while the records up to `d` were still uncommitted (or
        // not yet received; the primary was Streaming and had released them).
        c.refresh_link(0);
        let reported: Vec<u64> = c.link_lines[0][window..]
            .iter()
            .filter(|l| l.kind == "ack" || l.kind == "hb")
            .filter_map(|l| l.u64("v"))
            .collect();
        let hbs = c.link_lines[0][mark..]
            .iter()
            .filter(|l| l.kind == "hb")
            .count();
        if hbs < 3 || reported.iter().any(|v| *v >= d) || report.replica_durable[0] >= Some(d) {
            return Err(Stop::Inconclusive(format!(
                "the replica committed up to the quiesced LSN {d} before the kill: no heartbeat was answered over uncommitted records"
            )));
        }
        c.phases.push(format!(
            "{hbs} heartbeats answered after the quiesce at {d}, all below it; replica killed with durable {:?}",
            report.replica_durable[0]
        ));
        Ok(report)
    });
    expect_pass(&o);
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
