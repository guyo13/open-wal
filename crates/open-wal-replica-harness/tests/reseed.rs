//! RM7b E — a re-seed driven from outside (kickoff J; replica spec §10,
//! §15.5), and its negative control N9. Per PR, no LazyFS.
//!
//! - **E1** the flow: a replica left behind under `max_lag` is answered
//!   `RESEED_REQUIRED`; `reseed`; the hold keeps `s + 1` while another
//!   replica moves two segments on and two checkpoints run; the replica
//!   starts with `--installed s`, says `HELLO{s}` and is served.
//! - **E2** a primary restart in the middle (the hold is gone, R7): the
//!   unseen replica pins the bound at 0 and is served.
//! - **E3** the crash states of the replica's re-seed start, constructed and
//!   by seeded SIGKILLs.
//! - **E4a** the hold survives joins of the replica's old incarnation.
//! - **E4b** the hold is released by `HELLO{s}`.
//! - **N9** `repl_primary --inject-no-reseed-hold`: E1 must FAIL rule 6.

mod common;
mod rm7b;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{expect_pass, serial, start_all, status};
use open_wal_replica_harness::driver::{
    Cluster, ClusterConfig, Event, LONG, Outcome, Rng, Step, Stop, random_delay, run,
};
use open_wal_replica_harness::exit;
use open_wal_replica_harness::layout::{bases_in, files_with_suffix, segment_name};
use open_wal_replica_harness::validate::{Report, Verdict};
use rm7b::require;

/// More records than two 4 KiB segments hold (a segment holds about 27 of
/// this workload's records, and never more than 50).
const TWO_SEGMENTS: u64 = 100;

fn cfg(name: &str, k: u64) -> ClusterConfig {
    let mut c = rm7b::cfg(name, rm7b::base_seed() + 100 + k);
    c.primary.batch_interval_ms = 5;
    c.primary.checkpoint_every = 5;
    c
}

/// Wait for two more checkpoint calls than the latest status line shows.
fn two_more_checkpoints(c: &mut Cluster) -> Step<()> {
    let st = status(c)?;
    let (inc, n) = (st.inc, st.checkpoints);
    let from = c.mark();
    c.wait_status("two more checkpoints", from, LONG, |s| {
        s.inc == inc && s.checkpoints >= n + 2
    })?;
    Ok(())
}

/// Wait until link `i` shows an ACK at or above `v`.
fn wait_ack_at_least(c: &mut Cluster, i: usize, v: u64) -> Step<()> {
    c.wait_link(i, &format!("an ACK >= {v}"), 0, LONG, |l| {
        l.kind == "ack" && l.u64("v").is_some_and(|a| a >= v)
    })
    .map(|_| ())
}

/// Write the `reseed_installed` marker and start replica 0 with
/// `--installed s`. Returns whether it was served (`false`: answered
/// `RESEED_REQUIRED`, which the validator's rule 6 judges). A session that
/// is served from a `HELLO` other than `s` is a FAIL of the cell.
fn start_installed(c: &mut Cluster, s: u64) -> Step<bool> {
    c.link_marker(0, &format!("reseed_installed s={s}"))?;
    c.reseeded[0] = Some(s);
    let mark = c.link_mark(0);
    c.start_replica(0, &["--installed", &s.to_string()])?;
    let hello = c.wait_link(0, "HELLO after the install", mark, LONG, |l| {
        l.kind == "hello"
    })?;
    let d = hello.u64("d");
    let answer = c.wait_link(0, "the answer to that HELLO", mark, LONG, |l| {
        l.kind == "serving" || l.kind == "reseed"
    })?;
    c.phases.push(format!(
        "started with --installed {s}: HELLO{{{}}} answered {}",
        d.map_or_else(|| "?".to_owned(), |d| d.to_string()),
        answer.kind
    ));
    let served = answer.kind == "serving";
    require(!served || d == Some(s), || {
        format!("the re-seeded replica said HELLO{{{d:?}}}, not HELLO{{{s}}}, and was served")
    })?;
    Ok(served)
}

/// E1 / E2 / N9 up to the `reseed` line: replica 0 is left behind until the
/// primary's log has passed it, is answered `RESEED_REQUIRED` and exits; the
/// primary registers the re-seed. Returns `s`.
fn strand_and_reseed(c: &mut Cluster, primary_extra: &[&str]) -> Step<u64> {
    c.reseed_driven[0] = true;
    start_all(c, primary_extra)?;
    c.phase_streaming(0)?;
    c.step("partition r0");
    c.proxies[0].partition();
    let from = c.mark();
    let st = c.wait_status("oldest > acked + 1 for r0", from, LONG, |s| {
        s.oldest > s.replicas[0].acked + 1
    })?;
    c.phases.push(format!(
        "r0 left behind: oldest {} > acked {} + 1",
        st.oldest, st.replicas[0].acked
    ));
    let mark = c.link_mark(0);
    c.step("heal r0");
    c.proxies[0].heal();
    // The healed replica says HELLO{d}. `oldest` never decreases, so with
    // d + 1 below the value seen before the heal it is below the log.
    let hello = c.wait_link(0, "HELLO after the heal", mark, LONG, |l| l.kind == "hello")?;
    let d = hello.u64("d").unwrap_or(0);
    if d + 1 >= st.oldest {
        return Err(Stop::Inconclusive(format!(
            "the healed replica said HELLO{{{d}}}, not below oldest {}",
            st.oldest
        )));
    }
    // A replica below `oldest` that is not told to re-seed is a real bug
    // (R6): FAIL, not INCONCLUSIVE.
    match c.wait_link(0, "RESEED_REQUIRED", mark, rm7b::SOON, |l| {
        l.kind == "reseed"
    }) {
        Ok(_) => {}
        Err(Stop::Inconclusive(_)) => {
            c.refresh_link(0);
            let served = c.link_lines[0][mark..].iter().any(|l| l.kind == "serving");
            return Err(Stop::Fail(format!(
                "the healed replica said HELLO{{{d}}}, below oldest {}, and was not answered RESEED_REQUIRED within {:?} (R6){}",
                st.oldest,
                rm7b::SOON,
                if served {
                    "; it was answered SERVING"
                } else {
                    ""
                }
            )));
        }
        Err(e) => return Err(e),
    }
    let code = c.wait_replica_exit(0, LONG)?;
    require(code == exit::REPLICA_RESEED, || {
        format!("the replica exited with code {code}, expected \"told to re-seed\"")
    })?;
    let s = c.reseed(0)?;
    c.phases.push(format!(
        "RESEED_REQUIRED, exit; reseed registered at s = {s}"
    ));
    Ok(s)
}

fn e1(name: &str, k: u64, no_hold: bool) -> Outcome {
    let mut cfg = cfg(name, k);
    cfg.primary.max_lag = Some(60);
    cfg.primary.pinned = vec![1];
    run(&common::bins(), cfg, |c| {
        let extra: &[&str] = if no_hold {
            &["--inject-no-reseed-hold"]
        } else {
            &[]
        };
        let s = strand_and_reseed(c, extra)?;
        // What makes the hold matter: the other replica moves two segments
        // past `s`, THEN two more checkpoints run.
        wait_ack_at_least(c, 1, s + TWO_SEGMENTS)?;
        two_more_checkpoints(c)?;
        let st = status(c)?;
        if no_hold {
            // N9's anti-vacuity: without the hold the log has passed s + 1.
            if st.oldest <= s + 1 {
                return Err(Stop::Inconclusive(format!(
                    "N9: oldest is {} (<= s + 1 = {}) before the start",
                    st.oldest,
                    s + 1
                )));
            }
            c.phases
                .push(format!("no hold: oldest {} > s + 1 = {}", st.oldest, s + 1));
        } else {
            c.phases.push(format!(
                "a1 acked >= {}, two more checkpoints, oldest {} (s + 1 = {})",
                s + TWO_SEGMENTS,
                st.oldest,
                s + 1
            ));
        }
        if !start_installed(c, s)? {
            // Answered RESEED_REQUIRED again: the validator's rule 6.
            c.kill_all();
            let report: Report = c.validate(false);
            return Ok(report);
        }
        c.finish()
    })
}

#[test]
fn e1_a_driven_reseed_is_served_at_s() {
    let _g = serial();
    expect_pass(&e1("e1", 1, false));
}

#[test]
fn n9_without_the_reseed_hold_the_replica_is_told_to_reseed_again() {
    let _g = serial();
    let o = e1("n9", 1, true);
    assert_eq!(o.verdict, Verdict::Fail, "N9 must FAIL:\n{}", o.describe());
    let r = o.report.as_ref().unwrap();
    assert!(
        r.violations(6)
            .iter()
            .any(|v| v.contains("RESEED_REQUIRED after the reseed_installed marker")),
        "N9 must fail rule 6 on a RESEED_REQUIRED after the marker:\n{}",
        o.describe()
    );
    println!("N9: rule 6: {}", r.violations(6)[0]);
    o.cleanup();
}

#[test]
fn e2_a_primary_restart_in_the_middle_of_a_reseed() {
    let _g = serial();
    let mut cfg = cfg("e2", 2);
    cfg.primary.max_lag = Some(60);
    cfg.primary.pinned = vec![1];
    let o = run(&common::bins(), cfg, |c| {
        let s = strand_and_reseed(c, &[])?;
        // The hold is not persisted (R7).
        c.kill_primary()?;
        c.start_primary(&[])?;
        let inc = c.incarnation;
        let from = c.mark();
        let st = c.wait_status(
            "two checkpoint calls of the new incarnation",
            from.saturating_sub(1),
            LONG,
            |st| st.inc == inc && st.checkpoints >= 2,
        )?;
        c.phases.push(format!(
            "primary restarted after reseed s = {s}: incarnation {inc} made {} checkpoint calls, oldest {}",
            st.checkpoints, st.oldest
        ));
        // An unseen replica pins the bound at 0: it must be served.
        require(start_installed(c, s)?, || {
            "the re-seeded replica was answered RESEED_REQUIRED after a primary restart".into()
        })?;
        c.finish()
    });
    expect_pass(&o);
}

// ---- the set-aside flow (E3, E4b) -------------------------------------------

/// Stop replica 0 cleanly, let the primary move on, register a re-seed at
/// `s` above the replica's durable LSN `d`. Returns `(d, s)`.
fn stop_and_reseed(c: &mut Cluster) -> Step<(u64, u64)> {
    start_all(c, &[])?;
    c.phase_streaming(0)?;
    c.wait_durable(100)?;
    let code = c.stop_replica(0)?;
    require(code == 0, || format!("the replica exited with code {code}"))?;
    let d = c
        .replica_marks(0)
        .map(|(durable, _)| durable)
        .ok_or_else(|| Stop::Harness("no status line of the replica".into()))?;
    c.wait_durable(d + 20)?;
    let s = c.reseed(0)?;
    if s <= d {
        return Err(Stop::Inconclusive(format!(
            "the reseed LSN {s} is not above the replica's durable LSN {d}"
        )));
    }
    c.phases.push(format!(
        "replica stopped at durable {d}; reseed registered at s = {s}"
    ));
    Ok((d, s))
}

/// What a replica directory looks like in the middle of a re-seed start.
fn seed_state(dir: &Path) -> &'static str {
    let stale = {
        let mut p = dir.as_os_str().to_owned();
        p.push(".stale.0");
        Path::new(&p).is_dir()
    };
    if !stale {
        return "old log not set aside yet";
    }
    if !dir.is_dir() {
        return "(a) set aside, directory missing";
    }
    let bases = bases_in(dir).unwrap_or_default();
    if bases.is_empty() {
        return "(b) set aside, directory without a segment";
    }
    let empty = bases
        .iter()
        .any(|b| std::fs::metadata(dir.join(segment_name(*b))).is_ok_and(|m| m.len() == 0));
    if empty {
        "(c) set aside, zero-length segment"
    } else {
        "set aside, new log started"
    }
}

fn e3_constructed(name: &str, k: u64, state: char) -> Outcome {
    run(&common::bins(), cfg(name, k), |c| {
        let (_, s) = stop_and_reseed(c)?;
        // The driver itself puts the directory into the crash state.
        let dir = c.replica_dir(0);
        let mut stale = dir.as_os_str().to_owned();
        stale.push(".stale.0");
        let io = |e: std::io::Error| Stop::Harness(format!("constructing the crash state: {e}"));
        std::fs::rename(&dir, &stale).map_err(io)?;
        match state {
            'a' => {}
            'b' => {
                std::fs::create_dir(&dir).map_err(io)?;
                std::fs::write(dir.join("LOCK"), b"").map_err(io)?;
            }
            _ => {
                std::fs::create_dir(&dir).map_err(io)?;
                std::fs::write(dir.join("LOCK"), b"").map_err(io)?;
                std::fs::write(dir.join(segment_name(s + 1)), b"").map_err(io)?;
            }
        }
        c.step(format!("constructed crash state: {}", seed_state(&dir)));
        require(start_installed(c, s)?, || {
            "the re-seeded replica was answered RESEED_REQUIRED".into()
        })?;
        if state == 'c' {
            let have = files_with_suffix(&dir, ".wal.discarded");
            let want = format!("{}.discarded", segment_name(s + 1));
            require(have == [want.clone()], || {
                format!("expected {want} to remain in the directory, found {have:?}")
            })?;
            c.phases.push(format!("{want} remains in the directory"));
        }
        c.finish()
    })
}

#[test]
fn e3_constructed_crash_states_of_the_reseed_start_converge() {
    let _g = serial();
    for (i, state) in ['a', 'b', 'c'].into_iter().enumerate() {
        expect_pass(&e3_constructed(
            &format!("e3-{state}"),
            10 + i as u64,
            state,
        ));
    }
}

#[test]
fn e3_seeded_kills_during_the_reseed_start_converge() {
    let _g = serial();
    let mut tally: std::collections::BTreeMap<&'static str, u32> = Default::default();
    for k in 0..20u64 {
        let name = format!("e3-kill-{k}");
        let mut left = "";
        let o = run(&common::bins(), cfg(&name, 20 + k), |c| {
            let mut rng = Rng(c.cfg.seed);
            let (_, s) = stop_and_reseed(c)?;
            c.link_marker(0, &format!("reseed_installed s={s}"))?;
            c.reseeded[0] = Some(s);
            // SIGKILL somewhere between the exec and the first ACK. The proxy
            // is not pointed at this start, so nothing is acked.
            c.spawn_replica_unwatched(0, &["--installed", &s.to_string()])?;
            random_delay(&mut rng, 6);
            c.kill_replica(0)?;
            left = seed_state(&c.replica_dir(0));
            c.phases.push(format!("the kill left: {left}"));
            let mark = c.link_mark(0);
            c.start_replica(0, &["--installed", &s.to_string()])?;
            let hello =
                c.wait_link(0, "HELLO after the kill", mark, LONG, |l| l.kind == "hello")?;
            require(hello.u64("d") == Some(s), || {
                format!(
                    "HELLO{{{:?}}} after the kill, expected HELLO{{{s}}}",
                    hello.u64("d")
                )
            })?;
            c.wait_link(0, "SERVING after the kill", mark, LONG, |l| {
                l.kind == "serving"
            })?;
            c.finish()
        });
        *tally.entry(left).or_default() += 1;
        expect_pass(&o);
    }
    println!("E3: 20 seeded SIGKILLs during the re-seed start left: {tally:?}");
}

// ---- E4 ---------------------------------------------------------------------

/// E4a: the hold survives joins of the replica's old incarnation. With
/// `end`, the continuation: `end_reseed`, then the log moves past `s + 1`.
fn e4a(name: &str, k: u64, end: bool) -> Outcome {
    run(&common::bins(), cfg(name, k), |c| {
        start_all(c, &[])?;
        c.phase_streaming(0)?;
        c.phase_streaming(1)?;
        c.wait_durable(100)?;
        let s = c.reseed(0)?;
        // The old incarnation moves past `s`, so its next HELLO is not `s`.
        wait_ack_at_least(c, 0, s + 1)?;
        let mark = c.link_mark(0);
        c.step("cut r0's link");
        c.proxies[0].cut_all();
        let hello = c.wait_link(0, "a later session's HELLO", mark, LONG, |l| {
            l.kind == "hello"
        })?;
        let (sess, d) = (hello.u64("s"), hello.u64("d").unwrap_or(0));
        if d == s {
            return Err(Stop::Inconclusive(format!(
                "the old incarnation said HELLO{{{d}}}, which is s"
            )));
        }
        c.wait_link(0, "SERVING for that session", mark, LONG, |l| {
            l.kind == "serving" && l.u64("s") == sess
        })?;
        c.phases.push(format!(
            "reseed s = {s}; the old incarnation's HELLO{{{d}}} (!= s) was answered SERVING"
        ));
        for i in 0..2 {
            wait_ack_at_least(c, i, s + TWO_SEGMENTS)?;
        }
        two_more_checkpoints(c)?;
        if end {
            let from = c.mark();
            c.control("end_reseed 0")?;
            c.wait_event("end_reseed", from, LONG, |e| {
                matches!(e, Event::EndReseed { id: 0 })
            })?;
            let from = c.mark();
            let st = c.wait_status("oldest > s + 1 after end_reseed", from, LONG, |st| {
                st.oldest > s + 1
            })?;
            c.phases.push(format!(
                "after end_reseed: oldest {} > s + 1 = {}",
                st.oldest,
                s + 1
            ));
        } else {
            let st = status(c)?;
            c.phases.push(format!(
                "every replica acked >= {}, two more checkpoints: oldest {} (s + 1 = {})",
                s + TWO_SEGMENTS,
                st.oldest,
                s + 1
            ));
            c.hold_at_end[0] = Some(s);
        }
        c.finish()
    })
}

#[test]
fn e4a_the_hold_survives_joins_of_the_old_incarnation() {
    let _g = serial();
    expect_pass(&e4a("e4a", 50, false));
}

#[test]
fn e4a_continuation_end_reseed_lets_the_log_move_on() {
    let _g = serial();
    expect_pass(&e4a("e4a-end", 50, true));
}

#[test]
fn e4b_the_hold_is_released_by_hello_s() {
    let _g = serial();
    let o = run(&common::bins(), cfg("e4b", 51), |c| {
        let (_, s) = stop_and_reseed(c)?;
        require(start_installed(c, s)?, || {
            "the re-seeded replica was answered RESEED_REQUIRED".into()
        })?;
        let c0 = status(c)?.checkpoints;
        // The hold is gone once HELLO{s} was served: the log moves past s + 1.
        let end = Instant::now() + LONG;
        loop {
            let st = status(c)?;
            if st.oldest > s + 1 {
                c.phases.push(format!(
                    "HELLO{{{s}}} served; then oldest {} > s + 1 = {}",
                    st.oldest,
                    s + 1
                ));
                break;
            }
            if Instant::now() >= end {
                let moved = st.replicas.iter().all(|r| r.acked >= s + TWO_SEGMENTS)
                    && st.checkpoints >= c0 + 2;
                return Err(if moved {
                    Stop::Fail(format!(
                        "the hold at s = {s} was not released by HELLO{{s}}: every replica acked >= {}, {} checkpoints ran, and oldest is still {}",
                        s + TWO_SEGMENTS,
                        st.checkpoints - c0,
                        st.oldest
                    ))
                } else {
                    Stop::Inconclusive(format!(
                        "oldest did not pass s + 1 = {} within {LONG:?}",
                        s + 1
                    ))
                });
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        c.finish()
    });
    expect_pass(&o);
}
