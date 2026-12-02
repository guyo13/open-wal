//! Run F — randomized fault schedules (kickoff I). Not per PR: `#[ignore]`d,
//! run by the scheduled workflow `replica-harness.yml` and by hand:
//!
//! ```text
//! RM7A_SCHEDULE_SECS=180 RM7A_SEED=42 cargo test -p open-wal-replica-harness \
//!     --test schedule -- --ignored --nocapture
//! ```
//!
//! A seeded sequence of the harness's faults (node SIGTERM / SIGKILL / pause,
//! link partition / mid-frame cut / corruption / duplicate / drop / blackhole /
//! slow link), one at a time,
//! each followed by a restart where a node died and by observed progress.
//! The run ends healed and quiesced and is validated once. The schedule is
//! printed, written to the evidence file, and reproduces from the seed.

mod common;

use std::time::{Duration, Instant};

use common::{start_all, status};
use open_wal_replica_harness::driver::{Cluster, ClusterConfig, LONG, Rng, Step, Target, run};
use open_wal_replica_harness::validate::Verdict;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn one_fault(c: &mut Cluster, rng: &mut Rng) -> Step<()> {
    let before = status(c)?;
    let i = rng.below(2) as usize;
    let target = if rng.below(3) == 0 {
        Target::Primary
    } else {
        Target::Replica(i)
    };
    match rng.below(12) {
        0 => match target {
            Target::Primary => {
                c.stop_primary()?;
                c.start_primary(&[])?;
            }
            Target::Replica(i) => {
                c.stop_replica(i)?;
                c.start_replica(i, &[])?;
            }
        },
        1 | 2 => match target {
            Target::Primary => {
                c.kill_primary()?;
                c.start_primary(&[])?;
            }
            Target::Replica(i) => {
                c.kill_replica(i)?;
                c.start_replica(i, &[])?;
            }
        },
        3 => {
            let d = c.pause_for(target);
            c.pause(target, d)?;
        }
        4 | 5 => {
            let mark = c.link_mark(i);
            let n = 1 + rng.below(8) as usize;
            c.step(format!("partition link {i} for {n} refused reconnects"));
            c.proxies[i].partition();
            let mut refused = 0;
            c.wait_link(i, "refused reconnects", mark, LONG, |l| {
                refused += usize::from(l.kind == "refused");
                refused >= n
            })?;
            c.step(format!("heal link {i}"));
            c.proxies[i].heal();
        }
        6 => {
            let mark = c.link_mark(i);
            c.step(format!("mid-frame cut on link {i}"));
            c.proxies[i].cut_next_record();
            c.wait_link(i, "a mid-frame cut", mark, LONG, |l| l.kind == "cut")?;
        }
        7 => {
            let mark = c.link_mark(i);
            let n = 1 + rng.below(20);
            c.step(format!("corrupt the {n}-th non-empty RECORD on link {i}"));
            c.proxies[i].corrupt_nth_record(n);
            c.wait_link(i, "a corrupted RECORD", mark, LONG, |l| l.kind == "corrupt")?;
            c.wait_link(i, "ERR(WireCrc)", mark, LONG, |l| l.kind == "err")?;
        }
        8 | 9 => {
            let mark = c.link_mark(i);
            let dup = rng.below(2) == 0;
            c.step(format!(
                "{} one RECORD on link {i}",
                if dup { "duplicate" } else { "drop" }
            ));
            if dup {
                c.proxies[i].duplicate_next_record();
            } else {
                c.proxies[i].drop_next_record();
            }
            c.wait_link(i, "the fault applied", mark, LONG, |l| {
                l.kind == "dup" || l.kind == "drop"
            })?;
            c.wait_link(i, "ERR(Contiguity)", mark, LONG, |l| l.kind == "err")?;
        }
        10 => {
            let mark = c.link_mark(i);
            let (p2r, r2p) = [(true, true), (false, true), (true, false)][rng.below(3) as usize];
            let ms = 700 + rng.below(900);
            c.step(format!(
                "blackhole link {i} (p2r {p2r}, r2p {r2p}) for {ms} ms"
            ));
            c.proxies[i].blackhole(p2r, r2p);
            // The duration of the fault, not synchronization.
            std::thread::sleep(Duration::from_millis(ms));
            c.proxies[i].end_blackhole();
            c.wait_link(i, "a served session after the blackhole", mark, LONG, |l| {
                l.kind == "serving" && l.u64("t").is_none()
            })?;
        }
        _ => {
            let ms = 200 + rng.below(800);
            c.step(format!("slow link {i} for {ms} ms"));
            c.proxies[i].set_delay(Duration::from_millis(1));
            c.proxies[i].set_throttle(48 * 1024);
            // The duration of the fault, not synchronization.
            std::thread::sleep(Duration::from_millis(ms));
            c.proxies[i].set_delay(Duration::ZERO);
            c.proxies[i].set_throttle(0);
        }
    }
    c.wait_recovered(&before, 50 + rng.below(400))
}

#[test]
#[ignore = "scheduled workflow (replica-harness.yml) or by hand; see the module docs"]
fn f_randomized_schedule() {
    let _g = common::serial();
    let secs = env_u64("RM7A_SCHEDULE_SECS", 30);
    let runs = env_u64("RM7A_SCHEDULE_RUNS", 1);
    let mut bad = Vec::new();
    for r in 0..runs {
        let seed = common::base_seed() + 6000 + r;
        let name = format!("schedule-{seed}");
        let mut cfg = ClusterConfig::standard(&name, &common::root(&name), seed);
        // A ring that holds about 80 ms of workload: short outages are served
        // from it, longer ones from the log.
        cfg.primary.ring_slots = 64;
        cfg.primary.chunk_records = 32;
        let o = run(&common::bins(), cfg, |c| {
            let mut rng = Rng(seed);
            start_all(c, &[])?;
            c.phase_streaming(0)?;
            c.phase_streaming(1)?;
            let end = Instant::now() + Duration::from_secs(secs);
            let mut faults = 0;
            while Instant::now() < end {
                one_fault(c, &mut rng)?;
                faults += 1;
            }
            c.notes.push(format!("{faults} faults in {secs} s"));
            c.finish()
        });
        if o.verdict == Verdict::Pass {
            o.cleanup();
        } else {
            bad.push(format!("{}: {} ({})", o.name, o.verdict, o.reason));
        }
    }
    assert!(bad.is_empty(), "non-PASS schedules:\n{}", bad.join("\n"));
}
