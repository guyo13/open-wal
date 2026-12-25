//! N10 — validator sanity for the rules RM7b added or extended (kickoff J).
//! Hand-made directories and files, each with one defect, must make the
//! validator FAIL on the named rule; the same inputs without the defect PASS.

mod common;

use std::path::{Path, PathBuf};

use open_wal::{Lsn, Wal, WalConfig};
use open_wal_replica_harness::payload::payload;
use open_wal_replica_harness::validate::{Input, ReplicaInput, Verdict, validate};

const SEED: u64 = 91;
const CFG: WalConfig = WalConfig {
    segment_size: 4096,
    max_record_size: 256,
};
/// The primary holds `1..=N`.
const N: u64 = 120;
/// The replica's set-aside log holds `1..=OLD`.
const OLD: u64 = 40;
/// The re-seed LSN.
const S: u64 = 60;

/// Write records `from..=to` of incarnation 1 into a new WAL at `dir`
/// (cold-started at `from`); `tweak` may alter a payload.
fn write_log(dir: &Path, from: u64, to: u64, tweak: impl Fn(u64, &mut Vec<u8>)) {
    let (mut wal, _) = Wal::options().seed(Lsn(from)).open(dir, CFG).expect("open");
    for lsn in from..=to {
        let mut p = payload(SEED, 1, lsn, CFG.max_record_size);
        tweak(lsn, &mut p);
        assert_eq!(wal.append(&p).expect("append").0, lsn);
        if lsn % 8 == 0 {
            wal.commit().expect("commit");
        }
    }
    wal.commit().expect("commit");
}

fn ledger(n: u64) -> String {
    let mut s = String::from("START 1 0\n");
    let mut first = 1;
    while first <= n {
        let last = (first + 7).min(n);
        s.push_str(&format!("BATCH 1 {first} {last}\n"));
        first = last + 1;
    }
    s
}

struct Case {
    root: PathBuf,
    reseeded: bool,
    hold: Option<u64>,
}

impl Case {
    fn root(name: &str) -> PathBuf {
        let root = common::root(&format!("n10-{name}"));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        write_log(&root.join("primary"), 1, N, |_, _| {});
        std::fs::write(root.join("primary.ledger"), ledger(N)).unwrap();
        root
    }

    /// A correct re-seeded run: the old log `1..=OLD` set aside, the new log
    /// `S+1..=N`. `old_tweak` may alter a payload of the old log; `base` is
    /// where the new log really starts; `pre_ack` is the last value the old
    /// incarnation acknowledged.
    fn reseeded(
        name: &str,
        old_tweak: impl Fn(u64, &mut Vec<u8>),
        base: u64,
        pre_ack: u64,
    ) -> Case {
        let root = Case::root(name);
        write_log(&root.join("r0.stale.0"), 1, OLD, old_tweak);
        write_log(&root.join("r0"), base, N, |_, _| {});
        std::fs::write(
            root.join("r0.proxy"),
            format!(
                "session s=0 t=1\nhello s=0 d=0\nserving s=0 from=1 oldest=1\nack s=0 v={pre_ack}\nend s=0 records={OLD} t=2\n\
                 session s=1 t=3\nhello s=1 d={OLD}\nreseed s=1 oldest=50\nend s=1 records=0 t=4\n\
                 reseed_installed s={S}\n\
                 session s=2 t=5\nhello s=2 d={S}\nserving s=2 from={} oldest=50\nack s=2 v={N}\nend s=2 records={} t=6\n",
                S + 1,
                N - S
            ),
        )
        .unwrap();
        Case {
            root,
            reseeded: true,
            hold: None,
        }
    }

    /// A correct run without a re-seed: the replica holds `1..=N`; `proxy`
    /// is its proxy file.
    fn plain(name: &str, proxy: &str) -> Case {
        let root = Case::root(name);
        write_log(&root.join("r0"), 1, N, |_, _| {});
        std::fs::write(root.join("r0.proxy"), proxy).unwrap();
        Case {
            root,
            reseeded: false,
            hold: None,
        }
    }

    fn input(&self) -> Input {
        Input {
            primary_dir: self.root.join("primary"),
            ledger: self.root.join("primary.ledger"),
            replicas: vec![ReplicaInput {
                name: "r0".into(),
                dir: self.root.join("r0"),
                proxy_file: self.root.join("r0.proxy"),
                archive: false,
                base: 1,
                reseed_driven: self.reseeded,
                reseeded_at: self.reseeded.then_some(S),
                hold_at_end: self.hold,
            }],
            seed: SEED,
            wal_config: CFG,
            quiesced: true,
            never_gives_up: false,
        }
    }

    fn must_pass(self) {
        let r = validate(&self.input());
        assert_eq!(r.verdict, Verdict::Pass, "{}", r.summary());
        std::fs::remove_dir_all(&self.root).unwrap();
    }

    /// Must FAIL on exactly `rules`, with a violation containing `needle`.
    fn must_fail(self, rules: &[u8], on: u8, needle: &str) {
        let r = validate(&self.input());
        println!("{}", r.summary());
        assert_eq!(r.verdict, Verdict::Fail, "{}", r.summary());
        assert_eq!(r.failed(), rules, "{}", r.summary());
        assert!(
            r.violations(on).iter().any(|v| v.contains(needle)),
            "rule {on} must mention '{needle}': {}",
            r.summary()
        );
        std::fs::remove_dir_all(&self.root).unwrap();
    }
}

const SESSION: &str = "session s=0 t=1\nhello s=0 d=0\nserving s=0 from=1 oldest=1\n";

#[test]
fn n10_correct_inputs_pass() {
    Case::reseeded("pass-reseeded", |_, _| {}, S + 1, OLD).must_pass();
    // A power cut that lost the unsynced tail, and a poisoned replica.
    Case::plain(
        "pass-plain",
        &format!(
            "{SESSION}ack s=0 v=16\nend s=0 records=24 t=2\npowercut recovered=16\n\
             poison_armed\nsession s=1 t=3\nhello s=1 d=16\nserving s=1 from=17 oldest=1\nack s=1 v=32\n\
             err s=1 dir=r2p code=Poisoned\nend s=1 records=24 t=4\npoison_done\n\
             session s=2 t=5\nhello s=2 d=40\nserving s=2 from=41 oldest=1\nack s=2 v={N}\nend s=2 records=80 t=6\n"
        ),
    )
    .must_pass();
}

#[test]
fn n10_a_flipped_byte_in_the_set_aside_log_fails_rule_2() {
    // LSN 18 has a non-empty payload (18 % 16 == 2).
    let c = Case::reseeded(
        "stale-flipped",
        |lsn, p| {
            if lsn == 18 {
                let at = p.len() / 2;
                p[at] ^= 0x01;
            }
        },
        S + 1,
        OLD,
    );
    c.must_fail(
        &[2],
        2,
        "replica r0 (set-aside log r0.stale.0): record 18 differs from the primary's record",
    );
}

#[test]
fn n10_a_pre_marker_value_above_the_set_aside_log_fails_rule_3() {
    let c = Case::reseeded("pre-marker-ack", |_, _| {}, S + 1, OLD + 1);
    c.must_fail(
        &[3],
        3,
        "ACK (session 0) = 41 > its set-aside log's recovered durable_lsn 40",
    );
}

#[test]
fn n10_a_new_log_that_does_not_start_at_s_plus_1_fails_rule_6() {
    let c = Case::reseeded("wrong-base", |_, _| {}, S, OLD);
    c.must_fail(
        &[6],
        6,
        "re-seeded at s = 60 but its new log's base is 60, not s + 1",
    );
}

#[test]
fn n10_a_value_before_a_powercut_marker_above_recovered_fails_rule_3() {
    // The final log holds 1..=N, so only the marker clause can see it.
    let c = Case::plain(
        "pre-powercut-ack",
        &format!(
            "{SESSION}ack s=0 v=17\nend s=0 records=24 t=2\npowercut recovered=16\n\
             session s=1 t=3\nhello s=1 d=16\nserving s=1 from=17 oldest=1\nack s=1 v={N}\nend s=1 records=104 t=4\n"
        ),
    );
    c.must_fail(
        &[3],
        3,
        "ACK (session 0) = 17 > the durable_lsn 16 it recovered after power cut #1",
    );
}

#[test]
fn n10_a_decreasing_start_durable_fails_rule_1() {
    let c = Case::plain(
        "start-decreases",
        &format!("{SESSION}ack s=0 v={N}\nend s=0 records={N} t=2\n"),
    );
    // Incarnation 2 opened with durable_lsn 120; incarnation 3 with 119.
    let mut l = ledger(N);
    l.push_str(&format!("START 2 {N}\nSTART 3 {}\n", N - 1));
    std::fs::write(c.root.join("primary.ledger"), l).unwrap();
    c.must_fail(
        &[1],
        1,
        "incarnation 3 recovered durable_lsn 119, below incarnation 2's START.durable 120",
    );
}

#[test]
fn n10_err_poisoned_without_poison_armed_fails_rule_7() {
    let c = Case::plain(
        "poison-unarmed",
        &format!(
            "{SESSION}ack s=0 v={N}\nerr s=0 dir=r2p code=Poisoned\nend s=0 records={N} t=2\n"
        ),
    );
    c.must_fail(
        &[7],
        7,
        "ERR(Poisoned) from the replica in session 0 with no poison_armed before it",
    );
}

#[test]
fn n10_two_err_poisoned_after_one_poison_armed_fail_rule_7() {
    let c = Case::plain(
        "poison-twice",
        &format!(
            "poison_armed\n{SESSION}ack s=0 v={N}\nerr s=0 dir=r2p code=Poisoned\nend s=0 records={N} t=2\n\
             session s=1 t=3\nhello s=1 d={N}\nserving s=1 from={} oldest=1\nerr s=1 dir=r2p code=Poisoned\nend s=1 records=0 t=4\npoison_done\n",
            N + 1
        ),
    );
    c.must_fail(
        &[7],
        7,
        "a second ERR(Poisoned) from the replica (session 1)",
    );
}

#[test]
fn n10_no_err_poisoned_in_a_closed_window_fails_rule_7() {
    let c = Case::plain(
        "poison-none",
        &format!("poison_armed\n{SESSION}ack s=0 v={N}\nend s=0 records={N} t=2\npoison_done\n"),
    );
    c.must_fail(
        &[7],
        7,
        "0 ERR(Poisoned) from the replica between poison_armed and poison_done, expected exactly 1",
    );
}

/// The proxy file of a replica that streamed `1..=N` in one session.
fn whole_run() -> String {
    format!("{SESSION}ack s=0 v={N}\nend s=0 records={N} t=2\n")
}

#[test]
fn n10_a_hold_in_force_with_the_log_past_it_fails_rule_6() {
    // The run says a hold at s = 10 was in force when the primary stopped.
    let mut c = Case::plain("hold-passed", &whole_run());
    c.hold = Some(10);
    // Without a checkpoint the same inputs pass (oldest is 1).
    assert_eq!(validate(&c.input()).verdict, Verdict::Pass);
    // The primary checkpointed far past the hold.
    let oldest = {
        let (mut wal, _) = Wal::open(&c.root.join("primary"), CFG).expect("open");
        wal.checkpoint(Lsn(90)).expect("checkpoint");
        wal.oldest_lsn().0
    };
    assert!(
        oldest > 11,
        "the checkpoint must pass s + 1 (oldest {oldest})"
    );
    c.must_fail(
        &[6],
        6,
        &format!(
            "a re-seed hold at s = 10 was in force, but the primary's oldest_lsn is {oldest} (> s + 1)"
        ),
    );
}

#[test]
fn n10_two_stale_directories_fail_rule_6() {
    let c = Case::reseeded("two-stale", |_, _| {}, S + 1, OLD);
    write_log(&c.root.join("r0.stale.1"), 1, OLD, |_, _| {});
    c.must_fail(
        &[6],
        6,
        "expected exactly one .stale. directory, found [\"r0.stale.0\", \"r0.stale.1\"]",
    );
}

#[test]
fn n10_reseed_required_after_the_marker_fails_rule_6() {
    let c = Case::reseeded("reseed-after-marker", |_, _| {}, S + 1, OLD);
    let p = c.root.join("r0.proxy");
    let mut proxy = std::fs::read_to_string(&p).unwrap();
    proxy.push_str(&format!(
        "session s=3 t=7\nhello s=3 d={N}\nreseed s=3 oldest=200\nend s=3 records=0 t=8\n"
    ));
    std::fs::write(&p, proxy).unwrap();
    c.must_fail(
        &[6],
        6,
        "RESEED_REQUIRED after the reseed_installed marker (1 time(s))",
    );
}
