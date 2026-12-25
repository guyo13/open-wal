//! N4 — validator sanity (kickoff I). Hand-made directories and files, each
//! with one defect, must make the validator FAIL on the named rule; a missing
//! input is HARNESS-ERROR, never PASS and never FAIL. Run through the library
//! and through the `repl_validate` binary (exit codes).

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;

use open_wal::{Wal, WalConfig};
use open_wal_replica_harness::payload::payload;
use open_wal_replica_harness::validate::{Input, ReplicaInput, Verdict, validate};

const SEED: u64 = 77;
const CFG: WalConfig = WalConfig {
    segment_size: 4096,
    max_record_size: 256,
};
const N: u64 = 120;

/// Write records `1..=n` of incarnation 1 into a new WAL at `dir`; `tweak`
/// may alter a payload.
fn write_log(dir: &Path, n: u64, tweak: impl Fn(u64, &mut Vec<u8>)) {
    let (mut wal, _) = Wal::open(dir, CFG).expect("open");
    for lsn in 1..=n {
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

fn proxy_file(ack: u64) -> String {
    format!(
        "session s=0 t=1\nhello s=0 d=0\nserving s=0 from=1 oldest=1\nack s=0 v={ack}\nhb s=0 v={ack}\nend s=0 records={ack}\n"
    )
}

struct Case {
    root: PathBuf,
}

impl Case {
    /// A correct run: the primary holds `1..=N`, the replica `1..=replica_n`.
    fn new(name: &str, replica_n: u64, tweak: impl Fn(u64, &mut Vec<u8>)) -> Case {
        let root = common::root(&format!("n4-{name}"));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        write_log(&root.join("primary"), N, |_, _| {});
        write_log(&root.join("r0"), replica_n, tweak);
        std::fs::write(root.join("primary.ledger"), ledger(N)).unwrap();
        std::fs::write(root.join("r0.proxy"), proxy_file(replica_n.min(N))).unwrap();
        Case { root }
    }

    fn input(&self, quiesced: bool) -> Input {
        Input {
            primary_dir: self.root.join("primary"),
            ledger: self.root.join("primary.ledger"),
            replicas: vec![ReplicaInput {
                name: "r0".into(),
                dir: self.root.join("r0"),
                proxy_file: self.root.join("r0.proxy"),
                archive: false,
                base: 1,
                reseed_driven: false,
                reseeded_at: None,
                hold_at_end: None,
            }],
            seed: SEED,
            wal_config: CFG,
            quiesced,
            never_gives_up: true,
        }
    }

    /// The same inputs through the `repl_validate` binary.
    fn binary(&self, quiesced: bool) -> (i32, String) {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_repl_validate"));
        cmd.arg("--primary-dir")
            .arg(self.root.join("primary"))
            .arg("--ledger")
            .arg(self.root.join("primary.ledger"))
            .arg("--seed")
            .arg(SEED.to_string())
            .arg("--segment-size")
            .arg(CFG.segment_size.to_string())
            .arg("--max-record-size")
            .arg(CFG.max_record_size.to_string())
            .arg("--replica")
            .arg(format!(
                "r0:{}:{}",
                self.root.join("r0").display(),
                self.root.join("r0.proxy").display()
            ));
        if quiesced {
            cmd.arg("--quiesced");
        }
        let out = cmd.output().expect("run repl_validate");
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stdout).into_owned(),
        )
    }

    /// Must FAIL on exactly `rules`, with a violation containing `needle`.
    fn must_fail(&self, rules: &[u8], on: u8, needle: &str) {
        let r = validate(&self.input(false));
        println!("{}", r.summary());
        assert_eq!(r.verdict, Verdict::Fail, "{}", r.summary());
        assert_eq!(r.failed(), rules, "{}", r.summary());
        assert!(
            r.violations(on).iter().any(|v| v.contains(needle)),
            "rule {on} must mention '{needle}': {}",
            r.summary()
        );
        let (code, text) = self.binary(false);
        assert_eq!(code, 1, "repl_validate must exit 1 (FAIL):\n{text}");
        std::fs::remove_dir_all(&self.root).unwrap();
    }
}

#[test]
fn n4_correct_directories_pass() {
    let c = Case::new("pass-partial", 96, |_, _| {});
    let r = validate(&c.input(false));
    assert_eq!(r.verdict, Verdict::Pass, "{}", r.summary());
    assert_eq!(
        (r.primary_durable, r.replica_durable[0]),
        (Some(N), Some(96))
    );
    assert_eq!(c.binary(false).0, 0);
    // The same directories do not pass as a quiesced run: the replica is
    // behind (rule 5).
    let r = validate(&c.input(true));
    assert_eq!(r.failed(), [5], "{}", r.summary());
    assert_eq!(c.binary(true).0, 1);
    std::fs::remove_dir_all(&c.root).unwrap();

    let c = Case::new("pass-quiesced", N, |_, _| {});
    let r = validate(&c.input(true));
    assert_eq!(r.verdict, Verdict::Pass, "{}", r.summary());
    assert_eq!(c.binary(true).0, 0);
    std::fs::remove_dir_all(&c.root).unwrap();
}

#[test]
fn n4_a_replica_one_record_ahead_fails_rule_2() {
    let c = Case::new("ahead", N + 1, |_, _| {});
    c.must_fail(&[2], 2, "durable_r 121 > the primary's durable_lsn 120");
}

#[test]
fn n4_one_flipped_byte_fails_rule_2() {
    // LSN 50 has a non-empty payload (50 % 16 == 2).
    let c = Case::new("flipped", 96, |lsn, p| {
        if lsn == 50 {
            let at = p.len() / 2;
            p[at] ^= 0x01;
        }
    });
    c.must_fail(&[2], 2, "record 50 differs from the primary's record");
}

#[test]
fn n4_a_gap_fails_rule_2() {
    let c = Case::new("gap", 96, |_, _| {});
    let mut segs: Vec<PathBuf> = std::fs::read_dir(c.root.join("r0"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "wal"))
        .collect();
    segs.sort();
    assert!(
        segs.len() >= 3,
        "need a middle segment, have {}",
        segs.len()
    );
    std::fs::remove_file(&segs[1]).unwrap();
    c.must_fail(&[2], 2, "recovery failed");
}

#[test]
fn n4_an_ack_one_above_durable_fails_rule_3() {
    let c = Case::new("ack-above", 96, |_, _| {});
    std::fs::write(c.root.join("r0.proxy"), proxy_file(97)).unwrap();
    c.must_fail(
        &[3],
        3,
        "ACK (session 0) = 97 > its recovered durable_lsn 96",
    );
}

#[test]
fn n4_a_ledger_hole_inside_an_incarnation_fails_rule_1() {
    let c = Case::new("ledger-hole", 96, |_, _| {});
    let holed: String = ledger(N)
        .lines()
        .filter(|l| *l != "BATCH 1 41 48")
        .map(|l| format!("{l}\n"))
        .collect();
    std::fs::write(c.root.join("primary.ledger"), holed).unwrap();
    c.must_fail(
        &[1],
        1,
        "batches are not dense: BATCH starts at 49, expected 41",
    );
}

#[test]
fn n4_a_missing_input_is_a_harness_error() {
    let c = Case::new("missing", 96, |_, _| {});
    std::fs::remove_file(c.root.join("r0.proxy")).unwrap();
    let r = validate(&c.input(false));
    assert_eq!(r.verdict, Verdict::HarnessError, "{}", r.summary());
    assert_eq!(c.binary(false).0, 4);
    std::fs::remove_dir_all(c.root.join("r0")).unwrap();
    assert_eq!(validate(&c.input(false)).verdict, Verdict::HarnessError);
    std::fs::remove_dir_all(&c.root).unwrap();
}

#[test]
fn n4_a_torn_final_ledger_line_is_tolerated() {
    let c = Case::new("torn-ledger", 96, |_, _| {});
    let mut l = ledger(N - 8);
    l.push_str("BATCH 1 113 1"); // torn: the primary died inside the write
    std::fs::write(c.root.join("primary.ledger"), l).unwrap();
    let r = validate(&c.input(false));
    assert_eq!(r.verdict, Verdict::Pass, "{}", r.summary());
    std::fs::remove_dir_all(&c.root).unwrap();
}
