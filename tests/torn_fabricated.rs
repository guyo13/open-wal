//! Kickoff M5 — torn-write states on **fabricated** segment files (no FUSE; runs
//! per PR). Audit findings F2 / F3, `docs/research/crash_consistency_audit.md`.
//!
//! Each test builds, with a real `Wal`, the bytes a writer leaves when it has
//! issued the `pwrite` of a batch and has not been told the `fdatasync`
//! returned; then it removes the blocks a power loss did not persist (they read
//! as the zeros that were there before), asserts the resulting image from the
//! bytes, and runs the assertions of kickoff M4 (`torn_common::verify_m4`).
//! The same states are reached through LazyFS `torn-op` / `torn-seq` by
//! `tests/lazyfs_torn.rs` (`scripts/lazyfs-torn.sh`).
//!
//! # The two `known_failing_f2_…` tests
//!
//! They assert the contract (D10: no stale record is ever resurrected; D6:
//! replay returns exactly what was appended) and **the contract does not hold
//! today**. They are marked `#[should_panic(expected = "AUDIT-F2:")]`:
//!
//! - they are **green while the defect exists** (the D10 assertion fails with a
//!   message that starts with that tag);
//! - they go **red when the defect is fixed** (no panic), which is the signal
//!   to remove the attribute;
//! - they go **red on any other failure** (every other assertion panics with a
//!   message that does not contain the tag).
//!
//! A green `known_failing_f2_…` test is therefore **not** coverage of D10. It is
//! a pinned reproduction of a violation.

mod torn_common;

use std::os::unix::fs::FileExt;
use std::path::Path;

use open_wal::{Lsn, Wal, WalConfig};
use torn_common::{
    AtX, Dump, Outcome, Plan, SEG_HEADER, State, Verified, analyze, encode_run, framed, payload,
    scan_bound, verify_m4,
};

const PAYLOAD: usize = 1000;
const FRAMED: u64 = 1024;
const COMMITTED: u64 = 3;
/// Write offset after the three committed records.
const X: u64 = SEG_HEADER + COMMITTED * FRAMED; // 3136

fn seg_path(dir: &Path) -> std::path::PathBuf {
    dir.join("00000000000000000001.wal")
}

fn image(dir: &Path) -> Vec<u8> {
    std::fs::read(seg_path(dir)).unwrap()
}

/// Records `1..=3` committed; then the batch `4..=3+batch` written by a real
/// `commit` (standing in for "`pwrite` done, `fdatasync` not returned").
fn written_log(dir: &Path, cfg: WalConfig, batch: u64) -> Plan {
    assert_eq!(framed(PAYLOAD), FRAMED);
    let (mut wal, _) = Wal::open(dir, cfg).unwrap();
    for lsn in 1..=COMMITTED {
        wal.append(&payload(0, lsn, PAYLOAD)).unwrap();
    }
    assert_eq!(wal.commit().unwrap(), Lsn(COMMITTED));
    for lsn in COMMITTED + 1..=COMMITTED + batch {
        wal.append(&payload(0, lsn, PAYLOAD)).unwrap();
    }
    wal.commit().unwrap();
    drop(wal);

    // The independent encoder agrees with what the WAL wrote, so the offsets
    // and byte ranges below describe the real on-disk layout.
    let img = image(dir);
    let end = (X + batch * FRAMED) as usize;
    assert_eq!(
        &img[SEG_HEADER as usize..end],
        encode_run(1, COMMITTED + batch, PAYLOAD).as_slice(),
        "fabrication assumption broken: the WAL's bytes differ from the spec encoding"
    );
    assert!(img[end..].iter().all(|&b| b == 0));

    Plan {
        cfg,
        payload_len: PAYLOAD,
        acked: COMMITTED,
        appended: COMMITTED + batch,
    }
}

/// A block range that did not persist reads as what was there before: zeros.
fn lose(dir: &Path, from: u64, to: u64) {
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(seg_path(dir))
        .unwrap();
    f.write_all_at(&vec![0u8; (to - from) as usize], from)
        .unwrap();
}

fn dump(dir: &Path, cfg: WalConfig) -> Dump {
    analyze(&image(dir), cfg.max_record_size, Some(PAYLOAD)).unwrap()
}

/// Turn an M4 outcome into panics. Only the D10 / D6 resurrection carries the
/// `AUDIT-F2:` tag.
fn enforce(v: Verified) -> u64 {
    match v.outcome {
        Outcome::Pass { new_commits } => new_commits,
        Outcome::F2 { at_lsn, detail } => panic!(
            "AUDIT-F2: a stale record was resurrected (D10/D6) at new LSN {at_lsn}: {detail}"
        ),
        Outcome::Fail(m) => panic!("M4 assertion failed: {m}"),
        Outcome::OpenErr(e) => panic!("M4 step 1 failed (D9): open returned {e}"),
    }
}

fn cfg(segment_size: u64, max_record_size: u32) -> WalConfig {
    WalConfig {
        segment_size,
        max_record_size,
    }
}

/// Control: a **prefix** of the batch persisted (`[3136, 8192)`), the rest did
/// not. Records 4–7 are whole, record 8 is cut at the block boundary. Recovery
/// may keep 4–7 (never acknowledged, never promised lost) and must truncate at
/// record 8. All five M4 assertions hold.
#[test]
fn torn_tail_prefix_persisted_holds_m4() {
    let d = tempfile::tempdir().unwrap();
    let cfg = cfg(64 * 1024, 8192);
    let plan = written_log(d.path(), cfg, 10);
    lose(d.path(), 8192, X + 10 * FRAMED);

    let s = dump(d.path(), cfg);
    assert_eq!(s.state, State::TornTail, "{}", s.describe());
    assert_eq!((s.run_last, s.x), (7, SEG_HEADER + 7 * FRAMED));

    let v = verify_m4(d.path(), &plan);
    assert_eq!(v.recovered.map(|r| r.0), Some(7));
    enforce(v);
}

/// Control: the block `[4096, 8192)` is lost and the next intact record lies
/// **beyond** the scan bound (`max_record_size = 1024` ⇒ bound 1052). Recovery
/// truncates at record 4 and zeros to EOF, so the stale records 9–13 are gone
/// and nothing is resurrected. This is the D10 mechanism working (§8.2.1).
#[test]
fn hole_longer_than_scan_bound_is_truncated_and_holds_m4() {
    let d = tempfile::tempdir().unwrap();
    let cfg = cfg(64 * 1024, 1024);
    let plan = written_log(d.path(), cfg, 10);
    lose(d.path(), 4096, 8192);

    let s = dump(d.path(), cfg);
    assert_eq!(s.state, State::LongHole, "{}", s.describe());
    let stale = s.stale.unwrap();
    assert_eq!((s.x, stale.offset, stale.lsn), (X, 8256, 9));
    assert!(stale.distance > scan_bound(cfg.max_record_size));

    let v = verify_m4(d.path(), &plan);
    assert_eq!(v.recovered.map(|r| r.0), Some(3));
    assert!(enforce(v) >= 10, "step 4 must write past the old batch");
    // The new timeline's records are on disk now, and nothing follows them.
    let after = analyze(&image(d.path()), cfg.max_record_size, None).unwrap();
    assert_eq!(after.state, State::CleanNoStale, "{}", after.describe());
}

/// **Audit F2 (D10, D6). Known failing: green while the defect exists.**
///
/// The first 4 KiB block the batch touched, `[3136, 4096)`, did not persist;
/// the rest of the batch did. The tear is on a 4096-byte file offset. Record
/// 4's header is zero, so recovery reports a clean tail at 3136 and leaves
/// records 5–13 in place. The first new record committed at 3136 is followed
/// on disk by the old record 5, and the log bridges to the old timeline.
///
/// The assertion is the contract's: after `commit` returns `Ok(n)` the reader
/// ends at `n` and a reopen reports `durable_lsn == n`. See the module docs for
/// what `should_panic` means here.
#[test]
#[should_panic(expected = "AUDIT-F2:")]
fn known_failing_f2_first_block_lost_resurrects_stale_records() {
    let d = tempfile::tempdir().unwrap();
    let cfg = cfg(64 * 1024, 8192);
    let plan = written_log(d.path(), cfg, 10);
    lose(d.path(), X, 4096);

    // The intended state, from the bytes, before recovery runs.
    let s = dump(d.path(), cfg);
    assert_eq!(s.state, State::F2, "{}", s.describe());
    assert_eq!((s.run_last, s.x, s.at_x), (3, X, AtX::ZeroHeader));
    let stale = s.stale.unwrap();
    assert_eq!((stale.offset, stale.lsn, stale.chain), (X + FRAMED, 5, 9));

    enforce(verify_m4(d.path(), &plan));
}

/// **Audit F2(b) (D10, D6). Known failing: green while the defect exists.**
///
/// A crash inside recovery's own zeroing. The batch 4–83 lost `[4096, 16384)`;
/// the next intact record (17, at 16448) is beyond the scan bound, so recovery
/// correctly decides "torn tail" and starts `zero_to_eof(3136)`, which writes
/// 64 KiB chunks in ascending order and syncs once at the end. A process crash
/// after the first chunk leaves `[3136, 68672)` zero and records 68–83 intact
/// (the segment is 256 KiB, so more than one chunk was owed). The next `open`
/// sees a zero header at 3136, reports a clean tail, and never finishes the
/// zeroing. Sixty-four new records later the log bridges to the old record 68.
#[test]
#[should_panic(expected = "AUDIT-F2:")]
fn known_failing_f2b_crash_inside_zeroing_resurrects_stale_records() {
    let d = tempfile::tempdir().unwrap();
    let cfg = cfg(256 * 1024, 8192);
    let plan = written_log(d.path(), cfg, 80);
    lose(d.path(), 4096, 16384);

    // Before the zeroing: a state in which recovery truncates (correctly).
    let s = dump(d.path(), cfg);
    assert_eq!(s.state, State::LongHole, "{}", s.describe());
    assert_eq!(s.x, X);
    assert!(s.stale.unwrap().distance > scan_bound(cfg.max_record_size));
    assert!(cfg.segment_size - X > 2 * 64 * 1024);

    // The first 64 KiB chunk of `zero_to_eof(3136)` was applied; then the crash.
    lose(d.path(), X, X + 64 * 1024);
    let s = dump(d.path(), cfg);
    assert_eq!(s.state, State::F2, "{}", s.describe());
    assert_eq!((s.run_last, s.x, s.at_x), (3, X, AtX::ZeroHeader));
    let stale = s.stale.unwrap();
    assert_eq!(
        (stale.offset, stale.lsn, stale.chain),
        (X + 64 * 1024, 68, 16)
    );

    enforce(verify_m4(d.path(), &plan));
}

/// **Audit F3 (D9 against D5). Characterization only: no verdict is pinned.**
///
/// The middle block `[4096, 8192)` of a never-acknowledged batch is lost.
/// Record 4 is torn and record 9 (at 8256) is intact and inside the scan bound.
/// Spec §8.2 step 5 mandates `TornMidLog` for "invalid record, valid
/// continuation within the bound" (D5); the audit says that `open` failing after
/// an ordinary power loss, with nothing acknowledged lost, breaks D9. The bytes
/// cannot tell the two cases apart, and which invariant gives is an owner
/// decision.
///
/// This test asserts only: the state was reached, nothing acknowledged was
/// lost on disk, `open` does not panic, and no record is surfaced that was not
/// appended. It prints what `open` did.
#[test]
fn f3_middle_block_of_unacked_batch_lost_characterization() {
    let d = tempfile::tempdir().unwrap();
    let cfg = cfg(64 * 1024, 8192);
    let plan = written_log(d.path(), cfg, 10);
    lose(d.path(), 4096, 8192);

    // `analyze` also checks records 1..=3 carry their appended payloads.
    let s = dump(d.path(), cfg);
    assert_eq!(s.state, State::F3, "{}", s.describe());
    assert_eq!((s.run_last, s.x, s.at_x), (3, X, AtX::Torn));
    let stale = s.stale.unwrap();
    assert_eq!((stale.offset, stale.lsn), (8256, 9));
    assert!(stale.within_scan_bound);
    assert!(s.run_last >= plan.acked);

    match Wal::open(d.path(), cfg) {
        Err(e) => println!("AUDIT-F3 observed: open returned Err({e:?})"),
        Ok((wal, report)) => {
            println!(
                "AUDIT-F3 observed: open returned Ok(durable_lsn = {}, tail = {:?})",
                report.durable_lsn.0, report.tail_state
            );
            let mut r = wal.reader_from(Lsn(0)).unwrap();
            let mut expected = 1u64;
            while let Some(item) = r.next() {
                let (lsn, bytes) = item.unwrap();
                assert_eq!(lsn, Lsn(expected), "replay must be dense");
                assert!(lsn.0 <= plan.appended, "record {lsn:?} was never appended");
                assert_eq!(
                    bytes,
                    payload(0, expected, PAYLOAD).as_slice(),
                    "record {expected} is not what was appended"
                );
                expected += 1;
            }
            assert!(expected > plan.acked, "an acknowledged record is missing");
        }
    }
}
