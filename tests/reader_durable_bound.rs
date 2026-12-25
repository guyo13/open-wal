//! §15.2, audit F5 — the reader stops at `durable_lsn`: test **O2c**, the half
//! that needs no fault injection.
//!
//! A `Reader` never yields a record above the `durable_lsn` its `Wal` had when
//! the reader was created. Records above that watermark are in the files only
//! on a handle whose last `commit` failed (written, sync failed); those cases
//! are O2a / O2b in `tests/fsync_fault_gate.rs`, which need the EIO shim
//! (`scripts/m8/fsync-fault.sh`).
//!
//! This file pins the other direction: **on a healthy handle nothing changed**.
//! `reader_from(from)` yields exactly `from..=durable_lsn`, byte-identical,
//! across segment boundaries; staged (appended, uncommitted) records are never
//! yielded; at the end `position()` is `Some`, names `durable_lsn + 1`, and
//! resumes to an empty stream whose own `position()` is `Some` again. A bound
//! that was one too low would drop the last durable record here.

use proptest::prelude::*;
use proptest::test_runner::TestCaseError;

use open_wal::{Lsn, Wal, WalConfig};

/// 256-byte segments (192 usable) and a 165-byte max record: most records
/// nearly fill a segment, so a stream crosses many segment boundaries.
fn tiny() -> WalConfig {
    WalConfig {
        segment_size: 256,
        max_record_size: 165,
    }
}

/// Drain `reader_from(from)` on `wal` and check it against `model` (record `i`
/// of the model has LSN `i + 1`), then check the end position and its resume.
fn check_from(wal: &Wal, model: &[Vec<u8>], from: u64, what: &str) -> Result<(), TestCaseError> {
    let durable = wal.durable_lsn().0;
    prop_assert!(durable as usize <= model.len());

    let mut r = wal.reader_from(Lsn(from)).unwrap();
    let mut expect = from.max(1);
    while let Some(item) = r.next() {
        let (lsn, payload) = item.unwrap();
        prop_assert_eq!(lsn.0, expect, "{}: dense from {}", what, from);
        prop_assert!(
            lsn.0 <= durable,
            "{}: yielded record {} above durable_lsn {}",
            what,
            lsn.0,
            durable
        );
        prop_assert_eq!(
            payload,
            &model[(lsn.0 - 1) as usize][..],
            "{}: record {} is not byte-identical",
            what,
            lsn.0
        );
        expect += 1;
    }
    // Exactly `from..=durable`: the stream did not stop early.
    prop_assert_eq!(
        expect,
        durable.max(from.max(1) - 1) + 1,
        "{}: reader_from({}) must yield through durable_lsn {}",
        what,
        from,
        durable
    );

    // A clean end of log is still resumable, at `durable + 1` when the reader
    // actually reached the end of the log.
    let pos = r.position();
    prop_assert!(
        pos.is_some(),
        "{}: a reader that ended at a clean end of log must have a position",
        what
    );
    let pos = pos.unwrap();
    if from <= durable + 1 {
        prop_assert_eq!(pos.next_lsn(), Lsn(durable + 1), "{}: end position", what);
    }
    drop(r);

    // Resuming there yields nothing, and that reader is resumable too.
    let mut resumed = wal.reader_at(pos).unwrap();
    prop_assert!(
        resumed.next().is_none(),
        "{}: a reader resumed at the end position must yield nothing",
        what
    );
    prop_assert_eq!(
        resumed.position(),
        Some(pos),
        "{}: the resumed reader's end position",
        what
    );
    Ok(())
}

/// Every interesting `from` for a log whose durable watermark is `durable`.
fn froms(durable: u64) -> Vec<u64> {
    let mut v = vec![0, 1, durable / 2, durable.saturating_sub(1), durable];
    v.push(durable + 1);
    v.sort_unstable();
    v.dedup();
    v
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// O2c: arbitrary payloads and commit points on tiny segments. Checked on
    /// the live handle after every commit (with whatever is staged above the
    /// watermark), and again after a reopen.
    #[test]
    fn o2c_healthy_reader_yields_exactly_through_durable(
        ops in prop::collection::vec(
            (prop::collection::vec(any::<u8>(), 0..=165usize), any::<bool>()),
            1..32,
        ),
        staged_tail in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..=165usize), 0..3),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let cfg = tiny();
        let mut model: Vec<Vec<u8>> = Vec::new();
        {
            let (mut wal, _) = Wal::open(dir.path(), cfg).unwrap();
            for (p, commit_after) in &ops {
                let lsn = wal.append(p).unwrap();
                model.push(p.clone());
                prop_assert_eq!(lsn.0, model.len() as u64);
                if *commit_after {
                    prop_assert_eq!(wal.commit().unwrap().0, model.len() as u64);
                    // Live handle, nothing staged.
                    check_from(&wal, &model, 0, "live, after a commit")?;
                }
            }
            prop_assert_eq!(wal.commit().unwrap().0, model.len() as u64);
            let durable = wal.durable_lsn().0;
            for from in froms(durable) {
                check_from(&wal, &model, from, "live, all committed")?;
            }

            // Staged records sit above the watermark in memory only: a reader
            // yields none of them and still ends resumable at `durable + 1`.
            for p in &staged_tail {
                wal.append(p).unwrap();
                model.push(p.clone());
            }
            prop_assert_eq!(wal.durable_lsn().0, durable);
            for from in froms(durable) {
                check_from(&wal, &model, from, "live, records staged")?;
            }
            // Dropped without committing the staged tail.
            model.truncate(durable as usize);
        }

        let (wal, report) = Wal::open(dir.path(), cfg).unwrap();
        prop_assert_eq!(report.durable_lsn.0, model.len() as u64);
        for from in froms(report.durable_lsn.0) {
            check_from(&wal, &model, from, "after a reopen")?;
        }
    }
}

/// O2c, fixed table: a three-segment log whose last record is the last durable
/// one, read from each segment base and from inside each segment.
#[test]
fn o2c_table_three_segments() {
    let dir = tempfile::tempdir().unwrap();
    // 512-byte segments, 100-byte payloads (a 120-byte frame): 3 per segment.
    let cfg = WalConfig {
        segment_size: 512,
        max_record_size: 256,
    };
    let model: Vec<Vec<u8>> = (1..=8u64).map(|l| vec![l as u8; 100]).collect();
    let (mut wal, _) = Wal::open(dir.path(), cfg).unwrap();
    for p in &model {
        wal.append(p).unwrap();
    }
    assert_eq!(wal.commit().unwrap(), Lsn(8));
    let segments = std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".wal")
        })
        .count();
    assert_eq!(segments, 3, "fixture: 3 + 3 + 2 records");
    for from in 0..=9u64 {
        check_from(&wal, &model, from, "table").unwrap();
    }
}
