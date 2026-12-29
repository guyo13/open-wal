//! Kickoff Q1 (audit F3, Part A; spec v7.3 §6, §8.1.1) —
//! `OpenOptions::acknowledged_floor`.
//!
//! With a floor, `open` runs all of recovery's reads first and, if the
//! `durable_lsn` it would report is below the floor, returns
//! `WalError::BelowAcknowledgedFloor` **before it writes anything**. Every
//! other error keeps its precedence, and an `open` whose floor is satisfied is
//! the same `open` as one without a floor.
//!
//! Method: every expectation about "what an `open` without a floor does" is
//! taken from a real no-floor `open` on an identical **copy** of the directory
//! (the reference), never restated by hand. "The bytes are unchanged" compares
//! the name and full content of every file in the directory.
//!
//! The configuration is pinned (`segment_size = 4 × 64 KiB`,
//! `max_record_size = 1024`) because recovery's verify read and zero write work
//! in 64 KiB chunks: stale bytes are placed in the **last** chunk so that a
//! premature or partial zero write changes the image.

mod torn_common;

use std::collections::BTreeMap;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use open_wal::{Lsn, RecoveryReport, TailState, Wal, WalConfig, WalError};
use proptest::prelude::*;
use torn_common::{SEG_HEADER, encode, framed, payload};

const CHUNK: u64 = 64 * 1024;
const SEGMENT_SIZE: u64 = 4 * CHUNK;
const MAX_RECORD_SIZE: u32 = 1024;
const PAYLOAD: usize = 1000;
const FRAMED: u64 = 1024;
/// Records of `PAYLOAD` bytes that fit one segment.
const PER_SEGMENT: u64 = (SEGMENT_SIZE - SEG_HEADER) / FRAMED; // 255

const CFG: WalConfig = WalConfig {
    segment_size: SEGMENT_SIZE,
    max_record_size: MAX_RECORD_SIZE,
};

// ---------------------------------------------------------------- helpers ---

fn seg_name(base: u64) -> String {
    format!("{base:020}.wal")
}

fn seg_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(seg_name(base))
}

fn poke(dir: &Path, base: u64, offset: u64, bytes: &[u8]) {
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(seg_path(dir, base))
        .unwrap();
    f.write_all_at(bytes, offset).unwrap();
    f.sync_data().unwrap();
}

/// Name → full content of every entry of `dir` (all are regular files here).
/// Comparing two snapshots compares the listing and every byte.
fn snapshot(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    for e in std::fs::read_dir(dir).unwrap() {
        let e = e.unwrap();
        let name = e.file_name().into_string().unwrap();
        assert!(
            e.file_type().unwrap().is_file(),
            "unexpected non-file {name}"
        );
        out.insert(name, std::fs::read(e.path()).unwrap());
    }
    out
}

fn listing(dir: &Path) -> Vec<String> {
    snapshot(dir).into_keys().collect()
}

/// Names of the files that differ between two snapshots (for messages; the
/// content is megabytes).
fn diff(a: &BTreeMap<String, Vec<u8>>, b: &BTreeMap<String, Vec<u8>>) -> Vec<String> {
    let mut out = Vec::new();
    for k in a.keys().chain(b.keys()) {
        if a.get(k) != b.get(k) && !out.contains(k) {
            out.push(k.clone());
        }
    }
    out
}

fn assert_same(a: &BTreeMap<String, Vec<u8>>, b: &BTreeMap<String, Vec<u8>>, what: &str) {
    assert!(
        a == b,
        "{what}: the directory changed; files that differ or appeared/disappeared: {:?}",
        diff(a, b)
    );
}

/// Copy every file of `src` into a fresh directory under `scratch`.
fn copy_dir(src: &Path, scratch: &Path, tag: &str) -> PathBuf {
    let dst = scratch.join(tag);
    std::fs::create_dir(&dst).unwrap();
    for (name, bytes) in snapshot(src) {
        std::fs::write(dst.join(name), bytes).unwrap();
    }
    dst
}

fn open_floor(dir: &Path, floor: u64) -> Result<(Wal, RecoveryReport), WalError> {
    Wal::options().acknowledged_floor(Lsn(floor)).open(dir, CFG)
}

/// What a no-floor `open` reports and leaves behind, taken on a copy.
struct Reference {
    report: RecoveryReport,
    after: BTreeMap<String, Vec<u8>>,
}

fn reference(state: &Path, scratch: &Path, tag: &str) -> Reference {
    let copy = copy_dir(state, scratch, tag);
    let (wal, report) = Wal::open(&copy, CFG)
        .unwrap_or_else(|e| panic!("{tag}: the reference (no-floor) open must succeed, got {e:?}"));
    drop(wal);
    Reference {
        report,
        after: snapshot(&copy),
    }
}

fn same_report(a: &RecoveryReport, b: &RecoveryReport) -> bool {
    (
        a.oldest_lsn,
        a.durable_lsn,
        a.tail_state,
        a.segments_scanned,
    ) == (
        b.oldest_lsn,
        b.durable_lsn,
        b.tail_state,
        b.segments_scanned,
    )
}

/// Append and commit records `from..=to` (generation 0), one batch.
fn commit_run(wal: &mut Wal, from: u64, to: u64) {
    for lsn in from..=to {
        assert_eq!(wal.append(&payload(0, lsn, PAYLOAD)).unwrap(), Lsn(lsn));
    }
    assert_eq!(wal.commit().unwrap(), Lsn(to));
}

/// A one-segment log of `n` committed records; returns the end of records.
fn committed_log(dir: &Path, n: u64) -> u64 {
    assert_eq!(framed(PAYLOAD), FRAMED);
    let (mut wal, _) = Wal::open(dir, CFG).unwrap();
    commit_run(&mut wal, 1, n);
    SEG_HEADER + n * FRAMED
}

/// Three segments: bases 1, 256, 511; the active one holds 10 records.
/// Returns `k`.
fn three_segments(dir: &Path) -> u64 {
    let (mut wal, _) = Wal::open(dir, CFG).unwrap();
    let k = 2 * PER_SEGMENT + 10;
    commit_run(&mut wal, 1, PER_SEGMENT);
    commit_run(&mut wal, PER_SEGMENT + 1, 2 * PER_SEGMENT);
    commit_run(&mut wal, 2 * PER_SEGMENT + 1, k);
    drop(wal);
    assert_eq!(
        listing(dir),
        vec![
            seg_name(1),
            seg_name(PER_SEGMENT + 1),
            seg_name(2 * PER_SEGMENT + 1),
            "LOCK".to_string()
        ]
    );
    k
}

// ----------------------------------------------------------------- states ---

/// The states of Q1-1. Each builder leaves a closed log in `dir` and returns
/// the `k` and the tail state a no-floor `open` is expected to report (the
/// table then checks that expectation against the reference open as well).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    CleanTail,
    TornTail,
    StaleBytes,
    EmptyActive,
    ThreeSegments,
    EndsAtMax,
    Checkpointed,
}

const ALL_STATES: [State; 7] = [
    State::CleanTail,
    State::TornTail,
    State::StaleBytes,
    State::EmptyActive,
    State::ThreeSegments,
    State::EndsAtMax,
    State::Checkpointed,
];

/// Offset of a CRC-valid stale record in the last 64 KiB chunk of a segment.
const STALE_AT: u64 = 3 * CHUNK + 4096 + 8;

fn build(state: State, dir: &Path) -> (u64, TailState) {
    match state {
        State::CleanTail => {
            committed_log(dir, 5);
            (5, TailState::Clean)
        }
        State::TornTail => {
            // Record 5 damaged in its payload: its header stays, its CRC fails,
            // nothing valid follows ⇒ a torn tail at record 5's offset.
            let end = committed_log(dir, 5);
            let x = end - FRAMED;
            let f = std::fs::File::open(seg_path(dir, 1)).unwrap();
            let mut b = [0u8; 1];
            f.read_exact_at(&mut b, x + 100).unwrap();
            poke(dir, 1, x + 100, &[b[0] ^ 0xFF]);
            (
                4,
                TailState::TruncatedAt {
                    segment_base: Lsn(1),
                    offset: x,
                },
            )
        }
        State::StaleBytes => {
            let x = committed_log(dir, 5);
            assert!(STALE_AT > x + 2 * CHUNK && STALE_AT % 8 == 0);
            poke(dir, 1, STALE_AT, &encode(200, 0, &payload(0, 200, PAYLOAD)));
            (
                5,
                TailState::StaleBytesCleared {
                    segment_base: Lsn(1),
                    offset: x,
                    first_stale: STALE_AT,
                },
            )
        }
        State::EmptyActive => {
            // A full segment 1..=255, then an empty segment based at 256 (what
            // a crash right after a roll leaves). The empty segment is a real
            // one, made by a seeded cold start elsewhere and copied in.
            {
                let (mut wal, _) = Wal::open(dir, CFG).unwrap();
                commit_run(&mut wal, 1, PER_SEGMENT);
            }
            let side = dir.join("side");
            let base = PER_SEGMENT + 1;
            drop(Wal::options().seed(Lsn(base)).open(&side, CFG).unwrap());
            std::fs::rename(seg_path(&side, base), seg_path(dir, base)).unwrap();
            std::fs::remove_dir_all(&side).unwrap();
            (PER_SEGMENT, TailState::Clean)
        }
        State::ThreeSegments => (three_segments(dir), TailState::Clean),
        State::EndsAtMax => {
            let max = u64::MAX;
            let (mut wal, _) = Wal::options().seed(Lsn(max - 2)).open(dir, CFG).unwrap();
            commit_run(&mut wal, max - 2, max);
            (max, TailState::Clean)
        }
        State::Checkpointed => {
            let k = three_segments(dir);
            let (mut wal, _) = Wal::open(dir, CFG).unwrap();
            wal.checkpoint(Lsn(PER_SEGMENT)).unwrap();
            assert_eq!(wal.oldest_lsn(), Lsn(PER_SEGMENT + 1));
            (k, TailState::Clean)
        }
    }
}

/// Build `state` in `<scratch>/state` and check the builder's own expectation
/// against a reference open.
fn built(state: State, scratch: &Path) -> (PathBuf, u64, Reference) {
    let dir = scratch.join("state");
    std::fs::create_dir(&dir).unwrap();
    let (k, tail) = build(state, &dir);
    let r = reference(&dir, scratch, "reference");
    assert_eq!(
        (r.report.durable_lsn, r.report.tail_state),
        (Lsn(k), tail),
        "{state:?}: the state is not what the test meant to build"
    );
    (dir, k, r)
}

// ------------------------------------------------------------------- Q1-1 ---

/// Q1-1, one state: floors `k − 1`, `k`, `k + 1` (and any `extra`). `Ok`
/// exactly when `floor ≤ k`; on `Ok` the report and every byte equal the
/// reference; on `Err` the three fields, with the reference's tail state.
fn table(state: State, extra_floors: &[u64]) {
    let tmp = tempfile::tempdir().unwrap();
    let (dir, k, r) = built(state, tmp.path());

    let mut floors = vec![k];
    if k > 1 {
        floors.push(k - 1); // `0` is "no floor", so `k − 1` exists only above it
    }
    if let Some(above) = k.checked_add(1) {
        floors.push(above);
    }
    floors.extend_from_slice(extra_floors);

    for floor in floors {
        let what = format!("{state:?}, k = {k}, floor = {floor}");
        let copy = copy_dir(&dir, tmp.path(), &format!("floor-{floor}"));
        let before = snapshot(&copy);
        match open_floor(&copy, floor) {
            Ok((wal, report)) => {
                assert!(
                    floor <= k,
                    "{what}: open succeeded although the log ends below the floor \
                     (reported durable_lsn {:?})",
                    report.durable_lsn
                );
                assert_eq!(wal.durable_lsn(), Lsn(k), "{what}");
                drop(wal);
                assert!(
                    same_report(&report, &r.report),
                    "{what}: report {report:?} differs from the no-floor open's {:?}",
                    r.report
                );
                assert_same(
                    &snapshot(&copy),
                    &r.after,
                    &format!("{what}: bytes after open vs the no-floor open"),
                );
            }
            Err(WalError::BelowAcknowledgedFloor {
                floor: f,
                recovered,
                tail_state,
            }) => {
                assert!(
                    floor > k,
                    "{what}: open refused a log that ends at or above the floor"
                );
                assert_eq!(f, Lsn(floor), "{what}: the error's floor");
                assert_eq!(
                    recovered,
                    Lsn(k),
                    "{what}: `recovered` must be the durable_lsn a no-floor open reports"
                );
                assert_eq!(
                    tail_state, r.report.tail_state,
                    "{what}: `tail_state` must be the one a no-floor open reports"
                );
                assert_same(&before, &snapshot(&copy), &format!("{what}: refused open"));
            }
            Err(e) => panic!("{what}: unexpected error {e:?}"),
        }
    }
}

#[test]
fn q1_1_table_clean_tail() {
    table(State::CleanTail, &[]);
}

#[test]
fn q1_1_table_torn_tail() {
    // Also the LSN of the damaged record's successor and a far floor.
    table(State::TornTail, &[6, 1_000_000]);
}

#[test]
fn q1_1_table_stale_bytes_in_the_last_chunk() {
    table(State::StaleBytes, &[200]);
}

#[test]
fn q1_1_table_empty_active_segment_after_a_roll() {
    table(State::EmptyActive, &[]);
}

#[test]
fn q1_1_table_three_segments() {
    table(State::ThreeSegments, &[1, PER_SEGMENT]);
}

#[test]
fn q1_1_table_log_that_ends_at_u64_max() {
    // `k + 1` does not exist; `k` and `k − 1` must both pass.
    table(State::EndsAtMax, &[1]);
}

#[test]
fn q1_1_table_checkpointed_log_with_the_floor_below_oldest_lsn() {
    // oldest_lsn = 256: floors 1 and 255 are below it and pass (the floor is
    // compared with durable_lsn only).
    table(State::Checkpointed, &[1, PER_SEGMENT]);
}

// ------------------------------------------------------------------- Q1-2 ---

/// Q1-2: a refusal leaves no trace. Both states have non-zero bytes in the
/// range the zero write covers, so a zero write issued before the floor check
/// changes the image.
fn refusal_leaves_no_trace(state: State) {
    let tmp = tempfile::tempdir().unwrap();
    let (dir, k, r) = built(state, tmp.path());
    assert_ne!(r.report.tail_state, TailState::Clean);

    let before = snapshot(&dir);
    let err = open_floor(&dir, k + 1).map(|_| ()).unwrap_err();
    assert!(
        matches!(
            err,
            WalError::BelowAcknowledgedFloor { floor, recovered, tail_state }
                if floor == Lsn(k + 1) && recovered == Lsn(k) && tail_state == r.report.tail_state
        ),
        "{state:?}: expected BelowAcknowledgedFloor, got {err:?}"
    );
    assert_same(
        &before,
        &snapshot(&dir),
        &format!("{state:?}: a refused open must write nothing (no zero write, no rename)"),
    );

    // The same directory then opens without a floor exactly as the copy did.
    let (wal, report) = Wal::open(&dir, CFG).unwrap();
    drop(wal);
    assert!(
        same_report(&report, &r.report),
        "{state:?}: no-floor open after the refusal reported {report:?}, the copy {:?}",
        r.report
    );
    assert_same(
        &snapshot(&dir),
        &r.after,
        &format!("{state:?}: no-floor open after the refusal vs the copy"),
    );
}

#[test]
fn q1_2_refusal_leaves_no_trace_torn_tail() {
    refusal_leaves_no_trace(State::TornTail);
}

#[test]
fn q1_2_refusal_leaves_no_trace_stale_bytes() {
    refusal_leaves_no_trace(State::StaleBytes);
}

// ------------------------------------------------------------------- Q1-3 ---

fn refused(res: Result<(Wal, RecoveryReport), WalError>, floor: u64, recovered: u64, what: &str) {
    match res {
        Err(WalError::BelowAcknowledgedFloor {
            floor: f,
            recovered: r,
            tail_state,
        }) => {
            assert_eq!((f, r), (Lsn(floor), Lsn(recovered)), "{what}");
            assert_eq!(tail_state, TailState::Clean, "{what}");
        }
        Ok((_, rep)) => panic!("{what}: expected a refusal, got Ok({rep:?})"),
        Err(e) => panic!("{what}: expected a refusal, got {e:?}"),
    }
}

/// Q1-3: a missing directory with a floor is refused before anything is
/// created — neither the directory nor a missing parent exists afterwards.
#[test]
fn q1_3_missing_directory_is_refused_and_nothing_is_created() {
    let tmp = tempfile::tempdir().unwrap();
    let parent = tmp.path().join("missing-parent");
    let dir = parent.join("wal");
    refused(open_floor(&dir, 5), 5, 0, "missing dir, missing parent");
    assert!(
        !dir.exists(),
        "the WAL directory must not have been created"
    );
    assert!(
        !parent.exists(),
        "a missing parent must not have been created"
    );
    assert_eq!(listing(tmp.path()), Vec::<String>::new());

    let dir = tmp.path().join("wal");
    refused(open_floor(&dir, 1), 1, 0, "missing dir, floor 1");
    assert!(
        !dir.exists(),
        "the WAL directory must not have been created"
    );
}

/// Q1-3: an existing empty directory is refused; `LOCK` is the one thing a
/// refused open may leave.
#[test]
fn q1_3_existing_empty_directory_is_refused_and_holds_only_lock() {
    let tmp = tempfile::tempdir().unwrap();
    refused(open_floor(tmp.path(), 5), 5, 0, "existing empty dir");
    assert_eq!(listing(tmp.path()), vec!["LOCK".to_string()]);
    assert_eq!(std::fs::metadata(tmp.path().join("LOCK")).unwrap().len(), 0);
}

/// Q1-3: on a cold start the value compared is `seed − 1`. `seed = floor + 1`
/// passes; `seed = floor` is refused. Both for a missing directory (the
/// pre-check) and for an existing empty one (the cold-start arm).
#[test]
fn q1_3_cold_start_compares_seed_minus_one() {
    for existing in [false, true] {
        let what = if existing {
            "existing dir"
        } else {
            "missing dir"
        };
        let tmp = tempfile::tempdir().unwrap();
        let mk = |tag: &str| {
            let dir = tmp.path().join(tag);
            if existing {
                std::fs::create_dir(&dir).unwrap();
            }
            dir
        };

        // seed = floor + 1 ⇒ durable_lsn = floor ⇒ Ok, cold start at the seed.
        let dir = mk("pass");
        let (wal, rep) = Wal::options()
            .seed(Lsn(41))
            .acknowledged_floor(Lsn(40))
            .open(&dir, CFG)
            .unwrap_or_else(|e| panic!("{what}: seed = floor + 1 must cold-start, got {e:?}"));
        assert_eq!((rep.oldest_lsn, rep.durable_lsn), (Lsn(41), Lsn(40)));
        assert_eq!(rep.tail_state, TailState::Clean);
        drop(wal);
        assert_eq!(listing(&dir), vec![seg_name(41), "LOCK".to_string()]);

        // seed = floor ⇒ durable_lsn = floor − 1 ⇒ refused.
        let dir = mk("refuse");
        refused(
            Wal::options()
                .seed(Lsn(40))
                .acknowledged_floor(Lsn(40))
                .open(&dir, CFG),
            40,
            39,
            &format!("{what}: seed = floor"),
        );
        if existing {
            assert_eq!(listing(&dir), vec!["LOCK".to_string()]);
        } else {
            assert!(!dir.exists(), "{what}: refused, so not created");
        }
    }
}

/// Q1-3: a directory holding only a size-0 `…0001.wal` (a crashed cold start).
/// With a floor: refused, and the file keeps its name. The next no-floor open
/// sets it aside and cold-starts.
#[test]
fn q1_3_incomplete_sole_segment_keeps_its_name_when_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    std::fs::write(seg_path(dir, 1), b"").unwrap();

    refused(open_floor(dir, 3), 3, 0, "size-0 sole segment");
    assert_eq!(
        listing(dir),
        vec![seg_name(1), "LOCK".to_string()],
        "the incomplete file must keep its name when open is refused"
    );
    assert_eq!(std::fs::metadata(seg_path(dir, 1)).unwrap().len(), 0);

    let (wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!((rep.oldest_lsn, rep.durable_lsn), (Lsn(1), Lsn(0)));
    drop(wal);
    assert_eq!(
        listing(dir),
        vec![
            seg_name(1),
            format!("{}.discarded", seg_name(1)),
            "LOCK".to_string()
        ],
        "the next no-floor open renames the incomplete file and cold-starts"
    );
    assert_eq!(
        std::fs::metadata(dir.join(format!("{}.discarded", seg_name(1))))
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        std::fs::metadata(seg_path(dir, 1)).unwrap().len(),
        SEGMENT_SIZE
    );
}

// ------------------------------------------------------------------- Q1-4 ---

/// A 5-record log plus an incomplete highest file (size 0) based at 6.
fn log_with_incomplete_highest(dir: &Path) -> u64 {
    committed_log(dir, 5);
    std::fs::write(seg_path(dir, 6), b"").unwrap();
    5
}

/// Q1-4 (a): an incomplete highest file and a floor above `k`: refused, and
/// the listing (and every byte) is unchanged — the rename is behind the check.
#[test]
fn q1_4a_incomplete_highest_is_not_renamed_when_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let k = log_with_incomplete_highest(dir);
    let before = snapshot(dir);
    match open_floor(dir, k + 1) {
        Err(WalError::BelowAcknowledgedFloor {
            floor,
            recovered,
            tail_state,
        }) => assert_eq!(
            (floor, recovered, tail_state),
            (Lsn(k + 1), Lsn(k), TailState::Clean)
        ),
        other => panic!("expected a refusal, got {:?}", other.map(|(_, r)| r)),
    }
    assert_eq!(
        listing(dir),
        vec![seg_name(1), seg_name(6), "LOCK".to_string()],
        "a refused open must not rename the incomplete highest file"
    );
    assert_same(&before, &snapshot(dir), "Q1-4 (a)");
}

/// Q1-4 (b): the same with the floor at `k`: `Ok`, and the file is renamed.
#[test]
fn q1_4b_incomplete_highest_is_renamed_when_the_floor_passes() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let k = log_with_incomplete_highest(dir);
    let (wal, rep) = open_floor(dir, k).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(k));
    assert_eq!(rep.segments_scanned, 1);
    drop(wal);
    assert_eq!(
        listing(dir),
        vec![
            seg_name(1),
            format!("{}.discarded", seg_name(6)),
            "LOCK".to_string()
        ],
        "an open whose floor passes sets the incomplete highest file aside"
    );
}

/// Q1-4 (c): no floor; a sealed segment with a corrupt record and an
/// incomplete highest file. `open` fails with `Corruption` in the read phase
/// and the incomplete file keeps its name (the one behaviour change of this
/// kickoff without a floor: the rename used to happen first).
#[test]
fn q1_4c_a_failed_open_does_not_rename_the_incomplete_highest_file() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let k = three_segments(dir);
    // Corrupt the payload of the second record of the sealed segment 1.
    poke(dir, 1, SEG_HEADER + FRAMED + 100, &[0x5A, 0x5A, 0x5A]);
    let incomplete = k + 1;
    std::fs::write(seg_path(dir, incomplete), b"").unwrap();
    let before = snapshot(dir);

    match Wal::open(dir, CFG) {
        Err(WalError::Corruption {
            segment, offset, ..
        }) => assert_eq!((segment, offset), (Lsn(1), SEG_HEADER + FRAMED)),
        other => panic!("expected Corruption, got {:?}", other.map(|(_, r)| r)),
    }
    assert!(
        seg_path(dir, incomplete).exists(),
        "an open that fails in the read phase must leave the incomplete highest \
         file under its own name"
    );
    assert!(
        !dir.join(format!("{}.discarded", seg_name(incomplete)))
            .exists()
    );
    assert_same(&before, &snapshot(dir), "Q1-4 (c)");
}

// ------------------------------------------------------------------- Q1-5 ---

/// Variant name + the fields that locate the fault, for comparing two errors.
fn error_text(res: Result<(Wal, RecoveryReport), WalError>) -> String {
    match res {
        Ok((_, rep)) => format!("Ok({rep:?})"),
        Err(e) => format!("{e:?}"),
    }
}

/// Q1-5: every read-phase error takes precedence over the floor. With a floor
/// each state returns what it returns without one (compared on identical
/// copies), and nothing is written.
///
/// The floors matter (review of PR #80): `u64::MAX` is a floor no segment
/// satisfies, so it cannot see a read phase that stops checking once a sealed
/// segment has satisfied the floor, nor a refusal that replaces the error only
/// for ordinary floors. So each state is also opened with floor 1, with the
/// first sealed segment's last LSN, and with one above it. The states put the
/// fault **after** the first sealed segment (second sealed segment, a missing
/// middle segment), where a floor that the first segment satisfies could hide
/// it; and one state ends at `u64::MAX` with bytes after the last record.
#[test]
fn q1_5_read_phase_errors_take_precedence_over_the_floor() {
    type Build = fn(&Path);
    let cases: [(&str, &str, Build); 7] = [
        ("TornMidLog", "TornMidLog", |dir| {
            committed_log(dir, 5);
            // Record 2 damaged, records 3..=5 valid after it.
            poke(dir, 1, SEG_HEADER + FRAMED + 100, &[0x5A, 0x5A, 0x5A]);
        }),
        ("sealed Corruption", "Corruption", |dir| {
            three_segments(dir);
            poke(dir, 1, SEG_HEADER + FRAMED + 100, &[0x5A, 0x5A, 0x5A]);
        }),
        ("BadSegmentHeader", "BadSegmentHeader", |dir| {
            three_segments(dir);
            poke(dir, PER_SEGMENT + 1, 0, &[0xFF; 8]);
        }),
        ("ContiguityViolation", "ContiguityViolation", |dir| {
            three_segments(dir);
            std::fs::remove_file(seg_path(dir, PER_SEGMENT + 1)).unwrap();
        }),
        (
            "Corruption in the second sealed segment",
            "Corruption",
            |dir| {
                three_segments(dir);
                poke(
                    dir,
                    PER_SEGMENT + 1,
                    SEG_HEADER + FRAMED + 100,
                    &[0x5A, 0x5A, 0x5A],
                );
            },
        ),
        (
            "TornMidLog in the active segment of three",
            "TornMidLog",
            |dir| {
                // The active segment (base 511) holds records 511..=520; damage
                // 512, with 513.. valid after it.
                three_segments(dir);
                poke(
                    dir,
                    2 * PER_SEGMENT + 1,
                    SEG_HEADER + FRAMED + 100,
                    &[0x5A, 0x5A, 0x5A],
                );
            },
        ),
        ("bytes after the u64::MAX record", "Corruption", |dir| {
            // A log that ends at u64::MAX, then a CRC-valid duplicate of the
            // last record right after it: only the sentinel may follow the
            // last LSN (v7.1), whatever the floor — including a floor the
            // u64::MAX record itself satisfies.
            let max = u64::MAX;
            let (mut wal, _) = Wal::options().seed(Lsn(max - 2)).open(dir, CFG).unwrap();
            commit_run(&mut wal, max - 2, max);
            drop(wal);
            poke(
                dir,
                max - 2,
                SEG_HEADER + 3 * FRAMED,
                &encode(max, 0, &payload(0, max, PAYLOAD)),
            );
        }),
    ];
    for (name, variant, build) in cases {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("state");
        std::fs::create_dir(&dir).unwrap();
        build(&dir);
        let copy = copy_dir(&dir, tmp.path(), "no-floor");

        let without = error_text(Wal::open(&copy, CFG));
        assert!(
            without.starts_with(variant),
            "{name}: the state is not what the test meant to build: {without}"
        );
        let before = snapshot(&dir);
        for floor in [1, PER_SEGMENT, PER_SEGMENT + 1, u64::MAX] {
            let with = error_text(open_floor(&dir, floor));
            assert_eq!(
                with, without,
                "{name}, floor {floor}: with a floor, open must return the error it \
                 returns without one"
            );
            assert_same(&before, &snapshot(&dir), &format!("{name}, floor {floor}"));
        }
    }
}

/// Review of PR #80, item 3: the zero write of an **empty** active segment
/// starts at that segment's own end of records (offset 64), not at an offset
/// taken from the sealed segment before it. Deterministic: after a roll, the
/// active segment holds a valid header, a torn first record and stale bytes;
/// `open` must report `TruncatedAt { offset: 64 }`, leave `[64, segment_size)`
/// of the active segment all zero, and not touch the sealed segment. The same
/// with a floor the log satisfies; and a floor above `k` leaves the torn bytes.
#[test]
fn q1_torn_first_record_after_a_roll_is_zeroed_from_offset_64() {
    let base = PER_SEGMENT + 1;
    let build = |dir: &Path| {
        build(State::EmptyActive, dir);
        // Record `base` cut after 500 bytes (non-zero header, CRC cannot
        // match), and a CRC-valid stale record far beyond the scan bound.
        let rec = encode(base, 0, &payload(0, base, PAYLOAD));
        poke(dir, base, SEG_HEADER, &rec[..500]);
        poke(
            dir,
            base,
            STALE_AT,
            &encode(900, 0, &payload(0, 900, PAYLOAD)),
        );
    };
    let torn = TailState::TruncatedAt {
        segment_base: Lsn(base),
        offset: SEG_HEADER,
    };

    for floor in [0, PER_SEGMENT] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        build(dir);
        let sealed_before = std::fs::read(seg_path(dir, 1)).unwrap();
        let active_before = std::fs::read(seg_path(dir, base)).unwrap();
        assert!(active_before[SEG_HEADER as usize..].iter().any(|&b| b != 0));

        let (wal, rep) = open_floor(dir, floor).unwrap();
        assert_eq!(
            (rep.oldest_lsn, rep.durable_lsn, rep.tail_state),
            (Lsn(1), Lsn(PER_SEGMENT), torn),
            "floor {floor}"
        );
        drop(wal);

        let active = std::fs::read(seg_path(dir, base)).unwrap();
        assert_eq!(active.len() as u64, SEGMENT_SIZE);
        assert_eq!(
            active[..SEG_HEADER as usize],
            active_before[..SEG_HEADER as usize],
            "floor {floor}: the active segment's header must be untouched"
        );
        assert_eq!(
            active[SEG_HEADER as usize..].iter().position(|&b| b != 0),
            None,
            "floor {floor}: [64, segment_size) of the empty active segment must be all \
             zero after the recovering open (D10, §8.2.1): the zero write starts at this \
             segment's own end of records"
        );
        assert!(
            std::fs::read(seg_path(dir, 1)).unwrap() == sealed_before,
            "floor {floor}: open wrote to the sealed segment (D12)"
        );

        // D7: a second open is clean and the handle appends at `base`.
        let (mut wal, rep) = Wal::open(dir, CFG).unwrap();
        assert_eq!(
            (rep.durable_lsn, rep.tail_state),
            (Lsn(PER_SEGMENT), TailState::Clean)
        );
        commit_run(&mut wal, base, base);
    }

    // A floor above k: refused, and the torn first record is still there.
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    build(dir);
    let before = snapshot(dir);
    match open_floor(dir, base) {
        Err(WalError::BelowAcknowledgedFloor {
            floor,
            recovered,
            tail_state,
        }) => assert_eq!(
            (floor, recovered, tail_state),
            (Lsn(base), Lsn(PER_SEGMENT), torn)
        ),
        other => panic!("expected a refusal, got {}", error_text(other)),
    }
    assert_same(
        &before,
        &snapshot(dir),
        "refused: torn first record after a roll",
    );
}

#[test]
fn q1_5_locked_and_invalid_config_take_precedence_over_the_floor() {
    // A held lock: `Locked`, with or without a floor, whatever the log holds.
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (mut holder, _) = Wal::open(dir, CFG).unwrap();
    commit_run(&mut holder, 1, 3);
    assert!(matches!(Wal::open(dir, CFG), Err(WalError::Locked)));
    let got = open_floor(dir, u64::MAX);
    assert!(
        matches!(got, Err(WalError::Locked)),
        "a held lock must return Locked, got {}",
        error_text(got)
    );
    drop(holder);

    // An invalid config, on an existing log and on a missing directory (where
    // the pre-check would otherwise refuse): `InvalidConfig` comes first.
    let bad = WalConfig {
        segment_size: 1024,
        max_record_size: 1024,
    };
    for d in [dir.to_path_buf(), tmp.path().join("missing")] {
        let got = Wal::options()
            .acknowledged_floor(Lsn(u64::MAX))
            .open(&d, bad);
        assert!(
            matches!(got, Err(WalError::InvalidConfig)),
            "an invalid config must return InvalidConfig, got {}",
            error_text(got)
        );
        let got = Wal::options()
            .seed(Lsn(0))
            .acknowledged_floor(Lsn(u64::MAX))
            .open(&d, CFG);
        assert!(
            matches!(got, Err(WalError::InvalidConfig)),
            "seed 0 must return InvalidConfig, got {}",
            error_text(got)
        );
    }
    assert!(!tmp.path().join("missing").exists());
}

// ------------------------------------------------------------------- Q1-6 ---

/// Q1-6: `acknowledged_floor(Lsn(u64::MAX))` is a dry run. It returns the
/// `durable_lsn` and tail state recovery would report, changes no byte, and a
/// no-floor open right after reports the same two values.
#[test]
fn q1_6_floor_u64_max_is_a_dry_run() {
    for state in ALL_STATES {
        let tmp = tempfile::tempdir().unwrap();
        let (dir, k, r) = built(state, tmp.path());
        let before = snapshot(&dir);
        let got = open_floor(&dir, u64::MAX);

        if state == State::EndsAtMax {
            // The one log a floor of u64::MAX is satisfied by.
            let (wal, rep) =
                got.unwrap_or_else(|e| panic!("{state:?}: the floor is met, got {e:?}"));
            assert_eq!(rep.durable_lsn, Lsn(u64::MAX));
            drop(wal);
            continue;
        }

        let (recovered, tail_state) = match got {
            Err(WalError::BelowAcknowledgedFloor {
                floor,
                recovered,
                tail_state,
            }) => {
                assert_eq!(floor, Lsn(u64::MAX));
                (recovered, tail_state)
            }
            other => panic!("{state:?}: expected a refusal, got {}", error_text(other)),
        };
        assert_eq!(recovered, Lsn(k), "{state:?}: dry-run `recovered`");
        assert_eq!(
            tail_state, r.report.tail_state,
            "{state:?}: dry-run `tail_state`"
        );
        assert_same(&before, &snapshot(&dir), &format!("{state:?}: dry run"));

        let (wal, rep) = Wal::open(&dir, CFG).unwrap();
        drop(wal);
        assert_eq!(
            (rep.durable_lsn, rep.tail_state),
            (recovered, tail_state),
            "{state:?}: the open after the dry run must report what the dry run said"
        );
        assert_same(
            &snapshot(&dir),
            &r.after,
            &format!("{state:?}: open after the dry run vs the copy"),
        );
    }
}

// ------------------------------------------------------------------ Q1-10 ---

/// Q1-10: a refusal releases the lock — an immediate open of the same
/// directory in the same process succeeds (and is not `Locked`).
#[test]
fn q1_10_refusal_releases_the_lock() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    committed_log(dir, 5);
    for _ in 0..3 {
        assert!(matches!(
            open_floor(dir, 6),
            Err(WalError::BelowAcknowledgedFloor { .. })
        ));
    }
    let (mut wal, rep) = open_floor(dir, 5).expect("the lock must have been released");
    assert_eq!(rep.durable_lsn, Lsn(5));
    // The handle works: it holds the lock and can commit.
    assert!(matches!(Wal::open(dir, CFG), Err(WalError::Locked)));
    commit_run(&mut wal, 6, 6);
    drop(wal);

    // The same on the cold-start arm and on the pre-check.
    let empty = tmp.path().join("empty");
    std::fs::create_dir(&empty).unwrap();
    assert!(open_floor(&empty, 1).is_err());
    drop(Wal::open(&empty, CFG).expect("lock released after a cold-start refusal"));
    let missing = tmp.path().join("missing");
    assert!(open_floor(&missing, 1).is_err());
    drop(Wal::open(&missing, CFG).expect("open after a pre-check refusal"));
}

// ------------------------------------------------------------------- Q1-8 ---

/// Small segments for the property: rolls and checkpoints are cheap, and the
/// tail is still longer than the scan bound.
const P_SEGMENT: u64 = 8 * 1024;
const P_MAX_RECORD: u32 = 256;
const P_CFG: WalConfig = WalConfig {
    segment_size: P_SEGMENT,
    max_record_size: P_MAX_RECORD,
};

#[derive(Debug, Clone)]
enum Damage {
    None,
    /// Flip one payload byte of the last record of the active segment.
    TornLastRecord,
    /// A CRC-valid stale record somewhere in the zero tail (8-aligned slot).
    StaleBytes {
        slot: u16,
    },
}

fn damage_strategy() -> impl Strategy<Value = Damage> {
    prop_oneof![
        Just(Damage::None),
        Just(Damage::TornLastRecord),
        any::<u16>().prop_map(|slot| Damage::StaleBytes { slot }),
    ]
}

/// Highest-base segment of `dir` and the framed sizes of its records, read
/// with the independent analyzer's rules (header 20 bytes, length at 4..8).
fn active_layout(dir: &Path) -> (u64, Vec<(u64, u64)>) {
    let base = listing(dir)
        .iter()
        .filter_map(|n| n.strip_suffix(".wal")?.parse::<u64>().ok())
        .max()
        .unwrap();
    let img = std::fs::read(seg_path(dir, base)).unwrap();
    let mut recs = Vec::new();
    let mut off = SEG_HEADER as usize;
    while off + 20 <= img.len() && img[off..off + 20].iter().any(|&b| b != 0) {
        let len = u32::from_le_bytes(img[off + 4..off + 8].try_into().unwrap()) as usize;
        let fr = framed(len) as usize;
        recs.push((off as u64, fr as u64));
        off += fr;
    }
    (base, recs)
}

static REFUSED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static PASSED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn property_case(
    batches: &[Vec<u16>],
    checkpoint: Option<u16>,
    damage: &Damage,
    floor_pick: u16,
) -> Result<(), TestCaseError> {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("state");
    std::fs::create_dir(&dir).unwrap();

    // A random log: commits (which roll as the 8 KiB segments fill) and an
    // optional checkpoint.
    {
        let (mut wal, _) = Wal::open(&dir, P_CFG).unwrap();
        let mut lsn = 0u64;
        for batch in batches {
            for &len in batch {
                lsn += 1;
                let len = usize::from(len) % (P_MAX_RECORD as usize + 1);
                wal.append(&payload(0, lsn, len.max(1))).unwrap();
            }
            wal.commit().unwrap();
        }
        if let Some(c) = checkpoint {
            let up_to = u64::from(c) % (lsn + 1);
            wal.checkpoint(Lsn(up_to)).unwrap();
        }
    }

    // One tail damage of a kind the default accepts.
    let (base, recs) = active_layout(&dir);
    let end = recs.last().map_or(SEG_HEADER, |&(o, f)| o + f);
    match damage {
        Damage::None => {}
        Damage::TornLastRecord => {
            if let Some(&(off, _)) = recs.last() {
                // Byte 20 is the first payload byte (every payload is ≥ 1 byte).
                let f = std::fs::File::open(seg_path(&dir, base)).unwrap();
                let mut b = [0u8; 1];
                f.read_exact_at(&mut b, off + 20).unwrap();
                poke(&dir, base, off + 20, &[b[0] ^ 0xFF]);
            }
        }
        Damage::StaleBytes { slot } => {
            // Beyond the first 20 bytes after the end of records (those must
            // stay zero for the end to be a clean end), 8-aligned, with room.
            let rec = encode(9_999_999, 0, &payload(1, 9_999_999, 64));
            let first = (end + 24 + 7) & !7;
            let last = P_SEGMENT - rec.len() as u64;
            if first <= last {
                let slots = (last - first) / 8 + 1;
                poke(&dir, base, first + 8 * (u64::from(*slot) % slots), &rec);
            }
        }
    }

    // The no-floor result, on a copy.
    let copy = copy_dir(&dir, tmp.path(), "reference");
    let (wal, r) = Wal::open(&copy, P_CFG)
        .unwrap_or_else(|e| panic!("the damage must be one the default accepts, got {e:?}"));
    drop(wal);
    let after = snapshot(&copy);
    let k = r.durable_lsn.0;

    // A floor in 0..=k + 2; one case in four is forced above `k` so that
    // refusals are not rare on long logs.
    let pick = u64::from(floor_pick);
    let floor = if pick % 4 == 0 {
        k + 1 + (pick / 4) % 2
    } else {
        (pick / 4) % (k + 3)
    };
    let before = snapshot(&dir);
    match Wal::options()
        .acknowledged_floor(Lsn(floor))
        .open(&dir, P_CFG)
    {
        Ok((wal, rep)) => {
            prop_assert!(
                rep.durable_lsn >= Lsn(floor),
                "G-floor: Ok with durable_lsn {:?} below the floor {floor}",
                rep.durable_lsn
            );
            drop(wal);
            prop_assert!(
                same_report(&rep, &r),
                "Ok: report {rep:?} differs from the no-floor open's {r:?}"
            );
            prop_assert!(
                snapshot(&dir) == after,
                "Ok: bytes differ from the no-floor open's (files {:?})",
                diff(&snapshot(&dir), &after)
            );
            PASSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Err(WalError::BelowAcknowledgedFloor {
            floor: f,
            recovered,
            tail_state,
        }) => {
            prop_assert!(floor > k, "refused although floor {floor} <= k {k}");
            prop_assert_eq!((f, recovered), (Lsn(floor), Lsn(k)));
            prop_assert_eq!(tail_state, r.tail_state);
            prop_assert!(
                snapshot(&dir) == before,
                "a refused open changed the directory (files {:?})",
                diff(&snapshot(&dir), &before)
            );
            REFUSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Err(e) => prop_assert!(false, "unexpected error {e:?}"),
    }
    Ok(())
}

/// Q1-8 (G-floor). `Ok` ⇒ `durable_lsn ≥ floor` and equality with the no-floor
/// result on a copy; an error ⇒ `floor > k` and an unchanged directory. The
/// refused (and passed) cases are counted: a run that never refuses proves
/// nothing about refusals, so it fails.
#[test]
fn q1_8_property_floor_guarantee() {
    // `with_cases` does not read the environment, so PROPTEST_CASES is
    // honoured here by hand.
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(96);
    let config = ProptestConfig::with_cases(cases);
    let mut runner = proptest::test_runner::TestRunner::new(config);
    let strategy = (
        prop::collection::vec(prop::collection::vec(any::<u16>(), 1..12), 1..10),
        prop::option::of(any::<u16>()),
        damage_strategy(),
        any::<u16>(),
    );
    runner
        .run(&strategy, |(batches, checkpoint, damage, floor_pick)| {
            property_case(&batches, checkpoint, &damage, floor_pick)
        })
        .unwrap_or_else(|e| panic!("{e}"));

    let refused = REFUSED.load(std::sync::atomic::Ordering::Relaxed);
    let passed = PASSED.load(std::sync::atomic::Ordering::Relaxed);
    // At least one case in four is refused by construction and most of the
    // rest pass. The minimum scales with the case count.
    let min_refused = (cases as usize / 8).max(1);
    assert!(
        refused >= min_refused && passed >= min_refused,
        "Q1-8 is vacuous: {refused} refused and {passed} passed cases in {cases} \
         (minimum {min_refused} each)"
    );
}
