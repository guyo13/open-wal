//! Kickoff N (audit F2; D10, D6, D12) — every recovering `open` clears the
//! active segment's tail, and reports when it found something there.
//!
//! **N3**: fabricated states, one per rule of spec §8.2 step 1 / §8.2.1:
//! on a clean end at `X` of the **active** segment `open` reads
//! `[X, segment_size)`, zeroes it unconditionally, and reports
//! `TailState::StaleBytesCleared { offset: X, first_stale }` iff a non-zero
//! byte was there. **N6**: the F2 state driven, without a reopen, until the
//! segment rolls.
//!
//! The configuration is pinned (`segment_size = 4 × 64 KiB`,
//! `max_record_size = 1024`) so that a recovery that verifies or zeroes only a
//! bounded window (the forward-scan bound, or one 64 KiB chunk) fails here: the
//! stale bytes sit in a later chunk, at an offset that is not a multiple of the
//! chunk size, far beyond `max_record_size + 28`.
//!
//! Expected images and offsets are computed here from the bytes and from the
//! independent encoder in `torn_common` (spec §5.3), never from production
//! parse code.

mod torn_common;

use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use open_wal::{Lsn, TailState, Wal, WalConfig, WalError};
use torn_common::{SEG_HEADER, encode, framed, payload, scan_bound};

const CHUNK: u64 = 64 * 1024;
const SEGMENT_SIZE: u64 = 4 * CHUNK;
const MAX_RECORD_SIZE: u32 = 1024;
const PAYLOAD: usize = 1000;
const FRAMED: u64 = 1024;

const CFG: WalConfig = WalConfig {
    segment_size: SEGMENT_SIZE,
    max_record_size: MAX_RECORD_SIZE,
};

fn seg_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.wal"))
}

fn image(dir: &Path, base: u64) -> Vec<u8> {
    std::fs::read(seg_path(dir, base)).unwrap()
}

fn poke(dir: &Path, base: u64, offset: u64, bytes: &[u8]) {
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(seg_path(dir, base))
        .unwrap();
    f.write_all_at(bytes, offset).unwrap();
    f.sync_data().unwrap();
}

/// First non-zero byte of `img` at or after `from`, computed from the bytes.
fn first_nonzero(img: &[u8], from: u64) -> Option<u64> {
    img.iter()
        .enumerate()
        .skip(from as usize)
        .find(|&(_, &b)| b != 0)
        .map(|(i, _)| i as u64)
}

/// The whole tail `[from, segment_size)` is physically present and zero.
fn assert_zero_tail(dir: &Path, base: u64, from: u64, what: &str) {
    let img = image(dir, base);
    assert_eq!(
        img.len() as u64,
        SEGMENT_SIZE,
        "{what}: the segment must be segment_size long"
    );
    assert_eq!(
        first_nonzero(&img, from),
        None,
        "{what}: [{from}, {SEGMENT_SIZE}) must be all zero after the recovering open (D10, §8.2.1)"
    );
}

/// Commit generation-0 records `1..=n` (one batch) into a fresh log based at 1
/// and return the offset just past them.
fn committed_log(dir: &Path, n: u64) -> u64 {
    assert_eq!(framed(PAYLOAD), FRAMED);
    let (mut wal, _) = Wal::open(dir, CFG).unwrap();
    for lsn in 1..=n {
        wal.append(&payload(0, lsn, PAYLOAD)).unwrap();
    }
    assert_eq!(wal.commit().unwrap(), Lsn(n));
    drop(wal);
    let x = SEG_HEADER + n * FRAMED;
    let img = image(dir, 1);
    assert_eq!(first_nonzero(&img, x), None, "fresh log: tail must be zero");
    x
}

/// Replay from 0: `(lsn, payload)` pairs, panicking on a reader error.
fn replay(wal: &Wal) -> Vec<(u64, Vec<u8>)> {
    let mut out = Vec::new();
    let mut r = wal.reader_from(Lsn(0)).unwrap();
    while let Some(item) = r.next() {
        let (lsn, bytes) = item.unwrap();
        out.push((lsn.0, bytes.to_vec()));
    }
    out
}

/// A second `open` right after the first reports a clean tail and the same
/// `durable_lsn` (D7), and leaves the tail zero.
fn assert_second_open_is_clean(dir: &Path, base: u64, x: u64, durable: Lsn) {
    let (wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(
        (rep.durable_lsn, rep.tail_state),
        (durable, TailState::Clean),
        "a second open must report no stale bytes (D7)"
    );
    drop(wal);
    assert_zero_tail(dir, base, x, "second open");
}

/// N3 (a): a clean end at `X`, one CRC-valid stale record far beyond the
/// forward-scan bound, in the third 64 KiB chunk counted from `X` (and from
/// offset 0), at an offset that is not chunk-aligned.
#[test]
fn n3a_stale_record_far_beyond_the_scan_bound_is_reported_and_cleared() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let x = committed_log(dir, 3);
    assert_eq!(x, 3136);

    // A CRC-valid record of an old timeline (8-aligned, as records are).
    let stale_at = x + 2 * CHUNK + 4096 + 8; // 138312
    assert!(stale_at % 8 == 0);
    assert!(stale_at % CHUNK != 0 && (stale_at - x) % CHUNK != 0);
    assert!(stale_at - x > 2 * CHUNK && stale_at - (x + 8) > scan_bound(MAX_RECORD_SIZE));
    let stale_lsn = 200;
    let stale = encode(stale_lsn, 0, &payload(0, stale_lsn, PAYLOAD));
    poke(dir, 1, stale_at, &stale);

    // The state, from the bytes, before recovery runs.
    let before = image(dir, 1);
    assert!(before[x as usize..x as usize + 20].iter().all(|&b| b == 0));
    let first_stale = first_nonzero(&before, x).unwrap();
    assert!((stale_at..stale_at + 4).contains(&first_stale));

    let (wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(3));
    assert_eq!(
        rep.tail_state,
        TailState::StaleBytesCleared {
            segment_base: Lsn(1),
            offset: x,
            first_stale,
        }
    );
    assert_eq!(replay(&wal).len(), 3);
    drop(wal);
    assert_zero_tail(dir, 1, x, "(a)");
    // Nothing at or below durable_lsn was touched.
    assert_eq!(image(dir, 1)[..x as usize], before[..x as usize]);
    assert_second_open_is_clean(dir, 1, x, Lsn(3));
}

/// N3 (b): a single non-zero byte in the last byte of the segment.
#[test]
fn n3b_single_nonzero_byte_at_the_end_of_the_segment_is_reported_and_cleared() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let x = committed_log(dir, 3);
    poke(dir, 1, SEGMENT_SIZE - 1, &[0x5A]);

    let (wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(3));
    assert_eq!(
        rep.tail_state,
        TailState::StaleBytesCleared {
            segment_base: Lsn(1),
            offset: x,
            first_stale: SEGMENT_SIZE - 1,
        }
    );
    drop(wal);
    assert_zero_tail(dir, 1, x, "(b)");
    assert_second_open_is_clean(dir, 1, x, Lsn(3));
}

/// N3 (c): an all-zero tail is `Clean`, and the file's bytes do not change.
#[test]
fn n3c_all_zero_tail_is_clean() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let x = committed_log(dir, 3);
    let before = image(dir, 1);

    let (wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(
        (rep.durable_lsn, rep.tail_state),
        (Lsn(3), TailState::Clean)
    );
    drop(wal);
    assert_eq!(image(dir, 1), before);
    assert_zero_tail(dir, 1, x, "(c)");
}

/// N3 (d): an empty active segment (adopted: a header and no record) with
/// stale bytes after the header.
#[test]
fn n3d_empty_active_segment_with_stale_bytes_is_reported_and_cleared() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let (wal, rep) = Wal::options().seed(Lsn(101)).open(dir, CFG).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(100));
    drop(wal);

    let stale_at = SEG_HEADER + CHUNK + 4096 + 16;
    let stale = encode(150, 0, &payload(0, 150, PAYLOAD));
    poke(dir, 101, stale_at, &stale);
    let first_stale = first_nonzero(&image(dir, 101), SEG_HEADER).unwrap();

    let (wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(rep.oldest_lsn, Lsn(101));
    assert_eq!(rep.durable_lsn, Lsn(100), "durable_lsn = base − 1");
    assert_eq!(
        rep.tail_state,
        TailState::StaleBytesCleared {
            segment_base: Lsn(101),
            offset: SEG_HEADER,
            first_stale,
        }
    );
    assert!(replay(&wal).is_empty());
    drop(wal);
    assert_zero_tail(dir, 101, SEG_HEADER, "(d)");
    assert_second_open_is_clean(dir, 101, SEG_HEADER, Lsn(100));
}

/// N3 (e): a torn tail with stale bytes beyond it stays `TruncatedAt`, and the
/// image is zero from the truncation point.
#[test]
fn n3e_torn_tail_with_stale_bytes_beyond_is_truncated_and_cleared() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let x = committed_log(dir, 3);

    // Record 4 cut after 500 bytes (non-zero header, CRC cannot match), and a
    // CRC-valid stale record beyond the scan bound, in a later chunk.
    let rec4 = encode(4, 0, &payload(0, 4, PAYLOAD));
    poke(dir, 1, x, &rec4[..500]);
    let stale_at = x + 2 * CHUNK + 4096 + 8;
    let stale_lsn = 200;
    poke(
        dir,
        1,
        stale_at,
        &encode(stale_lsn, 0, &payload(0, stale_lsn, PAYLOAD)),
    );
    poke(dir, 1, SEGMENT_SIZE - 1, &[0x5A]);

    let (wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(3));
    assert_eq!(
        rep.tail_state,
        TailState::TruncatedAt {
            segment_base: Lsn(1),
            offset: x,
        }
    );
    drop(wal);
    assert_zero_tail(dir, 1, x, "(e)");
    assert_second_open_is_clean(dir, 1, x, Lsn(3));
}

/// N3 (f): a **sealed** segment that holds non-zero bytes beyond its clean end
/// is never written (D12): its bytes are identical before and after `open`.
#[test]
fn n3f_sealed_segment_with_nonzero_bytes_beyond_its_clean_end_is_not_written() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    // 255 records fill the first segment (64 + 255 × 1024 = 261184; the 256th
    // does not fit), so 300 records leave a sealed segment and an active one.
    let per_segment = (SEGMENT_SIZE - SEG_HEADER) / FRAMED;
    assert_eq!(per_segment, 255);
    {
        let (mut wal, _) = Wal::open(dir, CFG).unwrap();
        for lsn in 1..=300u64 {
            wal.append(&payload(0, lsn, PAYLOAD)).unwrap();
        }
        assert_eq!(wal.commit().unwrap(), Lsn(300));
    }
    let active_base = per_segment + 1;
    assert!(
        seg_path(dir, active_base).exists(),
        "the log must have rolled"
    );

    // The sealed segment's clean end, and non-zero bytes after its sentinel.
    let sealed_end = SEG_HEADER + per_segment * FRAMED;
    assert!(SEGMENT_SIZE - sealed_end >= 20 + 8 + 64);
    let sealed = image(dir, 1);
    assert!(sealed[sealed_end as usize..].iter().all(|&b| b == 0));
    poke(dir, 1, sealed_end + 24, &[0xC3; 64]);
    poke(dir, 1, SEGMENT_SIZE - 1, &[0x5A]);
    let sealed_before = image(dir, 1);
    assert!(first_nonzero(&sealed_before, sealed_end + 20).is_some());

    let (wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(
        (rep.durable_lsn, rep.tail_state, rep.segments_scanned),
        (Lsn(300), TailState::Clean, 2)
    );
    assert_eq!(replay(&wal).len(), 300);
    drop(wal);
    assert_eq!(
        image(dir, 1),
        sealed_before,
        "open wrote to a sealed segment (D12)"
    );
    // The active segment's own tail is zero.
    assert_zero_tail(
        dir,
        active_base,
        SEG_HEADER + (300 - per_segment) * FRAMED,
        "(f) active",
    );
}

/// N3 (g): a clean end after a `u64::MAX` record, with stale bytes beyond.
///
/// Spec §8.2 step 7: after a `u64::MAX` record the only legal continuation is
/// the end of records, and the all-zero sentinel at `X` **is** the end of
/// records. So step 7's `Corruption` (bytes at `X` that are not the sentinel)
/// does not apply; the bytes beyond the sentinel are handled by step 1 like at
/// any other LSN: reported, cleared, `durable_lsn = u64::MAX`.
#[test]
fn n3g_clean_end_after_the_last_lsn_with_stale_bytes_is_reported_and_cleared() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let max = u64::MAX;
    {
        let (mut wal, _) = Wal::options().seed(Lsn(max)).open(dir, CFG).unwrap();
        assert_eq!(wal.append(&payload(0, max, PAYLOAD)).unwrap(), Lsn(max));
        assert_eq!(wal.commit().unwrap(), Lsn(max));
    }
    let x = SEG_HEADER + FRAMED;
    let stale_at = x + 2 * CHUNK + 4096 + 8;
    poke(
        dir,
        max,
        stale_at,
        &encode(max, 0, &payload(0, max, PAYLOAD)),
    );
    let first_stale = first_nonzero(&image(dir, max), x).unwrap();

    let (mut wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(max));
    assert_eq!(
        rep.tail_state,
        TailState::StaleBytesCleared {
            segment_base: Lsn(max),
            offset: x,
            first_stale,
        }
    );
    assert_eq!(replay(&wal), vec![(max, payload(0, max, PAYLOAD))]);
    assert!(matches!(wal.append(b"x"), Err(WalError::LsnExhausted)));
    drop(wal);
    assert_zero_tail(dir, max, x, "(g)");
    assert_second_open_is_clean(dir, max, x, Lsn(max));
}

/// N3 (h): the restore shape. A copy of a log whose active segment has a zero
/// hole at a record boundary followed by valid records. The format cannot tell
/// this from a lost unacknowledged batch: `durable_lsn` is the last record
/// before the hole, the records after it are erased, and the report is the
/// only trace.
#[test]
fn n3h_restored_copy_with_a_zero_hole_reports_and_ends_before_the_hole() {
    let d = tempfile::tempdir().unwrap();
    let src = d.path().join("src");
    let dst = d.path().join("restored");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::create_dir_all(&dst).unwrap();
    let end = committed_log(&src, 10);

    // Records 5 and 6 read as zero; 7..=10 are intact after the hole.
    let hole = SEG_HEADER + 4 * FRAMED;
    let after_hole = SEG_HEADER + 6 * FRAMED;
    poke(&src, 1, hole, &vec![0u8; (after_hole - hole) as usize]);
    std::fs::copy(seg_path(&src, 1), seg_path(&dst, 1)).unwrap();

    let before = image(&dst, 1);
    let first_stale = first_nonzero(&before, hole).unwrap();
    assert!((after_hole..after_hole + 4).contains(&first_stale));
    assert_eq!(
        before[after_hole as usize..end as usize],
        torn_common::encode_run(7, 10, PAYLOAD, &[1])[..]
    );

    let (wal, rep) = Wal::open(&dst, CFG).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(4));
    assert_eq!(
        rep.tail_state,
        TailState::StaleBytesCleared {
            segment_base: Lsn(1),
            offset: hole,
            first_stale,
        }
    );
    let got = replay(&wal);
    assert_eq!(got.len(), 4);
    for (lsn, bytes) in &got {
        assert_eq!(bytes, &payload(0, *lsn, PAYLOAD));
    }
    drop(wal);
    assert_zero_tail(&dst, 1, hole, "(h)");
    assert_second_open_is_clean(&dst, 1, hole, Lsn(4));
}

/// N6: end to end from the F2 state, with **no reopen** until the segment has
/// rolled. The batch 4..=83 lost its first block; `open`; then one record per
/// commit until a second segment exists. After every commit the live reader
/// yields exactly what was committed in this timeline; the reopen reports the
/// last committed LSN.
#[test]
fn n6_f2_state_commit_until_roll_yields_exactly_the_committed_records() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    {
        let (mut wal, _) = Wal::open(dir, CFG).unwrap();
        for lsn in 1..=3u64 {
            wal.append(&payload(0, lsn, PAYLOAD)).unwrap();
        }
        assert_eq!(wal.commit().unwrap(), Lsn(3));
        // The unacknowledged batch (its `pwrite` happened).
        for lsn in 4..=83u64 {
            wal.append(&payload(0, lsn, PAYLOAD)).unwrap();
        }
        wal.commit().unwrap();
    }
    let x = SEG_HEADER + 3 * FRAMED;
    // Its first block did not persist: record 4's header reads as zero and
    // records 5..=83 are CRC-valid stale records.
    poke(dir, 1, x, &vec![0u8; (4096 - x) as usize]);
    let s = torn_common::analyze(&image(dir, 1), MAX_RECORD_SIZE, Some(PAYLOAD)).unwrap();
    assert_eq!(s.state, torn_common::State::F2, "{}", s.describe());
    let stale = s.stale.unwrap();
    assert_eq!(
        (s.x, stale.offset, stale.lsn, stale.chain),
        (x, x + FRAMED, 5, 79)
    );

    // The rest of record 4 (its last 64 bytes, in the block that persisted) is
    // the first non-zero byte after the zero header.
    let first_stale = first_nonzero(&image(dir, 1), x).unwrap();
    assert_eq!(first_stale, 4096);

    let (mut wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(3));
    assert_eq!(
        rep.tail_state,
        TailState::StaleBytesCleared {
            segment_base: Lsn(1),
            offset: x,
            first_stale,
        }
    );
    assert_zero_tail(dir, 1, x, "N6, after the recovering open");

    let per_segment = (SEGMENT_SIZE - SEG_HEADER) / FRAMED; // 255
    let last = per_segment + 5; // five records into the second segment
    for lsn in 4..=last {
        assert_eq!(wal.append(&payload(1, lsn, PAYLOAD)).unwrap(), Lsn(lsn));
        assert_eq!(wal.commit().unwrap(), Lsn(lsn));
        // Reading the whole log after every commit is quadratic; check the
        // stream at each commit across the old batch's footprint, at the roll,
        // and at the end.
        if lsn <= 90 || lsn >= per_segment - 1 {
            let got = replay(&wal);
            assert_eq!(
                got.len() as u64,
                lsn,
                "after commit {lsn} the live reader yields {} records (D10/D6)",
                got.len()
            );
            for (l, bytes) in &got {
                let generation = u8::from(*l > 3);
                assert_eq!(
                    bytes,
                    &payload(generation, *l, PAYLOAD),
                    "record {l} after commit {lsn} is not what was appended (D6)"
                );
            }
        }
    }
    assert!(
        seg_path(dir, per_segment + 1).exists(),
        "the segment must have rolled"
    );
    drop(wal);

    let (wal, rep) = Wal::open(dir, CFG).unwrap();
    assert_eq!(
        (rep.durable_lsn, rep.tail_state, rep.segments_scanned),
        (Lsn(last), TailState::Clean, 2)
    );
    let got = replay(&wal);
    assert_eq!(got.len() as u64, last);
    for (l, bytes) in &got {
        assert_eq!(bytes, &payload(u8::from(*l > 3), *l, PAYLOAD));
    }
}
