//! §14.1 units for the batch index (§5.3, §7.1; v7.3, kickoff Q2 Part B):
//! B1 (counting), B2 (a split batch keeps counting), B3 (saturation).
//!
//! The indexes are read back from the segment images, record by record, with
//! the crate's own scanner for the frame bounds and [`record::batch_index`]
//! for the field. `tests/batch_index.rs` reads the same bytes with a walker
//! of its own.

use std::path::Path;

use crate::record;
use crate::segment::{self, HEADER_SIZE, ScanOutcome};
use crate::{Lsn, Wal, WalConfig, WalError};

fn cfg() -> WalConfig {
    WalConfig {
        segment_size: 64 * 1024,
        max_record_size: 4096,
    }
}

/// `(lsn, batch_index)` of every record in the segment based at `base`, in
/// file order.
fn indexes_in(dir: &Path, base: u64, cfg: WalConfig) -> Vec<(u64, u16)> {
    let file = std::fs::File::open(dir.join(segment::filename_for(Lsn(base)))).unwrap();
    let mut out = Vec::new();
    let mut buf = Vec::new();
    let mut offset = HEADER_SIZE;
    while let ScanOutcome::Record {
        lsn, framed_len, ..
    } = segment::read_record_at(
        &file,
        offset,
        cfg.segment_size,
        cfg.max_record_size,
        &mut buf,
    )
    .unwrap()
    {
        out.push((lsn.0, record::batch_index(&buf)));
        offset += framed_len as u64;
    }
    out
}

/// Bases of the segment files in `dir`, ascending.
fn bases(dir: &Path) -> Vec<u64> {
    let mut b: Vec<u64> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| segment::parse_base_lsn(e.unwrap().file_name().to_str().unwrap()))
        .collect();
    b.sort_unstable();
    b
}

/// Every record of the log, in LSN order.
fn all_indexes(dir: &Path, cfg: WalConfig) -> Vec<(u64, u16)> {
    bases(dir)
        .into_iter()
        .flat_map(|b| indexes_in(dir, b, cfg))
        .collect()
}

#[test]
fn b1_index_counts_records_of_the_batch_from_one() {
    let d = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(d.path(), cfg()).unwrap();
    // An empty commit before anything: changes nothing.
    wal.commit().unwrap();
    for _ in 0..4 {
        wal.append(b"a").unwrap();
    }
    wal.commit().unwrap();
    // The next batch starts at 1 again; an empty commit between two batches
    // changes nothing.
    wal.commit().unwrap();
    wal.append(b"b").unwrap();
    wal.append(b"c").unwrap();
    wal.commit().unwrap();
    wal.append(b"d").unwrap();
    wal.commit().unwrap();
    drop(wal);
    assert_eq!(
        all_indexes(d.path(), cfg()),
        vec![(1, 1), (2, 2), (3, 3), (4, 4), (5, 1), (6, 2), (7, 1)],
        "B1: a record's batch_index is its 1-based position in its commit batch; \
         the first record after a commit has index 1"
    );
}

#[test]
fn b1_index_restarts_at_one_after_a_reopen() {
    let d = tempfile::tempdir().unwrap();
    {
        let (mut wal, _) = Wal::open(d.path(), cfg()).unwrap();
        for _ in 0..3 {
            wal.append(b"first life").unwrap();
        }
        wal.commit().unwrap();
        // Staged and never committed: lost with the handle. The next handle
        // must not continue this count.
        wal.append(b"staged").unwrap();
        wal.append(b"staged").unwrap();
    }
    let (mut wal, rep) = Wal::open(d.path(), cfg()).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(3));
    wal.append(b"second life").unwrap();
    wal.append(b"second life").unwrap();
    wal.commit().unwrap();
    drop(wal);
    assert_eq!(
        all_indexes(d.path(), cfg()),
        vec![(1, 1), (2, 2), (3, 3), (4, 1), (5, 2)],
        "B1: the index restarts at 1 after every open"
    );
}

#[test]
fn b1_a_failed_append_leaves_no_gap_in_the_indexes() {
    let d = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(d.path(), cfg()).unwrap();
    let too_large = vec![0u8; cfg().max_record_size as usize + 1];
    assert!(matches!(
        wal.append(&too_large),
        Err(WalError::RecordTooLarge)
    ));
    wal.append(b"one").unwrap();
    assert!(matches!(
        wal.append(&too_large),
        Err(WalError::RecordTooLarge)
    ));
    assert!(matches!(
        wal.append(&too_large),
        Err(WalError::RecordTooLarge)
    ));
    wal.append(b"two").unwrap();
    wal.commit().unwrap();
    drop(wal);
    assert_eq!(
        all_indexes(d.path(), cfg()),
        vec![(1, 1), (2, 2)],
        "B1: a failed append changes no index"
    );
}

#[test]
fn b1_lsn_exhausted_append_leaves_no_gap_in_the_indexes() {
    let d = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::options()
        .seed(Lsn(u64::MAX - 1))
        .open(d.path(), cfg())
        .unwrap();
    wal.append(b"a").unwrap();
    wal.append(b"b").unwrap();
    assert!(matches!(wal.append(b"c"), Err(WalError::LsnExhausted)));
    wal.commit().unwrap();
    drop(wal);
    assert_eq!(
        all_indexes(d.path(), cfg()),
        vec![(u64::MAX - 1, 1), (u64::MAX, 2)]
    );
}

/// 512-byte segments (448 usable), 200-byte payloads (224 framed): two records
/// per segment.
fn split_cfg() -> WalConfig {
    WalConfig {
        segment_size: 512,
        max_record_size: 256,
    }
}

#[test]
fn b2_a_batch_split_across_two_segments_keeps_counting() {
    let d = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(d.path(), split_cfg()).unwrap();
    wal.append(&[1u8; 200]).unwrap();
    wal.commit().unwrap();
    // Batch of 3: the first fits segment 1, the other two land in segment 3.
    for _ in 0..3 {
        wal.append(&[2u8; 200]).unwrap();
    }
    wal.commit().unwrap();
    drop(wal);
    assert_eq!(bases(d.path()), vec![1, 3]);
    assert_eq!(indexes_in(d.path(), 1, split_cfg()), vec![(1, 1), (2, 1)]);
    assert_eq!(
        indexes_in(d.path(), 3, split_cfg()),
        vec![(3, 2), (4, 3)],
        "B2: the part of a batch that lands in the next segment continues the count \
         (the index is relative to the commit batch, not to a segment)"
    );
}

#[test]
fn b2_a_batch_split_across_three_segments_keeps_counting() {
    let d = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(d.path(), split_cfg()).unwrap();
    for _ in 0..6 {
        wal.append(&[3u8; 200]).unwrap();
    }
    wal.commit().unwrap();
    // The next batch starts in the same (third) segment's successor.
    wal.append(&[4u8; 200]).unwrap();
    wal.commit().unwrap();
    drop(wal);
    assert_eq!(bases(d.path()), vec![1, 3, 5, 7]);
    assert_eq!(indexes_in(d.path(), 1, split_cfg()), vec![(1, 1), (2, 2)]);
    assert_eq!(indexes_in(d.path(), 3, split_cfg()), vec![(3, 3), (4, 4)]);
    assert_eq!(indexes_in(d.path(), 5, split_cfg()), vec![(5, 5), (6, 6)]);
    assert_eq!(indexes_in(d.path(), 7, split_cfg()), vec![(7, 1)]);
}

#[test]
fn b3_index_saturates_at_65535() {
    let cfg = WalConfig {
        segment_size: 2 * 1024 * 1024,
        max_record_size: 64,
    };
    let d = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(d.path(), cfg).unwrap();
    const N: u64 = 65_540;
    for _ in 0..N {
        wal.append(b"").unwrap();
    }
    wal.commit().unwrap();
    wal.append(b"").unwrap();
    wal.commit().unwrap();
    drop(wal);
    let got = all_indexes(d.path(), cfg);
    assert_eq!(got.len() as u64, N + 1);
    for (i, &(lsn, idx)) in got.iter().enumerate() {
        let pos = i as u64 + 1;
        assert_eq!(lsn, pos);
        let want = if pos <= 65_534 {
            pos as u16
        } else if pos <= N {
            65_535
        } else {
            1 // the batch after the saturated one starts again at 1
        };
        assert_eq!(
            idx, want,
            "B3: record {pos} of a {N}-record batch: indexes are 1..=65534, then 65535 \
             for every later record"
        );
    }
    assert_eq!(
        got.iter().filter(|&&(_, i)| i == 65_535).count(),
        6,
        "B3: 65535 six times"
    );
}

#[test]
fn encoders_agree_and_decode_ignores_the_index() {
    let (mut plain, mut indexed) = (Vec::new(), Vec::new());
    record::encode_into(&mut plain, Lsn(9), b"payload");
    record::encode_indexed_into(&mut indexed, Lsn(9), 0, b"payload");
    assert_eq!(plain, indexed, "encode_into is index 0");
    assert_eq!(record::batch_index(&plain), record::BATCH_INDEX_NONE);
    assert_eq!(plain[17], 0, "rflags stays reserved and zero");

    for idx in [1u16, 2, 65_534, 65_535] {
        let mut b = Vec::new();
        let framed = record::encode_indexed_into(&mut b, Lsn(9), idx, b"payload");
        assert_eq!(record::batch_index(&b), idx);
        assert_eq!(b[17], 0);
        assert_eq!(&b[18..20], &idx.to_le_bytes());
        // Same record for the decoder, and the CRC covers the field.
        match record::decode(&b, 4096) {
            record::Decoded::Record {
                lsn,
                payload,
                framed_len,
            } => {
                assert_eq!(
                    (lsn, payload, framed_len),
                    (Lsn(9), &b"payload"[..], framed)
                );
            }
            other => panic!("index {idx}: expected a record, got {other:?}"),
        }
        b[18] ^= 1;
        assert!(
            matches!(
                record::decode(&b, 4096),
                record::Decoded::Invalid(record::DecodeError::BadCrc)
            ),
            "the CRC covers batch_index"
        );
    }
}
