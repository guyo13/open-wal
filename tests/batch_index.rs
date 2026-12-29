//! Kickoff Q2 Part B — the batch index (§5.3, §7.1; v7.3).
//!
//! - **B4** (property): after any script of appends, commits, rolls, split
//!   batches and reopens, every record on disk carries
//!   `min(position in its commit batch, 65535)`. The position comes from the
//!   test's own model; the indexes are read from the segment images with a
//!   walker written from spec §5.3 (no crate parse code).
//! - **B5** (old reader): a default `open` does not read the index. A log
//!   written with indexes, the same log with every index rewritten to 0 (what
//!   a binary from before the index writes), and the same log with every index
//!   rewritten to an arbitrary value are recovered and replayed identically —
//!   clean, with a torn tail, and with mid-log damage.

mod torn_common;

use std::path::{Path, PathBuf};

use proptest::prelude::*;

use open_wal::{Lsn, RecoveryReport, Wal, WalConfig, WalError};
use torn_common::{SEG_HEADER, framed};

/// `(offset, lsn, batch_index, payload_len)` of every record of one segment
/// image, from spec §5.3: walk from 64 while the header is not all zero.
/// Checks each CRC, so a misparse cannot pass silently.
fn walk(img: &[u8]) -> Vec<(u64, u64, u16, usize)> {
    let mut out = Vec::new();
    let mut off = SEG_HEADER as usize;
    while off + 20 <= img.len() && img[off..off + 20].iter().any(|&b| b != 0) {
        let len = u32::from_le_bytes(img[off + 4..off + 8].try_into().unwrap()) as usize;
        let lsn = u64::from_le_bytes(img[off + 8..off + 16].try_into().unwrap());
        assert_eq!(img[off + 16], 1, "rec_type at offset {off}");
        assert_eq!(img[off + 17], 0, "rflags must stay zero (offset {off})");
        let idx = u16::from_le_bytes(img[off + 18..off + 20].try_into().unwrap());
        let fr = framed(len) as usize;
        let crc = u32::from_le_bytes(img[off..off + 4].try_into().unwrap());
        assert_eq!(crc, crc32c::crc32c(&img[off + 4..off + fr]), "CRC at {off}");
        out.push((off as u64, lsn, idx, len));
        off += fr;
    }
    out
}

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            let n = p.file_name().unwrap().to_str().unwrap();
            n.len() == 24 && n.ends_with(".wal")
        })
        .collect();
    v.sort();
    v
}

/// `(lsn, batch_index)` of every record of the log, in LSN order.
fn disk_indexes(dir: &Path) -> Vec<(u64, u16)> {
    segment_files(dir)
        .iter()
        .flat_map(|p| walk(&std::fs::read(p).unwrap()))
        .map(|(_, lsn, idx, _)| (lsn, idx))
        .collect()
}

#[derive(Debug, Clone)]
enum Op {
    Append(usize),
    Commit,
    /// Drop the handle (staged records are lost) and reopen.
    Reopen,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => prop_oneof![Just(0usize), Just(1), Just(100), Just(165), 0..=165usize]
            .prop_map(Op::Append),
        2 => Just(Op::Commit),
        1 => Just(Op::Reopen),
    ]
}

/// 256-byte segments with a 165-byte max record: most commits roll, many
/// batches split across two or more segments (as `tests/multi_segment_property.rs`).
fn tiny() -> WalConfig {
    WalConfig {
        segment_size: 256,
        max_record_size: 165,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(192))]

    #[test]
    fn b4_every_record_carries_its_position_in_its_batch(
        ops in prop::collection::vec(op(), 0..60)
    ) {
        let d = tempfile::tempdir().unwrap();
        let cfg = tiny();
        let (mut wal, _) = Wal::open(d.path(), cfg).unwrap();

        // The model: for each durable LSN, its 1-based position in its batch.
        let mut model: Vec<(u64, u16)> = Vec::new();
        let mut staged: Vec<u64> = Vec::new();
        let mut splits = 0usize;
        for o in &ops {
            match o {
                Op::Append(len) => {
                    let lsn = wal.append(&vec![0xC3u8; *len]).unwrap();
                    staged.push(lsn.0);
                }
                Op::Commit => {
                    let before = segment_files(d.path()).len();
                    wal.commit().unwrap();
                    if segment_files(d.path()).len() > before && staged.len() > 1 {
                        splits += 1;
                    }
                    for (i, lsn) in staged.drain(..).enumerate() {
                        model.push((lsn, (i as u64 + 1).min(65_535) as u16));
                    }
                }
                Op::Reopen => {
                    drop(wal);
                    staged.clear();
                    let (w, rep) = Wal::open(d.path(), cfg).unwrap();
                    prop_assert_eq!(rep.durable_lsn.0, model.last().map_or(0, |m| m.0));
                    wal = w;
                }
            }
        }
        wal.commit().unwrap();
        for (i, lsn) in staged.drain(..).enumerate() {
            model.push((lsn, (i as u64 + 1).min(65_535) as u16));
        }
        drop(wal);
        let _ = splits;
        prop_assert_eq!(
            disk_indexes(d.path()),
            model,
            "B4: every record on disk carries min(position in its commit batch, 65535)"
        );
    }
}

/// B4, non-vacuity of the split case: a fixed script whose batches are split
/// across segments, checked the same way (the property test above reaches
/// splits by chance; this one reaches them by construction).
#[test]
fn b4_fixed_script_with_split_batches() {
    let d = tempfile::tempdir().unwrap();
    let cfg = tiny();
    let (mut wal, _) = Wal::open(d.path(), cfg).unwrap();
    let mut model = Vec::new();
    let mut next = 1u64;
    for batch in [5usize, 1, 7, 2] {
        for i in 0..batch {
            wal.append(&[0x5Au8; 100]).unwrap();
            model.push((next, i as u16 + 1));
            next += 1;
        }
        wal.commit().unwrap();
    }
    drop(wal);
    assert!(
        segment_files(d.path()).len() >= 8,
        "one 120-byte frame per 192 usable bytes: every batch of more than one record is split"
    );
    assert_eq!(disk_indexes(d.path()), model);
}

// --- B5 ----------------------------------------------------------------------

const CFG: WalConfig = WalConfig {
    segment_size: 4096,
    max_record_size: 512,
};

fn b5_payload(lsn: u64) -> Vec<u8> {
    torn_common::payload(0, lsn, 40 + (lsn as usize * 37) % 400)
}

/// A seven-batch, multi-segment log written by the real writer. Returns the
/// payloads in LSN order.
fn indexed_log(dir: &Path) -> Vec<(u64, Vec<u8>)> {
    let (mut wal, _) = Wal::open(dir, CFG).unwrap();
    let mut all = Vec::new();
    let mut lsn = 1u64;
    for batch in [4u64, 9, 1, 14, 3, 6, 8] {
        for _ in 0..batch {
            let p = b5_payload(lsn);
            assert_eq!(wal.append(&p).unwrap(), Lsn(lsn));
            all.push((lsn, p));
            lsn += 1;
        }
        wal.commit().unwrap();
    }
    all
}

/// Copy `src` to a new directory, rewriting every record's `batch_index` with
/// `f(lsn, written index)` and recomputing its CRC (the spec encoder of
/// `tests/torn_common`).
fn copy_with_indexes(src: &Path, dst: &Path, f: impl Fn(u64, u16) -> u16) {
    std::fs::create_dir_all(dst).unwrap();
    for p in segment_files(src) {
        let mut img = std::fs::read(&p).unwrap();
        for (off, lsn, idx, len) in walk(&img.clone()) {
            let off = off as usize;
            let payload = img[off + 20..off + 20 + len].to_vec();
            let rec = torn_common::encode(lsn, f(lsn, idx), &payload);
            img[off..off + rec.len()].copy_from_slice(&rec);
        }
        std::fs::write(dst.join(p.file_name().unwrap()), img).unwrap();
    }
}

/// `(lsn, payload)` pairs, in replay order.
type Replay = Vec<(u64, Vec<u8>)>;

fn replay(wal: &Wal) -> Replay {
    let mut out = Vec::new();
    let mut r = wal.reader_from(Lsn(0)).unwrap();
    while let Some(item) = r.next() {
        let (lsn, p) = item.unwrap();
        out.push((lsn.0, p.to_vec()));
    }
    out
}

/// What a default `open` returns, flattened so that two directories can be
/// compared: the report and the replay, or the error's `Debug` text.
fn outcome(dir: &Path) -> Result<(String, Replay), String> {
    match Wal::open(dir, CFG) {
        Ok((wal, rep)) => {
            let RecoveryReport {
                oldest_lsn,
                durable_lsn,
                tail_state,
                segments_scanned,
            } = rep;
            Ok((
                format!("{oldest_lsn:?} {durable_lsn:?} {tail_state:?} {segments_scanned}"),
                replay(&wal),
            ))
        }
        Err(e) => Err(format!("{e:?}")),
    }
}

/// The three index variants of one log: as written, all zero (an old binary's
/// log), and arbitrary (values no writer produces for these LSNs).
fn variants(src: &Path, root: &Path) -> Vec<(&'static str, PathBuf)> {
    let v = vec![
        ("as written", root.join("written")),
        ("index 0 everywhere", root.join("zero")),
        ("arbitrary indexes", root.join("arbitrary")),
    ];
    copy_with_indexes(src, &v[0].1, |_, idx| idx);
    copy_with_indexes(src, &v[1].1, |_, _| 0);
    copy_with_indexes(src, &v[2].1, |lsn, idx| {
        (lsn.wrapping_mul(40_503) as u16) ^ idx.rotate_left(5) ^ 0x8001
    });
    v
}

#[test]
fn b5_a_log_with_indexes_is_recovered_and_replayed_byte_identically() {
    let d = tempfile::tempdir().unwrap();
    let src = d.path().join("src");
    let all = indexed_log(&src);
    let idx = disk_indexes(&src);
    assert!(
        idx.iter().any(|&(_, i)| i > 1) && idx.iter().filter(|&&(_, i)| i == 1).count() == 7,
        "fixture: the log carries real indexes: {idx:?}"
    );
    assert!(segment_files(&src).len() >= 3, "fixture: multi-segment");

    let (wal, rep) = Wal::open(&src, CFG).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(all.len() as u64));
    assert_eq!(replay(&wal), all, "B5: byte-identical replay (D6)");
    drop(wal);

    // The same records with other indexes: the same result.
    let want = outcome(&src);
    for (what, dir) in variants(&src, d.path()) {
        assert_ne!(
            what == "as written",
            disk_indexes(&dir) != idx,
            "fixture: {what}"
        );
        assert_eq!(
            outcome(&dir),
            want,
            "B5: {what}: a default open does not read the index"
        );
    }
}

/// Damage `[at, at + len)` of the highest segment of every variant, then
/// compare the default `open`'s outcome across the variants.
fn b5_damaged(pick: impl Fn(&[(u64, u64, u16, usize)]) -> (u64, u64), expect: &str) {
    let d = tempfile::tempdir().unwrap();
    let src = d.path().join("src");
    indexed_log(&src);
    let mut seen = Vec::new();
    for (what, dir) in variants(&src, d.path()) {
        let active = segment_files(&dir).pop().unwrap();
        let mut img = std::fs::read(&active).unwrap();
        let recs = walk(&img);
        assert!(
            recs.len() >= 3,
            "fixture: the active segment holds {} records",
            recs.len()
        );
        let (at, len) = pick(&recs);
        for b in &mut img[at as usize..(at + len) as usize] {
            *b ^= 0xFF;
        }
        std::fs::write(&active, img).unwrap();
        seen.push((what, outcome(&dir)));
    }
    let class = match &seen[0].1 {
        Ok((rep, _)) => rep.clone(),
        Err(e) => e.clone(),
    };
    assert!(
        class.contains(expect),
        "fixture: expected {expect}, got {class}"
    );
    for (what, o) in &seen[1..] {
        assert_eq!(
            o, &seen[0].1,
            "B5: {what}: a default open classifies damage without reading the index"
        );
    }
}

#[test]
fn b5_torn_tail_is_classified_the_same_whatever_the_indexes() {
    // Damage in the last record: a torn tail.
    b5_damaged(
        |recs| {
            let &(off, _, _, _) = recs.last().unwrap();
            (off + 20, 8)
        },
        "TruncatedAt",
    );
}

#[test]
fn b5_mid_log_damage_is_classified_the_same_whatever_the_indexes() {
    // Damage in the first record of the active segment, valid records after
    // it: fatal `TornMidLog`, with or without indexes.
    b5_damaged(|recs| (recs[0].0 + 20, 8), "TornMidLog");
    // And the error is the default's, not a salvage refusal.
    let d = tempfile::tempdir().unwrap();
    let src = d.path().join("src");
    indexed_log(&src);
    let active = segment_files(&src).pop().unwrap();
    let mut img = std::fs::read(&active).unwrap();
    let at = walk(&img)[0].0 as usize + 20;
    img[at] ^= 0xFF;
    std::fs::write(&active, img).unwrap();
    assert!(matches!(
        Wal::open(&src, CFG),
        Err(WalError::TornMidLog { .. })
    ));
}
