//! Compiled mirror of the kickoff-Q2 code example in `book/` ("Recovery →
//! Salvaging a diagnosed `TornMidLog`") (same discipline as
//! `tests/book_examples_q1.rs`: the book's `rust,ignore` blocks cannot link the
//! crate, so THIS file is their compile/behavior check). If you edit the
//! example here, update the snippet in the book (and vice versa).
//!
//! The exhaustive `match` on `TailState` in the same chapter, with its
//! `Salvaged` arm, is mirrored by `tests/book_examples.rs`.

use std::os::unix::fs::FileExt;
use std::path::Path;

use open_wal::{Lsn, RecoveryReport, Salvage, SalvageRefusal, TailState, Wal, WalConfig, WalError};

// --- mirrored snippet: salvaging a diagnosed TornMidLog ---
/// `floor`: the highest LSN you know was acknowledged, read **now** (replicas
/// with their receivers stopped, the durable snapshot, downstream cursors).
fn open_or_salvage(
    dir: &Path,
    config: WalConfig,
    floor: Lsn,
) -> Result<(Wal, RecoveryReport), WalError> {
    // 1. The strict open, always first.
    let (segment, offset) = match Wal::open(dir, config) {
        Err(WalError::TornMidLog { segment, offset }) => (segment, offset),
        other => return other,
    };

    // 2. The request: the coordinates of the error just returned, and the
    //    floor. Build it here, use it once, do not store it.
    let request = Salvage {
        segment,
        offset,
        acknowledged_floor: floor,
    };

    // 3. One open with the request.
    match Wal::options().salvage(request).open(dir, config) {
        Ok((wal, report)) => {
            if let TailState::Salvaged {
                first_dropped,
                last_valid_dropped,
                valid_dropped,
                evidence_seq,
                ..
            } = report.tail_state
            {
                // The log was cut. It now ends at `report.durable_lsn`, which
                // is `first_dropped - 1`. Log this: the next `open` reports
                // `Clean`.
                eprintln!(
                    "salvaged: records from {first_dropped} on were removed \
                     ({valid_dropped} intact, the last of them {last_valid_dropped}); \
                     evidence file number {evidence_seq}"
                );
            }
            Ok((wal, report))
        }
        Err(WalError::SalvageRefused { reason, .. }) => {
            // Nothing was written. `AcknowledgedDataFollows`: acknowledged
            // records are damaged; restore from a backup or re-seed.
            eprintln!("salvage refused: {reason}");
            Err(WalError::SalvageRefused {
                segment,
                offset,
                reason,
            })
        }
        Err(WalError::BelowAcknowledgedFloor {
            floor,
            recovered,
            tail_state,
        }) => {
            // Nothing was written. The cut would have ended the log at
            // `recovered`, below what you were acknowledged.
            eprintln!("salvage would end the log at {recovered}, acknowledged {floor}");
            Err(WalError::BelowAcknowledgedFloor {
                floor,
                recovered,
                tail_state,
            })
        }
        Err(e) => Err(e),
    }
}
// --- end of mirrored snippet ---

const SEG: u64 = 4 * 64 * 1024;
const CONFIG: WalConfig = WalConfig {
    segment_size: SEG,
    max_record_size: 1024,
};
/// A 100-byte payload frames to `round_up_8(20 + 100) = 120` bytes (spec §5.3).
const PAYLOAD: usize = 100;
const FRAMED: u64 = 120;
const SEG_HEADER: u64 = 64;

/// Offset of the record with this LSN in a log based at 1 whose records all
/// carry `PAYLOAD` bytes.
fn offset_of(lsn: u64) -> u64 {
    SEG_HEADER + (lsn - 1) * FRAMED
}

fn segment_path(dir: &Path) -> std::path::PathBuf {
    dir.join(format!("{:020}.wal", 1))
}

/// A log of two commit batches: records 1..=3, then records 4..=7.
fn two_batches(dir: &Path) -> Result<(), WalError> {
    let (mut wal, _) = Wal::open(dir, CONFIG)?;
    for lsn in 1..=3u8 {
        wal.append(&[lsn; PAYLOAD])?;
    }
    assert_eq!(wal.commit()?, Lsn(3));
    for lsn in 4..=7u8 {
        wal.append(&[lsn; PAYLOAD])?;
    }
    assert_eq!(wal.commit()?, Lsn(7));
    Ok(())
}

/// Flip the first payload byte of record `lsn`: its CRC no longer matches.
fn damage(dir: &Path, lsn: u64) {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(segment_path(dir))
        .unwrap();
    let at = offset_of(lsn) + 20;
    let mut byte = [0u8; 1];
    file.read_exact_at(&mut byte, at).unwrap();
    byte[0] ^= 0xFF;
    file.write_all_at(&byte, at).unwrap();
}

fn evidence_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.contains(".salvag"))
        .collect();
    names.sort();
    names
}

/// The damage is in the last batch written (record 5 of the batch 4..=7), and
/// the caller was acknowledged up to 3: the request is accepted.
#[test]
fn salvage_of_a_torn_last_batch() -> Result<(), WalError> {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    two_batches(dir)?;
    damage(dir, 5);
    let x = offset_of(5);
    let before = std::fs::read(segment_path(dir)).unwrap();

    // The strict open fails, and names the damage.
    match Wal::open(dir, CONFIG) {
        Err(WalError::TornMidLog { segment, offset }) => {
            assert_eq!((segment, offset), (Lsn(1), x));
        }
        other => panic!("expected TornMidLog, got {:?}", other.map(|(_, r)| r)),
    }

    let (wal, report) = open_or_salvage(dir, CONFIG, Lsn(3))?;
    assert_eq!(report.durable_lsn, Lsn(4));
    assert_eq!(wal.durable_lsn(), Lsn(4));
    assert_eq!(
        report.tail_state,
        TailState::Salvaged {
            segment_base: Lsn(1),
            offset: x,
            first_dropped: Lsn(5),
            last_valid_dropped: Lsn(7),
            valid_dropped: 2,
            evidence_seq: 0,
        }
    );
    drop(wal);

    // The evidence file holds the tail as the salvaging `open` found it.
    let name = format!("{:020}.wal.salvaged.{:020}.0", 1, x);
    assert_eq!(evidence_files(dir), vec![name.clone()]);
    let evidence = std::fs::read(dir.join(&name)).unwrap();
    assert_eq!(evidence.len() as u64, SEG - x);
    assert_eq!(evidence, before[x as usize..]);

    // The active segment: unchanged before the cut, zero from the cut on.
    let after = std::fs::read(segment_path(dir)).unwrap();
    assert_eq!(after[..x as usize], before[..x as usize]);
    assert!(after[x as usize..].iter().all(|&b| b == 0));

    // The next open is an ordinary one: `Clean`, the same `durable_lsn`, and
    // the evidence file is still there.
    let (mut wal, report) = Wal::open(dir, CONFIG)?;
    assert_eq!(
        (report.durable_lsn, report.tail_state),
        (Lsn(4), TailState::Clean)
    );
    assert_eq!(wal.append(b"next")?, Lsn(5));
    assert_eq!(wal.commit()?, Lsn(5));
    assert_eq!(evidence_files(dir), vec![name]);
    Ok(())
}

/// The damage is in the first batch and a record of the second batch follows
/// it: the damaged record had been synced. Refused; nothing is written.
#[test]
fn salvage_refused_when_a_later_batch_follows() -> Result<(), WalError> {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    two_batches(dir)?;
    damage(dir, 2);
    let before = std::fs::read(segment_path(dir)).unwrap();

    match open_or_salvage(dir, CONFIG, Lsn(0)) {
        Err(WalError::SalvageRefused {
            segment,
            offset,
            reason,
        }) => {
            assert_eq!((segment, offset), (Lsn(1), offset_of(2)));
            // Record 3 belongs to the damaged batch; record 4 is the first of
            // the next one.
            assert_eq!(
                reason,
                SalvageRefusal::AcknowledgedDataFollows {
                    lsn: Lsn(4),
                    offset: offset_of(4),
                }
            );
        }
        other => panic!("expected SalvageRefused, got {:?}", other.map(|(_, r)| r)),
    }
    assert_eq!(std::fs::read(segment_path(dir)).unwrap(), before);
    assert!(evidence_files(dir).is_empty());
    assert!(matches!(
        Wal::open(dir, CONFIG),
        Err(WalError::TornMidLog { .. })
    ));
    Ok(())
}

/// The same damage as in the first test, but the caller was acknowledged up to
/// 7: the cut would end the log at 4. Refused by the floor; nothing is written.
#[test]
fn salvage_refused_by_the_floor() -> Result<(), WalError> {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    two_batches(dir)?;
    damage(dir, 5);
    let before = std::fs::read(segment_path(dir)).unwrap();

    match open_or_salvage(dir, CONFIG, Lsn(7)) {
        Err(WalError::BelowAcknowledgedFloor {
            floor,
            recovered,
            tail_state,
        }) => {
            assert_eq!((floor, recovered), (Lsn(7), Lsn(4)));
            assert!(matches!(
                tail_state,
                TailState::Salvaged {
                    first_dropped: Lsn(5),
                    ..
                }
            ));
        }
        other => panic!(
            "expected BelowAcknowledgedFloor, got {:?}",
            other.map(|(_, r)| r)
        ),
    }
    assert_eq!(std::fs::read(segment_path(dir)).unwrap(), before);
    assert!(evidence_files(dir).is_empty());
    assert!(matches!(
        Wal::open(dir, CONFIG),
        Err(WalError::TornMidLog { .. })
    ));
    Ok(())
}
