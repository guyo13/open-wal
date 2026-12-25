//! Compiled mirror of the kickoff-Q1 code example in `book/` ("Getting started →
//! The acknowledged floor") and the README's "An acknowledged floor at open"
//! (same discipline as `tests/book_examples_v7.rs`: the book's `rust,ignore`
//! blocks cannot link the crate, so THIS file is their compile/behavior check).
//! If you edit the example here, update the snippet in the book (and vice versa).

use std::path::Path;

use open_wal::{Lsn, TailState, Wal, WalConfig, WalError};

/// What the snippet's three arms did, so the test can assert on it.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Opened {
        durable: Lsn,
    },
    Refused {
        floor: Lsn,
        recovered: Lsn,
        tail_state: TailState,
    },
}

fn open_with_floor(dir: &Path, config: WalConfig, acked: Lsn) -> Result<Outcome, WalError> {
    // --- mirrored snippet: the acknowledged floor ---
    // `acked`: the highest LSN you know was acknowledged.
    match Wal::options().acknowledged_floor(acked).open(dir, config) {
        Ok((wal, report)) => {
            // report.durable_lsn >= acked. Use `wal` as usual.
            assert!(report.durable_lsn >= acked);
            assert_eq!(wal.durable_lsn(), report.durable_lsn);
            Ok(Outcome::Opened {
                durable: report.durable_lsn,
            })
        }
        Err(WalError::BelowAcknowledgedFloor {
            floor,
            recovered,
            tail_state,
        }) => {
            // The log ends at `recovered`, below `floor`: acknowledged records
            // are missing. `open` wrote nothing, so the directory is exactly as
            // it was. Keep it, and restore from a backup or re-seed from a
            // replica. `tail_state` is what recovery would have reported.
            Ok(Outcome::Refused {
                floor,
                recovered,
                tail_state,
            })
        }
        Err(e) => Err(e),
    }
    // --- end of mirrored snippet ---
}

#[test]
fn the_acknowledged_floor() -> Result<(), WalError> {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let config = WalConfig::default();

    // Three acknowledged records.
    let acked = {
        let (mut wal, _) = Wal::open(dir, config)?;
        for p in [&b"one"[..], b"two", b"three"] {
            wal.append(p)?;
        }
        wal.commit()?
    };
    assert_eq!(acked, Lsn(3));

    // The log holds everything that was acknowledged: it opens.
    assert_eq!(
        open_with_floor(dir, config, acked)?,
        Outcome::Opened { durable: Lsn(3) }
    );

    // A caller that was acknowledged up to 5 (records this log does not hold)
    // is refused, and the refusal changes nothing: the same call answers the
    // same way again, and the log still opens with the floor it does meet.
    for _ in 0..2 {
        assert_eq!(
            open_with_floor(dir, config, Lsn(5))?,
            Outcome::Refused {
                floor: Lsn(5),
                recovered: Lsn(3),
                tail_state: TailState::Clean,
            }
        );
    }
    assert_eq!(
        open_with_floor(dir, config, acked)?,
        Outcome::Opened { durable: Lsn(3) }
    );

    // The dry run: `Lsn(u64::MAX)` reports what recovery would report.
    assert_eq!(
        open_with_floor(dir, config, Lsn(u64::MAX))?,
        Outcome::Refused {
            floor: Lsn(u64::MAX),
            recovered: Lsn(3),
            tail_state: TailState::Clean,
        }
    );

    // The error is one line naming both LSNs.
    let err = Wal::options()
        .acknowledged_floor(Lsn(5))
        .open(dir, config)
        .map(|_| ())
        .unwrap_err();
    let text = err.to_string();
    assert!(
        text.contains('3') && text.contains('5') && !text.contains('\n'),
        "{text}"
    );
    Ok(())
}
