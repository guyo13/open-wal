//! Error type for the WAL.
//!
//! `WalError` is a non-panicking enum (§10 of `docs/wal_design_v6.md`). The
//! recovery parser MUST return these errors, never panic, for all inputs (D11).

use std::fmt;

use crate::Lsn;
use crate::wal::TailState;

/// Convenience alias for results returned by this crate.
pub type Result<T> = std::result::Result<T, WalError>;

/// All error conditions surfaced by the WAL.
///
/// This is the normative `WalError` shape from §10. Variants beyond `Io` carry
/// enough context (segment base LSN, byte offset) to locate the fault.
#[derive(Debug)]
#[non_exhaustive]
pub enum WalError {
    /// An underlying I/O error that is not itself a durability failure.
    Io(std::io::Error),

    /// A record or header failed CRC / structural validation mid-segment.
    Corruption {
        /// `base_lsn` of the segment containing the fault.
        segment: Lsn,
        /// Byte offset within the segment where the fault was detected.
        offset: u64,
        /// Short, static description of what was wrong.
        detail: &'static str,
    },

    /// A valid record exists *after* a bad/torn one — a non-truncatable
    /// internal gap. Fatal and loud, never silently truncated (D5).
    TornMidLog {
        /// `base_lsn` of the segment containing the fault.
        segment: Lsn,
        /// Byte offset within the segment of the torn record.
        offset: u64,
    },

    /// An `append` payload exceeds `max_record_size` (no silent truncation,
    /// no fragmentation in v1).
    RecordTooLarge,

    /// The supplied [`WalConfig`](crate::WalConfig) is invalid (e.g.
    /// `max_record_size > segment_size - 91`, §5.3).
    InvalidConfig,

    /// A segment header has bad `magic` or `header_crc` (§5.2). The header is
    /// written and synced at creation, so it is never a torn tail — always
    /// fatal.
    BadSegmentHeader,

    /// The directory's exclusive writer lock is already held.
    Locked,

    /// A data sync (`fdatasync`, or `F_FULLFSYNC` on macOS) failed. Carries the
    /// OS error the sync returned, which [`source`](std::error::Error::source)
    /// also exposes.
    ///
    /// From `commit` this **poisons** the handle (§12); there is no safe resume
    /// for a dense-LSN log. From `open` (the sync of a recovered log, §8.1
    /// step 5) there is no handle to poison: `open` simply fails and releases
    /// the directory lock. Either way the durability of what was being synced is
    /// undetermined — the kernel may have dropped the dirty pages, so a later
    /// successful `open` in the same boot does not prove they reached stable
    /// storage (§12).
    FsyncFailed(std::io::Error),

    /// Retained segments do not form a contiguous LSN suffix (§8.1).
    ContiguityViolation,

    /// The handle was poisoned by a prior durability failure (§12). All
    /// subsequent `append`/`commit` calls return this.
    Poisoned,

    /// `append` was called with `last_lsn == u64::MAX`: the LSN space
    /// `[1, u64::MAX]` is exhausted (v7.1, §7.1).
    ///
    /// The log is **full, not broken** — this is **not** a poison condition
    /// (§12). The handle is left untouched: `last_lsn` and the staged batch are
    /// unchanged, `commit` of already-appended records still works, reads still
    /// work, and every further `append` returns `LsnExhausted` again. The
    /// integrator's recovery path is to rotate to a new log.
    LsnExhausted,

    /// The [`ReaderPos`](crate::ReaderPos) passed to
    /// [`Wal::reader_at`](crate::Wal::reader_at) does not name a record
    /// boundary of this log (v7.2, §8.7): it was taken from a different log, or
    /// it pointed into a tail that a later recovery truncated.
    ///
    /// A read-side argument error — **not** a poison condition (§12). No state
    /// is touched; `append`, `commit`, reads and `checkpoint` keep working.
    InvalidPosition,

    /// `open` was given an
    /// [`acknowledged_floor`](crate::OpenOptions::acknowledged_floor) and the
    /// log ends below it: the `durable_lsn` this `open` would have reported is
    /// lower than an LSN the caller knows was acknowledged (v7.3, §8.1.1
    /// step 5).
    ///
    /// Returned by `open` only, **before recovery wrote anything**: no
    /// directory or segment was created, no incomplete segment file was
    /// renamed, the active segment's tail was **not** zeroed and nothing was
    /// synced. No handle exists, nothing is poisoned (§12), and the directory
    /// lock is released. The log on disk is as it was, for the operator to
    /// inspect or copy.
    BelowAcknowledgedFloor {
        /// The floor the caller passed.
        floor: Lsn,
        /// The `durable_lsn` this `open` would have reported.
        recovered: Lsn,
        /// The tail state this `open` would have reported. Nothing was cleared
        /// or truncated: `TruncatedAt` / `StaleBytesCleared` here describe what
        /// an `open` without the floor *would* do.
        tail_state: TailState,
    },

    /// `open` was given a [`Salvage`](crate::Salvage) request, recovery reached
    /// the `TornMidLog` it names, and the coverage scan (§8.2 step 5a) refused
    /// to cut: what follows the damage is not provably confined to the commit
    /// batch that contains the damaged record (v7.3).
    ///
    /// Returned by `open` only, **before it wrote anything** (as
    /// [`BelowAcknowledgedFloor`](WalError::BelowAcknowledgedFloor)): no
    /// evidence file, no zero write, no rename, no sync. No handle exists,
    /// nothing is poisoned (§12). A strict `open` still returns the same
    /// `TornMidLog`.
    SalvageRefused {
        /// `segment` of the request (the active segment's base).
        segment: Lsn,
        /// `offset` of the request (where the damage starts).
        offset: u64,
        /// Why the request was refused.
        reason: SalvageRefusal,
    },
}

/// Why a [`Salvage`](crate::Salvage) request was refused
/// ([`WalError::SalvageRefused`]; §8.2 step 5a).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SalvageRefusal {
    /// An intact record of a later commit batch follows the damage, so the
    /// damaged record had been synced: acknowledged data is damaged. `lsn` and
    /// `offset` name that record.
    AcknowledgedDataFollows {
        /// LSN of the later batch's record.
        lsn: Lsn,
        /// Its offset in the segment.
        offset: u64,
    },
    /// An intact record after the damage has no usable batch index: index 0
    /// (written before the index existed), or a saturated index that does not
    /// decide (a batch of more than 65,534 records).
    NoBatchInformation {
        /// LSN of that record.
        lsn: Lsn,
        /// Its offset in the segment.
        offset: u64,
    },
    /// More unparseable stretches after the cut point than the scan budget (8).
    TooDamaged,
    /// The same `open` found an incomplete segment file above the named
    /// segment (§8.4: the residue of a crash inside a roll). A roll starts only
    /// after every record of the segment it seals has been synced, so the
    /// damaged record had been synced: durable data is damaged. `base` is the
    /// base LSN in that file's name. The file was not set aside.
    RollHadStarted {
        /// Base LSN of the incomplete segment file.
        base: Lsn,
    },
}

impl fmt::Display for SalvageRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SalvageRefusal::AcknowledgedDataFollows { lsn, offset } => write!(
                f,
                "record {} of a later commit batch follows the damage at offset {offset}: \
                 acknowledged data is damaged",
                lsn.0
            ),
            SalvageRefusal::NoBatchInformation { lsn, offset } => write!(
                f,
                "record {} at offset {offset} after the damage has no usable batch index",
                lsn.0
            ),
            SalvageRefusal::TooDamaged => {
                write!(f, "too many damaged stretches after the cut point")
            }
            SalvageRefusal::RollHadStarted { base } => write!(
                f,
                "an incomplete segment file with base {} follows: a roll had started, so every \
                 record of the damaged segment had been synced",
                base.0
            ),
        }
    }
}

impl fmt::Display for WalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WalError::Io(e) => write!(f, "I/O error: {e}"),
            WalError::Corruption {
                segment,
                offset,
                detail,
            } => write!(
                f,
                "corruption in segment {segment} at offset {offset}: {detail}"
            ),
            WalError::TornMidLog { segment, offset } => {
                write!(
                    f,
                    "torn record mid-log in segment {segment} at offset {offset}"
                )
            }
            WalError::RecordTooLarge => write!(f, "record exceeds max_record_size"),
            WalError::InvalidConfig => write!(f, "invalid WAL configuration"),
            WalError::BadSegmentHeader => write!(f, "bad segment header"),
            WalError::Locked => write!(f, "WAL directory is already locked by another writer"),
            WalError::FsyncFailed(e) => write!(
                f,
                "fsync failed; the durability of the data being synced is undetermined: {e}"
            ),
            WalError::ContiguityViolation => write!(f, "retained segments are not contiguous"),
            WalError::Poisoned => write!(f, "WAL handle is poisoned by a prior durability failure"),
            WalError::LsnExhausted => write!(f, "LSN space exhausted (last LSN is u64::MAX)"),
            WalError::InvalidPosition => {
                write!(f, "reader position does not name a record of this log")
            }
            WalError::SalvageRefused {
                segment,
                offset,
                reason,
            } => write!(
                f,
                "salvage of the torn log at segment {}, offset {offset} refused: {reason}",
                segment.0
            ),
            WalError::BelowAcknowledgedFloor {
                floor, recovered, ..
            } => write!(
                f,
                "the log ends at LSN {recovered}, below the acknowledged floor {floor}; \
                 nothing was written"
            ),
        }
    }
}

impl std::error::Error for WalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            WalError::Io(e) | WalError::FsyncFailed(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for WalError {
    fn from(e: std::io::Error) -> Self {
        WalError::Io(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_error_source_is_preserved() {
        let io = std::io::Error::other("boom");
        let err = WalError::from(io);
        assert!(std::error::Error::source(&err).is_some());
    }

    /// O1b: `FsyncFailed` keeps the OS error — `source()` returns it and
    /// `Display` prints it after the fixed text.
    #[test]
    fn fsync_failed_carries_the_os_error() {
        let eio = rustix::io::Errno::IO.raw_os_error();
        let err = WalError::FsyncFailed(std::io::Error::from_raw_os_error(eio));
        let source = std::error::Error::source(&err).expect("FsyncFailed has a source");
        let io = source
            .downcast_ref::<std::io::Error>()
            .expect("the source is the io::Error");
        assert_eq!(io.raw_os_error(), Some(eio));
        let os_text = std::io::Error::from_raw_os_error(eio).to_string();
        let shown = err.to_string();
        assert!(
            shown.starts_with(
                "fsync failed; the durability of the data being synced is undetermined"
            ),
            "the fixed text comes first: {shown}"
        );
        assert!(
            shown.contains(&os_text),
            "Display must contain the OS error text {os_text:?}: {shown}"
        );
    }

    #[test]
    fn display_includes_location_context() {
        let err = WalError::Corruption {
            segment: Lsn(100001),
            offset: 84,
            detail: "crc mismatch",
        };
        let s = err.to_string();
        assert!(s.contains("100001"));
        assert!(s.contains("84"));
        assert!(s.contains("crc mismatch"));
    }
}
