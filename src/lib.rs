//! `open-wal` — a focused, embeddable, single-writer append-only write-ahead
//! log for an LMAX-style, event-sourced system.
//!
//! **Durability-first:** a committed record survives process crash and power
//! loss on honest hardware. The WAL stores **opaque byte payloads** —
//! serialization is entirely the caller's concern. It is not a database, not
//! multi-writer, and runs no background threads.
//!
//! The normative design lives in `docs/wal_design_v7.md`; the durability
//! invariants D1–D12 there are binding on every change.
//!
//! This crate is built in milestones (§13). **M0 (foundations)** provides the
//! core value types — [`Lsn`], [`WalConfig`], [`WalError`] — and the CRC-32C
//! checksum ([`crc32c`]). **M1** adds the internal record codec (`record` —
//! encode/decode of the §5.3 framing). **M2** adds the single-segment write
//! path and replay: [`Wal::open`]/[`append`](Wal::append)/[`commit`](Wal::commit),
//! a streaming [`Reader`], the [`DurabilityObserver`] hook, segment
//! pre-allocation and `fdatasync`, and a zero-allocation hot path. **M3** adds
//! intra-segment crash recovery (torn-tail detection + durable zeroing, fatal
//! mid-log corruption). **M4** adds the multi-segment write path — segment roll,
//! commit-time whole-record split, sealed-segment immutability — and
//! multi-segment recovery (discovery, cross-segment continuity, crash-during-roll
//! handling). Checkpoint/retention (M5) arrives later. **Spec v7** adds the
//! open-time [`OpenOptions`] builder ([`Wal::options`] — a cold-start `seed` and
//! an `observer`), the live [`Wal::oldest_lsn`] retention floor, and a
//! [`Wal::reader_from`] that seeks straight to the segment containing `from`.
//! **Spec v7.2** adds a resumable reader position: [`Reader::position`] reports
//! where a reader is as an opaque [`ReaderPos`], and [`Wal::reader_at`] starts a
//! later reader exactly there without rescanning the segment prefix.
//! **Spec v7.3 (first part)** adds an open-time acknowledged floor:
//! [`OpenOptions::acknowledged_floor`] makes `open` refuse, **before it writes
//! anything**, a log that ends below an LSN the caller knows was acknowledged
//! ([`WalError::BelowAcknowledgedFloor`]).
//! **Spec v7.3 (second part; a format extension that awaits the owner's
//! confirmation)** gives every record its position in its commit batch (the
//! `batch_index` header field, §5.3: written by [`append`](Wal::append), read
//! by nothing on the default paths, and not a promise of batch atomicity), and
//! adds an opt-in, one-shot repair of one diagnosed [`WalError::TornMidLog`]:
//! [`OpenOptions::salvage`] with a [`Salvage`] request. `open` stays strict
//! without it. With it, `open` cuts the active segment at the damage only if
//! every intact record after the damage belongs to the commit batch that
//! contains the damaged record and the result is not below the request's
//! floor; it first copies the bytes it erases to an evidence file, and reports
//! [`TailState::Salvaged`]. Otherwise it returns [`WalError::SalvageRefused`]
//! (see [`SalvageRefusal`]) or [`WalError::BelowAcknowledgedFloor`] and has
//! written nothing. The WAL cannot know whether the damaged batch had been
//! acknowledged; only the floor speaks to that. The limits are listed on
//! [`OpenOptions::salvage`].

// This is an embeddable library; every public item must be documented. With
// CI's `clippy -D warnings`, an undocumented public item fails the build.
#![warn(missing_docs)]

#[cfg(test)]
mod batch_index_tests;
mod config;
mod crc;
mod error;
mod lsn;
mod observer;
mod options;
#[cfg(test)]
mod parent_dir_tests;
#[cfg(test)]
mod position_tests;
mod reader;
mod record;
mod recovery;
mod segment;
mod wal;

pub use config::WalConfig;
pub use crc::crc32c;
pub use error::{Result, SalvageRefusal, WalError};
pub use lsn::Lsn;
pub use observer::{DurabilityObserver, NullObserver};
pub use options::{OpenOptions, Salvage};
pub use reader::{Reader, ReaderPos};
pub use wal::{RecoveryReport, TailState, Wal};

/// Internal hooks exposed **only** under the `fuzzing` feature for the M9
/// cargo-fuzz targets (§14.5). Not part of the public API or the §6 surface:
/// `#[doc(hidden)]` and feature-gated, so a normal build neither sees nor pays
/// for any of it.
///
/// **The public path stays the source of truth.** The F1 recovery fuzzer's
/// *primary* surface is the real public [`Wal::open`] driven over an adversarial
/// directory of segment files — that is the production entry point and the thing
/// actually under test (filename parse → discovery → sort → header validate →
/// cross-segment continuity → `recover_segment`). The helpers here are for the
/// *secondary direct-probe mode only* (the bounded-scan counter and the isolated
/// single-record decoder), plus input *generators* the fuzzer uses to craft
/// valid bytes to feed that public path. They must never become the thing being
/// tested in place of production.
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing {
    use std::fs::File;

    use crate::Lsn;

    /// F2 / secondary: decode one framed record from arbitrary bytes, bounded by
    /// `max_record_size`. Returns `Some((payload_len, framed_len))` for a decoded
    /// record (so the harness can assert `payload_len <= max_record_size` and
    /// `framed_len <= buf.len()` — bounds-soundness), `None` for any non-record
    /// outcome. Never panics or reads OOB for any input (D11, record level).
    #[must_use]
    pub fn decode_record(buf: &[u8], max_record_size: u32) -> Option<(usize, usize)> {
        match crate::record::decode(buf, max_record_size) {
            crate::record::Decoded::Record {
                payload,
                framed_len,
                ..
            } => Some((payload.len(), framed_len)),
            _ => None,
        }
    }

    /// F1 secondary direct-probe mode: run intra-segment recovery (§8.2) over a
    /// single open segment `file`, then assert the bounded forward-scan probe
    /// stayed within [`scan_bound`]. Returns whether recovery succeeded; both
    /// `Ok` and a clean `Err` are acceptable (D11), only a panic / OOB / unbounded
    /// scan is a bug. The caller is responsible for the header-validated `base_lsn`
    /// contract that the real `open` enforces upstream (here we pass arbitrary
    /// bases deliberately, but `base_lsn == 0` would underflow `base_lsn - 1`, so
    /// it is clamped to 1 — the lowest legal base).
    #[must_use]
    pub fn recover_segment_probe(
        file: &File,
        base_lsn: u64,
        is_active: bool,
        segment_size: u64,
        max_record_size: u32,
    ) -> bool {
        scan_probe_reset();
        let base = Lsn(base_lsn.max(1));
        let r =
            crate::recovery::recover_segment(file, base, is_active, segment_size, max_record_size);
        let peak = scan_probe_peak();
        assert!(
            peak <= scan_bound(max_record_size),
            "bounded-scan probe peak {peak} exceeded scan_bound {} (max_record_size {max_record_size})",
            scan_bound(max_record_size),
        );
        r.is_ok()
    }

    /// The production bounded forward-scan distance limit, exposed so a fuzz
    /// harness asserts against the **same symbol** the scan loop uses (never a
    /// re-typed number that could silently drift from production).
    #[must_use]
    pub fn scan_bound(max_record_size: u32) -> u64 {
        crate::recovery::scan_bound(max_record_size)
    }

    /// Reset the bounded-scan peak before a recovery run the harness will
    /// bound-check (e.g. around the real [`Wal::open`](crate::Wal::open)).
    pub fn scan_probe_reset() {
        crate::recovery::scan_probe::reset();
    }

    /// The largest forward-scan distance observed since [`scan_probe_reset`].
    #[must_use]
    pub fn scan_probe_peak() -> u64 {
        crate::recovery::scan_probe::peak()
    }

    /// Generator helper: the 64-byte segment header bytes for `base_lsn` (the
    /// `created_unix_nanos` field is informational and fixed to 0 — it never
    /// influences recovery, §8.6). Lets the fuzzer craft *valid* segment files so
    /// the public `Wal::open` reaches discovery / continuity / `recover_segment`
    /// with fuzzer-chosen bases, rather than always tripping on a bad header.
    #[must_use]
    pub fn segment_header_bytes(base_lsn: u64) -> Vec<u8> {
        crate::segment::encode_header(Lsn(base_lsn), 0).to_vec()
    }

    /// Generator helper: append one valid framed record for `lsn`/`payload` to
    /// `buf`, returning the framed byte count. Used to build dense, valid segment
    /// bodies for the public-path fuzzer.
    ///
    /// The record carries `batch_index = 0` ("not recorded", §5.3): the bytes
    /// of a record written before the index existed.
    pub fn encode_record_into(buf: &mut Vec<u8>, lsn: u64, payload: &[u8]) -> usize {
        crate::record::encode_into(buf, Lsn(lsn), payload)
    }

    /// Generator helper: as [`encode_record_into`], with an explicit
    /// `batch_index` (§5.3; any `u16`, including values no writer would
    /// produce for this LSN).
    pub fn encode_record_indexed_into(
        buf: &mut Vec<u8>,
        lsn: u64,
        batch_index: u16,
        payload: &[u8],
    ) -> usize {
        crate::record::encode_indexed_into(buf, Lsn(lsn), batch_index, payload)
    }

    /// The `batch_index` field (§5.3) of the framed record at the front of
    /// `frame`. Reads two bytes and validates nothing: pass a frame that is
    /// known to be a record. `None` if `frame` is shorter than a record header.
    #[must_use]
    pub fn record_batch_index(frame: &[u8]) -> Option<u16> {
        (frame.len() >= crate::record::RECORD_HEADER_SIZE)
            .then(|| crate::record::batch_index(frame))
    }

    /// The production per-segment recovery **classification** (§8.2), flattened to
    /// a plain value for the §14.9 differential tester (`tests/differential.rs`).
    /// This is the exact classification surface an independent reference parser
    /// must reproduce byte-for-byte; a divergence is a recovery-classifier bug.
    ///
    /// `Truncated`/`Clean` carry `max_lsn` and the truncation `offset`; the two
    /// fatal arms carry the failing `offset`. `OtherErr` catches any error the
    /// single-segment `recover_segment` is not expected to produce here (e.g. an
    /// I/O error) so the differential can flag it rather than silently coerce it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum SegClass {
        /// Clean end of records; `max_lsn` is the highest valid LSN (`base-1` if
        /// the segment is empty).
        Clean { max_lsn: u64 },
        /// Active-segment torn tail truncated at `offset`; `max_lsn` is the last
        /// valid record before it.
        Truncated { offset: u64, max_lsn: u64 },
        /// Mid-log corruption: an invalid record with a valid record still ahead
        /// within the bounded forward scan (active segment) — fatal (D5).
        TornMidLog { offset: u64 },
        /// Any invalid record in a sealed segment — fatal, no forward scan (D5).
        Corruption { offset: u64 },
        /// An error outside the classification surface (e.g. I/O). The differential
        /// treats this as its own class so it is never silently equated.
        OtherErr,
    }

    /// The verdict of an `open` that carries a salvage request for the damage
    /// at `offset` of one active segment (§8.2 step 5a), flattened for the
    /// §14.9 differential tester.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum SalvageClass {
        /// The request was accepted: cut at `offset`, `max_lsn = e − 1`.
        Cut {
            offset: u64,
            max_lsn: u64,
            first_dropped: u64,
            last_valid_dropped: u64,
            valid_dropped: u64,
        },
        /// Refused: an intact record of a later batch follows the damage.
        AcknowledgedDataFollows { lsn: u64, offset: u64 },
        /// Refused: an intact record without a usable batch index.
        NoBatchInformation { lsn: u64, offset: u64 },
        /// Refused: over the scan budget.
        TooDamaged,
        /// The request had no effect: the ordinary classification.
        NoEffect(SegClass),
    }

    /// The coverage scan's budget (§8.2 step 5a), exposed so a harness asserts
    /// against the production constant.
    pub const SALVAGE_BUDGET: u32 = crate::recovery::SALVAGE_BUDGET;

    /// Reset the coverage scan's budget probe.
    pub fn salvage_probe_reset() {
        crate::recovery::salvage_probe::reset();
    }

    /// The largest number of budget units one coverage scan charged since
    /// [`salvage_probe_reset`]. Never above `SALVAGE_BUDGET + 1` (the unit
    /// that refuses); the production loop asserts it.
    #[must_use]
    pub fn salvage_probe_peak() -> u32 {
        crate::recovery::salvage_probe::peak()
    }

    /// Run the **real** production recovery of one active segment `file` with
    /// a salvage request naming `(base_lsn, request_offset)` and return its
    /// verdict. As [`recover_segment_classify`], this zeroes
    /// `[offset, EOF)` of `file` on an accepted cut, a torn tail and a clean
    /// end (pass a copy). No evidence file is written here: that step belongs
    /// to `Wal::open`.
    #[must_use]
    pub fn recover_segment_salvage_classify(
        file: &File,
        base_lsn: u64,
        segment_size: u64,
        max_record_size: u32,
        request_offset: u64,
    ) -> SalvageClass {
        use crate::error::{SalvageRefusal, WalError};
        use crate::wal::TailState;
        let base = Lsn(base_lsn.max(1));
        let request = crate::recovery::SalvageAt {
            segment: base,
            offset: request_offset,
        };
        match crate::recovery::recover_segment_with(
            file,
            base,
            true,
            segment_size,
            max_record_size,
            Some(request),
        ) {
            Ok(rec) => match rec.tail_state {
                TailState::Salvaged {
                    offset,
                    first_dropped,
                    last_valid_dropped,
                    valid_dropped,
                    ..
                } => SalvageClass::Cut {
                    offset,
                    max_lsn: rec.max_lsn.0,
                    first_dropped: first_dropped.0,
                    last_valid_dropped: last_valid_dropped.0,
                    valid_dropped,
                },
                TailState::Clean | TailState::StaleBytesCleared { .. } => {
                    SalvageClass::NoEffect(SegClass::Clean {
                        max_lsn: rec.max_lsn.0,
                    })
                }
                TailState::TruncatedAt { offset, .. } => {
                    SalvageClass::NoEffect(SegClass::Truncated {
                        offset,
                        max_lsn: rec.max_lsn.0,
                    })
                }
            },
            Err(WalError::SalvageRefused { reason, .. }) => match reason {
                SalvageRefusal::AcknowledgedDataFollows { lsn, offset } => {
                    SalvageClass::AcknowledgedDataFollows { lsn: lsn.0, offset }
                }
                SalvageRefusal::NoBatchInformation { lsn, offset } => {
                    SalvageClass::NoBatchInformation { lsn: lsn.0, offset }
                }
                SalvageRefusal::TooDamaged => SalvageClass::TooDamaged,
                // Decided by `Wal::open` from the directory, never by the
                // single-segment scan this accessor runs.
                SalvageRefusal::RollHadStarted { .. } => {
                    unreachable!("a directory-level refusal from a single-segment scan")
                }
            },
            Err(WalError::TornMidLog { offset, .. }) => {
                SalvageClass::NoEffect(SegClass::TornMidLog { offset })
            }
            Err(WalError::Corruption { offset, .. }) => {
                SalvageClass::NoEffect(SegClass::Corruption { offset })
            }
            Err(_) => SalvageClass::NoEffect(SegClass::OtherErr),
        }
    }

    /// §14.2 P-reader instrumentation (v7 §8.5): the `base_lsn` of the segment
    /// `reader` currently has open (`None` once its stream has ended). Called
    /// right after [`Wal::reader_from`](crate::Wal::reader_from), it is the
    /// segment `reader_from` opened — which must be the one containing `from`,
    /// never unconditionally the oldest.
    #[must_use]
    pub fn reader_open_segment(reader: &crate::Reader<'_>) -> Option<Lsn> {
        reader.open_segment_base()
    }

    /// §14.2 P10 (v7.2 §8.7): build a [`ReaderPos`](crate::ReaderPos) from
    /// arbitrary fields. The public API has no such constructor — a real
    /// position only comes from [`Reader::position`](crate::Reader::position) —
    /// so this is how the property test hands `reader_at` forged positions.
    #[must_use]
    pub fn reader_pos(segment_base: u64, offset: u64, next_lsn: u64) -> crate::ReaderPos {
        crate::ReaderPos::from_parts(Lsn(segment_base), offset, Lsn(next_lsn))
    }

    /// §14.2 P10 (v7.2): the `(segment_base, offset, next_lsn)` fields of a
    /// position, so the property test can perturb a real one. An input to the
    /// test's *generator* only — never its oracle.
    #[must_use]
    pub fn reader_pos_parts(pos: &crate::ReaderPos) -> (u64, u64, u64) {
        let (base, offset, next) = pos.parts();
        (base.0, offset, next.0)
    }

    /// Run the **real** production `recover_segment` (§8.2) over one open segment
    /// `file` and return its classification. Used only by the §14.9 differential
    /// tester to compare production against an independent reference parser.
    ///
    /// NOTE: on a torn tail, and on every clean end of an active segment, this
    /// performs the production zeroing of `[offset, EOF)` (§8.2.1) as a side
    /// effect (not synced: no caller here can observe durability) — so the differential must pass
    /// production its **own** copy of the segment file and read the classification
    /// from this return value, never re-derive it from the mutated file.
    #[must_use]
    pub fn recover_segment_classify(
        file: &File,
        base_lsn: u64,
        is_active: bool,
        segment_size: u64,
        max_record_size: u32,
    ) -> SegClass {
        use crate::error::WalError;
        use crate::wal::TailState;
        let base = Lsn(base_lsn.max(1));
        match crate::recovery::recover_segment(file, base, is_active, segment_size, max_record_size)
        {
            Ok(rec) => match rec.tail_state {
                // A clean end is a clean end for the classifier, whether or not
                // stale bytes followed it (kickoff N).
                TailState::Clean | TailState::StaleBytesCleared { .. } => SegClass::Clean {
                    max_lsn: rec.max_lsn.0,
                },
                TailState::TruncatedAt { offset, .. } => SegClass::Truncated {
                    offset,
                    max_lsn: rec.max_lsn.0,
                },
                // This accessor passes no salvage request, and only a request
                // can produce a cut (§8.2 step 5a).
                TailState::Salvaged { .. } => {
                    unreachable!("a cut without a salvage request")
                }
            },
            Err(WalError::TornMidLog { offset, .. }) => SegClass::TornMidLog { offset },
            Err(WalError::Corruption { offset, .. }) => SegClass::Corruption { offset },
            Err(_) => SegClass::OtherErr,
        }
    }
}
