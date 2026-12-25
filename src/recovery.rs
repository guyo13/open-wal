//! Intra-segment recovery (§8.2) — the milestone where this design's
//! correctness actually lives.
//!
//! [`recover_segment`] scans one segment's record run from offset 64, tracking
//! `expected_next_lsn`, and classifies the first invalid record it reaches
//! (§8.2 step 5):
//!
//! - **sealed segment** (`!is_active`): every record of a sealed segment was
//!   durable before anything was committed into a later segment, so it has
//!   **no torn tail** — any invalid record before the sentinel is fatal
//!   [`Corruption`](WalError::Corruption). No forward scan. (A roll with a
//!   non-empty prefix syncs the segment it seals; an empty-prefix roll seals
//!   without a sync of its own (§7.3), so there the claim rests on `open`
//!   having synced every recovered segment before it returned — §8.1 step 5.)
//! - **active segment**: a **bounded forward scan** (§8.2 step 5) decides
//!   torn-tail vs mid-log corruption. If a structurally valid record with the
//!   expected LSN exists within the bound, data after the gap was genuine and
//!   acknowledged ⇒ fatal [`TornMidLog`](WalError::TornMidLog) (D5). Otherwise
//!   it is a torn tail: truncate at the boundary, **zero `[X, EOF)`**
//!   (§8.2.1, [`segment::zero_to_eof`]) so nothing stale can be resurrected
//!   (D10), and report [`TailState::TruncatedAt`].
//! - **active segment, clean end** at `X` (an all-zero header): `[X, EOF)` is
//!   read once to see whether anything non-zero follows, then zeroed
//!   **unconditionally** ([`TailState::StaleBytesCleared`] if something did,
//!   [`TailState::Clean`] otherwise). A sealed segment is never written (D12).
//!
//! **Decide first, write second.** [`scan_segment`] is the whole decision and
//! is **read-only**: it returns the [`SegmentRecovery`] (last valid LSN, the
//! offset `X` where the records end, the tail state) or the fatal error, and
//! writes nothing. The one write recovery ever makes — zeros over
//! `[X, segment_size)` of the **active** segment — is [`zero_tail`], issued by
//! the caller afterwards. `open` puts its acknowledged-floor check between the
//! two (§8.1.1 steps 4–6), so an `open` that is refused has not zeroed anything.
//! [`recover_segment`] is "`scan_segment`, then `zero_tail`" in one call.
//!
//! The zeros are **not** synced here: `open` syncs the active segment exactly
//! once, after recovery (§8.1 step 5), before it reports `durable_lsn`.
//!
//! Recovery never materializes payloads (§8.5) — it reads only LSNs and framed
//! sizes — and is a pure function of the on-disk bytes (§8.6). It is total and
//! never panics for any input (D11): every read is bounded by `segment_size`,
//! the forward scan is bounded by `max_record_size + 28`, and short physical
//! reads are tolerated by the scanner.
//!
//! **M3 scope:** a single active segment. The `is_active = false` path is wired
//! and unit-tested here, but multi-segment discovery, cross-segment continuity
//! (§8.1), and crash-during-roll handling (§8.4) are M4.

use std::fs::File;

use crate::Lsn;
use crate::error::{Result, WalError};
use crate::segment::{self, HEADER_SIZE, ScanOutcome};
use crate::wal::TailState;

/// Result of recovering one segment's record run (§8.2).
#[derive(Debug)]
pub(crate) struct SegmentRecovery {
    /// Highest valid LSN in the segment, or `base_lsn - 1` if it is empty
    /// (§8.1; an empty active segment after a crash-after-roll).
    pub(crate) max_lsn: Lsn,
    /// Offset just past the last valid record — where the next append writes,
    /// and the start of the end-of-records sentinel region.
    pub(crate) write_offset: u64,
    /// The tail state `open` reports once [`zero_tail`] has run: clean, a torn
    /// tail at `write_offset`, or stale bytes after a clean end.
    pub(crate) tail_state: TailState,
}

/// The fixed parameters of one segment recovery, threaded through the scan and
/// its `classify`/forward-scan helpers (keeps their signatures small).
struct RecoverCtx {
    base_lsn: Lsn,
    /// Active segment ⇒ a torn tail is legitimate; sealed ⇒ any invalid record
    /// is fatal (§8.2 step 5).
    is_active: bool,
    segment_size: u64,
    max_record_size: u32,
}

/// Recover the record run of one segment (§8.2): [`scan_segment`] (the
/// read-only decision), then [`zero_tail`] (the one write, active segment
/// only). Same result and same bytes as the single-pass form it replaced.
///
/// `open` does not call this: it runs the two halves separately, with the
/// acknowledged-floor check between them (§8.1.1 steps 4–6). It is kept for the
/// unit tests below and the `fuzzing` accessors in `lib.rs`.
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) fn recover_segment(
    file: &File,
    base_lsn: Lsn,
    is_active: bool,
    segment_size: u64,
    max_record_size: u32,
) -> Result<SegmentRecovery> {
    let seg = scan_segment(file, base_lsn, is_active, segment_size, max_record_size)?;
    if is_active {
        zero_tail(file, &seg, segment_size)?;
    }
    Ok(seg)
}

/// The write half of recovery (§8.2.1): `pwrite` zeros over
/// `[seg.write_offset, segment_size)`. **Active segment only** — the caller
/// must never pass a sealed segment (D12). Issued for every tail state, clean
/// end and torn tail alike (D10); not synced here (§8.1 step 5 does that).
pub(crate) fn zero_tail(file: &File, seg: &SegmentRecovery, segment_size: u64) -> Result<()> {
    segment::zero_to_eof(file, seg.write_offset, segment_size)
}

/// Scan and classify the record run of one segment (§8.2) **without writing**.
/// `is_active` selects the active-segment forward-scan/torn-tail path over the
/// sealed-segment fatal-on-any-invalid path (§8.2 step 5).
///
/// Returns what recovery of this segment *will* report: for an active segment
/// the caller owes a [`zero_tail`] before the returned `tail_state` is true of
/// the file. Reads only: the records' headers and CRCs, the bounded forward
/// scan, and (active segment, clean end) the §8.2 step 1 verify read.
///
/// The caller must have validated the segment header (§5.2) and confirmed its
/// `base_lsn` before calling this; `base_lsn` is therefore `>= 1`, so the
/// empty-segment `base_lsn - 1` below cannot underflow.
pub(crate) fn scan_segment(
    file: &File,
    base_lsn: Lsn,
    is_active: bool,
    segment_size: u64,
    max_record_size: u32,
) -> Result<SegmentRecovery> {
    let ctx = RecoverCtx {
        base_lsn,
        is_active,
        segment_size,
        max_record_size,
    };
    let mut buf = Vec::new();
    let mut offset = HEADER_SIZE;
    // `None` once a `u64::MAX` record has been accepted: the LSN space is
    // exhausted and only the end-of-records sentinel may follow (v7.1, §8.2).
    let mut expected = Some(base_lsn);
    // `base_lsn >= 1` (header-validated), so this does not underflow.
    let mut last_valid = Lsn(base_lsn.0 - 1);

    loop {
        match segment::read_record_at(file, offset, segment_size, max_record_size, &mut buf)? {
            ScanOutcome::Record {
                lsn, framed_len, ..
            } => {
                let Some(want) = expected else {
                    // A valid-looking record after `u64::MAX` (e.g. a duplicate
                    // `u64::MAX`): no writer can produce it (§7.1 refuses to
                    // append past `u64::MAX`), so it is corruption — never a
                    // torn tail and never accepted (v7.1, D2/D6).
                    return Err(after_exhaustion(&ctx, offset));
                };
                if lsn != want {
                    // An LSN mismatch is an invalid record at this offset
                    // (§8.2 step 4) — classify it as tail vs corruption.
                    return classify(file, &ctx, offset, want, last_valid, &mut buf);
                }
                // A valid, in-order record (§8.2 step 6): advance. No payload is
                // retained (§8.5).
                last_valid = lsn;
                offset += framed_len as u64;
                expected = lsn.checked_next();
            }
            ScanOutcome::CleanEnd => {
                // End of records (§8.2 step 1).
                return clean_end(file, &ctx, offset, last_valid);
            }
            ScanOutcome::Invalid => {
                let Some(want) = expected else {
                    // After a `u64::MAX` record. A genuine tail there is all-zero
                    // (pre-allocation / §8.2.1 zeroing), so non-zero bytes are
                    // corruption; the forward scan does not apply at capacity
                    // (v7.1, §8.2). The one exception is a physically truncated
                    // file whose remaining bytes are all zero (§14.4f / a partial
                    // §15.6 backup copy) — that is the zero region cut short, and
                    // is handled exactly like truncation at any other LSN.
                    return at_capacity_invalid(file, &ctx, offset, last_valid);
                };
                return classify(file, &ctx, offset, want, last_valid, &mut buf);
            }
        }
    }
}

/// A clean end of records at offset `x` (§8.2 step 1, §8.2.1).
///
/// - **Sealed segment:** nothing is read beyond `x` and nothing is written
///   (D12). Bytes beyond a sealed segment's clean end are out of scope: nothing
///   is ever appended there and the reader moves to the next segment at `x`.
/// - **Active segment:** the all-zero header at `x` says nothing about
///   `[x + 20, segment_size)`. A batch that lost its first block, an interrupted
///   earlier zeroing, or a copy taken under a running writer can leave valid
///   stale records there, which later commits would bridge to (D10, D6). So:
///   1. **verify** (here) — read `[x, segment_size)` and note the first
///      non-zero byte;
///   2. **zero, always** ([`zero_tail`], issued by the caller) — `pwrite` zeros
///      over `[x, segment_size)`, whether or not step 1 found anything. The
///      read is served from the page cache, which can hold clean zero pages
///      over stale bytes on disk after a failed sync of an earlier zeroing; an
///      unconditional rewrite is really written and really synced (by §8.1
///      step 5, which follows);
///   3. **report** — [`TailState::StaleBytesCleared`] if step 1 found a byte,
///      [`TailState::Clean`] otherwise. Not an error.
fn clean_end(file: &File, ctx: &RecoverCtx, x: u64, last_valid: Lsn) -> Result<SegmentRecovery> {
    let mut tail_state = TailState::Clean;
    if ctx.is_active {
        if let Some(first_stale) = segment::first_nonzero(file, x, ctx.segment_size)? {
            tail_state = TailState::StaleBytesCleared {
                segment_base: ctx.base_lsn,
                offset: x,
                first_stale,
            };
        }
    }
    Ok(SegmentRecovery {
        max_lsn: last_valid,
        write_offset: x,
        tail_state,
    })
}

/// The v7.1 at-capacity rule (§8.2): after a `u64::MAX` record only the
/// all-zero sentinel / end of segment may follow; anything else at `offset` is
/// fatal corruption (active or sealed alike).
fn after_exhaustion(ctx: &RecoverCtx, offset: u64) -> WalError {
    WalError::Corruption {
        segment: ctx.base_lsn,
        offset,
        detail: "data after the last LSN (u64::MAX)",
    }
}

/// `Invalid` at `offset` right after a `u64::MAX` record (v7.1, §8.2).
///
/// - Fewer than a record header's worth of bytes remain **physically** and all of
///   them are zero: the all-zero sentinel region was cut short by a physical
///   truncation (§14.4f) or a partial backup copy (§15.6). Classified exactly as
///   truncation is at any other LSN: active ⇒ torn tail at `offset`
///   (zero-extended by the caller's [`zero_tail`], §8.2.1; made durable by
///   §8.1 step 5), sealed ⇒ fatal `Corruption` (a sealed segment is never
///   truncated). No forward scan.
/// - Anything else — non-zero bytes after the last LSN — is fatal `Corruption`.
///
/// Reads at most `RECORD_HEADER_SIZE − 1` bytes (D11).
fn at_capacity_invalid(
    file: &File,
    ctx: &RecoverCtx,
    offset: u64,
    last_valid: Lsn,
) -> Result<SegmentRecovery> {
    use std::os::unix::fs::FileExt;
    let len = file.metadata()?.len();
    let header = crate::record::RECORD_HEADER_SIZE as u64;
    if len >= offset.saturating_add(header) || !ctx.is_active {
        return Err(after_exhaustion(ctx, offset));
    }
    let mut tail = [0u8; crate::record::RECORD_HEADER_SIZE];
    let n = len.saturating_sub(offset) as usize; // < RECORD_HEADER_SIZE
    file.read_exact_at(&mut tail[..n], offset)?;
    if tail[..n].iter().any(|&b| b != 0) {
        return Err(after_exhaustion(ctx, offset));
    }
    Ok(SegmentRecovery {
        max_lsn: last_valid,
        write_offset: offset,
        tail_state: TailState::TruncatedAt {
            segment_base: ctx.base_lsn,
            offset,
        },
    })
}

/// Classify an invalid record at offset `x` (§8.2 step 5). Read-only: on a
/// torn tail the physical invalidation (§8.2.1) is the caller's [`zero_tail`]
/// over `[x, segment_size)`; `open`'s sync of the active segment (§8.1 step 5)
/// makes it durable.
fn classify(
    file: &File,
    ctx: &RecoverCtx,
    x: u64,
    expected: Lsn,
    last_valid: Lsn,
    buf: &mut Vec<u8>,
) -> Result<SegmentRecovery> {
    if !ctx.is_active {
        // Every record of a sealed segment was durable before anything was
        // committed into a later one — by its own commit's sync, or, for bytes
        // an empty-prefix roll sealed without a sync (§7.3), by the sync `open`
        // does after recovery (§8.1 step 5). So it contains no torn tail and any
        // invalid record is fatal corruption (§8.2 step 5). No forward scan.
        return Err(WalError::Corruption {
            segment: ctx.base_lsn,
            offset: x,
            detail: "invalid record in sealed segment",
        });
    }

    if forward_scan_finds_valid(file, ctx, x, expected, buf)? {
        // A genuine, acknowledged record exists after the gap: truncating would
        // silently drop it (D5). Fatal and loud, never silent truncation.
        return Err(WalError::TornMidLog {
            segment: ctx.base_lsn,
            offset: x,
        });
    }

    // Torn tail at `x`. The caller's `zero_tail` invalidates `[x, EOF)`
    // (§8.2.1) so no stale record can be resurrected (D10); §8.1 step 5 then
    // issues the one sync of the active segment.
    Ok(SegmentRecovery {
        max_lsn: last_valid,
        write_offset: x,
        tail_state: TailState::TruncatedAt {
            segment_base: ctx.base_lsn,
            offset: x,
        },
    })
}

/// Bounded forward scan (§8.2 step 5): from `x + 8`, step forward in 8-byte
/// increments at most `max_record_size + 28` bytes (record header + max
/// padding), looking for a structurally valid record that **continues the log**.
///
/// A genuine acked record after the gap proves data past `x` was real (D5). The
/// condition is `lsn >= expected_next_lsn` (the corrected §8.2 step 5, v6.1):
/// when the record at `x` is itself a corrupted acked record, the next genuine
/// record is `expected_next_lsn + 1`, never `expected_next_lsn`, so the earlier
/// `==` form would never match and would silently misclassify mid-log corruption
/// as a torn tail (a D5 violation, inconsistent with §14.4e's "finds the **next**
/// valid record"). Every genuine continuation has `lsn >= expected_next_lsn`,
/// while a torn tail has no valid record ahead at all — the post-tail region is
/// durably zeroed (§8.2.1 / D10), so no stale record can appear within the bound.
///
/// The bound keeps recovery `O(segment)` with a small constant and immune to a
/// garbage-CRC scan DoS (D11). Every individual read is also bounded by
/// `segment_size` inside [`segment::read_record_at`].
fn forward_scan_finds_valid(
    file: &File,
    ctx: &RecoverCtx,
    x: u64,
    expected: Lsn,
    buf: &mut Vec<u8>,
) -> Result<bool> {
    let bound = scan_bound(ctx.max_record_size);
    // Inclusive: candidate start offsets are `X+8 .. X+8+bound`, i.e. distance
    // ≤ `max_record_size + 28` from `X+8` — the largest a single record's frame
    // can be, so the next genuine record (if any) starts within this window.
    let start = x.saturating_add(8);
    let end = start.saturating_add(bound);
    let mut p = start;
    while p <= end {
        // M9 F1 / D11 — bounded-scan instrumentation. The §14.13 release gate is
        // "the bounded-scan counter never exceeds the bound". The probe and the
        // tripwire run on the REAL production loop (not a harness copy) and are
        // asserted against `scan_bound(..)` — the SAME symbol that bounds `end`
        // above — so a future change that let the loop scan past the bound trips
        // the `assert!` here even if the local `bound`/`end` were edited. Compiled
        // out of a normal build by the `fuzzing` feature gate (zero release cost).
        #[cfg(feature = "fuzzing")]
        {
            let distance = p - start;
            scan_probe::record(distance);
            assert!(
                distance <= scan_bound(ctx.max_record_size),
                "forward scan exceeded its bound: distance {distance} > {} \
                 (max_record_size {})",
                scan_bound(ctx.max_record_size),
                ctx.max_record_size,
            );
        }
        if let ScanOutcome::Record { lsn, .. } =
            segment::read_record_at(file, p, ctx.segment_size, ctx.max_record_size, buf)?
        {
            if lsn >= expected {
                return Ok(true);
            }
        }
        p += 8;
    }
    Ok(false)
}

/// The bounded forward-scan distance limit (§8.2 step 5): the largest frame a
/// single record can occupy — `max_record_size` payload + the 20-byte record
/// header + up to 7 padding bytes + 1 — so the next genuine record after a gap
/// must begin within this many bytes of `X+8`. Hoisted into one symbol so the
/// scan loop's window (`end`) and the M9 fuzz instrumentation's assertion share
/// a **single source of truth** and cannot drift under a future bound change
/// (M9 F1 / D11).
#[inline]
pub(crate) fn scan_bound(max_record_size: u32) -> u64 {
    u64::from(max_record_size) + 28
}

/// Thread-local instrumentation of the bounded forward scan, compiled in only
/// under the `fuzzing` feature for the M9 F1 cargo-fuzz target (§14.5). Records
/// the peak scan distance (bytes from `X+8`) so a fuzz harness can assert it
/// never exceeds [`scan_bound`] after driving the real recovery path. The
/// in-loop `assert!` in [`forward_scan_finds_valid`] is the primary tripwire;
/// this peak is the harness-readable corroboration. Single-writer recovery is
/// single-threaded, so a thread-local is sufficient and lock-free.
#[cfg(feature = "fuzzing")]
pub(crate) mod scan_probe {
    use std::cell::Cell;

    thread_local! {
        static PEAK: Cell<u64> = const { Cell::new(0) };
    }

    /// Reset the peak before a recovery run the harness wants to bound-check.
    pub(crate) fn reset() {
        PEAK.with(|p| p.set(0));
    }

    /// The largest scan distance observed since the last [`reset`].
    pub(crate) fn peak() -> u64 {
        PEAK.with(Cell::get)
    }

    /// Record one observed scan distance, keeping the running maximum.
    pub(crate) fn record(distance: u64) {
        PEAK.with(|p| {
            if distance > p.get() {
                p.set(distance);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record;
    use std::os::unix::fs::FileExt;

    const SEGMENT_SIZE: u64 = 64 * 1024;
    const MAX_RECORD_SIZE: u32 = 4096;

    /// Build a fresh, pre-allocated, header-written segment at `base`, returning
    /// its open file. (Mirrors `segment::create` without the directory fsync,
    /// which is irrelevant to a single-segment recovery unit test.)
    fn fresh_segment(dir: &std::path::Path, base: Lsn) -> File {
        segment::create(dir, base, SEGMENT_SIZE).unwrap()
    }

    /// Append `payloads` as dense records starting at `base`, returning the
    /// offset just past the last one. Bypasses `Wal` so tests can then corrupt
    /// the bytes directly.
    fn write_dense(file: &File, base: Lsn, payloads: &[&[u8]]) -> u64 {
        let mut offset = HEADER_SIZE;
        let mut lsn = base;
        let mut buf = Vec::new();
        for p in payloads {
            buf.clear();
            let framed = record::encode_into(&mut buf, lsn, p);
            file.write_all_at(&buf, offset).unwrap();
            offset += framed as u64;
            lsn = lsn.next();
        }
        file.sync_data().unwrap();
        offset
    }

    #[test]
    fn empty_active_segment_is_clean_with_base_minus_one() {
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(101));
        let rec = recover_segment(&file, Lsn(101), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(rec.max_lsn, Lsn(100));
        assert_eq!(rec.write_offset, HEADER_SIZE);
        assert_eq!(rec.tail_state, TailState::Clean);
    }

    #[test]
    fn clean_run_recovers_all_records() {
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        let end = write_dense(&file, Lsn(1), &[b"a", b"bb", b"ccc"]);
        let rec = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(rec.max_lsn, Lsn(3));
        assert_eq!(rec.write_offset, end);
        assert_eq!(rec.tail_state, TailState::Clean);
    }

    #[test]
    fn corrupt_last_record_is_a_torn_tail_and_is_zeroed() {
        // §14.4e (D4): corrupting the final (active-tail) record truncates the
        // tail at its offset and durably zeroes from there to EOF.
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        write_dense(&file, Lsn(1), &[b"first", b"second"]);
        // Offset of the 2nd record: header + framed("first").
        let x = HEADER_SIZE + record::framed_size(5) as u64;
        // Flip a payload byte of the last record ⇒ CRC failure.
        let mut byte = [0u8; 1];
        file.read_at(&mut byte, x + 20).unwrap();
        byte[0] ^= 0xFF;
        file.write_all_at(&byte, x + 20).unwrap();

        let rec = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(rec.max_lsn, Lsn(1));
        assert_eq!(rec.write_offset, x);
        assert_eq!(
            rec.tail_state,
            TailState::TruncatedAt {
                segment_base: Lsn(1),
                offset: x
            }
        );
        // The region [x, segment_size) must now read as zero (durably).
        let mut tail = vec![0xAAu8; (SEGMENT_SIZE - x) as usize];
        file.read_at(&mut tail, x).unwrap();
        assert!(tail.iter().all(|&b| b == 0), "tail must be zeroed to EOF");
    }

    #[test]
    fn corrupt_middle_acked_record_is_fatal_tornmidlog() {
        // §14.4e (D5): corrupting an interior acked record — with a valid record
        // still after it — is fatal `TornMidLog`, never silent truncation. This
        // is the case a naive "first-invalid-is-the-tail" recovery would lose.
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        write_dense(&file, Lsn(1), &[b"one", b"two", b"three"]);
        // Corrupt the SECOND record (LSN 2); record 3 remains valid after it.
        let x = HEADER_SIZE + record::framed_size(3) as u64;
        let mut byte = [0u8; 1];
        file.read_at(&mut byte, x + 20).unwrap();
        byte[0] ^= 0xFF;
        file.write_all_at(&byte, x + 20).unwrap();

        let err = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap_err();
        assert!(
            matches!(err, WalError::TornMidLog { segment, offset } if segment == Lsn(1) && offset == x),
            "expected TornMidLog at {x}, got {err:?}"
        );
    }

    #[test]
    fn sealed_segment_invalid_record_is_fatal_corruption() {
        // §8.2 step 5: a sealed segment has no torn tail; any invalid record is
        // fatal `Corruption`, with no forward scan. (Exercises the M4 path now.)
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        write_dense(&file, Lsn(1), &[b"one", b"two", b"three"]);
        let x = HEADER_SIZE + record::framed_size(3) as u64;
        let mut byte = [0u8; 1];
        file.read_at(&mut byte, x + 20).unwrap();
        byte[0] ^= 0xFF;
        file.write_all_at(&byte, x + 20).unwrap();

        // is_active = false ⇒ fatal at the FIRST invalid record (no forward scan).
        let err = recover_segment(&file, Lsn(1), false, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap_err();
        assert!(
            matches!(err, WalError::Corruption { segment, offset, .. } if segment == Lsn(1) && offset == x),
            "expected Corruption at {x}, got {err:?}"
        );
    }

    #[test]
    fn sealed_torn_last_record_is_also_fatal() {
        // A sealed segment whose LAST record is corrupt is still fatal (it can
        // have no legitimate torn tail), unlike the same bytes as the active.
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        write_dense(&file, Lsn(1), &[b"first", b"second"]);
        let x = HEADER_SIZE + record::framed_size(5) as u64;
        let mut byte = [0u8; 1];
        file.read_at(&mut byte, x + 20).unwrap();
        byte[0] ^= 0xFF;
        file.write_all_at(&byte, x + 20).unwrap();

        assert!(matches!(
            recover_segment(&file, Lsn(1), false, SEGMENT_SIZE, MAX_RECORD_SIZE),
            Err(WalError::Corruption { .. })
        ));
        // The active interpretation of the very same bytes is a recoverable tail.
        assert!(matches!(
            recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE),
            Ok(SegmentRecovery {
                tail_state: TailState::TruncatedAt { .. },
                ..
            })
        ));
    }

    #[test]
    fn recovery_is_idempotent_after_torn_tail() {
        // D7: the first recovery truncates+zeroes; the second sees a genuinely
        // clean tail. Content (max_lsn) is stable; tail_state converges to Clean.
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        write_dense(&file, Lsn(1), &[b"first", b"second"]);
        let x = HEADER_SIZE + record::framed_size(5) as u64;
        let mut byte = [0u8; 1];
        file.read_at(&mut byte, x + 20).unwrap();
        byte[0] ^= 0xFF;
        file.write_all_at(&byte, x + 20).unwrap();

        let first = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert!(matches!(first.tail_state, TailState::TruncatedAt { .. }));

        for _ in 0..3 {
            let again =
                recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
            assert_eq!(again.max_lsn, Lsn(1));
            assert_eq!(again.write_offset, x);
            assert_eq!(again.tail_state, TailState::Clean);
        }
    }

    #[test]
    fn truncated_file_below_segment_size_recovers_without_panic() {
        // §14.4f / D11: a segment physically truncated mid-record recovers to the
        // valid prefix and re-extends the file to segment_size, never panicking.
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        let end = write_dense(&file, Lsn(1), &[b"alpha", b"beta", b"gamma"]);
        // Cut the file mid-way through the last record.
        file.set_len(end - 4).unwrap();

        let rec = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(rec.max_lsn, Lsn(2));
        assert!(matches!(rec.tail_state, TailState::TruncatedAt { .. }));
        // Zeroing re-extended the file back to the pre-allocated size.
        assert_eq!(file.metadata().unwrap().len(), SEGMENT_SIZE);
    }

    #[test]
    fn zeroing_prevents_resurrection_of_stale_valid_record() {
        // §14.4g / D10: a stale but CRC-valid record whose LSN equals the
        // post-truncation `expected_next_lsn`, sitting beyond the truncation
        // point, MUST be erased by the zeroing of `[X, EOF)` (§8.2.1) and never
        // resurrected on a later recovery.
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));

        // r1 (LSN 1) is the only good record; r2's slot at `x` is torn (bad CRC).
        let x = write_dense(&file, Lsn(1), &[b"first"]);
        let mut torn = Vec::new();
        record::encode_into(&mut torn, Lsn(2), b"torn-r2");
        torn[0] ^= 0xFF; // corrupt the CRC ⇒ invalid record at `x`
        file.write_all_at(&torn, x).unwrap();

        // A stale, fully valid record with LSN == 2 (the post-truncation
        // expected) buried far beyond the bounded forward scan, so recovery
        // correctly sees a torn tail (not mid-log corruption) yet the stale
        // record still physically exists past `x`.
        let bound = u64::from(MAX_RECORD_SIZE) + 28;
        let stale_off = x + bound + 256;
        let mut stale = Vec::new();
        record::encode_into(&mut stale, Lsn(2), b"STALE-RESURRECTABLE");
        file.write_all_at(&stale, stale_off).unwrap();
        file.sync_data().unwrap();

        // Sanity: the buried record really is a valid LSN-2 record before recovery.
        let mut buf = Vec::new();
        assert!(matches!(
            segment::read_record_at(&file, stale_off, SEGMENT_SIZE, MAX_RECORD_SIZE, &mut buf),
            Ok(ScanOutcome::Record { lsn: Lsn(2), .. })
        ));

        // Recovery #1: torn tail at `x`, durable LSN 1, zero `[x, EOF)`.
        let rec = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(rec.max_lsn, Lsn(1));
        assert!(matches!(rec.tail_state, TailState::TruncatedAt { offset, .. } if offset == x));

        // The stale record's bytes are now zero (erased), so it is no longer a
        // record at all.
        assert!(matches!(
            segment::read_record_at(&file, stale_off, SEGMENT_SIZE, MAX_RECORD_SIZE, &mut buf),
            Ok(ScanOutcome::CleanEnd)
        ));

        // Recovery #2: durable LSN stays 1 — the stale LSN-2 record is gone, not
        // resurrected.
        let again = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(again.max_lsn, Lsn(1));
        assert_eq!(again.write_offset, x);
        assert_eq!(again.tail_state, TailState::Clean);
    }

    /// Write a valid record for `lsn`/`payload` at absolute `offset`.
    fn write_record_at(file: &File, offset: u64, lsn: Lsn, payload: &[u8]) {
        let mut buf = Vec::new();
        record::encode_into(&mut buf, lsn, payload);
        file.write_all_at(&buf, offset).unwrap();
    }

    /// Write a CRC-corrupt (invalid) record for `lsn` at absolute `offset`, so the
    /// scanner classifies it as a boundary. Returns its framed length.
    fn write_torn_at(file: &File, offset: u64, lsn: Lsn, payload: &[u8]) -> u64 {
        let mut buf = Vec::new();
        let framed = record::encode_into(&mut buf, lsn, payload);
        buf[0] ^= 0xFF; // corrupt the CRC field
        file.write_all_at(&buf, offset).unwrap();
        framed as u64
    }

    #[test]
    fn forward_scan_just_within_bound_is_fatal_tornmidlog() {
        // B2: a genuine continuation record whose start is at the *far edge* of
        // the bounded forward scan (`<= X+8 + (max_record_size+28)`) must still be
        // found ⇒ fatal `TornMidLog` (D5), not a silent truncation.
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        let x = write_dense(&file, Lsn(1), &[b"first"]); // expected at x = 2
        write_torn_at(&file, x, Lsn(2), b"z"); // invalid record at the boundary

        let bound = u64::from(MAX_RECORD_SIZE) + 28;
        let end = x + 8 + bound;
        let within = (end / 8) * 8; // largest 8-aligned start <= end (scan reaches it)
        assert!(within > x + 8 && within <= end);
        write_record_at(&file, within, Lsn(2), b"genuine-continuation");
        file.sync_data().unwrap();

        let err = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap_err();
        assert!(
            matches!(err, WalError::TornMidLog { offset, .. } if offset == x),
            "a continuation at the bound edge must be fatal, got {err:?}"
        );
    }

    #[test]
    fn forward_scan_just_beyond_bound_is_torn_tail() {
        // B2 (other side): the same continuation one 8-byte slot *beyond* the
        // bound is not reached ⇒ torn tail, truncate at X and zero it away (D4).
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        let x = write_dense(&file, Lsn(1), &[b"first"]);
        write_torn_at(&file, x, Lsn(2), b"z");

        let bound = u64::from(MAX_RECORD_SIZE) + 28;
        let end = x + 8 + bound;
        let beyond = (end / 8) * 8 + 8; // first 8-aligned start strictly > end
        assert!(beyond > end);
        write_record_at(&file, beyond, Lsn(2), b"genuine-continuation");
        file.sync_data().unwrap();

        let rec = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(rec.max_lsn, Lsn(1));
        assert!(matches!(rec.tail_state, TailState::TruncatedAt { offset, .. } if offset == x));
        // The just-beyond record was zeroed away, so it can't be resurrected.
        let mut buf = Vec::new();
        assert!(matches!(
            segment::read_record_at(&file, beyond, SEGMENT_SIZE, MAX_RECORD_SIZE, &mut buf),
            Ok(ScanOutcome::CleanEnd)
        ));
    }

    #[test]
    fn unknown_rec_type_at_tail_is_treated_as_torn_tail() {
        // B3: a CRC-valid record with a reserved `rec_type` (2) is `Invalid`
        // (UnknownRecType) to the codec; at the tail, recovery truncates it as a
        // torn tail rather than surfacing it or panicking.
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        let x = write_dense(&file, Lsn(1), &[b"first"]);

        // Craft a CRC-valid record at `x` but with rec_type = 2 (reserved).
        let mut buf = Vec::new();
        let framed = record::encode_into(&mut buf, Lsn(2), b"reserved-type");
        buf[16] = 2; // rec_type byte (0=sentinel, 1=Full, 2.. reserved)
        let crc = crate::crc::crc32c(&buf[4..framed]);
        buf[0..4].copy_from_slice(&crc.to_le_bytes());
        file.write_all_at(&buf, x).unwrap();
        file.sync_data().unwrap();

        let rec = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(rec.max_lsn, Lsn(1));
        assert!(matches!(rec.tail_state, TailState::TruncatedAt { offset, .. } if offset == x));
    }

    #[test]
    fn rec_type_zeroed_interior_is_fatal_tornmidlog() {
        // issue #26 (D3/D5): a single-bit corruption of an INTERIOR record's
        // `rec_type` byte (1→0) must NOT be mistaken for the end-of-records
        // sentinel. The CRC covers `rec_type`, so the record fails the CRC check;
        // with a valid record still after it, recovery is fatal `TornMidLog` —
        // never a silent truncation that would drop the following acked records.
        // (The sentinel is recognized only by an all-zero header, not `rec_type==0`
        // alone — that short-circuit was the D3/D5 hole F3 found.)
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        write_dense(&file, Lsn(1), &[b"one", b"two", b"three"]);
        // Offset of the SECOND record (LSN 2); record 3 stays valid after it.
        let x = HEADER_SIZE + record::framed_size(3) as u64;
        // Zero the rec_type byte WITHOUT recomputing the CRC ⇒ crc ≠ 0 (models the
        // single-bit flip; the header is NOT all-zero, so it is not a sentinel).
        file.write_all_at(&[0u8], x + 16).unwrap();
        file.sync_data().unwrap();

        let err = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap_err();
        assert!(
            matches!(err, WalError::TornMidLog { segment, offset } if segment == Lsn(1) && offset == x),
            "interior rec_type→0 corruption must be fatal TornMidLog at {x}, got {err:?}"
        );
    }

    #[test]
    fn rec_type_zeroed_at_tail_is_torn_tail_and_zeroed() {
        // issue #26 (D4/D10): the same `rec_type`→0 corruption on the LAST record
        // is a torn tail — truncate at its offset, durable LSN at the prior record,
        // and the region is durably zeroed so a reopen is clean and idempotent.
        let dir = tempfile::tempdir().unwrap();
        let file = fresh_segment(dir.path(), Lsn(1));
        write_dense(&file, Lsn(1), &[b"first", b"second"]);
        // Offset of the SECOND (last) record (LSN 2).
        let x = HEADER_SIZE + record::framed_size(5) as u64;
        file.write_all_at(&[0u8], x + 16).unwrap();
        file.sync_data().unwrap();

        let rec = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(rec.max_lsn, Lsn(1));
        assert_eq!(rec.write_offset, x);
        assert!(matches!(rec.tail_state, TailState::TruncatedAt { offset, .. } if offset == x));

        // D10: the tail was durably zeroed ⇒ a second recovery is clean and stable.
        let again = recover_segment(&file, Lsn(1), true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(again.max_lsn, Lsn(1));
        assert_eq!(again.write_offset, x);
        assert_eq!(again.tail_state, TailState::Clean);
    }

    #[test]
    fn arbitrary_bytes_never_panic_and_terminate() {
        // Interim D11 coverage (the libFuzzer F1 target is M9): overwrite the
        // record region with deterministic pseudo-random bytes and assert
        // recovery returns Ok/Err without panicking, looping, or reading OOB.
        let dir = tempfile::tempdir().unwrap();
        for seed in 0u64..64 {
            // A distinct base per iteration ⇒ a distinct segment filename
            // (`create_new` would reject a reused name).
            let base = Lsn(seed + 1);
            let file = fresh_segment(dir.path(), base);
            // A small LCG fill — deterministic (§8.6), no external RNG dep.
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
            let mut bytes = vec![0u8; 4096];
            for b in &mut bytes {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                *b = (state >> 33) as u8;
            }
            file.write_all_at(&bytes, HEADER_SIZE).unwrap();
            // Must not panic; either classification or a fatal error is fine.
            let _ = recover_segment(&file, base, true, SEGMENT_SIZE, MAX_RECORD_SIZE);
        }
    }

    // ----- v7.1: LSN exhaustion — nothing may follow a `u64::MAX` record -----

    const MAX: Lsn = Lsn(u64::MAX);

    /// Offset just past one framed record with `payload` written at `offset`.
    fn next_off(offset: u64, payload: &[u8]) -> u64 {
        let mut b = Vec::new();
        offset + record::encode_into(&mut b, Lsn(1), payload) as u64
    }

    #[test]
    fn v71_max_record_then_sentinel_is_clean() {
        // [MAX][all-zero sentinel] ⇒ Ok, clean, max_lsn == MAX — active and sealed,
        // as a sole record (base MAX) and at the end of a run (base MAX − 1).
        for is_active in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let f = fresh_segment(dir.path(), MAX);
            write_record_at(&f, HEADER_SIZE, MAX, b"last");
            let rec = recover_segment(&f, MAX, is_active, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
            assert_eq!(rec.max_lsn, MAX);
            assert_eq!(rec.tail_state, TailState::Clean);
            assert_eq!(rec.write_offset, next_off(HEADER_SIZE, b"last"));

            let base = Lsn(u64::MAX - 1);
            let d2 = tempfile::tempdir().unwrap();
            let f = fresh_segment(d2.path(), base);
            let end = write_dense(&f, base, &[b"a", b"b"]);
            let rec = recover_segment(&f, base, is_active, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
            assert_eq!((rec.max_lsn, rec.write_offset), (MAX, end));
            assert_eq!(rec.tail_state, TailState::Clean);
        }
    }

    #[test]
    fn v71_duplicate_max_record_is_fatal_corruption() {
        // THE regression test for the duplicate-LSN hole: [MAX][MAX] used to be
        // accepted (saturating `next()` made the duplicate look in-order). It is
        // now fatal `Corruption` at the second record's offset — active (no torn-
        // tail truncation, no zeroing) and sealed alike.
        for is_active in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let f = fresh_segment(dir.path(), MAX);
            write_record_at(&f, HEADER_SIZE, MAX, b"first");
            let second = next_off(HEADER_SIZE, b"first");
            write_record_at(&f, second, MAX, b"duplicate");
            let err =
                recover_segment(&f, MAX, is_active, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap_err();
            assert!(
                matches!(err, WalError::Corruption { segment, offset, .. }
                    if segment == MAX && offset == second),
                "is_active={is_active}: {err:?}"
            );
            // Fatal ⇒ nothing was truncated/zeroed: the duplicate is still on disk.
            let mut b = [0u8; 1];
            f.read_exact_at(&mut b, second + 4).unwrap();
            assert_ne!(b, [0u8; 1], "a fatal error must not zero the tail");
        }
    }

    #[test]
    fn v71_wrapped_lsn_after_max_is_fatal_corruption() {
        // A CRC-valid record "continuing" past MAX with any other LSN (here a
        // wrapped Lsn(1)) is equally impossible from a writer ⇒ Corruption.
        let dir = tempfile::tempdir().unwrap();
        let f = fresh_segment(dir.path(), MAX);
        write_record_at(&f, HEADER_SIZE, MAX, b"x");
        let second = next_off(HEADER_SIZE, b"x");
        write_record_at(&f, second, Lsn(1), b"wrapped");
        let err = recover_segment(&f, MAX, true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap_err();
        assert!(matches!(err, WalError::Corruption { offset, .. } if offset == second));
    }

    #[test]
    fn v71_garbage_after_max_is_fatal_corruption_not_torn_tail() {
        // [MAX][garbage] ⇒ fatal Corruption at the garbage offset — NOT a torn
        // tail (no forward scan, no truncation/zeroing) on the active segment.
        for is_active in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let f = fresh_segment(dir.path(), MAX);
            write_record_at(&f, HEADER_SIZE, MAX, b"x");
            let at = next_off(HEADER_SIZE, b"x");
            f.write_all_at(&[0xABu8; 48], at).unwrap();
            let err =
                recover_segment(&f, MAX, is_active, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap_err();
            assert!(
                matches!(err, WalError::Corruption { segment, offset, .. }
                    if segment == MAX && offset == at),
                "is_active={is_active}: {err:?}"
            );
            let mut b = [0u8; 48];
            f.read_exact_at(&mut b, at).unwrap();
            assert_eq!(b, [0xABu8; 48], "garbage must be left intact (no zeroing)");
        }
    }

    #[test]
    fn v71_torn_max_record_itself_is_still_a_torn_tail() {
        // The rule applies only AFTER an accepted MAX record: a torn MAX record
        // at the tail is a normal torn tail (truncated + zeroed), max = MAX − 1.
        let base = Lsn(u64::MAX - 1);
        let dir = tempfile::tempdir().unwrap();
        let f = fresh_segment(dir.path(), base);
        let x = write_dense(&f, base, &[b"ok"]);
        write_torn_at(&f, x, MAX, b"torn-max-record");
        let rec = recover_segment(&f, base, true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
        assert_eq!(rec.max_lsn, base);
        assert!(matches!(rec.tail_state, TailState::TruncatedAt { offset, .. } if offset == x));
    }

    #[test]
    fn v71_physically_truncated_zero_tail_after_max_is_a_torn_tail() {
        // A file that physically ends right after the u64::MAX record — or after
        // fewer than 20 zero bytes — is the zero region cut short (§14.4f / a
        // partial §15.6 backup copy), NOT data after the last LSN: active ⇒ torn
        // tail at that offset (durably zero-extended, then clean on reopen);
        // sealed ⇒ Corruption, as truncation of a sealed segment always is.
        for extra in [0usize, 1, 7, 19] {
            for is_active in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let f = fresh_segment(dir.path(), MAX);
                write_record_at(&f, HEADER_SIZE, MAX, b"x");
                let at = next_off(HEADER_SIZE, b"x");
                f.set_len(at + extra as u64).unwrap(); // zero-filled by the FS
                let res = recover_segment(&f, MAX, is_active, SEGMENT_SIZE, MAX_RECORD_SIZE);
                if is_active {
                    let rec = res.unwrap();
                    assert_eq!(rec.max_lsn, MAX, "extra={extra}");
                    assert_eq!(rec.write_offset, at);
                    assert!(
                        matches!(rec.tail_state, TailState::TruncatedAt { offset, .. } if offset == at)
                    );
                    let again =
                        recover_segment(&f, MAX, true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap();
                    assert_eq!((again.max_lsn, again.tail_state), (MAX, TailState::Clean));
                } else {
                    assert!(
                        matches!(res, Err(WalError::Corruption { offset, .. }) if offset == at),
                        "sealed extra={extra}"
                    );
                }
            }
        }
    }

    #[test]
    fn v71_physically_truncated_nonzero_tail_after_max_is_corruption() {
        // Fewer than 20 bytes remain but one is non-zero ⇒ data after the last
        // LSN ⇒ fatal Corruption even on the active segment (no torn tail).
        let dir = tempfile::tempdir().unwrap();
        let f = fresh_segment(dir.path(), MAX);
        write_record_at(&f, HEADER_SIZE, MAX, b"x");
        let at = next_off(HEADER_SIZE, b"x");
        f.set_len(at + 6).unwrap();
        f.write_all_at(&[0x42], at + 5).unwrap();
        let err = recover_segment(&f, MAX, true, SEGMENT_SIZE, MAX_RECORD_SIZE).unwrap_err();
        assert!(matches!(err, WalError::Corruption { offset, .. } if offset == at));
    }
}
