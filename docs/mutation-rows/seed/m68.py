#!/usr/bin/env python3
"""Reviewer mutations for PR #68 (torn-write tests). Usage: m68.py <row> [repo root].
Production mutations: the PR changes no src/, so each row asks whether the new
tests notice a behaviour change."""
import sys, pathlib
root = pathlib.Path(sys.argv[2] if len(sys.argv) > 2 else ".")
def sub(path, old, new):
    p = root / path; s = p.read_text()
    assert s.count(old) == 1, f"{path}: anchor occurs {s.count(old)} times"
    p.write_text(s.replace(old, new))
CLEAN = """            ScanOutcome::CleanEnd => {
                // End of records (§8.2 step 1): a clean tail, no zeroing needed.
                return Ok(SegmentRecovery {"""
ZERO = """    segment::zero_to_eof(file, x, ctx.segment_size)?;
    Ok(SegmentRecovery {"""
def r1_f2_fix():
    "The audit's F2 fix: on a clean end in the active segment, zero a non-zero remainder."
    sub("src/recovery.rs", CLEAN, """            ScanOutcome::CleanEnd => {
                if ctx.is_active {
                    use std::os::unix::fs::FileExt;
                    let mut nz = false; let mut o = offset; let mut b = vec![0u8; 65536];
                    while o < ctx.segment_size {
                        let n = file.read_at(&mut b, o).map_err(WalError::Io)?;
                        if n == 0 { break; }
                        if b[..n].iter().any(|&x| x != 0) { nz = true; break; }
                        o += n as u64;
                    }
                    if nz {
                        segment::zero_to_eof(file, offset, ctx.segment_size)?;
                        return Ok(SegmentRecovery { max_lsn: last_valid, write_offset: offset,
                            tail_state: TailState::TruncatedAt { segment_base: ctx.base_lsn, offset } });
                    }
                }
                return Ok(SegmentRecovery {""")
def r2_no_zeroing():
    "A torn tail is reported truncated but [x, EOF) is not zeroed."
    sub("src/recovery.rs", ZERO, "    Ok(SegmentRecovery {")
def r3_never_tornmidlog():
    "The forward scan never finds a continuation: mid-log damage is truncated silently."
    sub("src/recovery.rs", "    if forward_scan_finds_valid(file, ctx, x, expected, buf)? {",
        "    if false && forward_scan_finds_valid(file, ctx, x, expected, buf)? {")
def r4_zero_bounded():
    "Torn-tail zeroing covers only the first 64 KiB, not to EOF."
    sub("src/recovery.rs", ZERO, "    segment::zero_to_eof(file, x, ctx.segment_size.min(x + 65536))?;\n    Ok(SegmentRecovery {")
def r5_always_tornmidlog_free_scan():
    "The forward scan is unbounded in effect: any later valid record is fatal (scan bound x64)."
    sub("src/recovery.rs", "pub(crate) fn scan_bound(max_record_size: u32) -> u64 {", "pub(crate) fn scan_bound(max_record_size: u32) -> u64 {\n    if true { return (max_record_size as u64 + 28) * 4096; }")
globals()[sys.argv[1]]()
