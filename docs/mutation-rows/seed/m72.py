# PR #72 (kickoff N: every recovering `open` verifies, zeroes and reports the active
# segment's tail; audit F2) — the REVIEWER's rows, written against head 10893fa.
# Run from a worktree of the PR head:
#   python3 m72.py <row>; run the tests; git checkout src
import sys
R='src/recovery.rs'; S='src/segment.rs'; W='src/wal.rs'; L='src/lib.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))
ZERO="        segment::zero_to_eof(file, x, ctx.segment_size)?;\n"
VER="segment::first_nonzero(file, x, ctx.segment_size)?"
M={
 # R1: verify and report, but never zero after a clean end
 'r1_report_no_zero': lambda: sub(R,ZERO,""),
 # R2: zero only when the verify read found something (verify-then-zero)
 'r2_zero_if_found': lambda: sub(R,"        }\n"+ZERO,"    "+ZERO+"        }\n"),
 # R3: clean-end zeroing stops 64 KiB after X
 'r3_zero_64k': lambda: sub(R,ZERO,"        segment::zero_to_eof(file, x, std::cmp::min(ctx.segment_size, x + 65536))?;\n"),
 # R4: verify read stops one byte before segment_size
 'r4_verify_minus_1': lambda: sub(R,VER,"segment::first_nonzero(file, x, ctx.segment_size - 1)?"),
 # R5: first_nonzero skips a trailing partial chunk
 'r5_verify_whole_chunks': lambda: sub(S,"    while off < segment_size {\n        let want = std::cmp::min(CHUNK as u64","    while off + CHUNK as u64 <= segment_size {\n        let want = std::cmp::min(CHUNK as u64"),
 # R6: report swaps offset and first_stale
 'r6_swap_fields': lambda: sub(R,"                offset: x,\n                first_stale,\n","                offset: first_stale,\n                first_stale: x,\n"),
 # R7: report carries base_lsn + 1
 'r7_wrong_base': lambda: sub(R,"                segment_base: ctx.base_lsn,\n                offset: x,","                segment_base: Lsn(ctx.base_lsn.0 + 1),\n                offset: x,"),
 # R8: clean-end handling applied to sealed segments too
 'r8_sealed': lambda: sub(R,"    if ctx.is_active {\n        if let Some(first_stale)","    if true {\n        if let Some(first_stale)"),
 # R9: torn-tail path no longer zeroes (classify)
 'r9_torn_no_zero': lambda: sub(R,"    segment::zero_to_eof(file, x, ctx.segment_size)?;\n    Ok(SegmentRecovery {\n        max_lsn: last_valid,\n        write_offset: x,\n        tail_state: TailState::TruncatedAt","    Ok(SegmentRecovery {\n        max_lsn: last_valid,\n        write_offset: x,\n        tail_state: TailState::TruncatedAt"),
 # R10: the active segment is synced BEFORE recovery's zeroing only (sync dropped from sync_recovered_log)
 'r10_no_active_sync': lambda: sub(W,"    segment::sync_data_fully(active).map_err(|_| WalError::FsyncFailed)?;\n    fsync_dir(dir)\n","    let _ = active;\n    fsync_dir(dir)\n"),
 # R11: a stale-bytes report turns a clean end into a truncation for the classifier accessor
 'r11_accessor_truncated': lambda: sub(L,"                TailState::TruncatedAt { offset, .. } => SegClass::Truncated {","                TailState::TruncatedAt { offset, .. } | TailState::StaleBytesCleared { offset, .. } => SegClass::Truncated {") or sub(L,"TailState::Clean | TailState::StaleBytesCleared { .. } => SegClass::Clean {","TailState::Clean => SegClass::Clean {"),
 # R12: a verify-read error is swallowed (treated as all zero)
 'r12_verify_err_swallowed': lambda: sub(R,VER,"segment::first_nonzero(file, x, ctx.segment_size).unwrap_or(None)"),
 # R13: stale bytes found => open fails (fatal instead of report)
 'r13_fatal': lambda: sub(R,"            tail_state = TailState::StaleBytesCleared {","            if first_stale > 0 {\n                return Err(WalError::Corruption { segment: ctx.base_lsn, offset: first_stale, detail: \"stale\" });\n            }\n            tail_state = TailState::StaleBytesCleared {"),
 # R14: zeroing starts at X + 8 (the zero header's own first 8 bytes are skipped)
 'r14_zero_x_plus_8': lambda: sub(R,ZERO,"        segment::zero_to_eof(file, x + 8, ctx.segment_size)?;\n"),
}
M[sys.argv[1]]()
