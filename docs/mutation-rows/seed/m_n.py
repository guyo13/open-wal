# Kickoff N (every recovering `open` clears the active segment's tail, §8.2 step 1 / §8.2.1;
# audit F2; D10, D6, D12) — the implementing agent's rows.
# Written against the kickoff-N PR head. Run from the repository root:
#   python3 docs/mutation-rows/seed/m_n.py <row>      then run the tests, then
#   git checkout src/recovery.rs src/segment.rs src/wal.rs
# Tests: N1 = tests/torn_fabricated.rs (the two f2_* tests), N2 = scripts/lazyfs-torn.sh run,
#        N3 (a)..(h) / N6 = tests/stale_tail.rs, N4 = scripts/m8/open-sync-presence.sh,
#        N5 = the LazyFS case op-f2-zeroing-survives-power-loss (scripts/lazyfs-torn.sh),
#        K1 = tests/lazyfs_recovered_tail.rs and 14.4g = tests/lazyfs_gate.rs
#        (both through scripts/lazyfs-gate.sh run).
# Row -> tests that must fail:
#   zero_if_found       N4 only (every clean reopen case: no pwrite64 on the active segment)
#   no_clean_zeroing    N1, N2, N3 (a b d g h), N4, N5, N6
#   bounded_zero        N1, N3 (a) (b), N4 (the zeroing does not end at segment_size)
#   first_chunk_zero    N1 (f2b), N3 (a) (b)          [extra row: only the first 64 KiB chunk]
#   no_active_sync      N5, op-hole-zeroing-survives-power-loss, N4, K1a..K1d, 14.4g (zeroed_tail_survives_power_loss)
#   bounded_verify      N3 (a) (b) (the report is missing)
#   from_x_plus_20      none (accepted equivalent; N4's first-offset assertion sees it — see the PR)
#   report_always       N3 (c) and existing tests asserting `Clean`
#   report_never        N3 (a) (b) (d) (g) (h), N6
#   sealed_too          N3 (f), N4
#   skip_empty_active   N3 (d), N4 (reopen-empty-active)
#   first_stale_chunk   N3 (a) (b)
#   zero_before_x       any round-trip test
#   cold_zero           N4 cold-start case
import sys
R='src/recovery.rs'; S='src/segment.rs'; W='src/wal.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:50]); open(p,'w').write(s.replace(a,b))
BLOCK="""    if ctx.is_active {
        if let Some(first_stale) = segment::first_nonzero(file, x, ctx.segment_size)? {
            tail_state = TailState::StaleBytesCleared {
                segment_base: ctx.base_lsn,
                offset: x,
                first_stale,
            };
        }
        segment::zero_to_eof(file, x, ctx.segment_size)?;
    }
"""
VERIFY="        if let Some(first_stale) = segment::first_nonzero(file, x, ctx.segment_size)? {\n"
REPORT="""            tail_state = TailState::StaleBytesCleared {
                segment_base: ctx.base_lsn,
                offset: x,
                first_stale,
            };
        }
"""
ZERO="        segment::zero_to_eof(file, x, ctx.segment_size)?;\n"
BOUND="std::cmp::min(ctx.segment_size, x + scan_bound(ctx.max_record_size))"
def first_chunk_zero():
    # `zero_to_eof` writes its first 64 KiB chunk only (clean end and torn tail alike)
    sub(S,"        file.write_all_at(&zeros[..n], off)?;\n        off += n as u64;\n",
          "        file.write_all_at(&zeros[..n], off)?;\n        off = to;\n")
def from_x_plus_20():
    sub(R,VERIFY,"        if let Some(first_stale) = segment::first_nonzero(file, x + 20, ctx.segment_size)? {\n")
    sub(R,ZERO,"        segment::zero_to_eof(file, x + 20, ctx.segment_size)?;\n")
M={
 'zero_if_found': lambda: sub(R,REPORT+ZERO,REPORT[:-len("        }\n")]+"    "+ZERO+"        }\n"),
 'no_clean_zeroing': lambda: sub(R,BLOCK,"    let _ = (file, ctx.is_active);\n"),
 'bounded_zero': lambda: sub(R,ZERO,"        segment::zero_to_eof(file, x, "+BOUND+")?;\n"),
 'first_chunk_zero': first_chunk_zero,
 'no_active_sync': lambda: sub(W,"    segment::sync_data_fully(active).map_err(|_| WalError::FsyncFailed)?;\n    fsync_dir(dir)\n",
                                 "    let _ = active;\n    fsync_dir(dir)\n"),
 'bounded_verify': lambda: sub(R,VERIFY,"        if let Some(first_stale) = segment::first_nonzero(file, x, "+BOUND+")? {\n"),
 'from_x_plus_20': from_x_plus_20,
 'report_always': lambda: sub(R,VERIFY,"        let found = segment::first_nonzero(file, x, ctx.segment_size)?;\n        {\n            let first_stale = found.unwrap_or(x);\n"),
 'report_never': lambda: sub(R,REPORT,"            let _ = first_stale;\n        }\n"),
 'sealed_too': lambda: sub(R,"    if ctx.is_active {\n        if let Some(first_stale)","    {\n        if let Some(first_stale)"),
 'skip_empty_active': lambda: sub(R,"    if ctx.is_active {\n        if let Some(first_stale)","    if ctx.is_active && last_valid >= ctx.base_lsn {\n        if let Some(first_stale)"),
 'first_stale_chunk': lambda: sub(S,"            return Ok(Some(off + i as u64));\n","            let _ = i;\n            return Ok(Some(off));\n"),
 'zero_before_x': lambda: sub(R,ZERO,"        segment::zero_to_eof(file, x - 8, ctx.segment_size)?;\n"),
 'cold_zero': lambda: sub(W,"        let active = segment::create(dir, seed, segment_size)?;\n        fsync_dir(dir)?;\n",
                            "        let active = segment::create(dir, seed, segment_size)?;\n        segment::zero_to_eof(&active, HEADER_SIZE, segment_size)?;\n        segment::sync_data_fully(&active).map_err(|_| WalError::FsyncFailed)?;\n        fsync_dir(dir)?;\n"),
}
M[sys.argv[1]]()
