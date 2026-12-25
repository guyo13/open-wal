# Kickoff Q1 — the rows of kickoffs K, N, O (F10) and P that touch `recover_all`,
# `recover_segment` or `discard_incomplete_highest`, re-run against the kickoff-Q1 PR head.
#
# Kickoff Q1 moved recovery's writes: the zero write left `recovery.rs`'s decision
# functions (`clean_end`, `classify`, `at_capacity_invalid`) for `recovery::zero_tail`, called
# by `Wal::recover_all` after the floor check; the §8.4 rename left
# `discard_incomplete_highest` for `set_aside`. Rows whose patch substituted text that moved
# are RE-EXPRESSED here for the place the code now has. Rows whose text did not move are run
# from the original files (`m_o.py`, `m_p.py`), imported below. `m_k.py` and `m_n.py` cannot
# be imported (they run at import) and substitute a `FsyncFailed` form kickoff O changed, so
# all of their rows are restated here.
#
# Run from the repository root:
#   python3 docs/mutation-rows/seed/m_q1_rerun.py <row>     then run the tests, then
#   git checkout src/ Cargo.toml
#
# Row (original file : row)                 -> status
#   k_none              (m_k: none)              re-expressed
#   k_active_only       (m_k: active_only)       same mutation, text restated
#   k_first_only        (m_k: first_only)        same mutation, text restated
#   k_skip_empty_active (m_k: skip_empty_active) re-expressed
#   k_no_dir_fsync      (m_k: no_dir_fsync)      same mutation, text restated
#   k_swallow           (m_k: swallow)           same mutation, text restated
#   k_skip_on_torn      (m_k: skip_on_torn)      re-expressed
#   n_zero_if_found     (m_n: zero_if_found)     re-expressed (the write is in `recover_all`)
#   n_no_clean_zeroing  (m_n: no_clean_zeroing)  re-expressed
#   n_bounded_zero      (m_n: bounded_zero)      re-expressed
#   n_first_chunk_zero  (m_n: first_chunk_zero)  same patch (src/segment.rs did not change)
#   n_no_active_sync    (m_n: no_active_sync)    same mutation, text restated
#   n_bounded_verify    (m_n: bounded_verify)    same patch (the verify read did not move)
#   n_from_x_plus_20    (m_n: from_x_plus_20)    re-expressed
#   n_report_always     (m_n: report_always)     same patch
#   n_report_never      (m_n: report_never)      same patch
#   n_sealed_too        (m_n: sealed_too)        re-expressed (verify in `clean_end`, write in `scan_all`)
#   n_skip_empty_active (m_n: skip_empty_active) re-expressed
#   n_first_stale_chunk (m_n: first_stale_chunk) same patch
#   n_zero_before_x     (m_n: zero_before_x)     re-expressed
#   n_cold_zero         (m_n: cold_zero)         same mutation, text restated
#   o_f10_first_slot_only, o_f10_verify_stops_early, o_f10_verify_first_chunk,
#   o_f10_nonzero_set_aside, o_f10_size0_fatal    from m_o.py unchanged (the decision did not move)
#   o_f10_unlink        (m_o: f10_unlink)        re-expressed (the rename is in `set_aside`)
#   o_f10_no_dir_fsync  (m_o: f10_no_dir_fsync)  re-expressed
#   p_recover_all_only, p_discard_only, p_active_only, p_highest_neither,
#   p_recover_all_skips_active, p_discard_after_header_read,
#   p_recover_all_after_header_read, p_tolerated_recover_all_only,
#   p_tolerated_discard_only, p_cold_start_too, p_in_sync_recovered_log
#                                                 from m_p.py unchanged
#   p_recover_all_after_recover (m_p: recover_all_after_recover)  re-expressed
#     (the call now follows `recovery::scan_segment`)
# The other rows of m_p.py patch `src/segment.rs::drop_cached_pages` or `Cargo.toml` only and
# were not re-run (kickoff Q1 did not touch either).
import importlib.util, os, sys
sys.dont_write_bytecode = True
R='src/recovery.rs'; S='src/segment.rs'; W='src/wal.rs'
HERE=os.path.dirname(os.path.abspath(__file__))
def load(name):
    spec=importlib.util.spec_from_file_location(name, os.path.join(HERE, name+'.py'))
    m=importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))

# --- kickoff K: §8.1 step 5 ---
CALL="        sync_recovered_log(dir, bases, &active)?;\n"
SEALED="""    let (_, sealed) = bases.split_last().expect("bases is non-empty");
    for &base in sealed {"""
ACTIVE="    segment::sync_data_fully(active).map_err(WalError::FsyncFailed)?;\n"
SEALED_SYNC="        segment::sync_data_fully(&file).map_err(WalError::FsyncFailed)?;\n"
def k_first_only():
    sub(W,SEALED,SEALED.replace("in sealed {","in sealed.iter().take(1) {"))
    sub(W,ACTIVE,"    if bases.len() == 1 {\n    "+ACTIVE+"    }\n")
def k_skip_empty_active():
    sub(W,CALL,"        sync_recovered_log(dir, bases, &active, seg.max_lsn.0 < bases[bases.len() - 1])?;\n")
    sub(W,"fn sync_recovered_log(dir: &Path, bases: &[u64], active: &File) -> Result<()> {",
          "fn sync_recovered_log(dir: &Path, bases: &[u64], active: &File, active_empty: bool) -> Result<()> {")
    sub(W,ACTIVE,"    if !active_empty {\n    "+ACTIVE+"    }\n")
def k_swallow():
    sub(W,ACTIVE,"    let _ = segment::sync_data_fully(active);\n")
    sub(W,SEALED_SYNC,"        let _ = segment::sync_data_fully(&file);\n")

# --- kickoff N: the zeroing of the active segment's tail ---
ZERO="        recovery::zero_tail(&active, &seg, config.segment_size)?;\n"
def zero_when(cond): return "        if %s {\n    %s        }\n" % (cond, ZERO)
TORN="matches!(seg.tail_state, TailState::TruncatedAt { .. })"
BOUND_W="std::cmp::min(config.segment_size, seg.write_offset + u64::from(config.max_record_size) + 28)"
VERIFY="        if let Some(first_stale) = segment::first_nonzero(file, x, ctx.segment_size)? {\n"
REPORT="""            tail_state = TailState::StaleBytesCleared {
                segment_base: ctx.base_lsn,
                offset: x,
                first_stale,
            };
        }
"""
BOUND_R="std::cmp::min(ctx.segment_size, x + scan_bound(ctx.max_record_size))"
ZERO_TAIL="    segment::zero_to_eof(file, seg.write_offset, segment_size)\n"
ACTIVE_ARM="""            if is_active {
                active = Some((file, seg));
            } else {"""
def n_bounded_zero():
    # a clean end zeroes a scan-bound window only; a torn tail still zeroes to EOF
    sub(W,ZERO,"        if %s {\n    %s        } else {\n            segment::zero_to_eof(&active, seg.write_offset, %s)?;\n        }\n" % (TORN, ZERO, BOUND_W))
def n_from_x_plus_20():
    sub(R,VERIFY,VERIFY.replace("(file, x, ","(file, x + 20, "))
    sub(W,ZERO,"        if %s {\n    %s        } else {\n            segment::zero_to_eof(&active, seg.write_offset + 20, config.segment_size)?;\n        }\n" % (TORN, ZERO))
def n_sealed_too():
    sub(R,"    if ctx.is_active {\n        if let Some(first_stale)","    {\n        if let Some(first_stale)")
    sub(W,ACTIVE_ARM,"            recovery::zero_tail(&file, &seg, config.segment_size)?;\n"+ACTIVE_ARM)
    sub(W,ZERO,"")
def n_skip_empty_active():
    sub(R,"    if ctx.is_active {\n        if let Some(first_stale)","    if ctx.is_active && last_valid >= ctx.base_lsn {\n        if let Some(first_stale)")
    sub(W,ZERO,zero_when("seg.max_lsn.0 >= bases[bases.len() - 1]"))

# --- kickoff O: F10 ---
RENAME="    std::fs::rename(dir.join(name), dir.join(discarded_name(name)))?;\n"

# --- kickoff P: the place of the cache drop relative to the scan ---
R_SITE="""            // precedes this: step 5 issues the only one.
            segment::drop_cached_pages(&file)?;
"""
R_SCAN="""                config.max_record_size,
            )?;

            if is_active {
                active = Some((file, seg));"""
def p_recover_all_after_recover():
    sub(W,R_SITE,R_SITE.replace("            segment::drop_cached_pages(&file)?;\n",""))
    sub(W,R_SCAN,"                config.max_record_size,\n            )?;\n            segment::drop_cached_pages(&file)?;\n\n"
                 "            if is_active {\n                active = Some((file, seg));")

ROWS={
 'k_none': lambda: sub(W,CALL,"        let _ = sync_recovered_log;\n"),
 'k_active_only': lambda: sub(W,SEALED,SEALED.replace("in sealed {","in sealed.iter().take(0) {")),
 'k_first_only': k_first_only,
 'k_skip_empty_active': k_skip_empty_active,
 'k_no_dir_fsync': lambda: sub(W,ACTIVE+"    fsync_dir(dir)\n",ACTIVE+"    Ok(())\n"),
 'k_swallow': k_swallow,
 'k_skip_on_torn': lambda: sub(W,CALL,"        if seg.tail_state == TailState::Clean {\n    "+CALL+"        }\n"),

 'n_zero_if_found': lambda: sub(W,ZERO,zero_when("seg.tail_state != TailState::Clean")),
 'n_no_clean_zeroing': lambda: sub(W,ZERO,zero_when(TORN)),
 'n_bounded_zero': n_bounded_zero,
 'n_first_chunk_zero': lambda: sub(S,"        file.write_all_at(&zeros[..n], off)?;\n        off += n as u64;\n",
                                     "        file.write_all_at(&zeros[..n], off)?;\n        off = to;\n"),
 'n_no_active_sync': lambda: sub(W,ACTIVE+"    fsync_dir(dir)\n","    let _ = active;\n    fsync_dir(dir)\n"),
 'n_bounded_verify': lambda: sub(R,VERIFY,VERIFY.replace("(file, x, ctx.segment_size)","(file, x, "+BOUND_R+")")),
 'n_from_x_plus_20': n_from_x_plus_20,
 'n_report_always': lambda: sub(R,VERIFY,"        let found = segment::first_nonzero(file, x, ctx.segment_size)?;\n        {\n            let first_stale = found.unwrap_or(x);\n"),
 'n_report_never': lambda: sub(R,REPORT,"            let _ = first_stale;\n        }\n"),
 'n_sealed_too': n_sealed_too,
 'n_skip_empty_active': n_skip_empty_active,
 'n_first_stale_chunk': lambda: sub(S,"            return Ok(Some(off + i as u64));\n","            let _ = i;\n            return Ok(Some(off));\n"),
 'n_zero_before_x': lambda: sub(R,ZERO_TAIL,ZERO_TAIL.replace("seg.write_offset","seg.write_offset - 8")),
 'n_cold_zero': lambda: sub(W,"        let active = segment::create(dir, seed, segment_size)?;\n        fsync_dir(dir)?;\n",
    "        let active = segment::create(dir, seed, segment_size)?;\n        segment::zero_to_eof(&active, HEADER_SIZE, segment_size)?;\n        segment::sync_data_fully(&active).map_err(WalError::FsyncFailed)?;\n        fsync_dir(dir)?;\n"),

 'o_f10_unlink': lambda: sub(W,RENAME,"    std::fs::remove_file(dir.join(name))?;\n"),
 'o_f10_no_dir_fsync': lambda: sub(W,RENAME+"    fsync_dir(dir)\n",RENAME+"    Ok(())\n"),

 'p_recover_all_after_recover': p_recover_all_after_recover,
}
for row in ('f10_first_slot_only','f10_verify_stops_early','f10_verify_first_chunk',
            'f10_nonzero_set_aside','f10_size0_fatal'):
    ROWS['o_'+row]=(lambda r: lambda: load('m_o').ROWS[r]())(row)
for row in ('recover_all_only','discard_only','active_only','highest_neither',
            'recover_all_skips_active','discard_after_header_read',
            'recover_all_after_header_read','tolerated_recover_all_only',
            'tolerated_discard_only','cold_start_too','in_sync_recovered_log'):
    ROWS['p_'+row]=(lambda r: lambda: load('m_p').ROWS[r]())(row)

if __name__=='__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in ROWS:
        print("rows:", *ROWS, sep="\n  "); sys.exit(2)
    ROWS[sys.argv[1]]()
