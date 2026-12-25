# Kickoff P (WAL §8.1 step 1a: every recovering `open` drops the segment files'
# cached pages before it reads them; audit F1) — the implementing agent's rows.
# Written against the kickoff-P PR head. Run from the repository root:
#   python3 docs/mutation-rows/seed/m_p.py <row>      then run the tests, then
#   git checkout src/ Cargo.toml
# Tests:
#   P1a, P1b, P1c = tests/f1_reopen_after_failed_sync.rs through
#                   scripts/m8/f1-reopen.sh (root; `one default <case> ext4`,
#                   after `build`); the default build must print PASS
#   P3            = scripts/m8/cache-drop-presence.sh (strace; rules 1–9)
#   K2            = scripts/m8/open-sync-presence.sh
# Row -> tests that must fail:
#   no_call                        P1a, P1b, P1c (VIOLATION(F1)), P3 rule 1
#   recover_all_only               P1b, P3 rule 3
#   discard_only                   P1c, P3 rule 3
#   active_only                    P1c, P3 rule 3
#   highest_neither                P1a, P1b, P3 rule 3
#   recover_all_skips_active       P3 rule 3 only
#   discard_after_header_read      P1b, P3 rule 1
#   recover_all_after_header_read  P3 rule 1 (P1c may print FAIL too)
#   recover_all_after_recover      P1c, P3 rule 1
#   len_bounded                    P3 rule 2, P1a
#   offset_64                      P3 rule 2 (P1b too where a rewrite of a failed page is not stored)
#   advice_normal, advice_willneed P3 rule 2, P1a
#   every_errno_tolerated          P3 rule 8
#   tolerated_recover_all_only     P3 rule 8, the `when=2` run
#   tolerated_discard_only         P3 rule 8, the run injected on every call
#   enosys_fatal                   P3 rule 7
#   sync_before_drop               P3 rule 5, K2
#   cold_start_too                 P3 rule 6
#   in_sync_recovered_log          P3 rule 4
#   feature_default                P1 (the default build prints VIOLATION(F1)), P3
#   error_not_named                P3 rule 8 (the error must name posix_fadvise)
#   len_file_minus_page            P3 rule 2, the 64 KiB case only (with one-page segments the length is 0)
import sys
S='src/segment.rs'; W='src/wal.rs'; C='Cargo.toml'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))
CALL="rustix::fs::fadvise(file, 0, None, rustix::fs::Advice::DontNeed)"
TOL="        Ok(()) | Err(rustix::io::Errno::NOSYS | rustix::io::Errno::OPNOTSUPP) => Ok(()),\n"
FATAL="""        Err(e) => {
            let os = io::Error::from(e);
            Err(io::Error::new(os.kind(), CacheDropError(os)))
        }
"""
# The call at the §8.4 site (`discard_incomplete_highest`), with its comment tail.
D_SITE="""        // header that the device does not have.
        segment::drop_cached_pages(&file)?;
"""
D_READ="""        let mut header = [0u8; HEADER_SIZE as usize];
        match file.read_exact_at(&mut header, 0) {
            Ok(()) => {
                // Header valid + matching its filename"""
# The call at the `recover_all` site.
R_SITE="""            // precedes this: step 5 issues the only one.
            segment::drop_cached_pages(&file)?;
"""
R_READ="""            let mut header = [0u8; HEADER_SIZE as usize];
            match file.read_exact_at(&mut header, 0) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    return Err(WalError::BadSegmentHeader);"""
R_RECOVER="""                config.max_record_size,
            )?;

            if is_active {
                active = Some(file);"""
def no_d(): sub(W,D_SITE,D_SITE.replace("        segment::drop_cached_pages(&file)?;\n",""))
def r_if(cond): sub(W,R_SITE,R_SITE.replace("            segment::drop_cached_pages(&file)?;\n",
    "            if %s {\n                segment::drop_cached_pages(&file)?;\n            }\n" % cond))
def no_r(): sub(W,R_SITE,R_SITE.replace("            segment::drop_cached_pages(&file)?;\n",""))
ROWS={
 'no_call': lambda: sub(S,"    match "+CALL+" {\n"+TOL+FATAL+"    }\n","    let _ = file;\n    Ok(())\n"),
 'recover_all_only': no_d,
 'discard_only': no_r,
 'active_only': lambda: r_if("is_active"),
 'highest_neither': lambda: (no_d(), r_if("!is_active")),
 'recover_all_skips_active': lambda: r_if("!is_active"),
 'discard_after_header_read': lambda: (no_d(), sub(W,D_READ,
    "        let mut header = [0u8; HEADER_SIZE as usize];\n"
    "        let header_read = file.read_exact_at(&mut header, 0);\n"
    "        segment::drop_cached_pages(&file)?;\n"
    "        match header_read {\n"
    "            Ok(()) => {\n"
    "                // Header valid + matching its filename")),
 'recover_all_after_header_read': lambda: (no_r(), sub(W,R_READ,
    "            let mut header = [0u8; HEADER_SIZE as usize];\n"
    "            let header_read = file.read_exact_at(&mut header, 0);\n"
    "            segment::drop_cached_pages(&file)?;\n"
    "            match header_read {\n"
    "                Ok(()) => {}\n"
    "                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {\n"
    "                    return Err(WalError::BadSegmentHeader);")),
 'recover_all_after_recover': lambda: (no_r(), sub(W,R_RECOVER,
    "                config.max_record_size,\n            )?;\n            segment::drop_cached_pages(&file)?;\n\n"
    "            if is_active {\n                active = Some(file);")),
 'len_bounded': lambda: sub(S,CALL,CALL.replace("None","std::num::NonZeroU64::new(65536)")),
 'offset_64': lambda: sub(S,CALL,CALL.replace("file, 0,","file, 64,")),
 'advice_normal': lambda: sub(S,CALL,CALL.replace("DontNeed","Normal")),
 'advice_willneed': lambda: sub(S,CALL,CALL.replace("DontNeed","WillNeed")),
 'every_errno_tolerated': lambda: sub(S,FATAL,"        Err(_) => Ok(()),\n"),
 'tolerated_recover_all_only': lambda: sub(W,R_SITE,R_SITE.replace("segment::drop_cached_pages(&file)?;","let _ = segment::drop_cached_pages(&file);")),
 'tolerated_discard_only': lambda: sub(W,D_SITE,D_SITE.replace("segment::drop_cached_pages(&file)?;","let _ = segment::drop_cached_pages(&file);")),
 'enosys_fatal': lambda: sub(S,TOL,"        Ok(()) => Ok(()),\n"),
 'sync_before_drop': lambda: sub(S,"    match "+CALL,"    file.sync_data()?;\n    match "+CALL),
 'cold_start_too': lambda: sub(W,"        let active = segment::create(dir, seed, segment_size)?;\n",
    "        let active = segment::create(dir, seed, segment_size)?;\n        segment::drop_cached_pages(&active)?;\n"),
 'in_sync_recovered_log': lambda: sub(W,"        segment::sync_data_fully(&file).map_err(WalError::FsyncFailed)?;\n    }\n",
    "        segment::drop_cached_pages(&file)?;\n        segment::sync_data_fully(&file).map_err(WalError::FsyncFailed)?;\n    }\n"),
 'error_not_named': lambda: sub(S,FATAL,"        Err(e) => Err(io::Error::from(e)),\n"),
 'len_file_minus_page': lambda: sub(S,CALL,CALL.replace("None",
    "std::num::NonZeroU64::new(file.metadata()?.len().saturating_sub(4096))")),
 'feature_default': lambda: sub(C,"inject_no_cache_drop = []\n",'inject_no_cache_drop = []\ndefault = ["inject_no_cache_drop"]\n'),
}
if __name__=='__main__':
    ROWS[sys.argv[1]]()
