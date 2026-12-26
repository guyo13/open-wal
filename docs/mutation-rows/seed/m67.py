# Reviewer's mutation rows for PR #67 (kickoff K: `open` syncs the recovered log, spec §8.1 step 5).
# Written by the reviewer, independently of the implementing agent's m_k.py.
# Run from the repository root:  python3 docs/mutation-rows/seed/m67.py <row>
# then run K2 (scripts/m8/open-sync-presence.sh), K3 (scripts/m8/fsync-fault.sh) and
# K1 (tests/lazyfs_recovered_tail.rs on a LazyFS mount), then `git checkout src/wal.rs`.
# Expected results are in docs/mutation-rows/README.md.
import sys
W='src/wal.rs'
def sub(a,b):
    s=open(W).read(); assert s.count(a)==1,(s.count(a),a[:60]); open(W,'w').write(s.replace(a,b))
CALL="        sync_recovered_log(dir, bases, &active)?;\n"
LOOP="    for &base in sealed {\n"
SEAL="        segment::sync_data_fully(&file).map_err(|_| WalError::FsyncFailed)?;\n"
ACT="    segment::sync_data_fully(active).map_err(|_| WalError::FsyncFailed)?;\n"
TAIL=ACT+"    fsync_dir(dir)\n"
M={
 # R1 today's code: no sync, no directory fsync
 'R1_none': lambda: sub(CALL,""),
 # R2 only the active segment is synced
 'R2_active_only': lambda: sub(LOOP,"    for &base in &sealed[..0] {\n"),
 # R3 only the first segment is synced
 'R3_first_only': lambda: (sub(LOOP,"    let _ = sealed;\n    for &base in bases.iter().take(1) {\n"), sub(ACT,"    let _ = active;\n")),
 # R4 nothing is synced when the active segment holds no record
 'R4_skip_when_active_empty': lambda: sub(CALL,"        if last_lsn >= Lsn(bases[last_idx]) {\n    "+CALL+"        }\n"),
 # R4b only the empty active segment's own sync is skipped
 'R4b_skip_empty_active_only': lambda: (sub(CALL,"        sync_recovered_log(dir, bases, &active, last_lsn >= Lsn(bases[last_idx]))?;\n"),
     sub("fn sync_recovered_log(dir: &Path, bases: &[u64], active: &File) -> Result<()> {","fn sync_recovered_log(dir: &Path, bases: &[u64], active: &File, has: bool) -> Result<()> {"),
     sub(ACT,"    if has {\n    "+ACT+"    }\n")),
 # R5 no directory fsync
 'R5_no_dir_fsync': lambda: sub(TAIL,ACT+"    Ok(())\n"),
 # R6 sync errors swallowed (all / sealed only / active only)
 'R6_swallow_all': lambda: (sub(SEAL,"        segment::sync_data_fully(&file).ok();\n"), sub(ACT,"    segment::sync_data_fully(active).ok();\n")),
 'R6b_swallow_sealed': lambda: sub(SEAL,"        segment::sync_data_fully(&file).ok();\n"),
 'R6c_swallow_active': lambda: sub(ACT,"    segment::sync_data_fully(active).ok();\n"),
 # R7 a data-sync failure reported as Io instead of FsyncFailed
 'R7_wrong_error': lambda: sub(ACT,"    segment::sync_data_fully(active)?;\n"),
 # R8 the directory's parent is fsynced instead of the directory
 'R8_parent_instead_of_dir': lambda: sub(TAIL,ACT+"    fsync_dir(dir.parent().unwrap())\n"),
 # R9 the active segment is synced twice
 'R9_sync_twice': lambda: sub(ACT,ACT+ACT),
 # R10 the directory is fsynced BEFORE the data syncs (expected to survive: no test pins the order)
 'R10_dir_first': lambda: (sub(LOOP,"    fsync_dir(dir)?;\n"+LOOP), sub(TAIL,ACT+"    Ok(())\n")),
 # R11 the sync runs only when recovery truncated a torn tail (i.e. never on a clean log)
 'R11_only_after_truncation': lambda: sub(CALL,"        if tail_state != TailState::Clean {\n    "+CALL+"        }\n"),
 # R12 the sync is skipped when recovery truncated a torn tail (SURVIVES at 417b2ee: every K test has a clean tail)
 'R12_skip_after_truncation': lambda: sub(CALL,"        if tail_state == TailState::Clean {\n    "+CALL+"        }\n"),
}
if __name__=='__main__': M[sys.argv[1]]()
