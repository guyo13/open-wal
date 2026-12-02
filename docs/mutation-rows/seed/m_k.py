# Kickoff K (`open` syncs the recovered log, §8.1 step 5) — the implementing agent's rows.
# Written against the kickoff-K PR head. Run from the repository root:
#   python3 docs/mutation-rows/seed/m_k.py <row>      then run the tests, then
#   git checkout src/wal.rs
# Row -> tests that must fail:
#   none               K1a K1b K1c K1d (tests/lazyfs_recovered_tail.rs), K2 (scripts/m8/open-sync-presence.sh)
#   active_only        K1d, K2
#   first_only         K1c, K2
#   skip_empty_active  K2 (case 3, reopen-empty-active)
#   no_dir_fsync       K2
#   swallow            K3 (tests/fsync_fault_gate.rs via scripts/m8/fsync-fault.sh)
#   skip_on_torn       K2 (case 4, reopen-torn) — added in review round 1; the reviewer's row
import sys
W='src/wal.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:50]); open(p,'w').write(s.replace(a,b))
CALL="        sync_recovered_log(dir, bases, &active)?;\n"
SEALED="""    let (_, sealed) = bases.split_last().expect("bases is non-empty");
    for &base in sealed {"""
ACTIVE="    segment::sync_data_fully(active).map_err(|_| WalError::FsyncFailed)?;\n"
SEALED_SYNC="        segment::sync_data_fully(&file).map_err(|_| WalError::FsyncFailed)?;\n"
def first_only():
    # sync bases[0] only (it is the active segment when the log has one segment)
    sub(W,SEALED,"""    let (_, sealed) = bases.split_last().expect("bases is non-empty");
    for &base in sealed.iter().take(1) {""")
    sub(W,ACTIVE,"    if bases.len() == 1 {\n    "+ACTIVE+"    }\n")
def skip_empty_active():
    sub(W,CALL,"        sync_recovered_log(dir, bases, &active, last_lsn < Lsn(bases[last_idx]))?;\n")
    sub(W,"fn sync_recovered_log(dir: &Path, bases: &[u64], active: &File) -> Result<()> {",
          "fn sync_recovered_log(dir: &Path, bases: &[u64], active: &File, active_empty: bool) -> Result<()> {")
    sub(W,ACTIVE,"    if !active_empty {\n    "+ACTIVE+"    }\n")
def swallow():
    sub(W,ACTIVE,"    let _ = segment::sync_data_fully(active);\n")
    sub(W,SEALED_SYNC,"        let _ = segment::sync_data_fully(&file);\n")
M={
 'none': lambda: sub(W,CALL,"        let _ = sync_recovered_log;\n"),
 'active_only': lambda: sub(W,SEALED,"""    let (_, sealed) = bases.split_last().expect("bases is non-empty");
    for &base in sealed.iter().take(0) {"""),
 'first_only': first_only,
 'skip_empty_active': skip_empty_active,
 'no_dir_fsync': lambda: sub(W,"    segment::sync_data_fully(active).map_err(|_| WalError::FsyncFailed)?;\n    fsync_dir(dir)\n",
                               "    segment::sync_data_fully(active).map_err(|_| WalError::FsyncFailed)?;\n    Ok(())\n"),
 'swallow': swallow,
 'skip_on_torn': lambda: sub(W,CALL,"        if tail_state == TailState::Clean {\n            sync_recovered_log(dir, bases, &active)?;\n        }\n"),
}
M[sys.argv[1]]()
