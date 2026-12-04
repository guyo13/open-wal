# Kickoff L (a recovering `open` fsyncs the directory's parent, §8.4.1 rule 3) — the implementing agent's rows.
# Written against the kickoff-L PR head. Run from the repository root:
#   python3 docs/mutation-rows/seed/m_l.py <row>      then run the tests, then
#   git checkout src/wal.rs
# Tests: L1a = scripts/m8/parent-dirfsync-presence.sh, L1b = scripts/m8/open-sync-presence.sh,
#        L2 / L3 / F3 = tests/parent_dir_fsync.rs (L2 and F3 prove nothing as root: run the test
#        binary as a non-root user, e.g. `setpriv --reuid 65534 --regid 65534 --clear-groups`).
# Row -> tests that must fail:
#   no_recovery_parent_fsync   L1a (reopen), L1b (every reopen case)
#   before_recover_all         L1b order check (all four reopen cases, incl. reopen-discard and reopen-torn); L1a (reopen)
#   recovery_no_tolerance      L2 (and F3 f3_pre_existing_dir_under_an_unopenable_parent_opens), non-root only
#   einval_strict_recovery     L3 (b), L1a (einval-reopen)
#   einval_strict_cold         L3 (a), L1a (einval-cold)
#   einval_dir_too             none (reported: nothing fails — no test produces EINVAL from the fsync of `dir` itself)
#   discard_result             none (expected to survive: no reachable parent fsync fails with an errno other than EINVAL)
#   cold_no_parent_fsync       L1a (existing-empty, nested), L1b (cold)
#   recovery_fsyncs_dir        L1a (reopen), L1b (every reopen case)
import sys
W='src/wal.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:50]); open(p,'w').write(s.replace(a,b))
CALL="        fsync_parent_of(dir, dir_existed)?;\n"
RECOVER="            Self::recover_all(dir, &bases, config)?\n        };\n"
SIG="fn fsync_parent_of(dir: &Path, dir_existed: bool) -> Result<()> {"
ARM="        Err(WalError::Io(e)) if e.raw_os_error() == Some(EINVAL) => Ok(()),\n"
def cold_only(other=""):
    # the parent fsync on the cold-start branch only; `other` runs on the recovery branch
    els = " else {\n            "+other+"\n        }" if other else ""
    sub(W,CALL,"        if bases.is_empty() {\n            fsync_parent_of(dir, dir_existed)?;\n        }"+els+"\n")
def before_recover_all():
    cold_only()
    sub(W,RECOVER,"            fsync_parent_of(dir, dir_existed)?;\n"+RECOVER)
def einval_strict(on_cold):
    # EINVAL tolerated on one branch only
    sub(W,SIG,"fn fsync_parent_of(dir: &Path, dir_existed: bool, tolerate_einval: bool) -> Result<()> {")
    sub(W,ARM,"        Err(WalError::Io(e)) if tolerate_einval && e.raw_os_error() == Some(EINVAL) => Ok(()),\n")
    cond = "!bases.is_empty()" if on_cold else "bases.is_empty()"
    sub(W,CALL,"        fsync_parent_of(dir, dir_existed, "+cond+")?;\n")
def einval_dir_too():
    # the strict directory fsync (dir itself, roll, checkpoint, discard, creation walk) also tolerates EINVAL
    sub(W,"    rustix::fs::fsync(dir_file).map_err(io::Error::from)?;\n    Ok(())\n",
          "    match rustix::fs::fsync(dir_file) {\n        Ok(()) | Err(rustix::io::Errno::INVAL) => Ok(()),\n        Err(e) => Err(WalError::Io(io::Error::from(e))),\n    }\n")
M={
 'no_recovery_parent_fsync': cold_only,
 'before_recover_all': before_recover_all,
 'recovery_no_tolerance': lambda: sub(W,CALL,"        fsync_parent_of(dir, dir_existed && bases.is_empty())?;\n"),
 'einval_strict_recovery': lambda: einval_strict(False),
 'einval_strict_cold': lambda: einval_strict(True),
 'einval_dir_too': einval_dir_too,
 'discard_result': lambda: cold_only("let _ = fsync_parent_of(dir, dir_existed);"),
 'cold_no_parent_fsync': lambda: sub(W,CALL,"        if !bases.is_empty() {\n            fsync_parent_of(dir, dir_existed)?;\n        }\n"),
 'recovery_fsyncs_dir': lambda: cold_only("fsync_dir(dir)?;"),
}
M[sys.argv[1]]()
