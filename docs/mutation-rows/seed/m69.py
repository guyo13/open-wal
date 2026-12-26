# PR #69 (kickoff L: every successful open fsyncs the directory's parent; EINVAL tolerated) — the
# reviewer's rows, written against head 889df31. Usage: python3 m69.py <row> [repo root]; then run
#   cargo test --test parent_dir_fsync --test parent_dir_fsync_recovery   (also as a non-root uid)
#   scripts/m8/parent-dirfsync-presence.sh ; scripts/m8/open-sync-presence.sh
# and `git checkout src/wal.rs`.
import sys, os
if len(sys.argv) > 2: os.chdir(sys.argv[2])
W='src/wal.rs'
def sub(a,b,n=1):
    s=open(W).read(); assert s.count(a)==n,(s.count(a),a[:60]); open(W,'w').write(s.replace(a,b))
CALL="        fsync_parent_of(dir, dir_existed)?;\n"
ARM="        Err(WalError::Io(e)) if e.raw_os_error() == Some(EINVAL) => Ok(()),\n"
PERM="        Err(e) if dir_existed && e.kind() == io::ErrorKind::PermissionDenied => return Ok(()),\n"
M={
 # recovery branch issues no parent fsync
 'r1_none_on_recovery': lambda: sub(CALL,"        if bases.is_empty() {\n            fsync_parent_of(dir, dir_existed)?;\n        }\n"),
 # two parent fsyncs per open
 'r2_twice': lambda: sub(CALL,CALL+CALL),
 # parent fsync issued before recovery's own syncs
 'r3_before_recovery': lambda: (sub(CALL,""), sub("        let rec = if bases.is_empty() {\n","        if !bases.is_empty() {\n            fsync_parent_of(dir, dir_existed)?;\n        }\n        let rec = if bases.is_empty() {\n"), sub("            Self::cold_start(dir, config.segment_size, seed)?\n","            let r = Self::cold_start(dir, config.segment_size, seed)?;\n            fsync_parent_of(dir, dir_existed)?;\n            r\n")),
 # EINVAL not tolerated at all
 'r4_einval_strict': lambda: sub(ARM,""),
 # every errno from the parent fsync tolerated
 'r5_any_errno': lambda: sub(ARM,"        Err(WalError::Io(_)) => Ok(()),\n"),
 # EBADF tolerated as well (what PostgreSQL does)
 'r6_ebadf_too': lambda: sub(ARM,"        Err(WalError::Io(e)) if matches!(e.raw_os_error(), Some(EINVAL) | Some(9)) => Ok(()),\n"),
 # PermissionDenied tolerated even for a directory this open created
 'r7_perm_any': lambda: sub(PERM,"        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => return Ok(()),\n"),
 # PermissionDenied never tolerated
 'r8_perm_never': lambda: sub(PERM,""),
 # every failure to open the parent tolerated (e.g. NotFound)
 'r9_open_any': lambda: sub(PERM,"        Err(_) if dir_existed => return Ok(()),\n"),
 # the parent fsync replaced by a second fsync of dir
 'r10_dir_not_parent': lambda: sub(CALL,"        fsync_dir(dir)?;\n"),
}
M[sys.argv[1]]()
