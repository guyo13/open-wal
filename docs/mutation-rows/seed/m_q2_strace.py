# Kickoff Q2 (WAL batch index and salvage, audit F3 Parts B and C) — the rows of test C5,
# the strace script. Written against commit 89608ee ("Q2-C"). Run from the repository root:
#   python3 docs/mutation-rows/seed/m_q2_strace.py <row>
#   scripts/m8/open-sync-presence.sh        (must FAIL)
#   git checkout src/wal.rs
# C5 = scripts/m8/open-sync-presence.sh, cases salvage-cut, salvage-refused,
#      salvage-refused-floor.
# Row -> the case that must fail (kickoff Q2 mutation-table number in brackets):
#   evidence_not_synced          [1]   salvage-cut
#   evidence_synced_after_rename [1, variant]  salvage-cut
#   evidence_no_dir_fsync        [2]   salvage-cut
#   zero_before_evidence         [3]   salvage-cut
#   active_not_synced            [28]  salvage-cut (and every reopen case: K2's row
#                                      "sync only the sealed segments")
#   floor_after_evidence         [7]   salvage-refused-floor
#   floor_after_zero             [7, variant]  salvage-refused-floor
import sys
W='src/wal.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))

EV_SYNC="    segment::sync_data_fully(&out)?;\n    drop(out);\n"
EV_RENAME="    std::fs::rename(&tmp, dir.join(format!(\"{}{seq}\", evidence_prefix(base, x))))?;\n"
EV_TAIL=EV_RENAME+"    fsync_dir(dir)\n"
EV_CALL="            write_evidence(dir, &active, base, x, seq, config.segment_size)?;\n        }\n"
ZERO="        recovery::zero_tail(&active, &seg, config.segment_size)?;\n"
CHECK="        check_floor(floor, seg.max_lsn, seg.tail_state)?;\n"
ASIDE="        set_aside(dir, pending_discard)?;\n"
STEP5_ACTIVE="    segment::sync_data_fully(active).map_err(WalError::FsyncFailed)?;\n"
ROWS={
 # --- step 6b: the evidence is durable under its final name ---
 'evidence_not_synced': lambda: sub(W,EV_SYNC,"    drop(out);\n"),
 'evidence_synced_after_rename': lambda: (sub(W,EV_SYNC,""),
    sub(W,EV_TAIL,EV_RENAME+"    segment::sync_data_fully(&out)?;\n    drop(out);\n    fsync_dir(dir)\n")),
 'evidence_no_dir_fsync': lambda: sub(W,EV_TAIL,EV_RENAME+"    Ok(())\n"),
 # --- step 6c after step 6b ---
 # the zero write is issued right after the §8.4 rename, before the evidence step
 'zero_before_evidence': lambda: (sub(W,ZERO,""), sub(W,ASIDE,ASIDE+ZERO)),
 # --- step 6d: the cut is synced ---
 'active_not_synced': lambda: sub(W,STEP5_ACTIVE,"    let _ = active;\n"),
 # --- the floor check precedes every write ---
 'floor_after_evidence': lambda: (sub(W,CHECK,""), sub(W,EV_CALL,EV_CALL+CHECK)),
 'floor_after_zero': lambda: (sub(W,CHECK,""), sub(W,ZERO,ZERO+CHECK)),
}
if __name__=='__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in ROWS:
        print("rows:", *ROWS, sep="\n  "); sys.exit(2)
    ROWS[sys.argv[1]]()
