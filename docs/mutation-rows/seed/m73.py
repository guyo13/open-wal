# PR #73 (kickoff O: WAL small findings, audit F11 / F5 / F10 / F8) — the REVIEWER's rows,
# written against head c2bfd9b. Run from a worktree of the PR head:
#   python3 m73.py <row>; run the tests; git checkout src
# Tests: O1a/O2a/O2b = tests/fsync_fault_gate.rs via scripts/m8/fsync-fault.sh;
#        O1b = error::tests; O2c = tests/reader_durable_bound.rs; O3* = wal::tests::o3*;
#        strace = scripts/m8/open-sync-presence.sh
import sys
E='src/error.rs'; W='src/wal.rs'; R='src/reader.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))
FROM="""            effective_from,
            self.segment_size,
            self.max_record_size,
            self.durable_lsn,
"""
RULE4="""            self.max_record_size,
            self.durable_lsn,
            buf,
"""
RULE2="""                next,
                self.segment_size,
                self.max_record_size,
                self.durable_lsn,
"""
VER="segment::first_nonzero(&file, HEADER_SIZE, config.segment_size)?"
REN="        std::fs::rename(&path, dir.join(discarded_name(&name)))?;\n        fsync_dir(dir)?;\n"
M={
 # F5
 'r1_bound_ge': lambda: sub(R,"if lsn > self.bound {","if lsn >= self.bound {"),
 'r2_reader_from_unbounded': lambda: sub(W,FROM,FROM.replace("self.durable_lsn","Lsn(u64::MAX)")),
 'r3_rule4_unbounded': lambda: sub(W,RULE4,RULE4.replace("self.durable_lsn","Lsn(u64::MAX)")),
 'r4_rule2_unbounded': lambda: sub(W,RULE2,RULE2.replace("self.durable_lsn","Lsn(u64::MAX)")),
 # the bound is checked only in the reader's first segment
 'r5_bound_first_segment_only': lambda: sub(R,"if lsn > self.bound {","if lsn > self.bound && self.seg_idx == 0 {"),
 # the bound ends the stream as an error instead of a clean None
 'r6_bound_is_error': lambda: sub(R,"                        self.done = true;\n                        self.resumable = false;\n                        return None;\n                    }\n                    self.offset += framed_len as u64;",
    "                        self.done = true;\n                        self.resumable = false;\n                        return Some(Err(crate::WalError::Poisoned));\n                    }\n                    self.offset += framed_len as u64;"),
 # bound reached => still resumable
 'r7_bound_resumable': lambda: sub(R,"                        self.done = true;\n                        self.resumable = false;\n                        return None;\n                    }\n                    self.offset += framed_len as u64;",
    "                        self.done = true;\n                        return None;\n                    }\n                    self.offset += framed_len as u64;"),
 # F10
 'r8_verify_skips_first_slot': lambda: sub(W,VER,"segment::first_nonzero(&file, HEADER_SIZE + 4096, config.segment_size)?"),
 'r9_verify_to_file_len_minus_1': lambda: sub(W,VER,"segment::first_nonzero(&file, HEADER_SIZE, config.segment_size - 1)?"),
 'r10_existing_discarded_unlinks': lambda: sub(W,REN,"        let dst = dir.join(discarded_name(&name));\n        if dst.exists() {\n            std::fs::remove_file(&path)?;\n        } else {\n            std::fs::rename(&path, dst)?;\n        }\n        fsync_dir(dir)?;\n"),
 'r11_fsync_before_rename': lambda: sub(W,REN,"        fsync_dir(dir)?;\n        std::fs::rename(&path, dir.join(discarded_name(&name)))?;\n"),
 'r12_short_file_set_aside': lambda: sub(W,"                if file.metadata()?.len() != 0 {\n                    return Err(WalError::BadSegmentHeader);\n                }\n",""),
 # set aside under a name that is still a segment name of a different base
 'r13_copy_not_rename': lambda: sub(W,REN,"        std::fs::copy(&path, dir.join(discarded_name(&name)))?;\n        std::fs::remove_file(&path)?;\n        fsync_dir(dir)?;\n"),
 # nonzero body: fatal only when it is in the first half
 'r14_fatal_first_half_only': lambda: sub(W,VER+".is_some()",VER+".is_some_and(|o| o < config.segment_size / 2)"),
 # F11
 'r15_commit_wrong_errno': lambda: sub(W,"return Err(WalError::FsyncFailed(e));","let _ = e;\n                    return Err(WalError::FsyncFailed(io::Error::from_raw_os_error(22)));"),
 'r16_display_drops_errno': lambda: sub(E,"the durability of the data being synced is undetermined: {e}\"","the durability of the data being synced is undetermined\""),
 'r17_open_sealed_maps_to_io': lambda: sub(W,"segment::sync_data_fully(&file).map_err(WalError::FsyncFailed)?;","segment::sync_data_fully(&file).map_err(WalError::Io)?;"),
 'r18_commit_fsync_is_io': lambda: sub(W,"return Err(WalError::FsyncFailed(e));","return Err(WalError::Io(e));"),
}
M[sys.argv[1]]()
