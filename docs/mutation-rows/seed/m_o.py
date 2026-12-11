# Kickoff O (WAL small findings: audit F11, F5, F10, F8) — the implementing agent's rows.
# Written against the kickoff-O PR head. Run from the repository root:
#   python3 docs/mutation-rows/seed/m_o.py <row>      then run the tests, then
#   git checkout src/
# Tests:
#   O1a = tests/fsync_fault_gate.rs (through scripts/m8/fsync-fault.sh)
#   O1b = src/error.rs  error::tests::fsync_failed_carries_the_os_error
#   O2a, O2b = tests/fsync_fault_gate.rs (through scripts/m8/fsync-fault.sh)
#   O2c = tests/reader_durable_bound.rs
#   O3a..O3f = src/wal.rs unit tests named o3*_…
#   strace = scripts/m8/open-sync-presence.sh (the reopen-discard case)
# Row -> tests that must fail:
#   f11_fabricated_commit        O1a (single_segment…, split_batch_second_segment…)
#   f11_fabricated_open_sealed   O1a (open_sync_failure… arm(0))
#   f11_fabricated_open_active   O1a (open_sync_failure… arm(2))
#   f11_no_source                O1b (and O1a's source() assertion)
#   f5_no_bound                  O2a, O2b
#   f5_bound_plus_one            O2a
#   f5_bound_last_lsn            O2a
#   f5_reader_from_only          the reader_at cases of O2a and O2b
#   f5_not_rule2                 O2b's reader_at case
#   f5_position_stays_some       O2a
#   f5_bound_minus_one           O2c
#   f10_first_slot_only          O3a, O3b (both tests)
#   f10_verify_stops_early       O3b (last byte); with a segment of one chunk nothing is verified, so
#                                wal::tests::recover_corrupt_header_on_populated_highest_is_fatal fails too
#   f10_verify_first_chunk       O3b (both tests), O3a
#   f10_unlink                   O3c, O3d, strace
#   f10_no_dir_fsync             strace
#   f10_nonzero_set_aside        O3a, O3b
#   f10_size0_fatal              O3d, wal::tests::v7_crash_after_create_before_fallocate_recovers
# Item 4 (F8, macOS directory F_FULLFSYNC) has no row: nothing can be observed off macOS.
import sys
E='src/error.rs'; W='src/wal.rs'; R='src/reader.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))
RULE2="""                next,
                self.segment_size,
                self.max_record_size,
                self.durable_lsn,
            ));"""
RULE4="""            self.max_record_size,
            self.durable_lsn,
            buf,
        ))"""
BOUND_STOP="""                    if lsn > self.bound {
                        // Written but not durable (§15.2, audit F5): only a
                        // handle whose last commit failed has such a record.
                        // The stream ends here; the offset is not advanced and
                        // the reader is not resumable.
                        self.done = true;
                        self.resumable = false;
"""
VERIFY="""                if segment::first_nonzero(&file, HEADER_SIZE, config.segment_size)?.is_some() {
                    return Err(WalError::BadSegmentHeader);
                }
"""
ROWS={
 'f11_fabricated_commit': lambda: sub(W,"return Err(WalError::FsyncFailed(e));",
    "let _ = e;\n                    return Err(WalError::FsyncFailed(io::Error::other(\"sync\")));"),
 'f11_fabricated_open_sealed': lambda: sub(W,"segment::sync_data_fully(&file).map_err(WalError::FsyncFailed)?;",
    "segment::sync_data_fully(&file)\n            .map_err(|_| WalError::FsyncFailed(io::Error::other(\"sync\")))?;"),
 'f11_fabricated_open_active': lambda: sub(W,"segment::sync_data_fully(active).map_err(WalError::FsyncFailed)?;",
    "segment::sync_data_fully(active)\n        .map_err(|_| WalError::FsyncFailed(io::Error::other(\"sync\")))?;"),
 'f11_no_source': lambda: sub(E,"WalError::Io(e) | WalError::FsyncFailed(e) => Some(e),","WalError::Io(e) => Some(e),"),
 # --- F5: the reader's durable bound ---
 'f5_no_bound': lambda: sub(R,"if lsn > self.bound {","if false && lsn > self.bound {"),
 'f5_bound_plus_one': lambda: sub(R,"if lsn > self.bound {","if lsn.0 > self.bound.0.saturating_add(1) {"),
 'f5_bound_minus_one': lambda: sub(R,"if lsn > self.bound {","if lsn.0 > self.bound.0.saturating_sub(1) {"),
 # the bound passed by all three sites is the staged watermark
 'f5_bound_last_lsn': lambda: (sub(W,"                self.durable_lsn,\n            ));","                self.last_lsn,\n            ));"),
                               sub(W,"            self.durable_lsn,\n        ))","            self.last_lsn,\n        ))"),
                               sub(W,"            self.durable_lsn,\n            buf,","            self.last_lsn,\n            buf,")),
 # reader_at's two paths (rule 2, rule 4) pass no bound
 'f5_reader_from_only': lambda: (sub(W,RULE2,RULE2.replace("self.durable_lsn","Lsn(u64::MAX)")),
                                 sub(W,RULE4,RULE4.replace("self.durable_lsn","Lsn(u64::MAX)"))),
 'f5_not_rule2': lambda: sub(W,RULE2,RULE2.replace("self.durable_lsn","Lsn(u64::MAX)")),
 'f5_position_stays_some': lambda: sub(R,BOUND_STOP,BOUND_STOP.replace("                        self.resumable = false;\n","")),
 # --- F10: the incomplete highest segment ---
 'f10_first_slot_only': lambda: sub(W,VERIFY,'''                let mut buf = Vec::new();
                let first = segment::read_record_at(
                    &file,
                    HEADER_SIZE,
                    config.segment_size,
                    config.max_record_size,
                    &mut buf,
                )?;
                if matches!(first, segment::ScanOutcome::Record { .. }) {
                    return Err(WalError::BadSegmentHeader);
                }
'''),
 'f10_verify_stops_early': lambda: sub(W,VERIFY,VERIFY.replace("config.segment_size)?","config.segment_size.saturating_sub(64 * 1024).max(HEADER_SIZE))?")),
 'f10_verify_first_chunk': lambda: sub(W,VERIFY,VERIFY.replace("config.segment_size)?","config.segment_size.min(HEADER_SIZE + 64 * 1024))?")),
 'f10_unlink': lambda: sub(W,"        std::fs::rename(&path, dir.join(discarded_name(&name)))?;\n","        std::fs::remove_file(&path)?;\n"),
 'f10_no_dir_fsync': lambda: sub(W,"        std::fs::rename(&path, dir.join(discarded_name(&name)))?;\n        fsync_dir(dir)?;\n","        std::fs::rename(&path, dir.join(discarded_name(&name)))?;\n"),
 'f10_nonzero_set_aside': lambda: sub(W,VERIFY,VERIFY.replace("                    return Err(WalError::BadSegmentHeader);\n","")),
 'f10_size0_fatal': lambda: sub(W,"                if file.metadata()?.len() != 0 {\n                    return Err(WalError::BadSegmentHeader);\n                }\n",
                                    "                return Err(WalError::BadSegmentHeader);\n"),
}
if __name__=='__main__':
    ROWS[sys.argv[1]]()
