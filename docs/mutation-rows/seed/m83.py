# PR #83 (kickoff Q2: batch index in the record header + one-shot salvage of a diagnosed
# TornMidLog; audit F3 Parts B and C). The REVIEWER's rows, written against head 4b75cd1
# (merged with main d8c140e). Not the PR's own seed files (m_q2*.py).
#
# Run from a worktree of the PR head:
#   python3 m83.py <row>      apply one row
#   python3 m83.py --list     list the rows
#   git checkout src tests    revert
# Detectors used by the reviewer (see the review report for the observed result of each row):
#   suite   = cargo test (default features), whole root suite
#   strace  = scripts/m8/open-sync-presence.sh
#   power   = the reviewer's crash driver: SIGKILL at every syscall of a salvaging open
#             (strace inject), LazyFS clear-cache, strict open, salvage again
#   model   = cargo test --test model_oracle
#
# Observed (2026-12-26 / 2026-12-29, head 4b75cd1 merged with main d8c140e):
#   b1..b6            suite FAILS (b1,b2,b5,b6: batch_index_tests / tests/batch_index.rs B1,B2,B4,B5;
#                     b3,b4: batch_index_tests::b3_index_saturates_at_65535 and
#                     salvage::saturated_index_that_does_not_decide_is_no_batch_information).
#                     b6: only index/salvage/byte-compare tests fail (21); nothing else reads the index.
#   c1                suite FAILS: salvage c11_m9_* ("M9: the salvage must be refused, got Ok")
#   c2                suite FAILS: salvage c12_nine_stretches_*
#   c3                suite FAILS: salvage c10b / c10c
#   c4, c5            suite FAILS: salvage c8_*_needs_the_floor, c16_* ("expected BelowAcknowledgedFloor, got Ok")
#   c6                suite FAILS (21 tests); strace FAILS (G6); power FAILS ("ORIGINAL TAIL LOST")
#   c7                suite PASSES (survives cargo test); strace FAILS ("expected exactly 1 fdatasync on the
#                     evidence file"); power FAILS ("evidence ... incomplete (0 of 243216 bytes)"); the PR's
#                     row q2-evidence-not-synced-lazyfs-torn also catches it
#   c8                suite FAILS: salvage c15_a_gap_in_the_evidence_numbers_*, c4_crash_*
#   c9                suite FAILS (21 tests: evidence != tail)
#   c10               suite FAILS: c7_damage_in_a_sealed_segment_stays_corruption_whatever_the_request
#   c11, c12          suite FAILS: c7_a_tornmidlog_at_other_coordinates_is_returned_unchanged
#   c13               suite FAILS (22 tests); strace FAILS; power FAILS
#   c14               suite FAILS: c1, c15 (2 tests); power FAILS ("tail not zero")
#   m1                tests/model_oracle PASSES at PROPTEST_CASES=1500 (the relaxed live_probe hides it);
#                     the rest of the suite catches it (seeded_property, lsn_exhaustion_property)
#   m1x               tests/model_oracle FAILS ("durable >= 1 => non-empty live replay"): the pre-PR check
#                     caught it. With the relaxation tightened by
#                     `&& wal.oldest_lsn().0 == oracle.durable_lsn + 1` the model passes on the unmodified
#                     build and fails on m1.
#   m2                suite FAILS (7 tests incl. model_oracle at the next reopen)
import sys
W = 'src/wal.rs'; RC = 'src/recovery.rs'; M = 'tests/model/mod.rs'

def sub(p, a, b, n=1):
    s = open(p).read()
    assert s.count(a) == n, (p, s.count(a), a[:70])
    open(p, 'w').write(s.replace(a, b))

IDX = "let batch_index = self.batch_count.min(u32::from(BATCH_INDEX_SATURATED) - 1) as u16 + 1;"
RESET = """        self.staging.clear();
        // The batch is written and synced: the next `append` starts a new one
        // (§5.3). Reset here and nowhere else — an empty `commit` returned
        // above, and a failed one poisoned the handle.
        self.batch_count = 0;
"""
ROLL = """                let (new_base, _) = crate::record::peek(&self.staging[pos..]);
                self.roll(new_base)?;
"""
# "index computed after a split": the records that land in the next segment are re-numbered
# from 1 (CRC recomputed), i.e. the index becomes relative to the segment.
ROLL_REINDEX = ROLL + """                {
                    let mut q = pos;
                    let mut n: u16 = 1;
                    while q < total {
                        let (_, framed) = crate::record::peek(&self.staging[q..]);
                        self.staging[q + 18..q + 20].copy_from_slice(&n.to_le_bytes());
                        let c = crate::crc::crc32c(&self.staging[q + 4..q + framed]);
                        self.staging[q..q + 4].copy_from_slice(&c.to_le_bytes());
                        n = n.saturating_add(1);
                        q += framed;
                    }
                }
"""
STEP1 = """        y = y.max(nz.saturating_sub(16) & !7);
"""
BUDGET = """            if units > SALVAGE_BUDGET {
                return Err(refuse(SalvageRefusal::TooDamaged));
            }
"""
PLAUS = "if lsn.0 < lo || lsn.0 > hi {"
FLOOR = "Some(request) => floor.max(request.acknowledged_floor),"
CHECK = """        // Floor check: nothing has been written yet.
        check_floor(floor, seg.max_lsn, seg.tail_state)?;
"""
EVID = """        if let Some((base, x, seq)) = evidence {
            let seq = seq.ok_or_else(|| {
                WalError::Io(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "no free evidence file number for this salvage",
                ))
            })?;
            write_evidence(dir, &active, base, x, seq, config.segment_size)?;
        }
"""
ZERO = """        recovery::zero_tail(&active, &seg, config.segment_size)?;
"""
SEALED = """    if !ctx.is_active {
        // Every record of a sealed segment was durable before anything was"""
MATCH = "if ctx.salvage == Some(here) {"
FIELD = "    _not_sync: PhantomData<Cell<()>>,\n}"
INIT = "            _not_sync: PhantomData,\n"
CKPT_END = """        self.segments.drain(..n);
        self.oldest_lsn = *self"""
RFROM = """            self.max_record_size,
            self.durable_lsn,
        ))
    }

    /// A streaming replay [`Reader`] that starts exactly at `pos`"""
LIVE = """    if replay.is_empty() && oracle.max_ckpt_up_to >= oracle.durable_lsn {
        return;
    }
"""

ROWS = {
 # ---- Part B: the index on the write path
 'b1_counter_not_reset_at_commit': lambda: sub(W, RESET, RESET.replace("        self.batch_count = 0;\n", "")),
 'b2_index_zero_based': lambda: sub(W, IDX, "let batch_index = self.batch_count.min(u32::from(BATCH_INDEX_SATURATED) - 1) as u16;"),
 'b3_saturation_wraps_to_0': lambda: sub(W, IDX, "let batch_index = (self.batch_count.wrapping_add(1)) as u16;"),
 'b4_saturation_wraps_to_1': lambda: sub(W, IDX, "let batch_index = (self.batch_count % 65535) as u16 + 1;"),
 'b5_index_renumbered_after_a_split': lambda: sub(W, ROLL, ROLL_REINDEX),
 # every index is garbage (never 0): shows what, outside the salvage and the index tests, reads it
 'b6_every_index_garbage': lambda: sub(W, IDX, "let batch_index = (lsn.0 as u16).wrapping_mul(40503) | 1; let _ = BATCH_INDEX_SATURATED;"),
 # ---- Part C: the coverage scan
 'c1_scan_stops_at_first_zero_run': lambda: sub(RC, STEP1, "        if nz >= y.saturating_add(20) {\n            break;\n        }\n" + STEP1),
 'c2_budget_not_enforced': lambda: sub(RC, BUDGET, ""),
 'c3_plausibility_dropped': lambda: sub(RC, PLAUS, "if false && (lsn.0 < lo || lsn.0 > hi) {"),
 # ---- Part C: the floor
 'c4_request_floor_ignored': lambda: sub(W, FLOOR, "Some(_) => floor,"),
 'c5_floor_check_skipped_on_a_cut': lambda: sub(W, CHECK, "        if !matches!(seg.tail_state, TailState::Salvaged { .. }) {\n            check_floor(floor, seg.max_lsn, seg.tail_state)?;\n        }\n"),
 # ---- Part C: evidence
 'c6_evidence_after_zeroing': lambda: (sub(W, EVID + "\n        // §8.2.1 (D10): zero the active segment from the end of records to the\n        // end of the segment — always, clean end and torn tail alike. Not\n        // synced here: step 5 below issues the only sync of the active segment.\n" + ZERO,
                                         ZERO + EVID)),
 'c7_evidence_not_synced': lambda: sub(W, "    segment::sync_data_fully(&out)?;\n    drop(out);\n", "    drop(out);\n"),
 'c8_evidence_seq_always_0': lambda: sub(W, "    Ok(free)\n}\n\n/// Step 6b of a salvaging", "    let _ = free;\n    Ok(Some(0))\n}\n\n/// Step 6b of a salvaging"),
 'c9_evidence_copies_from_x_plus_8': lambda: sub(W, "    let mut off = x;\n    while off < end {\n        let want = std::cmp::min(CHUNK as u64, end - off) as usize;\n        let n = match active.read_at",
                                                    "    let mut off = x + 8;\n    while off < end {\n        let want = std::cmp::min(CHUNK as u64, end - off) as usize;\n        let n = match active.read_at"),
 # ---- Part C: where the request applies
 'c10_salvage_in_a_sealed_segment': lambda: sub(RC, SEALED, "    if !ctx.is_active && ctx.salvage.map(|s| (s.segment, s.offset)) != Some((ctx.base_lsn, x)) {\n        // Every record of a sealed segment was durable before anything was"),
 'c11_request_matched_on_offset_only': lambda: sub(RC, MATCH, "let _ = here;\n        if ctx.salvage.map(|s| s.offset) == Some(x) {"),
 'c12_request_matched_on_segment_only': lambda: sub(RC, MATCH, "let _ = here;\n        if ctx.salvage.map(|s| s.segment) == Some(ctx.base_lsn) {"),
 # ---- Part C: the cut itself
 'c13_salvaged_reported_nothing_cut': lambda: sub(W, ZERO, "        if !matches!(seg.tail_state, TailState::Salvaged { .. }) {\n            recovery::zero_tail(&active, &seg, config.segment_size)?;\n        }\n"),
 'c14_cut_zeroes_only_64k': lambda: sub(W, ZERO, "        if matches!(seg.tail_state, TailState::Salvaged { .. }) {\n            segment::zero_to_eof(&active, seg.write_offset, (seg.write_offset + 65536).min(config.segment_size))?;\n        } else {\n            recovery::zero_tail(&active, &seg, config.segment_size)?;\n        }\n"),
 # ---- the relaxed model check (tests/model/mod.rs::live_probe)
 # a reader that returns nothing on a live handle once a checkpoint up to durable_lsn has
 # removed a segment, until the next commit (fine again after a reopen)
 'm1_live_reader_empty_after_full_checkpoint': lambda: (
     sub(W, FIELD, "    _not_sync: PhantomData<Cell<()>>,\n    r83_at: u64,\n}"),
     sub(W, INIT, INIT + "            r83_at: 0,\n"),
     sub(W, CKPT_END, "        self.r83_at = if up_to >= self.durable_lsn { self.durable_lsn.0 } else { 0 };\n" + CKPT_END),
     sub(W, RFROM, RFROM.replace("            self.durable_lsn,\n", "            if self.r83_at == self.durable_lsn.0 && from.0 == 0 { Lsn(0) } else { self.durable_lsn },\n"))),
 # the same bug with the PR's relaxation removed from the model: shows the pre-PR check caught it
 'm1x_same_with_the_relaxation_removed': lambda: (ROWS['m1_live_reader_empty_after_full_checkpoint'](), sub(M, LIVE, "")),
 # a checkpoint up to durable_lsn that also erases the active segment's records
 'm2_full_checkpoint_erases_the_active_segment': lambda: sub(W, CKPT_END, "        if up_to >= self.durable_lsn {\n            segment::zero_to_eof(&self.active, HEADER_SIZE, self.segment_size)?;\n            self.write_offset = HEADER_SIZE;\n        }\n" + CKPT_END),
}

if __name__ == '__main__':
    if len(sys.argv) != 2 or sys.argv[1] == '--list':
        print("\n".join(ROWS)); sys.exit(0)
    ROWS[sys.argv[1]]()
