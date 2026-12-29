# Kickoff Q2 (WAL batch index, Part B; one-shot salvage of a diagnosed TornMidLog, Part C;
# audit F3) — the implementing agent's rows. Written against the kickoff-Q2 PR head. Run from
# the repository root:
#   python3 docs/mutation-rows/seed/m_q2.py <row>      then run the tests, then
#   git checkout src/
# Rows 1, 2, 3 and 28 of the kickoff's table (and the strace half of row 7) are system-call
# rows: they are in m_q2_strace.py, next to this file.
# Tests:
#   B1..B3 = src/batch_index_tests.rs          (cargo test --lib batch_index_tests)
#   B4, B5 = tests/batch_index.rs
#   C1, C3/C4 twins, C6..C13, C15, C16 = tests/salvage.rs (test names start with the id)
#   C14    = tests/differential.rs (--features fuzzing)
# Row (kickoff number) -> tests of tests/salvage.rs / batch_index that must fail:
#    4 evidence_first_chunk        C15 (long tail); every accepted case with a tail > 64 KiB
#    5 floor_skipped_on_cut        C8 M3 and double damage (true-floor rows)
#    6 floor_vs_last_valid_dropped C8 M3 (true floor)
#    7 floor_after_evidence        C8 M3 / double damage: "a refused salvage must leave the
#                                  directory listing as it was" (an evidence file exists)
#    8 coords_ignored              C7 (a TornMidLog at other coordinates)
#    9 base_not_compared           C7 (other base)
#   10 sealed_after_salvage        C7 (damage in a sealed segment)
#   11 lower_bound_raised          C10 (a)
#   12 stop_at_zero_header         C11 (M9)
#   13 stop_at_no_hit_window       C11 (M9 with a torn fragment)
#   14 resume_plus_8               C8 (a later-batch record exactly where the walk stops)
#   15 ge_e                        C8 (the torn record is the first of its batch), C3
#   16 gt_e_plus_1                 C8 (last record of a batch, exactly one later batch)
#   17 index0_same_batch           C8 M6
#   18 saturated_exact             saturated_index_that_does_not_decide_is_no_batch_information
#   19 saturated_always_same       saturated_records_of_a_later_batch_never_read_as_the_same_batch
#   20 max_not_judged              C13 (a MAX record of a later batch)
#   21 budget_removed              C12 (both forms)
#   22 late_hit_not_charged        C12 (late hits)
#   23 plausibility_removed        C10 (b), (c)
#   24 upper_div_32                C8 M2 with empty payloads
#   25 lower_div_small             C8 M2 with max_record_size payloads
#   26 reported_truncated          C1 (and every accepted case)
#   27 zero_window                 C1 (tail from the image)
#   29 request_floor_only_on_cut   C16
#   30 n_always_0                  C4 (nothing zeroed; a later part zeroed), C15 (gap)
#   31 counter_not_reset           B1
#   32 zero_based                  B1
#   33 failed_append_increments    B1 (failed append)
#   34 restart_in_next_segment     B2, B4
#   35 saturate_65534 / wrap       B3
#   36 default_consults_index      B5 (mid-log damage), the unedited differential cases
import sys
W='src/wal.rs'; R='src/recovery.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:70]); open(p,'w').write(s.replace(a,b))

CHECK="        check_floor(floor, seg.max_lsn, seg.tail_state)?;\n"
ZERO="        recovery::zero_tail(&active, &seg, config.segment_size)?;\n"
EVID_END="            write_evidence(dir, &active, base, x, seq, config.segment_size)?;\n        }\n"
JUDGE_EXACT="""                    if batch_first > e.0 {"""
SAT_ARM="""                    if q.lsn.0.saturating_sub(u64::from(BATCH_INDEX_SATURATED) - 1) > e.0 {
                        return Err(refuse(SalvageRefusal::NoBatchInformation {"""
NONE_ARM="""                BATCH_INDEX_NONE => {
                    return Err(refuse(SalvageRefusal::NoBatchInformation {
                        lsn: q.lsn,
                        offset: p,
                    }));
                }"""
WALK="""        // Step 4: walk, judging each record.
        loop {
"""
INDEX="        let batch_index = self.batch_count.min(u32::from(BATCH_INDEX_SATURATED) - 1) as u16 + 1;\n"
INCR="        self.batch_count = self.batch_count.saturating_add(1);\n"
ROLL="""                let (new_base, _) = crate::record::peek(&self.staging[pos..]);
                self.roll(new_base)?;
"""
RESTART=ROLL+"""                {
                    let (mut s, mut i) = (pos, 1u16);
                    while s < total {
                        let (_, framed) = crate::record::peek(&self.staging[s..]);
                        self.staging[s + 18..s + 20].copy_from_slice(&i.to_le_bytes());
                        let crc = crate::crc::crc32c(&self.staging[s + 4..s + framed]);
                        self.staging[s..s + 4].copy_from_slice(&crc.to_le_bytes());
                        i = i.saturating_add(1);
                        s += framed;
                    }
                }
"""
def lower_bound_raised():
    sub(R,"/// What the coverage scan needs to know about a record it has just decoded.","thread_local! { static RAISED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }\n/// What the coverage scan needs to know about a record it has just decoded.")
    sub(R,"    let window = scan_bound(ctx.max_record_size);\n    let mut zeros","    RAISED.with(|r| r.set(0));\n    let window = scan_bound(ctx.max_record_size);\n    let mut zeros")
    sub(R,"            last_valid_dropped = last_valid_dropped.max(q.lsn);\n","            last_valid_dropped = last_valid_dropped.max(q.lsn);\n            RAISED.with(|r| r.set(q.lsn.0));\n")
    sub(R,"    if lsn.0 < lo || lsn.0 > hi {","    if lsn.0 < lo || lsn.0 > hi || lsn.0 <= RAISED.with(|r| r.get()) {")
def request_floor_only_on_cut():
    sub(W,"            Some(request) => floor.max(request.acknowledged_floor),","            Some(request) => { REQ_FLOOR.with(|r| r.set(request.acknowledged_floor.0)); floor }")
    sub(W,"            None => floor,\n        };","            None => { REQ_FLOOR.with(|r| r.set(0)); floor }\n        };")
    sub(W,CHECK,"        let floor = if evidence.is_some() { floor.max(Lsn(REQ_FLOOR.with(|r| r.get()))) } else { floor };\n"+CHECK)
    sub(W,"/// The acknowledged-floor check (v7.3","thread_local! { static REQ_FLOOR: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }\n/// The acknowledged-floor check (v7.3")
def failed_append_increments():
    sub(W,INCR,"")
    sub(W,"        if payload.len() > self.max_record_size as usize {\n            return Err(WalError::RecordTooLarge);","        self.batch_count = self.batch_count.saturating_add(1);\n        if payload.len() > self.max_record_size as usize {\n            return Err(WalError::RecordTooLarge);")
    sub(W,INDEX,"        let batch_index = (self.batch_count - 1).min(u32::from(BATCH_INDEX_SATURATED) - 1) as u16 + 1;\n")
ROWS={
 # --- evidence ---
 'evidence_first_chunk': lambda: sub(W,"        out.write_all(&buf[..n])?;\n        off += n as u64;\n","        out.write_all(&buf[..n])?;\n        off = end.max(off + n as u64);\n"),
 'n_always_0': lambda: sub(W,"            let free = next_evidence_seq(dir, segment_base, offset)?;","            let free = next_evidence_seq(dir, segment_base, offset)?.map(|_| 0u32);"),
 # --- the floor on the salvage path ---
 'floor_skipped_on_cut': lambda: sub(W,CHECK,"        if evidence.is_none() {\n    "+CHECK+"        }\n"),
 'floor_vs_last_valid_dropped': lambda: sub(W,CHECK,"""        let k = match seg.tail_state {
            TailState::Salvaged { last_valid_dropped, .. } => last_valid_dropped,
            _ => seg.max_lsn,
        };
        check_floor(floor, k, seg.tail_state)?;
"""),
 'floor_after_evidence': lambda: (sub(W,CHECK,""), sub(W,EVID_END,EVID_END+CHECK)),
 'request_floor_only_on_cut': request_floor_only_on_cut,
 # --- the binding to the diagnosed failure ---
 'coords_ignored': lambda: sub(R,"        if ctx.salvage == Some(here) {","        let _ = here;\n        if ctx.salvage.is_some() {"),
 'base_not_compared': lambda: sub(R,"        if ctx.salvage == Some(here) {","        let _ = here;\n        if ctx.salvage.is_some_and(|s| s.offset == x) {"),
 'sealed_after_salvage': lambda: sub(R,"    if !ctx.is_active {\n        // Every record of a sealed segment","    if !ctx.is_active\n        && ctx.salvage\n            != Some(SalvageAt {\n                segment: ctx.base_lsn,\n                offset: x,\n            })\n    {\n        // Every record of a sealed segment"),
 # --- the coverage scan ---
 'lower_bound_raised': lower_bound_raised,
 'stop_at_zero_header': lambda: sub(R,"        y = y.max(nz.saturating_sub(16) & !7);\n","        if nz >= y + 20 {\n            break;\n        }\n        y = y.max(nz.saturating_sub(16) & !7);\n"),
 'stop_at_no_hit_window': lambda: sub(R,"            // `p` is the first 8-aligned offset the window did not try.\n            y = p;\n            continue;","            break;"),
 'resume_plus_8': lambda: sub(R,"            p = p.saturating_add(q.framed);\n            y = p;","            p = p.saturating_add(q.framed);\n            y = p + 8;"),
 'ge_e': lambda: sub(R,JUDGE_EXACT,JUDGE_EXACT.replace("> e.0",">= e.0")),
 'gt_e_plus_1': lambda: sub(R,JUDGE_EXACT,JUDGE_EXACT.replace("> e.0","> e.0.saturating_add(1)")),
 'index0_same_batch': lambda: sub(R,NONE_ARM,"                BATCH_INDEX_NONE => {}"),
 'saturated_exact': lambda: sub(R,SAT_ARM,SAT_ARM.replace("NoBatchInformation","AcknowledgedDataFollows")),
 'saturated_always_same': lambda: sub(R,SAT_ARM,SAT_ARM.replace("> e.0 {","> e.0 && q.lsn.0 == 0 {")),
 'max_not_judged': lambda: sub(R,WALK,WALK+"            if q.lsn.0 == u64::MAX {\n                y = p.saturating_add(q.framed);\n                break;\n            }\n"),
 'budget_removed': lambda: sub(R,"            if units > SALVAGE_BUDGET {","            if units > SALVAGE_BUDGET && units == 0 {"),
 'late_hit_not_charged': lambda: sub(R,"        if hit.is_none() || p != y {","        if hit.is_none() {"),
 'plausibility_removed': lambda: sub(R,"    if lsn.0 < lo || lsn.0 > hi {","    if lsn.0 < lo && lsn.0 > hi {"),
 'upper_div_32': lambda: sub(R,"    let hi = e.0.saturating_add(d / MIN_FRAME);","    let hi = e.0.saturating_add(d / 32);"),
 'lower_div_small': lambda: sub(R,"    let lo = e.0.saturating_add(d.div_ceil(largest));","    let lo = e.0.saturating_add(d.div_ceil(largest - 8));"),
 # --- the report and the cut ---
 'reported_truncated': lambda: sub(R,"""        tail_state: TailState::Salvaged {
            segment_base: ctx.base_lsn,
            offset: x,
            first_dropped: e,
            last_valid_dropped,
            valid_dropped,
            // Assigned by `open` (§8.1.1 step 5), which knows the directory.
            evidence_seq: 0,
        },""","""        tail_state: {
            let _ = (e, last_valid_dropped, valid_dropped);
            TailState::TruncatedAt {
                segment_base: ctx.base_lsn,
                offset: x,
            }
        },"""),
 'zero_window': lambda: sub(W,ZERO,"""        if evidence.is_some() {
            segment::zero_to_eof(
                &active,
                seg.write_offset,
                (seg.write_offset + 16 * 1024).min(config.segment_size),
            )?;
        } else {
    """+ZERO+"        }\n"),
 # --- Part B: the counter ---
 'counter_not_reset': lambda: sub(W,"        self.batch_count = 0;\n        Ok(self.durable_lsn)","        Ok(self.durable_lsn)"),
 'zero_based': lambda: sub(W,INDEX,"        let batch_index = self.batch_count.min(u32::from(BATCH_INDEX_SATURATED)) as u16;\n"),
 'failed_append_increments': failed_append_increments,
 'restart_in_next_segment': lambda: sub(W,ROLL,RESTART),
 'saturate_65534': lambda: sub(W,INDEX,"        let batch_index = self.batch_count.min(u32::from(BATCH_INDEX_SATURATED) - 2) as u16 + 1;\n"),
 'saturate_wrap': lambda: sub(W,INDEX,"        let batch_index = self.batch_count.wrapping_add(1) as u16;\n"),
 # --- G1: the default open ---
 # The default forward scan counts a valid record only if it carries an index.
 'default_consults_index': lambda: sub(R,"            if lsn >= expected {\n                return Ok(true);","            if lsn >= expected && record::batch_index(buf) != BATCH_INDEX_NONE {\n                return Ok(true);"),
}
if __name__=='__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in ROWS:
        print('rows:',' '.join(ROWS)); sys.exit(2)
    ROWS[sys.argv[1]]()
