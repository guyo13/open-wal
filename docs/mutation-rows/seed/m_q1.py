# Kickoff Q1 (WAL `OpenOptions::acknowledged_floor`, audit F3 Part A) — the implementing
# agent's rows. Written against the kickoff-Q1 PR head. Run from the repository root:
#   python3 docs/mutation-rows/seed/m_q1.py <row>      then run the tests, then
#   git checkout src/
# Tests:
#   Q1-1 .. Q1-6, Q1-8, Q1-10 = tests/acknowledged_floor.rs (tests named q1_<n>…)
#   Q1-7   = scripts/m8/open-sync-presence.sh (cases floor-refused-*, floor-pass-*)
#   unit   = src/options.rs  options::tests::q1_floor_is_kept_by_observer_and_seed_in_any_order
#   N3/N6  = tests/stale_tail.rs;  N4 = scripts/m8/open-sync-presence.sh (the reopen cases)
#   F10    = src/wal.rs unit tests named o3*_… and the two older discard tests
# Row -> tests that must fail:
#   floor_removed_recovery       Q1-1 (every table test), also Q1-2, Q1-4a, Q1-6, Q1-8, Q1-10
#   floor_removed_cold           Q1-3 (existing empty directory; size-0 sole segment; seed = floor)
#   cmp_le                       Q1-1 (floor = k)
#   cmp_plus_one                 Q1-1 (floor = k + 1)
#   cold_compares_seed           Q1-3 (seed = floor, existing directory)
#   precheck_ignores_seed        Q1-3 (seed = floor + 1, missing directory)
#   precheck_removed             Q1-3 (the directory exists afterwards), Q1-7 floor-refused-missing-dir
#   zero_before_floor            Q1-2; Q1-7 floor-refused-clean (and -torn, -discard)
#   step5_before_floor           Q1-7 (every refused case with a log)
#   rename_before_floor          Q1-3 (size-0 file), Q1-4a, Q1-7 floor-refused-discard
#   rename_before_read_phase     Q1-4c
#   rename_never_recovery        Q1-4b and the F10 tests in src/wal.rs
#   rename_never_cold            Q1-3 (size-0 file, the no-floor open) and
#                                wal::tests::v7_crash_after_create_before_fallocate_recovers
#   zero_dropped                 tests/stale_tail.rs, N4's pwrite64 assertions
#   zero_plus_8                  N4's first-offset assertion (kickoff N's row "verify and zero
#                                from X + 20" re-expressed for the place the write now has)
#   zero_every_segment           tests/stale_tail.rs::n3f_…, N4 reopen-sealed-slack
#   tail_state_always_clean      Q1-1 (torn tail, stale bytes), Q1-2, Q1-6
#   recovered_is_floor           Q1-1
#   floor_instead_of_read_error  Q1-5
#   observer_drops_floor         unit
import sys
W='src/wal.rs'; R='src/recovery.rs'; O='src/options.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))

CHECK_REC="        check_floor(floor, seg.max_lsn, seg.tail_state)?;\n"
CHECK_COLD="            check_floor(floor, Lsn(seed.0 - 1), TailState::Clean)?;\n            // ---- Write phase"
PRECHECK="""        {
            check_floor(floor, Lsn(seed.0 - 1), TailState::Clean)?;
        }
"""
ASIDE_REC="        set_aside(dir, pending_discard)?;\n"
ASIDE_COLD="            set_aside(dir, pending_discard.as_deref())?;\n"
ZERO="        recovery::zero_tail(&active, &seg, config.segment_size)?;\n"
STEP5="        sync_recovered_log(dir, bases, &active)?;\n"
SCAN="        let (active, seg) = Self::scan_all(dir, bases, config)?;\n"
DECIDE="        let pending_discard = Self::discard_incomplete_highest(dir, &mut bases, config)?;\n"
ERR="""        return Err(WalError::BelowAcknowledgedFloor {
            floor,
            recovered: k,
            tail_state,
        });"""
ROWS={
 # --- the check itself ---
 'floor_removed_recovery': lambda: sub(W,CHECK_REC,"        let _ = floor;\n"),
 'floor_removed_cold': lambda: sub(W,CHECK_COLD,"            // ---- Write phase"),
 # `k <= floor`, kept from firing when no floor is set (a bare `k <= floor` refuses every
 # default cold start, `0 <= 0`, and fails the whole suite).
 'cmp_le': lambda: sub(W,"    if k < floor {","    if !floor.is_none() && k <= floor {"),
 'cmp_plus_one': lambda: sub(W,"    if k < floor {","    if k.0.saturating_add(1) < floor.0 {"),
 'cold_compares_seed': lambda: sub(W,CHECK_COLD,CHECK_COLD.replace("Lsn(seed.0 - 1)","seed")),
 # --- the pre-check for a missing directory ---
 'precheck_ignores_seed': lambda: sub(W,PRECHECK,PRECHECK.replace("Lsn(seed.0 - 1)","Lsn::NONE")),
 'precheck_removed': lambda: sub(W,PRECHECK,"        {\n        }\n"),
 # --- a write before the check ---
 # (the same as `recover_all` calling the writing `recover_segment`: the zero write is
 # issued as soon as the active segment is scanned)
 'zero_before_floor': lambda: (sub(W,ZERO,""), sub(W,CHECK_REC,ZERO+CHECK_REC)),
 'step5_before_floor': lambda: (sub(W,STEP5,""), sub(W,CHECK_REC,STEP5+CHECK_REC)),
 'rename_before_floor': lambda: (sub(W,ASIDE_REC,""), sub(W,CHECK_REC,ASIDE_REC+CHECK_REC),
                                 sub(W,ASIDE_COLD,""),
                                 sub(W,CHECK_COLD,ASIDE_COLD+CHECK_COLD)),
 # the base's place: right after the examination of the highest file
 'rename_before_read_phase': lambda: (sub(W,DECIDE,DECIDE+
    "        set_aside(dir, pending_discard.as_deref())?;\n        let pending_discard: Option<String> = None;\n")),
 # --- a write of the write phase missing or misplaced ---
 'rename_never_recovery': lambda: sub(W,ASIDE_REC,"        let _ = pending_discard;\n"),
 'rename_never_cold': lambda: sub(W,ASIDE_COLD,""),
 'zero_dropped': lambda: sub(W,ZERO,""),
 'zero_plus_8': lambda: sub(R,"    segment::zero_to_eof(file, seg.write_offset, segment_size)\n",
    "    segment::zero_to_eof(file, seg.write_offset + 8, segment_size)\n"),
 'zero_every_segment': lambda: sub(W,"""            if is_active {
                active = Some((file, seg));
            } else {""","""            recovery::zero_tail(&file, &seg, config.segment_size)?;
            if is_active {
                active = Some((file, seg));
            } else {"""),
 # --- the error's fields ---
 'tail_state_always_clean': lambda: sub(W,ERR,ERR.replace("            tail_state,","            tail_state: {\n                let _ = tail_state;\n                TailState::Clean\n            },")),
 'recovered_is_floor': lambda: sub(W,ERR,ERR.replace("recovered: k,","recovered: {\n                let _ = k;\n                floor\n            },")),
 # --- precedence ---
 'floor_instead_of_read_error': lambda: sub(W,SCAN,"""        let (active, seg) = match Self::scan_all(dir, bases, config) {
            Ok(v) => v,
            Err(_) if !floor.is_none() => {
                return Err(WalError::BelowAcknowledgedFloor {
                    floor,
                    recovered: Lsn::NONE,
                    tail_state: TailState::Clean,
                });
            }
            Err(e) => return Err(e),
        };
"""),
 # --- the builder ---
 'observer_drops_floor': lambda: sub(O,"            floor: self.floor,\n","            floor: {\n                let _ = self.floor;\n                Lsn::NONE\n            },\n"),
}
if __name__=='__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in ROWS:
        print("rows:", *ROWS, sep="\n  "); sys.exit(2)
    ROWS[sys.argv[1]]()
