# PR #80 (`OpenOptions::acknowledged_floor`, kickoff Q1) — the independent reviewer's rows,
# written against head 6c03f87. Not the implementing agent's rows (m_q1.py, m_q1_rerun.py).
#
# Each row: name -> list of (file, old text, new text); the old text must match exactly once.
#
# Usage (from the repository root, in a scratch worktree — it edits files in place):
#   python3 docs/mutation-rows/seed/m80.py apply <name>
#   python3 docs/mutation-rows/seed/m80.py restore <name>     (exact inverse)
#   python3 docs/mutation-rows/seed/m80.py list
# Then: cargo test; scripts/m8/open-sync-presence.sh; scripts/m8/cache-drop-presence.sh;
#       (row h also) scripts/m8/f1-reopen.sh
#
# OUTCOMES observed by the reviewer on 6c03f87 (`cargo test` = the whole root suite, default
# features; OSP = scripts/m8/open-sync-presence.sh; CDP = scripts/m8/cache-drop-presence.sh):
#   a  CAUGHT    cargo test: acknowledged_floor q1_1_table_torn_tail, q1_2_..._torn_tail,
#                q1_6, q1_8 ("refused open: the directory changed; files that differ ...
#                [\"00000000000000000001.wal\"]"); OSP floor-refused-torn ("a refused open
#                issued write-class calls (['pwrite64'])") and reopen-torn (two pwrite ranges).
#   b  CAUGHT    cargo test: only tests/reader_position_property.rs p9_resume_equivalence
#                ("no position at a clean end of log", a property test; the state is a torn
#                FIRST record of the active segment after a roll). OSP reopen-empty-active
#                ("no pwrite64 on the active segment"). No deterministic cargo test.
#   c  SCRIPT    cargo test passes (255). OSP reopen-discard: "expected exactly 2 fsync of the
#                WAL directory (the discard's and step 5's), got 1".
#   d  SURVIVES  cargo test 255 passed, OSP and CDP pass. No test opens a log that ends at
#                u64::MAX with bytes after it AND a floor. (The reviewer's differential
#                harness shows it: floor 1 on such a log returns Ok instead of Corruption.)
#   e  CAUGHT    q1_1_table_stale_bytes_in_the_last_chunk ("open succeeded although the log
#                ends below the floor"), q1_2_..._stale_bytes, q1_6, q1_8.
#   f  CAUGHT    q1_3_existing_empty_directory_..., q1_3_cold_start_compares_seed_minus_one,
#                q1_3_incomplete_sole_segment_... (listing holds 00000000000000000001.wal).
#   g  SURVIVES  cargo test 255 passed, OSP and CDP pass. Q1-5 tests precedence with floor
#                u64::MAX only, which no sealed segment satisfies. (Differential harness:
#                floor 1 turns 6,341 ContiguityViolation / Corruption / BadSegmentHeader
#                states into Ok.)
#   h  SCRIPT    cargo test passes (255). CDP: "rule 1: the fadvise64 on
#                00000000000000000001.wal comes after the first pread64 on that descriptor";
#                scripts/m8/f1-reopen.sh: case c ext4 default build prints VIOLATION(F1).
#   i  CAUGHT    q1_10_refusal_releases_the_lock, q1_2 (both), q1_6, book_examples_q1
#                ("called `Result::unwrap()` on an `Err` value: Locked").
#   i2 CAUGHT    q1_10 ("lock released after a cold-start refusal: Locked"), q1_3 sole segment.
#   j  CAUGHT    16 tests of acknowledged_floor + book_examples_q1 ("unexpected error
#                Corruption { ... detail: \"below the acknowledged floor\" }"); OSP.
#   k  CAUGHT    q1_1 torn / stale at floor = k ("bytes after open vs the no-floor open: the
#                directory changed"), q1_8; OSP floor-pass-clean.
#   l  SURVIVES  cargo test 255 passed, OSP and CDP pass. Same gap as g: a read-phase error
#                replaced by the refusal for any floor below u64::MAX is not tested.
import sys

W = "src/wal.rs"
RC = "src/recovery.rs"

# Shared by rows d and g: the floor made visible to the read phase (a thread-local, so
# parallel tests do not see each other's value).
TL = (RC, "/// Result of recovering one segment's record run (§8.2).",
      "thread_local! {\n    pub(crate) static M80_FLOOR: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };\n}\n\n"
      "/// Result of recovering one segment's record run (§8.2).")
TL_SET = (W, "        // Pre-check (v7.3, §8.1.1 step 2). A missing directory can only become a\n",
          "        recovery::M80_FLOOR.with(|f| f.set(floor.0));\n"
          "        // Pre-check (v7.3, §8.1.1 step 2). A missing directory can only become a\n")

ROWS = {
    # (a) the read phase writes: `classify` zeroes the torn tail itself again.
    "a_scan_zeroes_torn": [
        (RC, "    // Torn tail at `x`. The caller's `zero_tail` invalidates `[x, EOF)`\n",
             "    segment::zero_to_eof(file, x, ctx.segment_size)?;\n"
             "    // Torn tail at `x`. The caller's `zero_tail` invalidates `[x, EOF)`\n"),
    ],
    # (b) when the active segment holds no record, the zero write starts at the previous
    #     (sealed) segment's end-of-records offset instead of the active segment's own.
    "b_zero_tail_sealed_offset_on_empty_active": [
        (W, "                prev_max = Some(seg.max_lsn);\n",
            "                prev_max = Some(seg.max_lsn);\n"
            "                M80_PREV_WO.with(|c| c.set(seg.write_offset));\n"),
        (W, "        recovery::zero_tail(&active, &seg, config.segment_size)?;\n",
            "        {\n"
            "            let mut zt = recovery::SegmentRecovery {\n"
            "                max_lsn: seg.max_lsn,\n"
            "                write_offset: seg.write_offset,\n"
            "                tail_state: seg.tail_state,\n"
            "            };\n"
            "            if bases.len() > 1 && seg.max_lsn.0 < bases[bases.len() - 1] {\n"
            "                zt.write_offset = M80_PREV_WO.with(|c| c.get());\n"
            "            }\n"
            "            recovery::zero_tail(&active, &zt, config.segment_size)?;\n"
            "        }\n"),
        (W, "/// The acknowledged-floor check (v7.3, §8.1.1 step 5): `k` is the `durable_lsn`\n",
            "thread_local! {\n    static M80_PREV_WO: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };\n}\n\n"
            "/// The acknowledged-floor check (v7.3, §8.1.1 step 5): `k` is the `durable_lsn`\n"),
    ],
    # (c) `set_aside` renames but does not fsync the directory.
    "c_set_aside_no_dir_fsync": [
        (W, "    std::fs::rename(dir.join(name), dir.join(discarded_name(name)))?;\n    fsync_dir(dir)\n}",
            "    std::fs::rename(dir.join(name), dir.join(discarded_name(name)))?;\n    Ok(())\n}"),
    ],
    # (d) with a floor set, the scan stops at a `u64::MAX` record (the floor is satisfied by
    #     definition) before the at-capacity rule "nothing but the sentinel may follow" runs.
    "d_floor_before_at_capacity_rule": [
        TL, TL_SET,
        (RC, "                expected = lsn.checked_next();\n",
             "                expected = lsn.checked_next();\n"
             "                if expected.is_none() && M80_FLOOR.with(|f| f.get()) != 0 {\n"
             "                    return Ok(SegmentRecovery {\n"
             "                        max_lsn: last_valid,\n"
             "                        write_offset: offset,\n"
             "                        tail_state: TailState::Clean,\n"
             "                    });\n"
             "                }\n"),
    ],
    # (e) no floor check when the tail state is StaleBytesCleared.
    "e_floor_skipped_on_stale_bytes": [
        (W, "    if k < floor {\n        return Err(WalError::BelowAcknowledgedFloor {",
            "    if k < floor && !matches!(tail_state, TailState::StaleBytesCleared { .. }) {\n"
            "        return Err(WalError::BelowAcknowledgedFloor {"),
    ],
    # (f) the cold-start arm renames and creates the first segment, then checks the floor.
    "f_cold_start_creates_before_floor": [
        (W, "            check_floor(floor, Lsn(seed.0 - 1), TailState::Clean)?;\n"
            "            // ---- Write phase (§8.1.1 step 6). ----\n"
            "            set_aside(dir, pending_discard.as_deref())?;\n"
            "            Self::cold_start(dir, config.segment_size, seed)?\n",
            "            set_aside(dir, pending_discard.as_deref())?;\n"
            "            let rec = Self::cold_start(dir, config.segment_size, seed)?;\n"
            "            check_floor(floor, Lsn(seed.0 - 1), TailState::Clean)?;\n"
            "            rec\n"),
    ],
    # (g) once a sealed segment's max LSN satisfies the floor, the later sealed segments are
    #     not opened (no header check, no record scan) and continuity is no longer checked.
    "g_scan_stops_when_floor_satisfied": [
        TL, TL_SET,
        (W, "            let is_active = i == last_idx;\n\n            let file = OpenOptions::new()\n"
            "                .read(true)\n                .write(true)\n"
            "                .open(dir.join(segment::filename_for(base)))?;\n"
            "            // §8.1 step 1a (audit F1): release this segment's cached pages\n",
            "            let is_active = i == last_idx;\n"
            "            let m80_floor = recovery::M80_FLOOR.with(|f| f.get());\n"
            "            let m80_sat = m80_floor != 0 && prev_max.is_some_and(|pm| pm.0 >= m80_floor);\n"
            "            if m80_sat && !is_active {\n                continue;\n            }\n\n"
            "            let file = OpenOptions::new()\n"
            "                .read(true)\n                .write(true)\n"
            "                .open(dir.join(segment::filename_for(base)))?;\n"
            "            // §8.1 step 1a (audit F1): release this segment's cached pages\n"),
        (W, "            if prev_max.is_some_and(|pm| pm.checked_next() != Some(base)) {\n",
            "            if !m80_sat && prev_max.is_some_and(|pm| pm.checked_next() != Some(base)) {\n"),
    ],
    # (h) in `scan_all`, the cache drop (§8.1 step 1a, audit F1) comes after the segment was
    #     read (header + record scan) instead of before.
    "h_cache_drop_after_scan": [
        (W, "            // precedes this: step 5 issues the only one.\n            segment::drop_cached_pages(&file)?;\n",
            "            // precedes this: step 5 issues the only one.\n"),
        (W, "                config.max_record_size,\n            )?;\n\n            if is_active {\n                active = Some((file, seg));",
            "                config.max_record_size,\n            )?;\n            segment::drop_cached_pages(&file)?;\n\n"
            "            if is_active {\n                active = Some((file, seg));"),
    ],
    # (i) a refused open keeps the directory lock (a leaked duplicate of the LOCK descriptor).
    "i_lock_held_after_refusal": [
        (W, "            Self::recover_all(dir, &bases, config, floor, pending_discard.as_deref())?\n",
            "            match Self::recover_all(dir, &bases, config, floor, pending_discard.as_deref()) {\n"
            "                Ok(r) => r,\n"
            "                Err(e) => {\n"
            "                    if matches!(e, WalError::BelowAcknowledgedFloor { .. }) {\n"
            "                        std::mem::forget(lock.try_clone());\n"
            "                    }\n"
            "                    return Err(e);\n"
            "                }\n"
            "            }\n"),
    ],
    # (i2) the same on the cold-start arm only.
    "i2_lock_held_after_cold_refusal": [
        (W, "            check_floor(floor, Lsn(seed.0 - 1), TailState::Clean)?;\n"
            "            // ---- Write phase (§8.1.1 step 6). ----\n",
            "            if let Err(e) = check_floor(floor, Lsn(seed.0 - 1), TailState::Clean) {\n"
            "                std::mem::forget(lock.try_clone());\n"
            "                return Err(e);\n"
            "            }\n"
            "            // ---- Write phase (§8.1.1 step 6). ----\n"),
    ],
    # (j) the refusal is reported as `Corruption`.
    "j_floor_reported_as_corruption": [
        (W, "        return Err(WalError::BelowAcknowledgedFloor {\n            floor,\n            recovered: k,\n            tail_state,\n        });\n",
            "        let _ = tail_state;\n"
            "        return Err(WalError::Corruption {\n            segment: floor,\n            offset: k.0,\n"
            "            detail: \"below the acknowledged floor\",\n        });\n"),
    ],
    # (k) extra: a satisfied floor skips the zero write (F2 zeroing only without a floor).
    "k_no_zero_tail_when_floor_set": [
        (W, "        recovery::zero_tail(&active, &seg, config.segment_size)?;\n",
            "        if floor.is_none() {\n            recovery::zero_tail(&active, &seg, config.segment_size)?;\n        }\n"),
    ],
    # (l) extra: a read-phase error is replaced by the refusal when a floor is set
    #     (floor 1 on a log whose read phase fails) — only for floors below u64::MAX.
    "l_small_floor_masks_read_error": [
        (W, "        let (active, seg) = Self::scan_all(dir, bases, config)?;\n",
            "        let (active, seg) = match Self::scan_all(dir, bases, config) {\n"
            "            Ok(v) => v,\n"
            "            Err(_) if !floor.is_none() && floor.0 != u64::MAX => {\n"
            "                return Err(WalError::BelowAcknowledgedFloor {\n"
            "                    floor,\n                    recovered: Lsn::NONE,\n"
            "                    tail_state: TailState::Clean,\n                });\n"
            "            }\n"
            "            Err(e) => return Err(e),\n"
            "        };\n"),
    ],
}


def main():
    if len(sys.argv) == 2 and sys.argv[1] == "list":
        print("\n".join(ROWS))
        return
    mode, name = sys.argv[1], sys.argv[2]
    for path, old, new in ROWS[name]:
        src = open(path, encoding="utf-8").read()
        a, b = (old, new) if mode == "apply" else (new, old)
        assert src.count(a) == 1, f"{name}: expected exactly one match in {path}, got {src.count(a)}"
        open(path, "w", encoding="utf-8").write(src.replace(a, b))
    print(f"{mode}: {name}")


if __name__ == "__main__":
    main()
