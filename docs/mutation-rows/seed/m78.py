# PR #78 (replica RM7b) — the independent reviewer's rows, written against head 7c23612.
# Not the implementing agent's rows (docs/mutation-rows/seed/m_rm7b.py): different defects.
#
# Each row: name -> (edits, cells to run, lazyfs?). An edit is (file, old text, new text)
# and the old text must match exactly once. Outcomes observed by the reviewer are in the
# comment above each row (see the review of #78 for the full messages).
#
# Usage (from the repository root, in a scratch worktree — it edits files in place):
#   python3 docs/mutation-rows/seed/m78.py apply <name>     # apply one row
#   python3 docs/mutation-rows/seed/m78.py restore <name>   # undo it (exact inverse)
#   python3 docs/mutation-rows/seed/m78.py list
# Then run the row's cells:
#   no LazyFS: cargo test -p open-wal-replica-harness --test <file> <filter> -- --nocapture
#   LazyFS:    (mount first: scripts/lazyfs-gate.sh mount; eval "$(scripts/lazyfs-gate.sh env)")
#              cargo test -p open-wal-replica-harness --test lazyfs -- --ignored \
#                  --test-threads=1 --nocapture <filter>
# OUTCOMES observed by the reviewer on 7c23612 (LazyFS mount local; seed 5):
#   a  CAUGHT   C2-data and C1-data: FAIL "commit_err durable=32, expected the split LSN 28".
#               A2 (hold) PASSES: a held commit shows nothing of durable_lsn.
#   b  SURVIVES the harness (A4, A3 PASS: no cell leaves an unsynced SEALED segment). Caught by
#               the WAL's own guards: tests/lazyfs_recovered_tail.rs k1d and
#               scripts/m8/open-sync-presence.sh (all five cases).
#   c  CAUGHT   B1 first / second: rule 3 "ACK (session 0) = 16 > the durable_lsn 8 it
#               recovered after power cut #1 (R4)" / "= 32 > ... 28 ...".
#   d  RED, but INCONCLUSIVE not FAIL: D and D-on-LazyFS "replica 0 did not exit within 20s";
#               the triage validation is PASS.
#   e  CAUGHT   A1: FAIL "a proxy file shows 23, inside the batch in flight 17..=24, before
#               the restart (R1)"; A2-data, C1, C2 the same with 31 and 25..=32.
#   f  CAUGHT   E1 / E4b: FAIL "the re-seeded replica said HELLO{Some(175)}, not HELLO{176},
#               and was served"; E3 seeded kills: "HELLO{Some(127)} after the kill, expected
#               HELLO{128}". E3 constructed (a)(b)(c) PASS (the driver did the rename, so the
#               mutated second open is never reached).
#   g  CAUGHT   E4a: rule 6 "a re-seed hold at s = 104 was in force, but the primary's
#               oldest_lsn is 266 (> s + 1)". E4b PASSES.
#   h  CAUGHT   E1: rule 6 "RESEED_REQUIRED after the reseed_installed marker (1 time(s))".
#               E2 and E4b PASS.
#   i  RED, but INCONCLUSIVE not FAIL: E1 "link r0: RESEED_REQUIRED: not observed within
#               20s"; the triage validation is PASS. E4b PASSES.
#   j1 CAUGHT   validator_rm7b n10_a_value_before_a_powercut_marker_above_recovered_fails_rule_3;
#               N7 ends PASS (so its test fails).
#   j2 CAUGHT   validator_rm7b n10_a_decreasing_start_durable_fails_rule_1.
#   j3 CAUGHT   validator_rm7b n10_no_err_poisoned_in_a_closed_window_fails_rule_7 (D PASSES).
#   j4 SURVIVES validator_rm7b 9/9 (no hand-made case has two .stale. directories).
#   j5 SURVIVES validator_rm7b 9/9 and E4a (no hand-made case for "hold in force at the end";
#               only a library mutation such as row g reaches that clause).
#   j6 CAUGHT   by N9 only (its run ends PASS); validator_rm7b 9/9 does not notice.
import sys

W = 'src/wal.rs'
RX = 'crates/open-wal-replica/src/receiver.rs'
SH = 'crates/open-wal-replica/src/shipper.rs'
V = 'crates/open-wal-replica-harness/src/validate.rs'

M = {
    # (a) WAL: in a split batch, durable_lsn (and the observer) advance BEFORE the
    # fdatasync of the rolled-into segment.
    'a_wal_durable_before_sync_of_rolled_segment': (
        [(W,
          "                if let Err(e) = segment::sync_data_fully(&self.active) {\n"
          "                    self.poisoned = true;\n"
          "                    return Err(WalError::FsyncFailed(e));\n"
          "                }\n"
          "                self.write_offset += (scan - pos) as u64;\n",
          "                if pos > 0 {\n"
          "                    self.durable_lsn = prefix_last_lsn;\n"
          "                    self.observer.on_durable(self.durable_lsn);\n"
          "                }\n"
          "                if let Err(e) = segment::sync_data_fully(&self.active) {\n"
          "                    self.poisoned = true;\n"
          "                    return Err(WalError::FsyncFailed(e));\n"
          "                }\n"
          "                self.write_offset += (scan - pos) as u64;\n")],
        ['commit_failure c2_a_failed_data_sync', 'lazyfs c1_a_failed_data_sync', 'lazyfs a2_power_loss_with_a_split_batch_in_flight_data_sync'], True),
    # (b) WAL: a recovering open syncs the active segment and the directory, but no
    # sealed segment.
    'b_wal_open_skips_sealed_segment_sync': (
        [(W,
          "        segment::sync_data_fully(&file).map_err(WalError::FsyncFailed)?;\n    }\n",
          "        let _ = &file;\n    }\n")],
        ['lazyfs a4_', 'lazyfs a3_', 'lazyfs b2_'], True),
    # (c) Receiver: on the batch_interval path only, ACK last_lsn before the commit.
    'c_rx_ack_before_commit_on_interval_path': (
        [(RX,
          "                    if now >= deadline {\n                        self.commit_and_ack(stream)?;\n",
          "                    if now >= deadline {\n"
          "                        let l = self.wal.last_lsn();\n"
          "                        let _ = self.send(stream, &Frame::Ack { durable_lsn: l });\n"
          "                        self.commit_and_ack(stream)?;\n")],
        ['lazyfs b1_', 'lazyfs b2_'], True),
    # (d) Receiver: a failed commit is reported as a transport error; the receiver does
    # not mark itself poisoned, so a caller that loops on serve_connection accepts the
    # next session.
    'd_rx_failed_commit_not_poisoned': (
        [(RX,
          "            Err(e) => {\n                self.poisoned = true;\n                return Err(ReplError::Wal(e));\n",
          "            Err(e) => {\n                return Err(ReplError::Io(io::Error::other(e.to_string())));\n")],
        ['commit_failure d_a_poisoned', 'lazyfs d_a_poisoned'], True),
    # (e) Shipper: capture releases every record but the newest before any commit
    # (so the tail of a split batch is shippable before its segment is synced).
    'e_shipper_capture_releases_previous': (
        [(SH,
          "        self.w.producer.capture(lsn, payload);\n    }\n",
          "        self.w.producer.capture(lsn, payload);\n"
          "        self.w.producer.release(Lsn(lsn.0.saturating_sub(1)));\n    }\n")],
        ['lazyfs a1_', 'lazyfs a2_power_loss_with_a_split_batch_in_flight_data_sync', 'commit_failure c2_', 'lazyfs c1_'], True),
    # (f) Receiver::open_seeded sets the stale log aside but cold-starts at s, not s + 1.
    'f_open_seeded_cold_starts_at_s': (
        [(RX,
          "        let stale = set_aside(dir)?;\n"
          "        // `dir` is gone: the WAL creates it again (parent fsynced first) and\n"
          "        // cold-starts at the seed.\n"
          "        let (wal, _report) = Wal::options()\n            .seed(seed)\n",
          "        let stale = set_aside(dir)?;\n"
          "        // `dir` is gone: the WAL creates it again (parent fsynced first) and\n"
          "        // cold-starts at the seed.\n"
          "        let (wal, _report) = Wal::options()\n            .seed(s)\n")],
        ['reseed e1_', 'reseed e4b_', 'reseed e3_'], False),
    # (g) Shipper: the re-seed hold is released by a Serve with d >= s (RM4's first rule).
    'g_hold_released_at_d_ge_s': (
        [(SH,
          "                if self.holds[id] == Some(d) {",
          "                if self.holds[id].is_some_and(|s| d >= s) {")],
        ['reseed e4a_the_hold_survives', 'reseed e4b_'], False),
    # (h) Shipper: checkpoint_bound ignores the hold of a replica that is needs_reseed.
    'h_checkpoint_bound_ignores_hold_when_needs_reseed': (
        [(SH,
          "            let term = if let Some(s) = self.reseed.holds[id] {",
          "            let term = if let Some(s) = self.reseed.holds[id].filter(|_| !self.reseed.needs_reseed[id]) {")],
        ['reseed e1_', 'reseed e2_', 'reseed e4b_'], False),
    # (i) Shipper: a HELLO below oldest is not answered RESEED_REQUIRED at the join.
    'i_join_below_oldest_is_served': (
        [(SH,
          "        if cursor < oldest {\n            return Answer::Reseed { oldest };\n        }\n",
          "        if cursor < oldest && false {\n            return Answer::Reseed { oldest };\n        }\n")],
        ['reseed e1_', 'reseed e4b_'], False),
    # (j1) Validator: rule 3 ignores the powercut markers (final recovered value only).
    'j1_validator_rule3_ignores_powercut_markers': (
        [(V,
          "let (bound, of) = if let Some(c) = link.powercuts.get(a.cuts_before) {",
          "let (bound, of) = if let Some(c) = link.powercuts.get(a.cuts_before).filter(|_| false) {")],
        ['validator_rm7b n10_', 'lazyfs n7_ (N7 build)'], True),
    # (j2) Validator: rule 1 no longer checks that START.durable never decreases.
    'j2_validator_rule1_start_durable_may_decrease': (
        [(V,
          "                    if durable < pd {\n                        rules.fail(\n                            1,",
          "                    if durable < pd && false {\n                        rules.fail(\n                            1,")],
        ['validator_rm7b n10_'], False),
    # (j3) Validator: a poison window that is never closed, or closed with no ERR, is fine.
    'j3_validator_poison_window_without_err_passes': (
        [(V,
          "                Some(1) => {}\n                Some(n) => l.poison_violations.push(format!(",
          "                Some(0 | 1) => {}\n                Some(n) => l.poison_violations.push(format!(")],
        ['validator_rm7b n10_', 'commit_failure d_a_poisoned'], False),
    # (j4) Validator: rule 6 accepts any number (>= 1) of .stale. directories.
    'j4_validator_rule6_any_stale_count': (
        [(V, "            Some(s) if stale.len() != 1 => rules.fail(",
             "            Some(s) if stale.is_empty() => rules.fail(")],
        ['validator_rm7b n10_', 'reseed e3_'], False),
    # (j5) Validator: rule 6 does not check oldest_lsn against a hold in force at the end.
    'j5_validator_rule6_hold_at_end_unchecked': (
        [(V, "            let oldest = p.oldest_lsn().0;\n            if oldest > s.saturating_add(1) {\n                rules.fail(\n                    6,",
             "            let oldest = p.oldest_lsn().0;\n            if oldest > s.saturating_add(1) && false {\n                rules.fail(\n                    6,")],
        ['validator_rm7b n10_', 'reseed e4a_ (with row g applied as well)'], False),
    # (j6) Validator: rule 6 does not count a RESEED_REQUIRED after the marker.
    'j6_validator_rule6_reseed_after_marker_uncounted': (
        [(V, "        if link.reseeds_after > 0 {", "        if link.reseeds_after > 0 && false {")],
        ['validator_rm7b n10_', 'reseed n9_'], False),
}


def edit(name, forward):
    for f, a, b in M[name][0]:
        old, new = (a, b) if forward else (b, a)
        s = open(f).read()
        assert s.count(old) == 1, (name, f, s.count(old))
        open(f, 'w').write(s.replace(old, new))


if __name__ == '__main__':
    cmd = sys.argv[1] if len(sys.argv) > 1 else 'list'
    if cmd == 'list':
        for k, (_, cells, lazy) in M.items():
            print(k, cells, 'lazyfs' if lazy else '')
    elif cmd in ('apply', 'restore'):
        edit(sys.argv[2], cmd == 'apply')
    else:
        sys.exit('usage: m78.py list | apply <name> | restore <name>')
