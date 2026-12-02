# RM7a (kickoff I) — the implementing agent's rows for the multi-process harness
# (crates/open-wal-replica-harness). Written against the RM7a PR head.
#
# N1-N3 are not source substitutions: they are a binary flag, a cargo feature and a
# configuration. They are recorded as CONTROLS (how to run, what must fail). The
# MUTATIONS below are source substitutions, in the format of the other seed files:
# (file, old text, new text), each of which must match exactly once. Each names the
# harness test to run and the verdict / rule that must result.
#
# Usage: python3 m_rm7a.py [name ...]   (run from the repository root; applies each
# mutation in place, runs its test, restores the file).
import subprocess, sys, re

REPL = 'crates/open-wal-replica/src/'
S = REPL + 'shipper.rs'
W = REPL + 'wire.rs'

CONTROLS = {
    # name: (command, what must happen)
    'N1_release_on_capture': (
        'cargo test -p open-wal-replica-harness --test n1 n1_release_on_capture_fails_rule_2',
        'validator FAIL, rule 2: "durable_r N > the primary\'s durable_lsn M (R1)" '
        '(repl_primary --inject-release-on-capture, held at after_append, no restart)'),
    'N2_ack_before_commit': (
        'cargo test -p open-wal-replica-harness --features inject_ack_before_commit --test n2',
        'validator FAIL, rule 3, for >= 25 of 30 replica SIGKILLs: '
        '"ACK (session s) = N > its recovered durable_lsn M (R4)"'),
    'N3_archive_not_pinned': (
        'cargo test -p open-wal-replica-harness --test archive n3_',
        'validator FAIL, rules 4 and 6 (RESEED_REQUIRED in the archive\'s proxy file)'),
    'N4_validator_sanity': (
        'cargo test -p open-wal-replica-harness --test validator',
        'hand-made defects FAIL rules 2, 2, 2, 3, 1'),
    'N5_phase_detection': (
        'cargo test -p open-wal-replica-harness --test bounce n5_',
        'INCONCLUSIVE, not PASS'),
}

R = REPL + 'receiver.rs'
D = 'crates/open-wal-replica-harness/src/driver.rs'

# name: (edits, cargo test arguments, extra environment)
M = {
    # The src-level form of N1 (m65.py row 1a): Shipper::capture also releases.
    'capture_releases': (
        [(S, "        self.w.producer.capture(lsn, payload);\n    }",
             "        self.w.producer.capture(lsn, payload);\n        self.w.producer.release(lsn);\n    }")],
        ['--test', 'n1', 'n1_the_correct_build_ships_nothing_before_commit'], {}),
    # "frame decoder skips the record CRC" (survives RM6; assigned to RM7 wire corruption).
    'decoder_skips_record_crc': (
        [(W, "            if u32_at(body, 8) != record_crc(lsn, payload) {",
             "            if false && u32_at(body, 8) != record_crc(lsn, payload) {")],
        ['--test', 'link', 'c_wire_corruption'], {}),
    # The src-level form of N3 (RM5 row "pinned not exempt from max_lag").
    'pinned_not_exempt': (
        [(S, "            } else if !policy.pinned.contains(&id)\n                && policy",
             "            } else if policy")],
        ['--test', 'archive', 'e_a_pinned_archive'], {}),
    # ---- review round 1 (PR #66) ------------------------------------------
    # Required 2: the receiver's idle_timeout is never applied while idle.
    'receiver_idle_timeout_off': (
        [(R, "                None => self.cfg.idle_timeout,", "                None => None,")],
        ['--test', 'link', 't_the_receiver_drops'], {}),
    # Required 2: the shipper's ACK timeout x 1000.
    'shipper_ack_timeout_x1000': (
        [(S, "    (cfg.heartbeat * 3).max(cfg.io_timeout)\n", "    (cfg.heartbeat * 3).max(cfg.io_timeout) * 1000\n")],
        ['--test', 'link', 't_the_shipper_drops'], {}),
    # Required 3: a heartbeat is answered with last_lsn.
    'heartbeat_answers_last_lsn': (
        [(R, "                    let durable_lsn = self.wal.durable_lsn();\n                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;",
             "                    let durable_lsn = self.wal.last_lsn();\n                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;")],
        ['--test', 'link', 'r4_heartbeats'], {}),
    # Required 4: both receiver Contiguity checks removed.
    'receiver_no_contiguity_checks': (
        [(R, "                    if lsn != expected {", "                    if false && lsn != expected {"),
         (R, "                    if got != lsn {", "                    if false && got != lsn {")],
        ['--test', 'link', 'r3_'], {}),
    # Required 1 (a HARNESS mutation): SIGSTOP is a no-op. Pause cells must
    # then be INCONCLUSIVE, not PASS.
    'harness_sigstop_noop': (
        [(D, "        n.signal(libc::SIGSTOP);\n", "")],
        ['--test', 'bounce', 'bounce_matrix'], {'RM7A_CELL': 'pause'}),
    # Required 5: checkpoint_bound ignores acked. The catch-up cells used to
    # end INCONCLUSIVE; they must FAIL (rule 6).
    'bound_ignores_acked': (
        [(S, "                acked.saturating_sub(policy.margin) // rows 5, 7",
             "                { let _ = acked; u64::MAX } // rows 5, 7")],
        ['--test', 'bounce', 'bounce_matrix'], {'RM7A_CELL': 'sigkill-catchup'}),
    # Requested: the shipper records acked + 1 (rule 6's retention clause;
    # segment granularity, so NOT claimed to fail every time).
    'shipper_acked_plus_1': (
        [(S, "r.acked.fetch_max(durable_lsn.0, Ordering::AcqRel);",
             "r.acked.fetch_max(durable_lsn.0 + 1, Ordering::AcqRel);")],
        ['--test', 'bounce', 'bounce_matrix'], {'RM7A_CELL': 'streaming'}),
}

def main():
    import os
    for name, (eds, test, extra) in M.items():
        if sys.argv[1:] and name not in sys.argv[1:]:
            continue
        orig = {}
        try:
            for f, a, b in eds:
                o = open(f).read(); orig.setdefault(f, o)
                assert o.count(a) == 1, (name, f, o.count(a))
                open(f, 'w').write(o.replace(a, b))
            r = subprocess.run(['cargo', 'test', '-p', 'open-wal-replica-harness'] + test + ['--', '--nocapture'],
                               capture_output=True, text=True, timeout=1800, env=dict(os.environ, **extra))
            out = r.stdout + r.stderr
            verdicts = re.findall(r"^run '([^']*)' seed \d+ => (\S+)", out, re.M)
            fails = sorted(set(re.findall(r'^  rule (\d): FAIL', out, re.M)))
            first = sorted(set(re.findall(r'^    - ([^\n]*)', out, re.M)))[:3]
            reasons = sorted(set(re.findall(r'^  reason: ([^\n]*)', out, re.M)))[:3]
            err = re.search(r'^error(\[|:)[^\n]*', out, re.M)
            print('###', name, 'rc', r.returncode, sorted(set(verdicts)), 'rules', fails, first, reasons,
                  err.group(0) if err else '', flush=True)
        finally:
            for f, o in orig.items():
                open(f, 'w').write(o)

if __name__ == '__main__':
    main()
