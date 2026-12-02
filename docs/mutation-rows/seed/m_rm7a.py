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

M = {
    # The src-level form of N1 (m65.py row 1a): Shipper::capture also releases.
    'capture_releases': (
        [(S, "        self.w.producer.capture(lsn, payload);\n    }",
             "        self.w.producer.capture(lsn, payload);\n        self.w.producer.release(lsn);\n    }")],
        ['--test', 'n1', 'n1_the_correct_build_ships_nothing_before_commit']),
    # "frame decoder skips the record CRC" (survives RM6; assigned to RM7 wire corruption).
    'decoder_skips_record_crc': (
        [(W, "            if u32_at(body, 8) != record_crc(lsn, payload) {",
             "            if false && u32_at(body, 8) != record_crc(lsn, payload) {")],
        ['--test', 'link', 'c_wire_corruption']),
    # The src-level form of N3 (RM5 row "pinned not exempt from max_lag").
    'pinned_not_exempt': (
        [(S, "            } else if !policy.pinned.contains(&id)\n                && policy",
             "            } else if policy")],
        ['--test', 'archive', 'e_a_pinned_archive']),
}

def main():
    for name, (eds, test) in M.items():
        if sys.argv[1:] and name not in sys.argv[1:]:
            continue
        orig = {}
        try:
            for f, a, b in eds:
                o = open(f).read(); orig.setdefault(f, o)
                assert o.count(a) == 1, (name, f, o.count(a))
                open(f, 'w').write(o.replace(a, b))
            r = subprocess.run(['cargo', 'test', '-p', 'open-wal-replica-harness'] + test + ['--', '--nocapture'],
                               capture_output=True, text=True, timeout=1800)
            out = r.stdout + r.stderr
            verdicts = re.findall(r"^run '([^']*)' seed \d+ => (\S+)", out, re.M)
            fails = sorted(set(re.findall(r'^  rule (\d): FAIL', out, re.M)))
            first = re.findall(r'^    - ([^\n]*)', out, re.M)[:2]
            print('###', name, 'rc', r.returncode, verdicts, 'rules', fails, first, flush=True)
        finally:
            for f, o in orig.items():
                open(f, 'w').write(o)

if __name__ == '__main__':
    main()
