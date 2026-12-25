# RM7b (kickoff J) — the implementing agent's rows for the multi-process harness on LazyFS,
# under the preload shim, and with a driven re-seed. Written against the RM7b PR head.
#
# N6-N11 are not source substitutions: they are binary flags, a cargo feature, hand-made files
# and a configuration. They are recorded as CONTROLS (how to run, what must happen).
#
# The MUTATIONS are source substitutions in the format of the other seed files:
# (file, old text, new text), each of which must match exactly once. Each names the harness
# test to run and what must result. `lazyfs: True` rows need a LazyFS mount
# (scripts/lazyfs-gate.sh mount) and run tests/lazyfs.rs with the mount's environment.
#
# The fifth row of kickoff J, "kickoff K reverted", is m_k.py's `none` row (the only row of
# that file that still applies after #73); it is run here as `k_reverted`.
#
# Usage: python3 docs/mutation-rows/seed/m_rm7b.py [name ...]   (from the repository root;
# applies each mutation in place, runs its test, restores the file).
import os, re, subprocess, sys

REPL = 'crates/open-wal-replica/src/'
S = REPL + 'shipper.rs'
R = REPL + 'receiver.rs'
W = 'src/wal.rs'

LAZY = 'scripts/replica/harness-lazyfs.sh run   (needs FUSE; see the script header)'
CONTROLS = {
    'N6_release_on_capture_power_cut': (
        LAZY + ': n6_release_on_capture_fails_rule_2_after_a_power_cut',
        'validator FAIL, rule 2: "durable_r 24 > the primary\'s durable_lsn 16 (R1)" '
        '(repl_primary --inject-release-on-capture, held inside commit by the shim, power cut, '
        'no restart). n6_control_without_the_power_cut_the_same_cell_passes: PASS'),
    'N7_ack_before_commit_power_cut': (
        LAZY + ': n7_... (its own build, --features inject_ack_before_commit)',
        'validator FAIL, rule 3 ONLY, on the marker: "ACK (session 0) = 10 > the durable_lsn 9 '
        'it recovered after power cut #1 (R4)"'),
    'N8_on_commit_after_failed_commit': (
        LAZY + ': n8_on_commit_after_a_failed_commit_fails_rule_2',
        'validator FAIL, rule 2: "durable_r 32 > the primary\'s durable_lsn 28 (R1)" '
        '(repl_primary --inject-on-commit-after-failed-commit)'),
    'N9_no_reseed_hold': (
        'cargo test -p open-wal-replica-harness --test reseed n9_',
        'validator FAIL, rule 6: "RESEED_REQUIRED after the reseed_installed marker" '
        '(repl_primary --inject-no-reseed-hold)'),
    'N10_validator_sanity': (
        'cargo test -p open-wal-replica-harness --test validator_rm7b',
        'hand-made defects FAIL rules 2, 3, 6, 3, 1, 7, 7 (and 7 for a closed window with no ERR)'),
    'N11_lazyfs_precondition': (
        LAZY + ': n11_a_node_directory_off_the_mount_is_a_harness_error',
        'HARNESS-ERROR, not PASS'),
}

# name: (edits, cargo test arguments, lazyfs?)
M = {
    # The hold is released by any Serve (the rule before RM4 review round 1 was `d >= s`).
    # E4a: validator rule 6, "a re-seed hold at s = N was in force, but the primary's
    # oldest_lsn is M (> s + 1)".
    'hold_released_on_any_serve': (
        [(S, "                if self.holds[id] == Some(d) {",
             "                if self.holds[id].is_some() {")],
        ['--test', 'reseed', 'e4a_the_hold_survives'], False),
    # open_seeded keeps a log that predates the snapshot. E1: the replica says HELLO{old d},
    # is answered RESEED_REQUIRED again (rule 6: after the marker) and there is no .stale.
    # directory (rule 6: expected exactly one).
    'open_seeded_keeps_stale_log': (
        [(R, "        if wal.durable_lsn() >= s {", "        if wal.durable_lsn() >= s || s.0 > 0 {")],
        ['--test', 'reseed', 'e1_a_driven_reseed'], False),
    # The receiver sends no ERR(Poisoned). D: validator rule 7, "0 ERR(Poisoned) from the
    # replica between poison_armed and poison_done, expected exactly 1".
    'receiver_no_err_poisoned': (
        [(R, "        let code = if self.poisoned {\n            Some(ErrCode::Poisoned)",
             "        let code = if self.poisoned {\n            None")],
        ['--test', 'commit_failure', 'd_a_poisoned_replica'], False),
    # The receiver answers a RESEED_REQUIRED frame with a protocol error and re-joins. E1:
    # the replica never exits (INCONCLUSIVE step), and the triage validation FAILS rule 6:
    # "RESEED_REQUIRED N times before its re-seed was installed, expected at most 1".
    'receiver_rejoins_on_reseed_required': (
        [(R, "                return Err(ReplError::ReseedRequired {\n                    oldest: primary_oldest,\n                });",
             "                let _ = primary_oldest;\n                return Err(ReplError::Protocol(\"mutation: RESEED_REQUIRED\"));")],
        ['--test', 'reseed', 'e1_a_driven_reseed'], False),
    # ---- review round 1 (PR #78): two rows that ended INCONCLUSIVE must be FAIL ----
    # (the reviewer's rows d and i of m78.py)
    # The receiver reports a failed commit as a transport error and is not poisoned. D: FAIL,
    # "the replica's commit failed (shim marker: ...) but it did not exit as poisoned".
    'rx_failed_commit_not_poisoned': (
        [(R, "            Err(e) => {\n                self.poisoned = true;\n                return Err(ReplError::Wal(e));\n",
             "            Err(e) => {\n                return Err(ReplError::Io(io::Error::other(e.to_string())));\n")],
        ['--test', 'commit_failure', 'd_a_poisoned_replica'], False),
    # A HELLO below oldest is not answered RESEED_REQUIRED at the join. E1: FAIL, "the healed
    # replica said HELLO{d}, below oldest N, and was not answered RESEED_REQUIRED".
    'join_below_oldest_is_served': (
        [(S, "        if cursor < oldest {\n            return Answer::Reseed { oldest };\n        }\n",
             "        if cursor < oldest && false {\n            return Answer::Reseed { oldest };\n        }\n")],
        ['--test', 'reseed', 'e1_a_driven_reseed'], False),
    # Kickoff K reverted (m_k.py `none`): a recovering open reports durable_lsn without
    # syncing anything. A4: validator rule 1 ("... below incarnation 2's START.durable ...")
    # and rule 2.
    'k_reverted': (
        [(W, "        sync_recovered_log(dir, bases, &active)?;\n", "        let _ = sync_recovered_log;\n")],
        ['--test', 'lazyfs', 'a4_'], True),
}

def lazy_env():
    out = subprocess.run(['scripts/lazyfs-gate.sh', 'env'], capture_output=True, text=True, check=True).stdout
    return dict(re.findall(r'export (\w+)="([^"]*)"', out))

def main():
    for name, (eds, test, lazy) in M.items():
        if sys.argv[1:] and name not in sys.argv[1:]:
            continue
        orig = {}
        try:
            for f, a, b in eds:
                o = open(f).read(); orig.setdefault(f, o)
                assert o.count(a) == 1, (name, f, o.count(a))
                open(f, 'w').write(o.replace(a, b))
            tail = ['--', '--nocapture']
            env = dict(os.environ)
            if lazy:
                tail = ['--', '--ignored', '--test-threads=1', '--nocapture']
                env.update(lazy_env())
            r = subprocess.run(['cargo', 'test', '-p', 'open-wal-replica-harness'] + test[:2] + tail + test[2:],
                               capture_output=True, text=True, timeout=1800, env=env)
            out = r.stdout + r.stderr
            verdicts = re.findall(r"^run '([^']*)' seed \d+ => (\S+)", out, re.M)
            fails = sorted(set(re.findall(r'^  rule (\d): FAIL', out, re.M)))
            first = sorted(set(re.findall(r'^    - ([^\n]*)', out, re.M)))[:4]
            reasons = sorted(set(re.findall(r'^  reason: ([^\n]*)', out, re.M)))[:3]
            err = re.search(r'^error(\[|:)[^\n]*', out, re.M)
            print('###', name, 'rc', r.returncode, sorted(set(verdicts)), 'rules', fails, first, reasons,
                  err.group(0) if err else '', flush=True)
        finally:
            for f, o in orig.items():
                open(f, 'w').write(o)

if __name__ == '__main__':
    main()
