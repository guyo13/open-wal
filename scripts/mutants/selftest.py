#!/usr/bin/env python3
"""Self-tests of scripts/mutants/run.py.

Each test builds a tiny git repository (one shell "test" over one data file),
writes a manifest for it and runs run.py on it as a subprocess. No cargo, no
network; a few seconds in all.

    python3 scripts/mutants/selftest.py [-v]
"""

import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest

RUN = os.path.join(os.path.dirname(os.path.abspath(__file__)), "run.py")

CHECK_SH = """\
#!/usr/bin/env bash
# The project's "test": limit.txt must hold 10, and greeting.txt must say hello.
set -u
[ "$(cat limit.txt)" = "10" ] || { echo "limit check failed: the limit must be 10, got $(cat limit.txt)"; exit 1; }
grep -q '^hello$' greeting.txt || { echo "greeting check failed: no hello line"; exit 1; }
echo "all checks passed"
"""

ROW_CAUGHT = """
[[mutant]]
id = "caught"
origin = "selftest"
description = "the limit is 11"
package = "demo"
command = "bash check.sh"
expect = "the limit must be 10, got 11"
[[mutant.edit]]
file = "limit.txt"
old = "10"
new = "11"
"""

ROW_SURVIVES = """
[[mutant]]
id = "survives"
origin = "selftest"
description = "a change that no check looks at"
package = "demo"
command = "bash check.sh"
expect = "never printed"
[[mutant.edit]]
file = "unchecked.txt"
old = "anything"
new = "something else"
"""

ROW_MISSING_ANCHOR = """
[[mutant]]
id = "missing-anchor"
origin = "selftest"
description = "the anchor text is gone"
package = "demo"
command = "bash check.sh"
expect = "the limit must be 10"
[[mutant.edit]]
file = "limit.txt"
old = "ninety-nine"
new = "11"
"""

ROW_AMBIGUOUS_ANCHOR = """
[[mutant]]
id = "ambiguous-anchor"
origin = "selftest"
description = "the anchor text occurs twice"
package = "demo"
command = "bash check.sh"
expect = "greeting check failed"
[[mutant.edit]]
file = "greeting.txt"
old = "hello"
new = "goodbye"
"""

ROW_WRONG_MESSAGE = """
[[mutant]]
id = "wrong-message"
origin = "selftest"
description = "fails, but with another check's message"
package = "demo"
command = "bash check.sh"
expect = "greeting check failed"
[[mutant.edit]]
file = "limit.txt"
old = "10"
new = "11"
"""

ROW_ACCEPTED_SURVIVOR = """
[[mutant]]
id = "accepted-survivor"
origin = "selftest"
description = "a recorded survivor"
package = "demo"
command = "bash check.sh"
expected = "survives"
reason = "nothing reads unchecked.txt"
[[mutant.edit]]
file = "unchecked.txt"
old = "anything"
new = "something else"
"""

ROW_SURVIVOR_NOW_CAUGHT = """
[[mutant]]
id = "survivor-now-caught"
origin = "selftest"
description = "recorded as a survivor, but a check fails"
package = "demo"
command = "bash check.sh"
expected = "survives"
reason = "recorded before the limit check existed"
finding = true
[[mutant.edit]]
file = "limit.txt"
old = "10"
new = "11"
"""

ROW_NEEDS_MACOS = """
[[mutant]]
id = "needs-macos"
origin = "selftest-env"
description = "needs an environment"
package = "demo"
command = "bash check.sh"
expect = "the limit must be 10"
requires = ["macos"]
[[mutant.edit]]
file = "limit.txt"
old = "10"
new = "11"
"""

ROW_TWO_EDITS = """
[[mutant]]
id = "two-edits"
origin = "selftest"
description = "the second edit's anchor only exists after the first"
package = "demo"
command = "bash check.sh"
expect = "got 12"
[[mutant.edit]]
file = "limit.txt"
old = "10"
new = "11"
[[mutant.edit]]
file = "limit.txt"
old = "11"
new = "12"
"""

ROW_ANY_OF = """
[[mutant]]
id = "any-of"
origin = "selftest"
description = "caught by one of two checks; which one is not fixed"
package = "demo"
command = "bash check.sh"
expect = "check failed"
expect_any = ["greeting check failed: no hello line", "the limit must be 10, got 11"]
[[mutant.edit]]
file = "limit.txt"
old = "10"
new = "11"
"""

ROW_TIMEOUT = """
[[mutant]]
id = "hangs"
origin = "selftest"
description = "the command never returns under the mutant"
package = "demo"
command = "if [ \\"$(cat limit.txt)\\" = 11 ]; then sleep 60; fi; bash check.sh"
expect = "the limit must be 10"
timeout = 2
[[mutant.edit]]
file = "limit.txt"
old = "10"
new = "11"
"""


def sh(cwd, *args):
    subprocess.run(args, cwd=cwd, check=True, capture_output=True)


class RunnerTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="mutants-selftest-")
        self.tmp = self._tmp.name
        self.repo = os.path.join(self.tmp, "repo")
        os.makedirs(self.repo)
        self.write("check.sh", CHECK_SH)
        self.write("limit.txt", "10\n")
        self.write("greeting.txt", "hello\nhello\n")
        self.write("unchecked.txt", "anything\n")
        sh(self.repo, "git", "init", "-q", "-b", "main")
        sh(self.repo, "git", "config", "user.email", "selftest@example.invalid")
        sh(self.repo, "git", "config", "user.name", "selftest")
        sh(self.repo, "git", "config", "commit.gpgsign", "false")
        self.commit("initial")

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, rel, text):
        path = os.path.join(self.repo, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)

    def commit(self, msg):
        sh(self.repo, "git", "add", "-A")
        sh(self.repo, "git", "commit", "-q", "-m", msg)

    def run_rows(self, *rows, args=(), manifest_text=None):
        text = manifest_text if manifest_text is not None else "\n".join(rows)
        self.write("mutants/manifest.toml", text)
        out_json = os.path.join(self.tmp, "out.json")
        if os.path.exists(out_json):
            os.unlink(out_json)
        p = subprocess.run(
            [sys.executable, RUN, "--repo", self.repo, "--work-dir", os.path.join(self.tmp, "work"),
             "--json", out_json, *args],
            capture_output=True, text=True, cwd=self.tmp)
        verdicts = {}
        if os.path.exists(out_json):
            with open(out_json, encoding="utf-8") as f:
                verdicts = {r["id"]: r for r in json.load(f)["rows"]}
        return p, verdicts

    # ---- the four verdicts of the kickoff, one row each

    def test_caught(self):
        p, v = self.run_rows(ROW_CAUGHT)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(v["caught"]["verdict"], "CAUGHT")

    def test_survived_fails_the_run(self):
        p, v = self.run_rows(ROW_SURVIVES)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual(v["survives"]["verdict"], "SURVIVED")

    def test_missing_anchor_is_broken(self):
        p, v = self.run_rows(ROW_MISSING_ANCHOR)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual(v["missing-anchor"]["verdict"], "BROKEN")
        self.assertIn("occurs 0 times", v["missing-anchor"]["detail"])

    def test_ambiguous_anchor_is_broken(self):
        p, v = self.run_rows(ROW_AMBIGUOUS_ANCHOR)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual(v["ambiguous-anchor"]["verdict"], "BROKEN")
        self.assertIn("occurs 2 times", v["ambiguous-anchor"]["detail"])

    def test_wrong_message_is_a_wrong_failure(self):
        p, v = self.run_rows(ROW_WRONG_MESSAGE)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual(v["wrong-message"]["verdict"], "WRONG-FAILURE")

    def test_expect_any_needs_one_listed_text(self):
        p, v = self.run_rows(ROW_ANY_OF)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(v["any-of"]["verdict"], "CAUGHT")
        self.assertIn("matched 'the limit must be 10, got 11'", v["any-of"]["detail"])
        # The command fails and prints the generic `expect` text, but none of
        # the listed failures: not the evidence the row records.
        other = ROW_ANY_OF.replace('"the limit must be 10, got 11"]', '"the limit must be 10, got 12"]')
        p, v = self.run_rows(other)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual(v["any-of"]["verdict"], "WRONG-FAILURE")
        self.assertIn("none of the 2 `expect_any` texts", v["any-of"]["detail"])
        # `expect` still has to hold as well.
        both = ROW_ANY_OF.replace('expect = "check failed"', 'expect = "never printed"')
        p, v = self.run_rows(both)
        self.assertEqual(v["any-of"]["verdict"], "WRONG-FAILURE")
        # `expect_any` alone is enough for a row that must be caught.
        alone = ROW_ANY_OF.replace('expect = "check failed"\n', "")
        p, v = self.run_rows(alone)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(v["any-of"]["verdict"], "CAUGHT")

    # ---- the rest of the contract

    def test_one_bad_row_fails_a_run_of_good_rows(self):
        p, v = self.run_rows(ROW_CAUGHT, ROW_TWO_EDITS, ROW_SURVIVES)
        self.assertEqual(p.returncode, 1)
        self.assertEqual([v[i]["verdict"] for i in ("caught", "two-edits", "survives")],
                         ["CAUGHT", "CAUGHT", "SURVIVED"])

    def test_accepted_survivor_passes(self):
        p, v = self.run_rows(ROW_ACCEPTED_SURVIVOR)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(v["accepted-survivor"]["verdict"], "SURVIVED")
        self.assertEqual(v["accepted-survivor"]["label"], "SURVIVED (accepted)")

    def test_survivor_that_is_now_caught_is_reported_and_passes(self):
        p, v = self.run_rows(ROW_SURVIVOR_NOW_CAUGHT)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(v["survivor-now-caught"]["verdict"], "UNEXPECTED-CAUGHT")
        self.assertIn("recorded as a survivor but its command now fails", p.stderr)

    def test_requirement_skips_and_strict_fails(self):
        p, v = self.run_rows(ROW_CAUGHT, ROW_NEEDS_MACOS, args=["--without", "macos"])
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(v["needs-macos"]["verdict"], "SKIPPED")
        self.assertEqual(v["caught"]["verdict"], "CAUGHT")
        p, v = self.run_rows(ROW_CAUGHT, ROW_NEEDS_MACOS,
                             args=["--without", "macos", "--strict-requires"])
        self.assertEqual(p.returncode, 1)
        self.assertEqual(v["needs-macos"]["verdict"], "SKIPPED")

    def test_timeout_is_a_failure_of_the_command(self):
        p, v = self.run_rows(ROW_TIMEOUT)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual(v["hangs"]["verdict"], "WRONG-FAILURE")
        self.assertIn("timed out", v["hangs"]["detail"])

    def test_red_baseline_runs_no_mutant(self):
        self.write("limit.txt", "7\n")
        self.commit("break the baseline")
        p, v = self.run_rows(ROW_CAUGHT)
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn("BASELINE FAILED", p.stderr)
        self.assertEqual(v, {})

    def test_the_callers_checkout_is_never_touched(self):
        # An uncommitted change in the caller's tree: it must survive the run,
        # and the mutants must be applied to the committed revision.
        self.write("unchecked.txt", "an uncommitted local edit\n")
        p, v = self.run_rows(ROW_CAUGHT, ROW_ACCEPTED_SURVIVOR)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        with open(os.path.join(self.repo, "unchecked.txt"), encoding="utf-8") as f:
            self.assertEqual(f.read(), "an uncommitted local edit\n")
        with open(os.path.join(self.repo, "limit.txt"), encoding="utf-8") as f:
            self.assertEqual(f.read(), "10\n")

    def test_selection_only_origin_shard_list(self):
        p, v = self.run_rows(ROW_CAUGHT, ROW_SURVIVES, ROW_NEEDS_MACOS, args=["--only", "caught"])
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(list(v), ["caught"])
        p, v = self.run_rows(ROW_CAUGHT, ROW_SURVIVES, ROW_NEEDS_MACOS,
                             args=["--origin", "selftest-env", "--without", "macos"])
        self.assertEqual(list(v), ["needs-macos"])
        p, v = self.run_rows(ROW_CAUGHT, ROW_TWO_EDITS, ROW_ACCEPTED_SURVIVOR, args=["--shard", "2/2"])
        self.assertEqual(list(v), ["two-edits"])
        p, v = self.run_rows(ROW_CAUGHT, ROW_SURVIVES, args=["--list"])
        self.assertEqual(p.returncode, 0)
        self.assertIn("2 row(s) selected of 2", p.stdout)
        self.assertEqual(v, {})
        p, v = self.run_rows(ROW_CAUGHT, args=["--only", "no-such-row"])
        self.assertEqual(p.returncode, 3)
        p, v = self.run_rows(ROW_CAUGHT, ROW_NEEDS_MACOS, args=["--tag", "macos", "--with", "macos"])
        self.assertEqual(list(v), ["needs-macos"])
        self.assertEqual(v["needs-macos"]["verdict"], "CAUGHT")
        p, v = self.run_rows(ROW_CAUGHT, ROW_NEEDS_MACOS,
                             args=["--skip-tag", "macos", "--without", "macos", "--strict-requires"])
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(list(v), ["caught"])

    def test_changed_since(self):
        self.write("mutants/manifest.toml", "\n".join([ROW_CAUGHT, ROW_ACCEPTED_SURVIVOR]))
        self.commit("manifest")
        sh(self.repo, "git", "branch", "base")
        # Nothing changed: nothing selected.
        p, v = self.run_rows(ROW_CAUGHT, ROW_ACCEPTED_SURVIVOR, args=["--changed-since", "base"])
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("no row selected", p.stdout)
        # A mutated file changed (in a way that keeps the anchor): its row only.
        self.write("unchecked.txt", "anything\nand a new line\n")
        self.commit("touch a mutated file")
        p, v = self.run_rows(ROW_CAUGHT, ROW_ACCEPTED_SURVIVOR, args=["--changed-since", "base"])
        self.assertEqual(list(v), ["accepted-survivor"])
        # A new row is selected because it is new; a watched path selects too.
        watched = ROW_CAUGHT.replace('expect =', 'watch = ["check.sh"]\nexpect =')
        self.write("check.sh", CHECK_SH + "# a comment\n")
        self.write("mutants/manifest.toml", "\n".join([watched, ROW_ACCEPTED_SURVIVOR, ROW_TWO_EDITS]))
        self.commit("touch the watched test, add a row")
        p, v = self.run_rows(args=["--changed-since", "base"],
                             manifest_text="\n".join([watched, ROW_ACCEPTED_SURVIVOR, ROW_TWO_EDITS]))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(sorted(v), ["accepted-survivor", "caught", "two-edits"])

    def test_jobs_gives_the_same_verdicts(self):
        rows = [ROW_CAUGHT, ROW_TWO_EDITS, ROW_ACCEPTED_SURVIVOR, ROW_WRONG_MESSAGE, ROW_MISSING_ANCHOR]
        p, v = self.run_rows(*rows, args=["--jobs", "3"])
        self.assertEqual(p.returncode, 1)
        self.assertEqual({k: r["verdict"] for k, r in v.items()},
                         {"caught": "CAUGHT", "two-edits": "CAUGHT", "accepted-survivor": "SURVIVED",
                          "wrong-message": "WRONG-FAILURE", "missing-anchor": "BROKEN"})

    def test_bad_manifests_are_refused(self):
        cases = {
            "duplicate id": ROW_CAUGHT + ROW_CAUGHT,
            "needs `expect`": ROW_CAUGHT.replace('expect = "the limit must be 10, got 11"\n', ""),
            "needs a `reason`": ROW_ACCEPTED_SURVIVOR.replace('reason = "nothing reads unchecked.txt"\n', ""),
            "unknown keys": ROW_CAUGHT.replace('package = "demo"', 'package = "demo"\nexpcet = "x"'),
            "unknown `requires` tag": ROW_NEEDS_MACOS.replace('"macos"', '"a-quantum-computer"'),
            "inside the repository": ROW_CAUGHT.replace('file = "limit.txt"', 'file = "../limit.txt"'),
            "io::ErrorKind Debug name": ROW_CAUGHT.replace(
                'expect = "the limit must be 10, got 11"',
                'expect = "got Err(Io(Os { code: 5, kind: InputOutputError"'),
            "OS error message": ROW_CAUGHT.replace(
                'expect = "the limit must be 10, got 11"',
                'expect = ["the limit", "Input/output error (os error 5)"]'),
            "`expect_any` with one text": ROW_ANY_OF.replace(
                '"greeting check failed: no hello line", ', ""),
            "`expect_any` lists a text twice": ROW_ANY_OF.replace(
                '"greeting check failed: no hello line"', '"the limit must be 10, got 11"'),
            "`expect_any` contains": ROW_ANY_OF.replace(
                '"greeting check failed: no hello line"', '"failed (os error 5)"'),
        }
        for want, text in cases.items():
            with self.subTest(want):
                p, v = self.run_rows(manifest_text=textwrap.dedent(text))
                self.assertEqual(p.returncode, 3, p.stdout + p.stderr)
                self.assertIn(want, p.stderr)


if __name__ == "__main__":
    unittest.main()
