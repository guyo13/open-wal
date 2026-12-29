#!/usr/bin/env python3
"""Checked-in mutation rows: apply each deliberate bug, require its test to fail.

A row of `mutants/manifest.toml` is a bug (exact-string replacements), a command
and a substring of the failure that command must print. For every selected row
this script applies the bug in a git worktree of the revision under test (never
the caller's checkout), runs the command and classifies the outcome:

  CAUGHT             the command failed and its output holds the expected text
                     (every `expect` string and, if the row has `expect_any`,
                     at least one of those)
  SURVIVED           the command passed
  WRONG-FAILURE      the command failed (or timed out) without the expected
                     text; a mutant that does not compile lands here
  BROKEN             an `old` string is missing from its file, or not unique
  SKIPPED            a `requires` tag is not available on this machine
  UNEXPECTED-CAUGHT  a row marked `expected = "survives"` made its command fail

Before any mutant, every distinct command is run on the unmutated tree and must
pass. The exit status is 0 only if every selected row is CAUGHT, or is marked
`expected = "survives"` and SURVIVED (or was UNEXPECTED-CAUGHT, which is
reported), or was SKIPPED without --strict-requires.

Python 3.11+ standard library only. See mutants/README.md.
"""

import argparse
import concurrent.futures
import hashlib
import json
import os
import platform
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover
    sys.exit("run.py needs Python 3.11 or newer (tomllib)")

EXIT_OK = 0
EXIT_VERDICT = 1  # a row has a verdict that fails the run
EXIT_BASELINE = 2  # a command failed on the unmutated tree
EXIT_USAGE = 3  # bad manifest, bad arguments, git failure

CAUGHT = "CAUGHT"
SURVIVED = "SURVIVED"
WRONG = "WRONG-FAILURE"
BROKEN = "BROKEN"
SKIPPED = "SKIPPED"
UNEXPECTED = "UNEXPECTED-CAUGHT"

DEFAULT_TIMEOUT = 900
# Output that means "the mutant did not build". For a row that is expected to
# survive, such a failure says nothing about its tests.
COMPILE_ERROR_MARKS = ("error: could not compile", "error[E")
# Text an `expect` must not hold: it is printed by the toolchain or the C
# library, not by the test, and differs between versions (the Debug name of
# an `io::ErrorKind` for one errno changed between Rust releases). Keep the
# assertion's own words and the errno number instead.
UNSTABLE_EXPECT = (
    ("kind: ", "an io::ErrorKind Debug name depends on the Rust version; cut the text before it"),
    ("message: \"", "an OS error message depends on the C library; cut the text before it"),
    ("(os error ", "an OS error message depends on the C library; cut the text before it"),
)
ROW_KEYS = {
    "id", "origin", "description", "package", "command", "expect", "expect_any", "edit",
    "requires", "expected", "reason", "finding", "timeout", "env", "watch",
    "exclusive",
}


class ManifestError(Exception):
    pass


def die(msg, code=EXIT_USAGE):
    print(f"mutants: {msg}", file=sys.stderr)
    sys.exit(code)


def git(repo, *args, check=True):
    p = subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)}: {p.stderr.strip()}")
    return p


# --------------------------------------------------------------------------
# manifest


def parse_manifest(text, where="manifest"):
    try:
        doc = tomllib.loads(text)
    except tomllib.TOMLDecodeError as e:
        raise ManifestError(f"{where}: {e}") from e
    rows = doc.get("mutant", [])
    if not isinstance(rows, list):
        raise ManifestError(f"{where}: `mutant` must be an array of tables")
    seen = set()
    for i, r in enumerate(rows):
        rid = r.get("id")
        tag = f"{where}: row {i + 1} ({rid!r})"
        if not isinstance(rid, str) or not rid:
            raise ManifestError(f"{tag}: missing `id`")
        if rid in seen:
            raise ManifestError(f"{tag}: duplicate id")
        seen.add(rid)
        unknown = set(r) - ROW_KEYS
        if unknown:
            raise ManifestError(f"{tag}: unknown keys {sorted(unknown)}")
        for key in ("origin", "description", "package", "command"):
            if not isinstance(r.get(key), str) or not r[key].strip():
                raise ManifestError(f"{tag}: missing `{key}`")
        edits = r.get("edit")
        if not isinstance(edits, list) or not edits:
            raise ManifestError(f"{tag}: needs at least one [[mutant.edit]]")
        for e in edits:
            if set(e) != {"file", "old", "new"}:
                raise ManifestError(f"{tag}: an edit has exactly `file`, `old`, `new`")
            if not e["old"]:
                raise ManifestError(f"{tag}: empty `old`")
            if e["old"] == e["new"]:
                raise ManifestError(f"{tag}: `old` equals `new`")
            if os.path.isabs(e["file"]) or ".." in e["file"].split("/"):
                raise ManifestError(f"{tag}: `file` must be a path inside the repository")
        r.setdefault("expected", "caught")
        if r["expected"] not in ("caught", "survives"):
            raise ManifestError(f"{tag}: `expected` is \"caught\" or \"survives\"")
        exp = r.get("expect", [])
        if isinstance(exp, str):
            exp = [exp]
        if not isinstance(exp, list) or not all(isinstance(x, str) and x for x in exp):
            raise ManifestError(f"{tag}: `expect` is a non-empty string or a list of them")
        for x in exp:
            for bad, why in UNSTABLE_EXPECT:
                if bad in x:
                    raise ManifestError(f"{tag}: `expect` contains {bad!r}: {why}")
        r["expect"] = exp
        # `expect_any`: the row is caught by one of several checks, and which
        # one fires differs from run to run. One listed text must appear.
        any_of = r.setdefault("expect_any", [])
        if not isinstance(any_of, list) or not all(isinstance(x, str) and x for x in any_of):
            raise ManifestError(f"{tag}: `expect_any` is a list of non-empty strings")
        if len(any_of) == 1:
            raise ManifestError(f"{tag}: `expect_any` with one text is `expect`")
        if len(set(any_of)) != len(any_of):
            raise ManifestError(f"{tag}: `expect_any` lists a text twice")
        for x in any_of:
            for bad, why in UNSTABLE_EXPECT:
                if bad in x:
                    raise ManifestError(f"{tag}: `expect_any` contains {bad!r}: {why}")
        if r["expected"] == "caught" and not exp and not any_of:
            raise ManifestError(f"{tag}: a row that must be caught needs `expect` or `expect_any`")
        if r["expected"] == "survives" and not r.get("reason"):
            raise ManifestError(f"{tag}: `expected = \"survives\"` needs a `reason`")
        if r.get("finding") and r["expected"] != "survives":
            raise ManifestError(f"{tag}: `finding` goes with `expected = \"survives\"`")
        for key in ("requires", "watch"):
            v = r.setdefault(key, [])
            if not isinstance(v, list) or not all(isinstance(x, str) for x in v):
                raise ManifestError(f"{tag}: `{key}` is a list of strings")
        env = r.setdefault("env", {})
        if not isinstance(env, dict) or not all(isinstance(v, str) for v in env.values()):
            raise ManifestError(f"{tag}: `env` is a table of strings")
        if not isinstance(r.setdefault("timeout", DEFAULT_TIMEOUT), int):
            raise ManifestError(f"{tag}: `timeout` is a number of seconds")
    return rows


def row_fingerprint(r):
    keep = {k: r[k] for k in sorted(r) if k not in ("description", "origin", "reason")}
    return hashlib.sha256(json.dumps(keep, sort_keys=True).encode()).hexdigest()


# --------------------------------------------------------------------------
# requirements


def _strace_works():
    if not shutil.which("strace"):
        return False
    try:
        p = subprocess.run(["strace", "-f", "-o", os.devnull, "true"],
                           capture_output=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return p.returncode == 0


def _lazyfs_ready():
    tmp = os.environ.get("TMPDIR", "/tmp").rstrip("/")
    src = os.environ.get("LAZYFS_SRC", f"{tmp}/lazyfs-src")
    return os.access(f"{src}/lazyfs/build/lazyfs", os.X_OK) and os.path.exists("/dev/fuse")


def _nonroot_possible():
    return os.geteuid() != 0 or shutil.which("setpriv") is not None


def _cargo_fuzz_works():
    try:
        p = subprocess.run(["cargo", "+nightly", "fuzz", "--version"],
                           capture_output=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return p.returncode == 0


REQUIREMENTS = {
    # tag: (probe, what it means)
    "linux": (lambda: sys.platform.startswith("linux"), "a Linux host"),
    "macos": (lambda: sys.platform == "darwin", "a macOS host"),
    "strace": (_strace_works, "strace, and permission to trace a child"),
    "cc": (lambda: shutil.which("cc") is not None, "a C compiler (the LD_PRELOAD EIO shim)"),
    "lazyfs": (_lazyfs_ready, "LazyFS built by scripts/lazyfs-gate.sh build, and /dev/fuse"),
    "loom": (lambda: True, "nothing extra; the tag exists so that loom rows can be left out"),
    "non-root": (_nonroot_possible, "the test binaries run as a non-root user "
                 "(directly, or through setpriv when the runner is root)"),
    "root": (lambda: os.geteuid() == 0 and shutil.which("losetup") is not None,
             "the runner is root and has losetup (mount, mkfs, a loop device on a tmpfs)"),
    "cargo-fuzz": (_cargo_fuzz_works, "a nightly toolchain and cargo-fuzz"),
}


def requirement_status(without, forced):
    status = {}
    for tag, (probe, _) in REQUIREMENTS.items():
        if tag in without:
            status[tag] = False
        elif tag in forced:
            status[tag] = True
        else:
            status[tag] = bool(probe())
    return status


def host_triple():
    try:
        out = subprocess.run(["rustc", "-vV"], capture_output=True, text=True).stdout
    except OSError:
        return None
    for line in out.splitlines():
        if line.startswith("host:"):
            return line.split(":", 1)[1].strip()
    return None


# --------------------------------------------------------------------------
# selection


def changed_since(repo, rev, ref, rows, manifest_rel):
    """Rows to re-prove for a change `ref...rev`: a mutated file changed, a
    watched file changed, or the row itself is new or different."""
    p = git(repo, "diff", "--name-only", f"{ref}...{rev}", check=False)
    if p.returncode != 0:
        die(f"--changed-since: git diff {ref}...{rev} failed: {p.stderr.strip()}")
    changed = set(p.stdout.split())
    old_rows = {}
    if manifest_rel:
        base = git(repo, "merge-base", ref, rev, check=False).stdout.strip() or ref
        old = git(repo, "show", f"{base}:{manifest_rel}", check=False)
        if old.returncode == 0:
            try:
                old_rows = {r["id"]: row_fingerprint(r)
                            for r in parse_manifest(old.stdout, f"{manifest_rel} at {ref}")}
            except ManifestError:
                old_rows = {}

    def hit(path_or_dir):
        d = path_or_dir.rstrip("/") + "/"
        return path_or_dir in changed or any(c.startswith(d) for c in changed)

    picked = []
    for r in rows:
        why = None
        files = [e["file"] for e in r["edit"]]
        if any(f in changed for f in files):
            why = "a mutated file changed"
        elif any(hit(w) for w in r["watch"]):
            why = "a watched file changed"
        elif old_rows.get(r["id"]) != row_fingerprint(r):
            why = "the row is new or was edited"
        if why:
            r["_why"] = why
            picked.append(r)
    return picked


# --------------------------------------------------------------------------
# worktree slots


class Slot:
    def __init__(self, index, repo, sha, work, target_root):
        self.index = index
        self.path = os.path.join(work, f"slot-{index}")
        self.target = os.path.join(target_root, f"slot-{index}")
        os.makedirs(self.target, exist_ok=True)
        if os.path.isdir(os.path.join(self.path, ".git")) or os.path.isfile(
                os.path.join(self.path, ".git")):
            p = git(self.path, "checkout", "--quiet", "--detach", "--force", sha, check=False)
            if p.returncode != 0:
                shutil.rmtree(self.path, ignore_errors=True)
        if not os.path.exists(self.path):
            git(repo, "worktree", "prune")
            git(repo, "worktree", "add", "--quiet", "--detach", "--force", self.path, sha)
        self.restore()
        # Scripts that look for binaries under <repo>/target find the slot's
        # own target directory.
        link = os.path.join(self.path, "target")
        if os.path.islink(link):
            os.unlink(link)
        elif os.path.isdir(link):
            shutil.rmtree(link)
        os.symlink(self.target, link)

    def restore(self):
        git(self.path, "checkout", "--quiet", "--force", "HEAD", "--", ".")
        git(self.path, "clean", "-fdq", "-e", "/target")
        dirty = git(self.path, "status", "--porcelain", "--untracked-files=no").stdout.strip()
        if dirty:
            raise RuntimeError(f"slot {self.path} is not clean after restore:\n{dirty}")

    def apply(self, row):
        """Returns None, or the reason the row is BROKEN. Edits apply in order;
        each `old` must occur exactly once in the file as the earlier edits of
        the same row left it."""
        staged = {}
        for n, e in enumerate(row["edit"], 1):
            path = os.path.join(self.path, e["file"])
            if e["file"] not in staged:
                try:
                    with open(path, encoding="utf-8") as f:
                        staged[e["file"]] = f.read()
                except OSError as err:
                    return f"edit {n}: cannot read {e['file']}: {err.strerror}"
            count = staged[e["file"]].count(e["old"])
            if count != 1:
                return (f"edit {n}: `old` occurs {count} times in {e['file']} "
                        f"(must be exactly 1): {e['old'].strip().splitlines()[0][:70]!r}")
            staged[e["file"]] = staged[e["file"]].replace(e["old"], e["new"])
        for rel, text in staged.items():
            with open(os.path.join(self.path, rel), "w", encoding="utf-8") as f:
                f.write(text)
        return None


def run_command(slot, row, cfg, log_path):
    env = dict(os.environ)
    env.update({
        "CARGO_TARGET_DIR": slot.target,
        "CARGO_TERM_COLOR": "never",
        "MUTANTS_SLOT": slot.path,
        "MUTANTS_ROW": row.get("id", "baseline"),
    })
    if "non-root" in row["requires"] and os.geteuid() == 0 and cfg["triple"]:
        # cargo runs every test binary through this prefix.
        var = "CARGO_TARGET_" + cfg["triple"].upper().replace("-", "_") + "_RUNNER"
        env[var] = "setpriv --reuid 65534 --regid 65534 --clear-groups"
    env.update(row["env"])
    start = time.monotonic()
    timed_out = False
    with open(log_path, "wb") as log:
        proc = subprocess.Popen(["bash", "-c", row["command"]], cwd=slot.path, env=env,
                                stdout=log, stderr=subprocess.STDOUT,
                                stdin=subprocess.DEVNULL, start_new_session=True)
        try:
            rc = proc.wait(timeout=row["timeout"])
        except subprocess.TimeoutExpired:
            timed_out = True
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            rc = proc.wait()
    with open(log_path, encoding="utf-8", errors="replace") as f:
        out = f.read()
    return rc, timed_out, out, time.monotonic() - start


def command_key(row):
    return (row["command"], tuple(sorted(row["env"].items())), "non-root" in row["requires"])


def classify(row, rc, timed_out, out):
    if rc == 0 and not timed_out:
        return SURVIVED, "the command passed"
    how = f"timed out after {row['timeout']} s" if timed_out else f"exit status {rc}"
    if row["expected"] == "survives" and not row["expect"] and not row["expect_any"]:
        if any(m in out for m in COMPILE_ERROR_MARKS):
            return WRONG, f"{how}: the mutant does not compile"
        return UNEXPECTED, how
    missing = [x for x in row["expect"] if x not in out]
    if missing:
        return WRONG, f"{how}; expected text not in the output: {missing[0][:90]!r}"
    if row["expect_any"]:
        hit = [x for x in row["expect_any"] if x in out]
        if not hit:
            return WRONG, (f"{how}; none of the {len(row['expect_any'])} `expect_any` texts "
                           f"is in the output")
        how += f"; matched {hit[0][:70]!r}"
    return (UNEXPECTED if row["expected"] == "survives" else CAUGHT), how


def row_passes(row, verdict, strict_requires):
    if verdict == SKIPPED:
        return not strict_requires
    if row["expected"] == "survives":
        return verdict in (SURVIVED, UNEXPECTED)
    return verdict == CAUGHT


# --------------------------------------------------------------------------
# reporting


def tail(text, n=40):
    lines = text.rstrip().splitlines()
    return "\n".join(lines[-n:])


def label(row, verdict):
    if verdict == SURVIVED and row["expected"] == "survives":
        return "SURVIVED (finding)" if row.get("finding") else "SURVIVED (accepted)"
    return verdict


def print_table(results, out=sys.stdout):
    w = max([len(r["id"]) for r in results] + [2])
    for r in results:
        print(f"{r['label']:<20} {r['id']:<{w}}  {r['seconds']:6.1f}s  {r['detail']}", file=out)


def summary_counts(results):
    counts = {}
    for r in results:
        counts[r["label"]] = counts.get(r["label"], 0) + 1
    return counts


def write_summary(path, results, header):
    lines = [f"### Mutation rows: {header}", "",
             "| Verdict | Row | Origin | Seconds | Detail |", "|---|---|---|---|---|"]
    for r in results:
        detail = r["detail"].replace("|", "\\|")
        lines.append(f"| {r['label']} | `{r['id']}` | {r['origin']} | {r['seconds']:.0f} | {detail} |")
    lines.append("")
    lines.append(", ".join(f"{k}: {v}" for k, v in sorted(summary_counts(results).items())))
    with open(path, "a", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


# --------------------------------------------------------------------------
# main


def parse_args(argv):
    ap = argparse.ArgumentParser(
        description="Apply each checked-in mutation and require its test to fail.")
    ap.add_argument("--repo", help="repository to test (default: the one holding the current directory)")
    ap.add_argument("--manifest", help="manifest file (default: <repo>/mutants/manifest.toml)")
    ap.add_argument("--rev", default="HEAD", help="revision the worktrees check out (default: HEAD)")
    ap.add_argument("--only", help="comma-separated row ids")
    ap.add_argument("--origin", help="rows whose origin is one of these comma-separated tags")
    ap.add_argument("--tag", help="rows that require one of these comma-separated tags")
    ap.add_argument("--skip-tag", help="leave out rows that require one of these comma-separated tags "
                                       "(they are not selected, so not reported as SKIPPED)")
    ap.add_argument("--changed-since", metavar="REF",
                    help="rows to re-prove for REF...rev: a mutated or watched file changed, "
                         "or the row is new or edited")
    ap.add_argument("--shard", metavar="K/N", help="of the selected rows, run every N-th, starting at the K-th")
    ap.add_argument("--list", action="store_true", help="print the selected rows and exit")
    ap.add_argument("--jobs", type=int, default=1, help="rows run at once, one worktree each (default 1)")
    ap.add_argument("--strict-requires", action="store_true", help="a SKIPPED row fails the run")
    ap.add_argument("--without", default="", help="comma-separated requirement tags to treat as unavailable")
    ap.add_argument("--with", dest="forced", default="", help="comma-separated requirement tags to treat as available")
    ap.add_argument("--work-dir", help="worktrees, target directories and logs (default: a per-repository "
                                       "directory under $TMPDIR; kept between runs)")
    ap.add_argument("--target-dir", help="root of the cargo target directories (default: <work-dir>/target)")
    ap.add_argument("--json", metavar="FILE", help="write the verdicts as JSON")
    ap.add_argument("--summary", metavar="FILE", help="append a Markdown table (e.g. $GITHUB_STEP_SUMMARY)")
    return ap.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    cwd_top = git(os.getcwd(), "rev-parse", "--show-toplevel", check=False).stdout.strip()
    repo = os.path.abspath(args.repo) if args.repo else cwd_top
    if not repo:
        die("not inside a git repository (use --repo)")
    manifest = args.manifest or os.path.join(repo, "mutants", "manifest.toml")
    try:
        with open(manifest, encoding="utf-8") as f:
            rows = parse_manifest(f.read(), manifest)
    except OSError as e:
        die(f"cannot read {manifest}: {e.strerror}")
    except ManifestError as e:
        die(str(e))
    sha = git(repo, "rev-parse", "--verify", f"{args.rev}^{{commit}}", check=False).stdout.strip()
    if not sha:
        die(f"unknown revision {args.rev}")

    by_id = {r["id"]: r for r in rows}
    selected = rows
    if args.only:
        ids = [x for x in args.only.split(",") if x]
        missing = [x for x in ids if x not in by_id]
        if missing:
            die(f"--only: no such row: {', '.join(missing)}")
        selected = [r for r in selected if r["id"] in ids]
    if args.origin:
        tags = set(args.origin.split(","))
        selected = [r for r in selected if r["origin"] in tags]
    if args.tag:
        want = set(args.tag.split(","))
        selected = [r for r in selected if want & set(r["requires"])]
    if args.skip_tag:
        drop = set(args.skip_tag.split(","))
        selected = [r for r in selected if not drop & set(r["requires"])]
    if args.changed_since:
        rel = os.path.relpath(os.path.abspath(manifest), repo)
        selected = changed_since(repo, sha, args.changed_since, selected,
                                 None if rel.startswith("..") else rel)
    if args.shard:
        try:
            k, n = (int(x) for x in args.shard.split("/"))
            assert 1 <= k <= n
        except (ValueError, AssertionError):
            die("--shard takes K/N with 1 <= K <= N")
        selected = [r for i, r in enumerate(selected) if i % n == k - 1]

    unknown_tags = sorted({t for r in rows for t in r["requires"]} - set(REQUIREMENTS))
    if unknown_tags:
        die(f"unknown `requires` tag(s): {', '.join(unknown_tags)} "
            f"(known: {', '.join(sorted(REQUIREMENTS))})")
    status = requirement_status(set(filter(None, args.without.split(","))),
                                set(filter(None, args.forced.split(","))))

    if args.list:
        for r in selected:
            miss = [t for t in r["requires"] if not status[t]]
            note = f"  [would be SKIPPED: needs {', '.join(miss)}]" if miss else ""
            why = f"  ({r['_why']})" if "_why" in r else ""
            print(f"{r['id']}  [{r['origin']}]  {r['expected']}{why}{note}\n    {r['description']}\n    $ {r['command']}")
        print(f"{len(selected)} row(s) selected of {len(rows)}")
        return EXIT_OK
    if not selected:
        print("mutants: no row selected; nothing to do")
        return EXIT_OK

    work = args.work_dir or os.path.join(
        tempfile.gettempdir(), "mutants-" + hashlib.sha256(repo.encode()).hexdigest()[:12])
    work = os.path.abspath(work)
    target_root = os.path.abspath(args.target_dir) if args.target_dir else os.path.join(work, "target")
    logs = os.path.join(work, "logs")
    os.makedirs(logs, exist_ok=True)
    cfg = {"triple": host_triple()}

    results = {}
    runnable = []
    for r in selected:
        miss = [t for t in r["requires"] if not status[t]]
        if miss:
            results[r["id"]] = dict(verdict=SKIPPED, seconds=0.0,
                                    detail="needs " + ", ".join(miss))
        else:
            runnable.append(r)

    jobs = max(1, min(args.jobs, len(runnable) or 1))
    try:
        slots = [Slot(i, repo, sha, work, target_root) for i in range(jobs)]
    except RuntimeError as e:
        die(str(e))
    free = list(reversed(slots))
    pool_lock = threading.Lock()
    exclusive_locks = {}

    def with_slot(fn):
        with pool_lock:
            slot = free.pop()
        try:
            return fn(slot)
        finally:
            with pool_lock:
                free.append(slot)

    def exclusive(row):
        key = row.get("exclusive")
        if not key:
            return threading.Lock()  # a private lock: no contention
        with pool_lock:
            return exclusive_locks.setdefault(key, threading.Lock())

    print(f"mutants: {len(selected)} row(s) selected, {len(runnable)} to run, "
          f"{len(selected) - len(runnable)} skipped by requirement; revision {sha[:12]}; "
          f"work directory {work}", flush=True)

    # ---- baseline: every distinct command passes on the unmutated tree
    baseline = {}
    for r in runnable:
        baseline.setdefault(command_key(r), r)
    failed_baseline = []

    def run_baseline(item):
        n, row = item
        probe = dict(row, id=f"baseline-{n}")

        def go(slot):
            with exclusive(row):
                slot.restore()
                return run_command(slot, probe, cfg, os.path.join(logs, f"baseline-{n}.log"))
        rc, timed_out, out, secs = with_slot(go)
        ok = rc == 0 and not timed_out
        print(f"baseline {'ok  ' if ok else 'FAIL'} {secs:6.1f}s  $ {row['command']}", flush=True)
        if not ok:
            failed_baseline.append((row, rc, timed_out, out))

    with concurrent.futures.ThreadPoolExecutor(jobs) as ex:
        list(ex.map(run_baseline, enumerate(baseline.values(), 1)))
    if failed_baseline:
        for row, rc, timed_out, out in failed_baseline:
            how = "timed out" if timed_out else f"exit status {rc}"
            print(f"\nmutants: BASELINE FAILED ({how}) on the unmutated tree:\n  $ {row['command']}\n"
                  f"{tail(out)}", file=sys.stderr)
        print("\nmutants: no mutant was run. A red baseline is never a caught mutant.",
              file=sys.stderr)
        return EXIT_BASELINE

    # ---- mutants
    def run_row(row):
        def go(slot):
            with exclusive(row):
                slot.restore()
                broken = slot.apply(row)
                if broken:
                    return dict(verdict=BROKEN, seconds=0.0, detail=broken)
                log_path = os.path.join(logs, f"{row['id']}.log")
                try:
                    rc, timed_out, out, secs = run_command(slot, row, cfg, log_path)
                finally:
                    slot.restore()
                verdict, detail = classify(row, rc, timed_out, out)
                return dict(verdict=verdict, seconds=secs, detail=detail, log=log_path,
                            tail=tail(out, 25))
        res = with_slot(go)
        print(f"{label(row, res['verdict']):<20} {row['id']}  {res['seconds']:.1f}s  {res['detail']}",
              flush=True)
        return row["id"], res

    with concurrent.futures.ThreadPoolExecutor(jobs) as ex:
        for rid, res in ex.map(run_row, runnable):
            results[rid] = res

    # ---- report
    table = []
    for r in selected:
        res = results[r["id"]]
        detail = res["detail"]
        if r["expected"] == "survives" and res["verdict"] in (SURVIVED, UNEXPECTED):
            detail += f" [recorded survivor: {r['reason']}]"
        table.append(dict(id=r["id"], origin=r["origin"], verdict=res["verdict"],
                          label=label(r, res["verdict"]), seconds=res["seconds"], detail=detail,
                          ok=row_passes(r, res["verdict"], args.strict_requires),
                          command=r["command"], log=res.get("log")))
    print("\n== verdicts ==")
    print_table(table)
    counts = summary_counts(table)
    print("\n" + ", ".join(f"{k}: {v}" for k, v in sorted(counts.items())))
    bad = [t for t in table if not t["ok"]]
    for t in bad:
        res = results[t["id"]]
        if res["verdict"] in (WRONG, SURVIVED) and "tail" in res:
            print(f"\n--- {t['id']}: {t['label']} ({t['detail']})\n  $ {t['command']}\n{res['tail']}",
                  file=sys.stderr)
    for t in table:
        if t["verdict"] == UNEXPECTED:
            print(f"\nmutants: NOTE: {t['id']} is recorded as a survivor but its command now fails. "
                  f"If a test now catches it, change the row to `expected = \"caught\"` with an "
                  f"`expect` text.", file=sys.stderr)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump({"revision": sha, "host": platform.platform(), "requirements": status,
                       "counts": counts, "rows": table}, f, indent=1)
    if args.summary:
        write_summary(args.summary, table, f"{len(table)} row(s) at {sha[:12]}")
    if bad:
        print(f"\nmutants: {len(bad)} row(s) fail the run: " + ", ".join(t["id"] for t in bad),
              file=sys.stderr)
        return EXIT_VERDICT
    print("\nmutants: every selected row has an accepted verdict.")
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
