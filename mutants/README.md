# Mutation rows

A mutation row is a deliberate bug plus the test that must fail under it. This
project shows a test is meaningful by applying such a bug and watching the test
fail (spec §14.0.3). The rows in [`manifest.toml`](manifest.toml) keep that
evidence in the repository, and CI re-proves it: if a test is later weakened so
that it no longer sees the bug, the row turns red.

The rows are hand-written, design-level bugs ("release on capture", "the bound
is `last_lsn`", "zero only a window"). Nothing here generates mutants.

## Running

```sh
python3 scripts/mutants/run.py                       # every row this machine can run
python3 scripts/mutants/run.py --list                # what would run, and what would be skipped
python3 scripts/mutants/run.py --only o-f5-no-bound,n-report-never
python3 scripts/mutants/run.py --origin kickoff-O
python3 scripts/mutants/run.py --changed-since origin/main
python3 scripts/mutants/selftest.py                  # the runner's own tests (no cargo)
```

Python 3.11 or newer, standard library only.

The runner never edits your checkout. It checks out the revision under test
(`--rev`, default `HEAD`: **committed** state, not your working tree) into one
git worktree per job under a work directory, applies a row there, runs the
row's command, and restores the worktree. The manifest itself is read from your
working tree. The work directory (default: a per-repository directory under
`$TMPDIR`; `--work-dir` to choose) is kept between runs so that cargo only
rebuilds what a mutant changed; delete it, then `git worktree prune`, to start
clean. Each row's full output is in `<work-dir>/logs/<id>.log`.

Before any mutant, every distinct command of the selected rows runs on the
unmutated tree and must pass. If one fails the run stops with exit status 2 and
no mutant is applied: a red baseline is never read as a caught mutant.

Other options: `--jobs N` (rows in parallel, one worktree and one cargo target
directory each), `--shard K/N`, `--without TAG,...` / `--with TAG,...` (override
the detection of a requirement), `--strict-requires`, `--json FILE`,
`--summary FILE` (Markdown, for `$GITHUB_STEP_SUMMARY`), `--target-dir`,
`--tag TAG,...` (only rows that require one of the tags) and `--skip-tag TAG,...`
(leave such rows out of the selection).

## Verdicts

| Verdict | Meaning | Fails the run |
|---|---|---|
| `CAUGHT` | the command failed and its output contains every `expect` string (and, for a row with `expect_any`, at least one of those) | no |
| `SURVIVED` | the command passed under the mutant | yes |
| `WRONG-FAILURE` | the command failed, or timed out, without the expected text. A mutant that does not compile lands here | yes |
| `BROKEN` | an `old` string is not in its file, or occurs more than once | yes |
| `SKIPPED` | a `requires` tag is not available on this machine. Never counted as caught | only with `--strict-requires` |
| `SURVIVED (accepted)` | a row marked `expected = "survives"` survived, as recorded | no |
| `SURVIVED (finding)` | the same, for a row that also has `finding = true`: it was caught when it was recorded and is not caught today | no |
| `UNEXPECTED-CAUGHT` | a row marked `expected = "survives"` made its command fail. Reported; see below | no |

Exit status: 0 when no row fails the run, 1 when one does, 2 for a failed
baseline, 3 for a bad manifest or bad arguments.

"The command failed" alone is not `CAUGHT`. A mutant that is caught by an
unrelated test, or that breaks the build, is not the evidence the row records.

## A row

```toml
[[mutant]]
id = "o-f5-no-bound"                 # unique; used by --only and as the log name
origin = "kickoff-O"                 # the PR or kickoff the row comes from; used by --origin
description = "The reader has no durable bound: it yields records above durable_lsn."
package = "open-wal"                 # the package the mutated code belongs to
command = "scripts/m8/fsync-fault.sh"   # run with `bash -c` in the worktree root; must fail
expect = "O2a: reader_from must yield exactly the durable records"
requires = ["cc"]                    # optional; see "Requirements"
watch = ["tests/fsync_fault_gate.rs"]   # optional; see "--changed-since"
timeout = 900                        # optional, seconds (default 900)

[[mutant.edit]]
file = "src/reader.rs"
old = '''if lsn > self.bound {'''
new = '''if false && lsn > self.bound {'''
```

- **`edit`**: one or more exact-string replacements, applied in order. Each
  `old` must occur **exactly once** in its file as the earlier edits of the same
  row left it. Use TOML literal strings (`'''…'''`): nothing in them is escaped.
  A newline right after the opening `'''` is dropped by TOML; every other
  character, including the final newline, is part of the string.
- **`command`**: a shell command. A cargo test filter, a loom run, or one of the
  scripts under `scripts/`. Keep it as narrow as the evidence: the test binary
  (and filter) that the row names, not the whole suite.
- **`expect`**: a string, or a list of strings that must all appear in the
  command's output. Choose the text of the assertion that states the broken
  rule, not a generic line such as `test result: FAILED`.
  Do not include text the toolchain or the C library prints: an `io::ErrorKind`
  name (`kind: …`) or an OS error message differs between Rust and libc
  versions. Keep the assertion's words and the errno number (`code: 5,`). The
  runner refuses a manifest whose `expect` contains `kind: `, `message: "` or
  `(os error `.
- **`expect_any`**: optional list of two or more strings, **one** of which must
  appear (in addition to every `expect` string). For a bug that several checks
  of one test catch, where the check that fires first differs from run to run
  (the replica model harness: its threads and sockets decide which breach is
  seen first). List the text of every check observed, not a prefix they share:
  a failure with none of the listed texts is `WRONG-FAILURE`. Derive the list
  by running the row many times (the rows that have one were run 20 times
  each); when a run later fails with a new text, read it before adding it.
- **`env`**: optional table of environment variables for the command.
- **`exclusive`**: optional name. Rows with the same name never run at the same
  time under `--jobs` (a shared mount point, a fixed port).
- **`expected = "survives"`** with a **`reason`**: a recorded survivor. The row
  documents a bug that no test catches, and why that is accepted (an equivalent
  mutant, an unreachable errno, a property only another environment can see).
  `expect` is optional on such a row. If its command starts to fail the verdict
  is `UNEXPECTED-CAUGHT`: check that a test now catches it, then change the row
  to a normal one with an `expect` text.
- **`finding = true`** (only with `expected = "survives"`): the row was caught
  when it was recorded and survives today. It is a defect in the tests, kept
  visible until a test is added.

The runner sets `CARGO_TARGET_DIR` (one per worktree, also reachable as
`<worktree>/target`), `MUTANTS_SLOT` (the worktree) and `MUTANTS_ROW`. A command
that needs other compiler flags should use its own target directory, as the
loom rows do: `RUSTFLAGS='--cfg loom' CARGO_TARGET_DIR="$CARGO_TARGET_DIR/loom" cargo test …`.

## Requirements

| Tag | Available when | Used by |
|---|---|---|
| `linux`, `macos` | the host is that system | rows whose test is compiled for one system only |
| `strace` | `strace` is installed and may trace a child | the syscall-presence scripts under `scripts/m8/` and `scripts/replica/` |
| `cc` | a C compiler is installed | rows that go through the `LD_PRELOAD` EIO shim (`scripts/m8/fsync-fault.sh`, `scripts/replica/poisoned-primary.sh`) |
| `lazyfs` | LazyFS is built where `scripts/lazyfs-gate.sh build` puts it (`$LAZYFS_SRC`) and `/dev/fuse` exists | the power-loss rows |
| `loom` | always; the tag exists so that `--without loom` can leave the loom rows out | the ring and slot rows |
| `non-root` | the runner is not root, or it is root and `setpriv` exists (the test binaries are then run as uid 65534) | rows whose test needs a directory it cannot open |
| `root` | the runner is root and `losetup` exists | rows judged by `scripts/m8/f1-reopen.sh` (mount, mkfs, a loop device on a tmpfs) |
| `cargo-fuzz` | `cargo +nightly fuzz --version` works | rows judged by a fuzz target of `crates/open-wal-replica/fuzz` replaying its committed seeds and corpus (`-runs=0`: no exploration, the same inputs every time) |

A row whose requirement is missing is `SKIPPED` and printed as such. It proves
nothing on that machine.

The `root` and `cargo-fuzz` rows are not run by CI (the workflow leaves them
out with `--skip-tag`): run them on a machine that has the requirement, as
`python3 scripts/mutants/run.py --tag root,cargo-fuzz`. The `root` rows share
mount points and carry `exclusive = "f1-reopen"`.

LazyFS rows run their test through `scripts/mutants/with-lazyfs.sh <command>`
(mount, run, unmount) or through `scripts/lazyfs-torn.sh run`, and carry
`exclusive = "lazyfs"` because the mount point is shared. The harness rows
carry `exclusive = "harness"`: their tests are timing-sensitive.

## Adding a row

1. Write the bug as the smallest exact-string replacement that expresses it.
   Prefer an anchor that includes the line that matters, so that an unrelated
   edit nearby does not break the row.
2. Name the one command that must fail, and copy a distinctive part of the
   failure it prints into `expect`.
3. Commit, then run `python3 scripts/mutants/run.py --only <id>` and see
   `CAUGHT`. (The runner tests committed state; the manifest is read from the
   working tree, so the row itself need not be committed yet, but the code and
   tests it refers to must be.)
4. If the bug survives and that is acceptable, say why in `reason` and mark the
   row `expected = "survives"`. If it should be caught, the missing test is the
   work to do; do not record it as accepted.

A PR that adds a test for a specific bug should add the row in the same PR.

## When a row turns red

- **`BROKEN`**: the code moved. Whoever moved it re-derives the row: express the
  same design-level bug against the new code, run it, and see `CAUGHT` by the
  same test. Do not delete the row to get a green build. If the bug can no
  longer be written (the code path is gone), remove the row and say so in the PR.
- **`SURVIVED`**: the test no longer sees the bug. Either the test was weakened
  (restore it) or the row's command no longer reaches the code (fix the row and
  say why). Never loosen `expect`, and never edit the test so that the row
  passes without the test catching the bug.
- **`WRONG-FAILURE`**: the command fails for another reason. Often an assertion
  message was reworded (update `expect`), or the mutant no longer compiles
  (re-derive it).

## `--changed-since REF`

Selects the rows a change must re-prove, comparing `REF...rev`:

- a file the row mutates changed, or
- a path in the row's `watch` list changed (the test file, or a script, that the
  row's command depends on: this is what notices a weakened test), or
- the row is new in the manifest, or any of its fields other than `description`,
  `origin` and `reason` changed.

## CI

`.github/workflows/mutants.yml`:

- **nightly and on demand**: every row the hosted runner supports, in up to four
  shards, plus one job for the rows that need LazyFS (it builds LazyFS the way
  `lazyfs.yml` does).
- **pull requests**: `--changed-since` the base branch, so a PR that touches a
  mutated file, a watched test, or the manifest re-proves the rows concerned.
- **the runner's self-tests** on every run.

The jobs pass `--strict-requires`: a row the runner cannot execute fails its job
instead of being skipped quietly. A pull request that selects no row runs only
the selection job and the self-tests.

Cost, measured on a warm 4-CPU machine with every requirement available: all
355 rows take about 25 minutes serially (18 minutes of mutant runs, 7 minutes
of baseline). The 316 rows that CI's shards run (no LazyFS, `root` or
`cargo-fuzz`) take 13 minutes of mutant time. Most rows take under 2 seconds,
because a mutant recompiles one crate and runs one test; the multi-process
harness rows take 20 to 60 seconds each, a LazyFS torn-write row about 40. The
largest per-file set, `src/wal.rs` (146 rows), takes 5 minutes of mutant time.

## History

The rows were seeded from the reviewer and implementer scripts in
[`docs/mutation-rows/seed/`](../docs/mutation-rows/README.md) (issue #58). Those
scripts are kept as the historical record; the manifest is what CI runs.
The reviewer scripts for #75, #76, #78 and #80 (`m75.py`, `m76.py`, `m78.py`,
`m80.py`) were ported from the designer branch `claude/epic-hopper-2jb32q`,
where they are kept.
