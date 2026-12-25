# Kickoff J: `open-wal-replica` RM7b (power loss, failed commits, replica poison, a driven re-seed)

**STATUS: READY (refreshed 2026-12-25 against main f190a8a)**

RM7a built the multi-process harness (`crates/open-wal-replica-harness`, spec §15.8.1). RM7b
uses it for the faults RM7a could not produce: **power loss** (LazyFS), a **failed
`fdatasync`**, a **poisoned replica**, and a **re-seed driven from outside**. It finishes
§15.5.

**Base:** `origin/main` at `f190a8a` or later. This file is on the designer branch
`claude/epic-hopper-2jb32q` and not on `main`: copy it into your branch unchanged.

**Prerequisites, all on `main` at `f190a8a` (check; if one is missing, stop and say so):**
- kickoff K (#67): a recovering `open` syncs every retained segment and the directory before
  it reports `durable_lsn` (WAL spec §8.1 step 5). Cell A4 fails without it.
- F2 (#72): a recovering `open` zeroes the active segment's tail and may report
  `TailState::StaleBytesCleared`.
- #73: `WalError::FsyncFailed(io::Error)`; a `Reader` stops at the `durable_lsn` of its
  creation; an incomplete highest segment is renamed to `<name>.wal.discarded` (not
  unlinked), or is fatal if a non-zero byte follows its header; every `open` fsyncs the
  directory's parent.

## Read first
1. `crates/open-wal-replica/CLAUDE.md`, root `CLAUDE.md` (prime directives; the hard rules on
   fsync discipline; the entries on LazyFS, the EIO shim, verdicts and anti-vacuity).
2. `docs/replica_design_v1.md` §4, §10, §11, §15.5, §15.8 and §15.8.1.
3. `docs/kickoff_i_replica_rm7a.md` and the harness as merged:
   `crates/open-wal-replica-harness/` (its `README.md` first).
4. LazyFS tooling: `scripts/lazyfs-gate.sh`, `tests/lazyfs_gate.rs` (`clear_cache`, its log
   barrier, the single `write(2)` of the FIFO command), `.github/workflows/lazyfs.yml`.
5. `tests/fault/eio_preload.c` (the model for the new shim; do not change it).
6. `docs/mutation-rows/` (on `main`): you add one file and one README line.

## Environment
- LazyFS needs FUSE. Use `scripts/lazyfs-gate.sh deps|build|mount|unmount|env` as
  subcommands (the script cannot be sourced). The spdlog workaround for agent sandboxes is in
  root `CLAUDE.md` (the Spec v7 status entry).
- **`LAZYFS_WORK` / `TMPDIR` must not contain the characters `-o`:** LazyFS then ignores its
  `--config-path` and the mount dies with a `toml::parse` error. Use a directory from
  `mktemp -d /tmp/lzt.XXXXXX`. An agent scratch directory under a path like `...-open-wal...`
  does not work.
- `scripts/lazyfs-gate.sh mount` and `unmount` run `pkill -x lazyfs`. Do not run them while
  another LazyFS mount on the machine is in use.
- **If you cannot run LazyFS, stop and report it.** CI's FUSE job is evidence only for what
  its log shows ran.
- `clear-cache` is **global to the mount**: at most one node's WAL directory is on the mount
  in any run; every other node and **every ledger, status, control, marker and proxy file**
  is on the ordinary filesystem; LazyFS runs are serial (`--test-threads=1`), one mount, a
  fresh subdirectory per cell (`<mount>/<cell>-<pid>/<node>`; the WAL directory is never the
  mount root, because every `open` fsyncs the directory's parent).
- **A power cut** is: SIGKILL the node, **reap it**, `lazyfs::clear-cache`, wait for the log
  barrier. `clear-cache` reverts every file to its last synced content; **torn writes are
  not modelled**.
- **No `Wal::open` between a death and its power cut.** Since kickoff K an `open` makes
  everything in the page cache durable. The driver and the validator must not open a WAL
  directory on the mount between a node's death and the `clear-cache` of that cut, and a
  process-crash step (A4) must not be followed by any open other than the node's own
  restart. The driver's INCONCLUSIVE triage runs the validator: on a LazyFS cell it runs
  `clear-cache` first if the node on the mount died without one.

## Measured on `main` at `f190a8a` (designer's prototype, 2026-12-25; do not re-derive, do re-check)
- The RM7a suite passes unchanged (33 tests, 106 s wall here).
- The node binaries run with their WAL directory on a LazyFS mount with no change (LazyFS
  has no `fallocate`; the WAL's zero-fill fallback covers it). Primary on the mount and
  replica on the mount each passed a 2,000-record run in under 3 s.
- `fdatasync` calls on `.wal` files, traced with a preload shim (4 KiB segments):
  - cold start: one on the first segment (its creation), then one per commit;
  - a split batch: three (old segment data, new segment creation, new segment data);
  - **a reopen: one per retained segment before the first commit** (kickoff K). A count
    that starts at process start is therefore shifted by the number of segments on disk.
- The replica's segment files have the same base LSNs as the primary's (records pack
  greedily whatever the commit grouping), as long as both wrote the same incarnation history.
- A power cut inside a roll leaves the new segment with length 0; the next `open` renames it
  to `<name>.wal.discarded` and the file stays in the directory for good.
- A replica whose commit fails prints `poisoned: WAL handle is poisoned ...` (no errno); the
  primary prints `commit: fsync failed; ...: Input/output error (os error 5)`.
- Prototype results for the cells below (seed 5, 4 KiB segments, 8-record batches): A1
  recovered `first - 1` = 16; A2 recovered the split LSN 28 for both targets; C1 28; C2 32
  (data target) and 28 (creation target); 30 random power cuts took 6.5 s with 23 lossy.

## Harness changes needed first

### The preload shim (one new C file in the harness crate; `tests/fault/` at the root is untouched)
- It wraps libc `fdatasync` only. On Linux the WAL's data syncs go through it; directory
  fsyncs are raw syscalls and are not seen.
- It considers only fds whose `/proc/self/fd/<fd>` link ends in `.wal` (the primary's ledger
  is synced with `fdatasync` too and must not count). It keeps a per-process count per file
  name and a global count.
- Environment: `RM7B_SHIM=<mode>@<target>`, `RM7B_MARKER=<path>`.
- Modes: `hold` (write the marker, then block forever **without** syncing), `eio` (write the
  marker, return `EIO` without syncing), `delay:<ms>` (sleep, then sync). `hold` and `eio`
  fire once per process.
- Targets:
  - `path:<file name>:<k>`: the k-th `fdatasync` of this process on that segment file. For a
    segment created by this process, `k = 1` is its creation sync and `k = 2` its first data
    sync. For a segment that existed when the process started, `k = 1` is the open-time sync.
  - `all` (for `delay` only): every `.wal` sync except each file's first in this process, so
    that a reopen of a log with many segments is not slowed by the open-time syncs.
- **The 2026-12-02 targets `nth`, `rolled-data` and `create` are dropped.** `rolled-data`
  ("a path's second sync") also matched the first commit after a cold start and after every
  reopen; `create` ("a path's first sync") matched every open-time sync.
- The marker is written by tmp + rename and reports the mode, the file name, the per-file
  count and the global count. Every cell that uses the shim asserts on the marker's content.
- A shim-armed node is always started on a **fresh directory**; every restart in a cell is
  without the shim unless the cell says otherwise.
- Compiled with `cc` by the tests or the script; no `cc` is HARNESS-ERROR.

### Layout is computed by execution
A cell that needs "the batch that splits" derives the segment bases by writing the same
payloads (`payload::fill(seed, incarnation, lsn, ..)`, same batch size, same `WalConfig`)
through a real `Wal` in a scratch directory and listing the file names. Do not re-implement
the WAL's fit rule. With second base `B`: the batch `first..=last` with `first < B <= last`
splits, its split LSN is `B - 1`, the data target is `path:<name of B>:2` and the creation
target is `path:<name of B>:1`. If `first == B` (an empty-prefix roll) pick another seed at
authoring time; at run time that case is INCONCLUSIVE. The layout depends on the incarnation
history (payloads are a function of the incarnation).

### Node binaries
- `repl_primary`:
  - `--announce-commits`: a status line `committing first=<a> last=<b>` before each `commit`.
  - `commit_err` gains `durable=<d>`; the `start` line gains `tail=<TailState>`.
  - `--start-idle`: no append until the control line `resume`.
  - Control file: **append-only lines consumed in order**, each acknowledged by a status
    line. Commands: `quiesce`, `resume`, `reseed <replica id>` (calls
    `begin_reseed(&wal, id, wal.durable_lsn())`; status `reseed id=<i> s=<s>` or
    `reseed_err ...`), `end_reseed <replica id>` (status `end_reseed id=<i>`). The driver
    still deletes the file at every primary start.
  - Negative-control flags: `--inject-on-commit-after-failed-commit` (N8),
    `--inject-no-reseed-hold` (N9). Test code in the binary, as N1's flag is.
- `repl_replica`: `--installed <s>` (passed to `open_seeded`).

### Driver
- A per-replica WAL directory override (the primary has one) and a per-node environment
  that can differ per start and per replica (today `replica_env` is shared by all replicas).
- `power_cut(node)`: kill, reap, drain that node's links, `clear-cache`, barrier. It asserts
  the node's directory is on the mount.
- **Driver marker lines in a proxy file** go through a new `FaultProxy` method, after a
  drain, so that the file has one writer. New kinds, each added to the validator's reader
  (it rejects unknown kinds): `powercut recovered=<c>`, `poison_armed`, `poison_done`,
  `reseed_installed s=<s>`.
- **A node that fails to start after a power cut is not a HARNESS-ERROR.** Today
  `start_primary` / `start_replica` map an exit at start to HARNESS-ERROR. In an RM7b cell a
  recovery that fails after a cut is the bug being looked for: run the validator and report
  FAIL (rule 1 or rule 2, "recovery failed").
- `Cluster::new` removes only the run's root. A WAL directory on the mount is the cell's to
  create fresh and to remove.

### LazyFS precondition, once per LazyFS run (N11)
On the mount: a write without `fdatasync` is gone after `clear-cache`; a synced write
survives; the node directory is on the FUSE mount (`statfs` type or `/proc/self/mountinfo`).
Otherwise every LazyFS cell is HARNESS-ERROR. Each power cut also checks that the LazyFS log
barrier advanced.

## Validator changes
- **Rule 1 gains:** `START.durable` never decreases from one incarnation to the next (what
  `open` reported durable stays durable; WAL §8.1 step 5).
- **Rule 3 with `powercut` markers:** every `HELLO.d`, ACK and heartbeat value before marker
  *i* is `<= recovered_i`; values after the last marker are checked against the final
  recovered value. (Checked only against the final value, an early ACK is hidden once the
  replica converges.)
- **Rule 6 for a replica the run says was re-seeded at `s`** (`reseeded_at` in the input;
  `base` is no longer a constant). Sessions before the `reseed_installed` marker belong to
  `<dir>.stale.0`, sessions after it to `<dir>`:
  - at most one `RESEED_REQUIRED` before the marker (or in the whole file when the run never
    reached the marker), none after it;
  - exactly one `.stale.` directory; the new log's `base == s + 1`;
  - rule 2 on both logs; rule 3 before the marker against the set-aside log's `durable_lsn`,
    after it against the new log's;
  - for a run that says a hold was in force at the end: the primary's `oldest_lsn <= s + 1`.
- **Rule 7 gains (it is the existing wire rule; its "no replica `ERR` anywhere else" clause
  stays):** exactly one replica to primary `ERR(Poisoned)` between a `poison_armed` line and
  the next `poison_done` line; none anywhere else. If the proxy shows the primary closed that
  session before the error, the driver reports INCONCLUSIVE.
- Existing harness tests may be edited only to add a new field of `Input` / `ReplicaInput` /
  `ClusterConfig` with its neutral value. No assertion changes.

## A. Power loss on the primary (the §15.5 headline)
The primary's WAL directory is on the mount. Replicas keep running: they are other machines.
After **every** death of the node on the mount, `clear-cache` runs before that node starts
again, except in A4's first step. All A cells use `--announce-commits`.

- **A1, a commit in flight.** Shim `hold@path:<first segment>:<k>`, `k >= 2`, on a fresh
  directory, a batch that does not split. Replicas `Streaming` (observed). Marker, power
  cut, restart without the shim, heal, quiesce, validate.
  Anti-vacuity: the marker names the first segment with count `k`; the next incarnation's
  `START.durable == first - 1` of the last announced batch; no proxy file shows a value
  `>= first` before the restart.
- **A2, a split batch in flight.** Data target on the computed split:
  `START.durable ==` the split LSN, with `first <= d < last`. Creation target, once:
  the same LSN, **and** the directory holds `<name of B>.wal.discarded` after the restart
  (evidence that the cut landed between the file's creation and its first sync).
- **A3, random.** 30 seeded power cuts under load, batch interval 0, shim `delay:5@all`,
  small segments, checkpoints on. One validation at the end, after one more `clear-cache`
  following the final stop. Count **lossy** cuts (`START.durable` < the last announced
  `last`); fewer than 10 of 30 is INCONCLUSIVE. Report how many cuts left a zero-length new
  segment.
- **A4, process crash, restart, then power loss (kickoff K at the replication level).**
  Hold as in A1; SIGKILL only (no `clear-cache`, no driver open); restart with
  `--start-idle`: `START.durable` now includes the held batch; wait for an ACK `>= last` in
  a proxy file; power-cut the primary; restart; `resume`; heal, quiesce, validate.
  - **The idle restart is what makes this cell able to fail.** With the workload running,
    the next commit's `fdatasync` on the same segment makes the recovered tail durable
    whether or not `open` synced it (measured: with kickoff K reverted the cell PASSES with
    the workload on and FAILS with it off).
  - Expected on `main`: the `START` after the cut is `>= last`. With K reverted: rule 1
    (`START.durable` decreased) and rule 2.
  - The empty-prefix-roll variant of the 2026-12-02 draft is dropped: the WAL's own K1b
    (`tests/lazyfs_recovered_tail.rs`) covers it.

## B. Power loss on a replica
The replica's WAL directory is on the mount; the primary's is not. One replica is enough for
B1; the shim's environment goes to that replica only.
- **The marker.** After each replica power cut and before its restart: the **driver** opens
  the replica directory (after the `clear-cache`), reads the recovered `durable_lsn` = `c`,
  closes it, and appends `powercut recovered=<c>`. Log the open's `tail_state` in the
  evidence.
- **B1, deterministic.** Shim `hold@path:<first segment>:<k>`, `k >= 2`, and once more on
  the data target of the second segment (the replica's segment names equal the primary's).
  Anti-vacuity: the marker; the replica's status `last=` before the cut is above the
  recovered `durable_lsn`. The receiver is single-threaded, so nothing can be acked while it
  is held. The cell restarts the replica, converges and validates **quiesced**, so that
  only the marker clause of rule 3 can catch an early ACK.
- **B2, random.** 30 seeded replica power cuts while streaming and 30 while catching up
  (phases observed as in RM7a), `delay:5@all`, with the same lossy-cut count and
  INCONCLUSIVE rule (lossy: status `last=` before the cut above `recovered`).

## C. A failed `fdatasync` on the primary (split-batch commit failure)
- **C1 (LazyFS).** Shim `eio`, data target on a computed split. Expect: exit code "commit
  failed"; `os error 5` in the primary's log (`FsyncFailed` carries the errno since #73); no
  `BATCH` line for that batch; `commit_err durable=` equals the split LSN. `clear-cache`.
  Restart without the shim: `START.durable ==` the split LSN; quiesce; validate. No proxy
  file shows a value inside the batch before the restart. Run the creation target too
  (same LSN, and a `.wal.discarded` file).
- **C2 (per PR, no LazyFS).** The same without `clear-cache`. Data target: the failed
  segment's records are in the page cache and are recovered, so `START.durable == last`.
  Creation target: `START.durable ==` the split LSN (the records were never written). Both
  must PASS.

## D. A poisoned replica
Shim `eio@path:<first segment>:<k>`, `k >= 2`, on a replica started on a fresh directory.
The driver appends `poison_armed` before that start and `poison_done` after it reaped the
exit. Expect: one `ERR(Poisoned)`, exit code "poisoned"; restarted without the shim the
replica is served again and converges (rule 5).
- Without a power cut the failed batch is in the page cache and the restart recovers it
  (measured: last ACK 16, `HELLO.d` 24 after the restart). That is correct.
- One more cell with the replica on LazyFS and a `clear-cache` after its exit, using the
  `powercut recovered=` marker (measured: `HELLO.d` 16).

## E. A driven re-seed
- **E1, the flow.** `max_lag: Some(m)`, the replica not pinned, checkpoints on. Partition it
  until status shows `oldest > acked + 1`; heal; it is answered `RESEED_REQUIRED` and exits
  with its "told to re-seed" code. `reseed`; read `s`. **Before starting it again:** wait
  for another replica's ACK `>= s` plus two segments of records, **then** for two more
  checkpoints (else INCONCLUSIVE). That is what makes the hold matter. Append
  `reseed_installed s=<s>`; start with `--installed s`; `HELLO{s}`; served; converges.
- **E2, primary restart mid re-seed.** SIGKILL the primary after the status line
  `reseed id= s=`; restart it (the hold is gone, R7); wait for two checkpoint attempts of
  the new incarnation (else INCONCLUSIVE); then start the replica with `--installed s`. It
  must be served: an unseen replica pins the bound at 0. No second `RESEED_REQUIRED`.
- **E3, crash states of the replica's re-seed start.** Constructed: before a start with
  `--installed s`, the driver itself renames the directory to `.stale.0` and leaves the WAL
  directory (a) missing, (b) holding only `LOCK`, (c) holding a zero-length `.wal`. Each
  must converge with exactly one `.stale.` directory; in (c) a `.wal.discarded` file remains
  (prototype: all three cold-start at `s + 1`). Plus 20 seeded SIGKILLs between the start
  and the first ACK, each trial from a fresh old log, reporting which state each kill left.
- **E4a, the hold survives joins of the old incarnation.** Replica `Streaming`; `reseed`;
  keep the workload and checkpoints running. In this order: cut its link and see, in the
  proxy file, a later session with `HELLO.d != s` answered `SERVING`; wait until every
  replica's proxy shows an ACK `>= s` plus two segments; wait for two more checkpoints (else
  INCONCLUSIVE). Stop and validate with "hold in force": `oldest_lsn <= s + 1`. In a
  continuation run: `end_reseed`, then status shows `oldest > s + 1` (phase evidence only).
- **E4b, release by `HELLO{s}`.** SIGTERM the replica and read its recovered `durable_lsn`
  `d`; wait for the primary's durable `> d`; `reseed` (so `d < s`); start with
  `--installed s` (set-aside); `HELLO{s}`; then status shows `oldest > s + 1`. If the
  deadline passes while status shows every replica acked `>= s` plus two segments and two
  more checkpoints ran, the cell is FAIL (the hold was not released), not INCONCLUSIVE.

## Negative controls (each must FAIL; the table, with messages, goes in the PR)
| # | Mis-build | Cell | Must fail |
|---|---|---|---|
| N6 | `repl_primary --inject-release-on-capture` | A1; cut only after a proxy value `>= first` (deadline: INCONCLUSIVE); **validate without restarting the primary** | rule 2: `durable_r >` the primary's recovered `durable_lsn`. Also run it with the `clear-cache` skipped and show it PASSES: that is the proof the cut is what is tested |
| N7 | feature `inject_ack_before_commit` (its own build, as N2) | B1 in full (restart, converge, quiesced validation) | rule 3, on the `powercut recovered=` marker |
| N8 | `repl_primary --inject-on-commit-after-failed-commit`: on a commit error call `on_commit(wal.last_lsn())`, then block at a hold point `after_failed_commit` | C1, replicas `Streaming` at the failure (else INCONCLUSIVE); wait for a replica's ACK above the split LSN; power cut; validate without a restart | rule 2 |
| N9 | `repl_primary --inject-no-reseed-hold`: `reseed` reports `s` without calling `begin_reseed` | E1 (its waits are the same); anti-vacuity: status shows `oldest > s + 1` before the start, else INCONCLUSIVE | rule 6: `RESEED_REQUIRED` after the marker |
| N10 | validator sanity, hand-made: a set-aside log with a flipped byte; a pre-marker proxy value above the set-aside log's durable LSN; `base != s + 1`; a pre-`powercut` value above `recovered`; a decreasing `START.durable`; an `ERR(Poisoned)` with no `poison_armed`; two after one | `repl_validate` tests | rules 2, 3, 6, 3, 1, 7, 7 |
| N11 | LazyFS precondition: the node directory on an ordinary filesystem | the precondition check | HARNESS-ERROR, not PASS |

Prototype results: N6 failed rule 2 (replicas 24, primary 16); N7's mis-build acked 29 to 33
against a recovered 28; N8 failed rule 2 (replicas 32, primary 28).

Library and WAL mutation rows to show as well (apply, run the named cell, revert; add them
as `docs/mutation-rows/seed/m_rm7b.py` with a README line):
- hold released on any Serve (E4a: rule 6, hold in force);
- `open_seeded` keeps a stale log (E1: a second `RESEED_REQUIRED`, no `.stale.` directory);
- the receiver sends no `ERR(Poisoned)` (D: rule 7);
- the receiver answers a `RESEED_REQUIRED` frame with a protocol error and re-joins (E1:
  more than one `RESEED_REQUIRED` before the marker, found by the triage, FAIL);
- **kickoff K reverted** (`python3 docs/mutation-rows/seed/m_k.py none`; A4). Only the
  `none` row of that file still applies after #73; do not repair the others.

**Not claimed; list these in §15.5:** torn writes and stale tails (the WAL's own
`scripts/lazyfs-torn.sh`; under `clear-cache` a recovering `open` should always report a
`Clean` tail, so report any other value you see); a failed directory fsync (a raw syscall
the shim cannot see); rename / set-aside and `.wal.discarded` durability under power loss
(LazyFS does not model metadata); both nodes losing power together; a failed `write` as the
cause of poison; a power cut during a re-seed; a real kernel's page state after a failed
sync (the shim returns `EIO` without calling the kernel; WAL audit F1); a catch-up above
`released` on a poisoned primary (RM3's T8b covers it in-process; since #73 a `Reader` also
stops at `durable_lsn` by construction).

## Where it runs, and how long
- **Per PR, hosted runner, no FUSE** (the existing harness job): C2, D, E1 to E4b, N9, N10.
  Budget: at most 90 s added to the suite (106 s today); report the measured time.
- **The FUSE job** (`lazyfs.yml`, blocking): N11, A1 to A4, B1, B2, C1, D on LazyFS, N6, N7
  (its own build), N8, through `scripts/replica/harness-lazyfs.sh`, which calls
  `scripts/lazyfs-gate.sh build|mount|unmount` and `eval "$(scripts/lazyfs-gate.sh env)"`.
  Expected test time: under 3 minutes (deterministic cells take about 1 s each, A3 about
  7 s, B2 the longest), plus the N7 build and a cold LazyFS build. Add
  `crates/open-wal-replica/**`, `crates/open-wal-replica-harness/**` and
  `scripts/replica/**` to that workflow's `paths`, and raise its timeout to 40 minutes.
  The script fails unless every LazyFS test name appears as `ok` in the output (as the K1
  check in `lazyfs-gate.sh` does); a run without the mount environment prints
  "NOT EXERCISED" and fails.
- **Scheduled** (`replica-harness.yml`, a second job with FUSE; nightly and dispatch; not
  per PR): A3 and B2 with `RM7B_CUTS` (default 300) on consecutive seeds; uploads the
  evidence and, on a non-PASS, the directories.

## Guardrails
- Root `src/` and `crates/open-wal-replica/src/` untouched.
- Existing tests untouched (one exception: the neutral-field edits named under "Validator
  changes"). RM7a's cells and rules keep passing unchanged except where this kickoff
  extends a rule.
- **Do not edit the "Project status" section of the root `CLAUDE.md`.** The designer
  maintains that ledger. Put what you would have written there in the PR description. You
  may edit `crates/open-wal-replica/CLAUDE.md` (a status entry).
- No sleeps as synchronization; a missed deadline is INCONCLUSIVE; a real bug is FAIL.
- A flaky cell is a harness bug: run each new test file 10 times (LazyFS files 5 times)
  before pushing; report every non-PASS.
- If a cell shows a defect in the WAL or the replica crate, stop and report it with the
  directories. Do not fix `src/` and do not weaken the cell.

## Docs
- Spec §15.5 (what is now covered, cell by cell; the "not claimed" list), §15.8.1 (the shim
  and its targets, the control lines, the marker lines, the changed rules, where each cell
  runs), §14 (RM7b, kickoff J).
- `crates/open-wal-replica/CLAUDE.md` status entry; the harness `README.md`.

## Before pushing, run
The harness suite three times and the N2 / N7 builds; `scripts/replica/harness-lazyfs.sh all`
(report its output); `cargo test -p open-wal-replica`; root `cargo test`; clippy and fmt for
all three crates; MSRV check for the harness; `shellcheck` on new scripts; `actionlint` on
changed workflows if available, else say so.

## Definition of done
A to E green with every anti-vacuity condition observed; N6 to N11 and the five mutation
rows shown with their messages; spec and status updated. Open a PR against `main` titled
"open-wal-replica RM7b: power loss, failed commits, replica poison, driven re-seed (§15.5)".
Report CI only after observing it, including the FUSE job's log lines that show the LazyFS
cells ran. The designer reviews against the diff; the owner merges.

## Changes since the 2026-12-02 draft
Checked against `main` at `f190a8a` with a prototype shim and prototype cells on a LazyFS
mount (designer's scratch worktree; nothing from it is in the repository).
1. **Shim targets replaced.** `nth` / `rolled-data` / `create` were defined on sync counts.
   Since kickoff K a reopen issues one sync per retained segment, and even on a fresh
   directory "a path's second sync" is the first commit. Now `path:<file name>:<k>`.
2. **A4 could not fail as drafted.** With the workload running after the restart, K
   reverted passes. Now the restart is idle (`--start-idle`, `resume`). The empty-prefix
   variant is dropped (K1b covers it).
3. **Rule 1 gains "START.durable never decreases"**, the direct statement of kickoff K.
4. **A failed recovery after a power cut was HARNESS-ERROR** in the driver; it is FAIL.
5. **No `Wal::open` between a death and its cut** (an open now syncs the page cache),
   including the triage path.
6. **Rule 7 already exists** (the wire rule) and today fails any `ERR(Poisoned)`; the
   poison clause extends it. `expect_poison()` did not exist and the shim is armed at
   process start, so the marker pair is `poison_armed` / `poison_done`, written by the
   driver.
7. **#73:** a discarded segment is now `<name>.wal.discarded` and stays; A2, C1 and E3(c)
   assert it. C1 asserts `os error 5` in the primary's log.
8. **Layout by execution** through a real `Wal`, not by re-implementing the fit rule.
9. `delay` skips each file's first sync, so open-time syncs do not slow restarts.
10. Ordering made explicit in E1, E2 and E4a (the ACK, then the checkpoints); E4b's deadline
    can be FAIL; N9 has an anti-vacuity condition; N6 has a no-cut control; N7 runs B1 in
    full so that only the marker clause can catch it; N11 is in the table.
11. A scheduled FUSE job; measured times; the per-PR budget.
12. The root `CLAUDE.md` ledger rule; the mutation rows are on `main` now.
