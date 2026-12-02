# Kickoff J — `open-wal-replica` RM7b: power loss, failed commits, replica poison, a driven re-seed

RM7a built the multi-process harness (`crates/open-wal-replica-harness`, spec §15.8.1). RM7b
uses it for the faults RM7a could not produce: **power loss** (LazyFS), a **failed
`fdatasync`**, a **poisoned replica**, and a **re-seed driven from outside**. It finishes
§15.5.

**Prerequisite:** kickoff K (`open` syncs every recovered segment and the directory before it
reports `durable_lsn`; note that an EIO shim armed before a node opens an existing log now
sees those syncs first) is on `main`. Check `docs/kickoff_k_wal_recovered_tail_sync.md` exists there
and the rule is in root `CLAUDE.md`. If it is not, stop and say so: cell A4 below fails
without it, and that failure is the WAL's, not the harness's.

## Read first
1. `crates/open-wal-replica/CLAUDE.md`, root `CLAUDE.md` (prime directives; the M3 / M8
   entries on LazyFS, the EIO shim, verdicts and anti-vacuity).
2. `docs/replica_design_v1.md` §4, §10–§11, §15.5, §15.8 and §15.8.1.
3. The harness as merged: `crates/open-wal-replica-harness/`.
4. LazyFS tooling: `scripts/lazyfs-gate.sh`, `tests/lazyfs_gate.rs` (`clear_cache` and its log
   barrier), `.github/workflows/lazyfs.yml`.
5. `tests/fault/eio_preload.c` (the model for the new shim; do not change it).
6. `docs/mutation-rows/` on `claude/epic-hopper-2jb32q` (copy `seed/` and `README.md` over the
   ones on `main`; you add to them).

## Environment
- LazyFS needs FUSE. Use `scripts/lazyfs-gate.sh deps|build|mount|unmount|env` as
  subcommands (the script cannot be sourced). The spdlog workaround for agent sandboxes is in
  root `CLAUDE.md` (the Spec v7 status entry).
- **`LAZYFS_WORK` / `TMPDIR` must not contain the characters `-o`:** LazyFS then ignores its
  `--config-path` and the mount dies with a `toml::parse` error. The script's default
  location is fine; an agent scratch directory under a path like `…-open-wal…` is not.
- **If you cannot run LazyFS, stop and report it.** CI's FUSE job is evidence only for what
  its log shows ran.
- `clear-cache` is **global to the mount**: at most one node's WAL directory is on the mount
  in any run; every other node and **every ledger, status, control, marker and proxy file**
  is on the ordinary filesystem; LazyFS runs are serial (`--test-threads=1`), one mount, a
  subdirectory per cell.
- **Precondition check, once per LazyFS run (N11):** on the mount, a write without
  `fdatasync` is gone after `clear-cache` and a synced write survives; and the node directory
  really is on the FUSE mount. Otherwise every LazyFS cell is HARNESS-ERROR.
- **A power cut** is: SIGKILL the node, **reap it**, `lazyfs::clear-cache`, wait for the log
  barrier. `clear-cache` reverts to the last synced state; **torn writes are not modelled**.

## Harness changes needed first
- **One new preload shim in the harness crate** (`tests/fault/` at the root is untouched).
  It considers only fds whose `/proc/self/fd` link ends in `.wal` and keeps a per-path count.
  Modes: `hold` (write a marker, block forever), `eio` (return `EIO` without syncing),
  `delay:<ms>` (sleep, then sync). Targets: `nth:<n>` (global `.wal` count),
  `rolled-data:<m>` (the second `fdatasync` on a `.wal` path whose first was seen by this
  process: the first data sync into a freshly rolled segment), `create:<m>` (a path's first).
  The marker is written by tmp + rename and reports the path, per-path count, global count
  and target kind. A split batch issues **three** `.wal` syncs: segment 1 data, segment 2
  creation, segment 2 data.
- **Control file:** append-only lines consumed in order, each acknowledged in status.
  Commands: `quiesce`, `reseed <replica> now`, `end_reseed <replica>`.
- **Status lines added:** `committing first=<a> last=<b>` before `commit` (on request);
  `durable=` on the `commit_err` line; `reseed id= s=` / `reseed_err …` / `end_reseed id=`.
- **`repl_replica --installed <s>`**; a per-node WAL directory override and per-node
  environment on spawn (the primary has both; replicas need them).
- **Proxy marker lines written by the driver** (add each new kind to the validator's reader,
  which rejects unknown kinds): `powercut recovered=<c>`, `poison_armed`,
  `reseed_installed s=<s>`.
- **Splits are computed, not hoped for:** the payload length is a pure function, so a cell
  computes offline which batch splits and at which LSN, and asserts the recovered value
  equals it. A batch that starts exactly at a roll (empty prefix) is INCONCLUSIVE for a
  split cell.

## A. Power loss on the primary (the §15.5 headline)
The primary's WAL directory is on the mount. Replicas keep running: they are other machines.
After **every** death of the node on the mount, `clear-cache` runs before that node starts
again, except in A4.

- **A1, a commit in flight.** Shim `hold`, target `nth:<n>` chosen (from the computed layout,
  on a fresh directory) to be a data sync before the first roll; the marker's per-path count
  ≥ 2 proves it was not a creation sync. Replicas `Streaming`. Marker ⇒ power cut ⇒ restart
  without the shim ⇒ heal, quiesce, validate.
  Anti-vacuity: the primary's recovered `durable_lsn == first − 1` of the announced batch;
  no proxy file shows a value ≥ `first` before the restart.
- **A2, a split batch in flight.** Target `rolled-data`. Recovered `durable_lsn ==` the
  computed split LSN, with `first ≤ d < last`. Also run target `create` once and report what
  it recovers to (the same LSN; the new file is discarded by WAL §8.4).
- **A3, random.** 30 seeded power cuts under load, batch interval 0, the shim in `delay`
  mode so commits are slow enough to be hit, small segments. One validation at the end, after
  one more `clear-cache` following the final stop; rule 1 after every restart. Count
  **lossy** cuts (recovered `durable_lsn` < the last announced `last`) and cuts with a roll in
  flight; fewer than 10 lossy cuts of 30 is INCONCLUSIVE.
- **A4, process crash, restart, then power loss (needs kickoff K).** Hold as in A1; SIGKILL
  only (no `clear-cache`); restart: `START.durable` now includes the batch; let replicas
  receive it (an ACK ≥ `last` in a proxy file); power-cut the primary; restart; validate.
  With K the recovered `durable_lsn` is still ≥ that batch's last LSN. A second variant
  commits one more batch that rolls with an empty prefix before the cut.

## B. Power loss on a replica
The replica's WAL directory is on the mount; the primary's is not.
- **The marker.** After each replica power cut and before its restart: drain that link's
  proxy; the **driver** opens the replica directory, reads the recovered `durable_lsn` = `c`,
  and appends `powercut recovered=<c>` to the proxy file. **Rule 3 becomes:** every `HELLO.d`,
  ACK and heartbeat value before marker *i* is ≤ `recovered_i`; values after the last marker
  are checked against the final recovered value. (Checked only against the final value, an
  early ACK is hidden once the replica converges.)
- **B1, deterministic.** Shim `hold` on the replica. Anti-vacuity: the marker fired on a data
  sync, and the replica's status `last=` before the cut is above the recovered `durable_lsn`.
  The receiver is single-threaded, so nothing can be acked while it is held. This is the
  first deterministic "replica mid-commit" point; RM7a reached it only statistically.
- **B2, random.** 30 seeded replica power cuts while streaming and 30 while catching up,
  `delay` mode, with the same lossy-cut count and INCONCLUSIVE rule.

## C. A failed `fdatasync` on the primary (split-batch commit failure)
- **C1 (LazyFS).** Shim `eio`, target `rolled-data` on a computed split. Expect: the primary
  exits with its "commit failed" code; no `BATCH` line and no `on_commit` for that batch; the
  status `commit_err durable=` equals the split LSN. `clear-cache`. Restart without the shim;
  quiesce; validate. No proxy file shows a value inside the batch before the restart.
- **C2 (per PR, no LazyFS).** The same without `clear-cache`, target `rolled-data`: the
  records of the failed segment were written, survive in the page cache, are recovered and
  served after the restart; the run must PASS. Run target `create` too: there the records
  were never written.

## D. A poisoned replica
Shim `eio` on a replica (target `nth`). Expect: one `ERR(Poisoned)`, the replica exits with
its "poisoned" code; restarted without the shim it is served again and converges.
- The driver calls `expect_poison()` on the proxy **when it arms the shim**, while the
  session is live; that logs `poison_armed`. **Rule 7:** exactly one replica → primary
  `ERR(Poisoned)` after each `poison_armed` and before that replica's next session; none
  anywhere else. If the proxy shows the primary closed that session before the error,
  INCONCLUSIVE.
- One more cell with the replica on LazyFS and a `clear-cache` after its exit, using the
  `powercut recovered=` marker.

## E. A driven re-seed
- **Validator, for a replica the run says was re-seeded at `s`** (`reseeded_at` in its
  input; `base` is no longer a constant): the driver appends `reseed_installed s=<s>` to the
  proxy file after the old process is reaped and the link drained, before the start with
  `--installed`. Sessions before the marker belong to `<dir>.stale.0`, sessions after to
  `<dir>`.
  - Rule 6: `RESEED_REQUIRED` only before the marker; exactly one `.stale.` directory;
    `base == s + 1`.
  - Rule 2 on both logs.
  - Rule 3: values before the marker ≤ the set-aside log's `durable_lsn`; after it ≤ the new
    log's.
  - A new rule-6 clause for a run that says a hold was in force at the end:
    the primary's `oldest_lsn ≤ s + 1`.
- **E1, the flow.** `max_lag: Some(m)`, the replica not pinned. Partition it until status
  shows `oldest > acked + 1`; heal; it is answered `RESEED_REQUIRED` and exits with its
  "told to re-seed" code. `reseed`; read `s`. **Before starting it again, wait until at least
  two checkpoints have run since and another replica's proxy shows an ACK ≥ `s` plus two
  segments** (else INCONCLUSIVE): that is what makes the hold matter. Start with
  `--installed s`; `HELLO{s}`; served; converges.
- **E2, primary restart mid re-seed.** SIGKILL the primary after the status line
  `reseed id= s=` and before the replica's `HELLO{s}`; restart it (the hold is gone, R7).
  The replica must still be served: an unseen replica pins the bound at 0. No second
  `RESEED_REQUIRED`.
- **E3, crash states of the replica's re-seed start.** Constructed, not only random: before a
  start with `--installed s`, the driver itself renames the directory to `.stale.0` and
  leaves the WAL directory (a) missing, (b) holding only `LOCK`, (c) holding a zero-length
  `.wal`. Each must converge with exactly one `.stale.` directory. Plus 20 seeded SIGKILLs
  between the start and the first ACK, reporting which state each kill left.
- **E4a, the hold survives joins of the old incarnation.** Replica `Streaming`; `reseed`;
  keep the workload and checkpoints running; cut its link at least once so it re-joins with
  `HELLO.d ≠ s` (seen in the proxy file). Wait until every replica's proxy shows an ACK ≥ `s`
  plus two segments and two checkpoints have run (else INCONCLUSIVE). Stop and validate with
  "hold in force": `oldest_lsn ≤ s + 1`. In a continuation run: `end_reseed`, then status
  shows `oldest > s + 1` (phase evidence only).
- **E4b, release by `HELLO{s}`.** SIGTERM the replica and read its recovered `durable_lsn`
  `d`; wait for the primary's durable > `d`; `reseed` (so `d < s`); start with
  `--installed s` (set-aside); `HELLO{s}`; then status shows `oldest > s + 1`.

## Negative controls (each must FAIL; the table, with messages, goes in the PR)
| # | Mis-build | Cell | Must fail |
|---|---|---|---|
| N6 | `repl_primary --inject-release-on-capture` | A1; cut only after a proxy value ≥ `first` (deadline ⇒ INCONCLUSIVE); **validate without restarting the primary** | rule 2: `durable_r >` the primary's recovered `durable_lsn` |
| N7 | feature `inject_ack_before_commit` (its own build, as N2) | B1 | rule 3, on the `powercut recovered=` marker |
| N8 | `repl_primary --inject-on-commit-after-failed-commit`: on a commit error call `on_commit(wal.last_lsn())`, then stop at a new hold point `after_failed_commit` | C1; wait for the replica's ACK inside the batch; power cut; validate without a restart | rule 2 |
| N9 | `repl_primary --inject-no-reseed-hold`: `reseed` reports `s` without calling `begin_reseed` | E1 (its wait is the same) | rule 6: `RESEED_REQUIRED` after the marker |
| N10 | validator sanity, hand-made: a set-aside log with a flipped byte; a pre-marker proxy value above the set-aside log's durable LSN; `base != s + 1`; a pre-`powercut` value above `recovered` | `repl_validate` tests | rules 2, 3, 6, 3 |

Library mutation rows to show as well (apply, run the named cell, revert; add them to
`docs/mutation-rows/seed/`): hold released on any Serve (E4a); `open_seeded` keeps a stale
log (E1); the receiver sends no `ERR(Poisoned)` (D); the receiver answers a
`RESEED_REQUIRED` frame with a protocol error and re-joins (E1: more than one
`RESEED_REQUIRED` before the marker, judged at the phase deadline as FAIL); **the WAL fix of
kickoff K reverted** (A4).

**Not claimed; list these in §15.5:** torn writes; a failed directory fsync (a raw syscall the
shim cannot see); rename / set-aside durability under power loss (LazyFS does not model
metadata); both nodes losing power together; a failed `write` as the cause of poison; a power
cut during a re-seed; a catch-up ceiling above `released` on a poisoned primary (RM3's T8b
covers it in-process).

## Where it runs
- **Per PR, hosted runner, no FUSE** (the existing harness job): C2, D, E1–E4b, N9, N10.
- **The FUSE job** (`lazyfs.yml`, blocking): A1–A4, B1–B2, C1, D on LazyFS, N6, N7, N8, the
  precondition check, through `scripts/replica/harness-lazyfs.sh`, which calls
  `scripts/lazyfs-gate.sh build|mount|unmount` and `eval "$(scripts/lazyfs-gate.sh env)"`.
  Add `crates/open-wal-replica/**`, `crates/open-wal-replica-harness/**` and
  `scripts/replica/**` to that workflow's `paths`, and raise its timeout to 40 minutes.
  A LazyFS test run without the mount environment prints "NOT EXERCISED" and the script
  fails; it never passes.
- Shims are compiled with `cc` by the tests or the script; no `cc` is HARNESS-ERROR.

## Guardrails
- Root `src/` and `crates/open-wal-replica/src/` untouched.
- Existing tests untouched; RM7a's cells and rules keep passing unchanged except where this
  kickoff extends a rule.
- No sleeps as synchronization; a missed deadline is INCONCLUSIVE; a real bug is FAIL.
- A flaky cell is a harness bug: run each new test file 10 times (LazyFS files 5 times)
  before pushing; report every non-PASS.

## Docs
- Spec §15.5 (what is now covered, cell by cell; the "not claimed" list), §15.8.1 (the shim,
  the control lines, the marker lines, the re-seed-aware and power-cut-aware rules, where each
  cell runs), §14 (RM7b, kickoff J).
- `crates/open-wal-replica/CLAUDE.md` status entry; the harness `README.md`.

## Before pushing, run
The harness suite three times and the N2 / N7 builds; `scripts/replica/harness-lazyfs.sh all`
(report its output); `cargo test -p open-wal-replica`; root `cargo test`; clippy and fmt for
all three crates; MSRV check for the harness; `shellcheck` on new scripts; `actionlint` on
changed workflows if available, else say so.

## Definition of done
A–E green with every anti-vacuity condition observed; N6–N10 and the five mutation rows
shown; spec and status updated. Open a PR against `main` titled "open-wal-replica RM7b: power
loss, failed commits, replica poison, driven re-seed (§15.5)". Report CI only after observing
it, including the FUSE job's log lines that show the LazyFS cells ran. The designer reviews
against the diff; the owner merges.
