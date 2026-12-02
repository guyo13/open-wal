# Kickoff I — `open-wal-replica` RM7a: the multi-process harness and process-level faults

RM7 is split in two. **RM7a (this kickoff)** builds the §15.8 harness and uses it for
everything that needs real processes but no special filesystem: the bounce matrix, the SIGKILL
matrices, wire corruption, partitions. **RM7b (a later kickoff)** runs the same harness with
the primary on LazyFS (the power-loss headline, §15.5) and under the EIO shim (split-batch
commit failure). Design the harness so RM7b only has to add a mount and a fault, and so the
RM8 soak is the same driver run for hours.

## Read first
1. `crates/open-wal-replica/CLAUDE.md`, root `CLAUDE.md` (prime directives; the M8 entries on
   verdicts and anti-vacuity).
2. `docs/replica_design_v1.md` §4 (R1–R9), §7, §9–§12, §15.4, §15.5, §15.8.
3. The WAL's process-level precedents: `src/bin/power_pull_workload.rs`,
   `src/bin/power_pull_verify.rs`, `src/bin/crash_child.rs`, `tests/process_crash.rs`,
   `scripts/m8/evidence.sh`.
4. `crates/open-wal-replica/tests/common/mod.rs` (`Proxy`) and `tests/model/mod.rs` (RM6).

## Where the code goes
A new workspace member `crates/open-wal-replica-harness` (`publish = false`, not a default
member, depends on `open-wal` and `open-wal-replica` by path). Nothing test-only is added to
the published crates' `src/bin`. It holds the two node binaries, a library (driver, fault
proxy, ledgers, validator) and the tests that run them. Add it to CI explicitly
(`-p open-wal-replica-harness`), including clippy, fmt and the MSRV check.

## Parts

### `repl_primary` (binary)
- Arguments: WAL dir, replica addresses, seed, `--incarnation k` (the driver increments it at
  every start), ledger path, status path, workload rate, WAL / shipper sizes, retention
  policy, optional `--archive <id>` (that replica is `pinned`), the kill points and the
  negative-control flags below.
- Loop: append a batch, `shipper.capture` each, `wal.commit()`, **then** append one line to the
  ack ledger and `fdatasync` it, **then** `shipper.on_commit(w)`, `poll`. Checkpoint every N
  commits with `checkpoint_bound` (snapshot LSN = durable).
- Payload = a pure function of `(seed, incarnation, lsn)`, with a length that varies and
  includes 0 and `max_record_size`. A zero-length payload carries no incarnation, so the
  validator must not rely on bytes alone (see rule 2).
- Ledger line: `incarnation first_lsn last_lsn` for the batch just committed. The ledger is
  outside the WAL directory and is the only thing the validator trusts about the primary's
  history.
- Status file (one JSON line per change, appended): per replica `status`, `acked`,
  `catch_up_events`; `durable`, `oldest`, checkpoints done. This is for **phase detection and
  coverage only**, never an oracle.
- SIGTERM: stop appending, commit, ledger, `shipper.shutdown()`, exit 0.
- Kill points (`--die-at <point>:<n>`: at the n-th time the point is reached, `abort()`):
  `after_append`, `after_commit_before_ledger`, `after_ledger_before_on_commit`,
  `after_on_commit`, `mid_checkpoint` (between `checkpoint_bound` and `wal.checkpoint`).

### `repl_replica` (binary)
- Arguments: WAL dir, listen address, `--installed <s>` (optional), status path, sizes,
  `--archive` (informational: a replica never checkpoints in v1 anyway), kill points.
- `Receiver::open_seeded`, then `run`. Exit code distinguishes: told to re-seed, poisoned,
  listener error, SIGTERM.
- Its `DurabilityObserver` (test code, in the binary) is where the replica-side kill point
  lives: `--die-at on_durable:<n>` aborts inside the n-th `on_durable`, which is after the
  replica's `fdatasync` and before the ACK is sent. Say in the header that an observer must
  not do this in production.
- Status file: `durable`, `last`, sessions.

### Fault proxy (library; one per link)
Start from `tests/common`'s `Proxy` (copy it; do not make the harness depend on another
crate's `tests/`). Controls: pass, refuse + cut (partition), heal, delay, throttle, cut after
N bytes of the next frame (mid-frame cut), **corrupt** (flip one byte of the payload of the
n-th `RECORD`, forwarded with its original CRC). It keeps, per link and written to a file so
the validator can read it after the driver's own crash: the session log, and **every ACK and
replica heartbeat value it forwarded**. That file is the ACK ledger: the proxy is independent
of the receiver, so the validator does not trust the replica's own account of its ACKs.
The proxy's per-session wire checks from RM6 stay on (`SERVING.from == HELLO.d + 1`, dense
`RECORD` LSNs), except that an `ERR(WireCrc)` from the replica is expected in the session
where the proxy itself corrupted a frame, and only there.

### Driver (library)
Starts the processes, waits for phases, applies a fault schedule, restarts, ends the run,
calls the validator. Every run prints its seed and its schedule; a failure prints both and
leaves the directories in place. Child processes are killed on every exit path, including a
panic in the test (a guard with `Drop`, plus `PR_SET_PDEATHSIG` or an equivalent so nothing
outlives a killed test runner).

Faults:
- per node: clean stop (SIGTERM), SIGKILL, a `--die-at` kill point, pause (SIGSTOP for longer
  than the peer's `idle_timeout` / `io_timeout`, then SIGCONT); each followed by a restart
  (primary restarts with `incarnation + 1`);
- per link: partition and heal, slow link, mid-frame cut, payload corruption.

Phases, **observed, never assumed**: `streaming` (status `Streaming`, records flowing),
`mid_catch_up` (status `CatchingUp` with `catch_up_events` rising; reach it with a partition,
a burst, a heal, and a throttled link so it lasts), `mid_cutover` (a catch-up episode ending
while the workload runs; small chunks), `mid_checkpoint` (the primary's kill point). The
driver injects the fault only after it has read the phase from the status file, and records
whether the phase was still current when the fault landed, where that can be known. **A cell
whose phase was not observed is INCONCLUSIVE.**

### Validator (library + a `repl_validate` binary; runs on stopped directories only)
Inputs: the primary's WAL dir and ledger, each replica's WAL dir and its link's proxy file,
the seed, the run's metadata (which replicas were re-seeded and at what `s`; which is the
archive).
1. **Primary (WAL D1):** recovery succeeds, and `durable_lsn` ≥ the last ledger line's
   `last_lsn`. Ledger lines are dense and their incarnations non-decreasing.
2. **Replicas (R1, R2, R5, R9):** each replica's log is a dense run `base ..= durable_r` with
   `durable_r ≤` the primary's recovered `durable_lsn`. For every record: its LSN is covered
   by a ledger line **or** lies in `(last ledger last_lsn, primary durable]` (committed, the
   primary died before the ledger write; then compare with the primary's own record); its
   bytes equal the payload derived from `(seed, that line's incarnation, lsn)`; and, where the
   primary still holds that LSN, equal the primary's record byte for byte.
3. **Ack honesty (R4):** every value in a link's proxy ACK file is ≤ that replica's recovered
   `durable_lsn`. (A re-seed that set the log aside lowers nothing; if a run re-seeds, check
   the values against the log that was current when they were sent, using the set-aside
   directory.)
4. **Archive (§11.1):** its `oldest_lsn` is its starting LSN, its log is complete from there,
   and its proxy file holds no `RESEED_REQUIRED`.
5. **Liveness** (only for runs that end healed, with the workload stopped and a quiet period):
   every replica that was not left needing a re-seed reaches the primary's `durable_lsn`.
6. **No silent re-seed:** a replica that the run did not re-seed has `base` unchanged and no
   `.stale.` directory.

Verdicts and exit codes as in M8: `PASS 0`, `FAIL 1`, `INCONCLUSIVE 2`, `HARNESS-ERROR 4`. A
node that fails to start, a missing file, a phase never observed: never PASS, never FAIL.
Emit an evidence JSON per run (seed, schedule, phases observed, verdict, per-rule results).

## What to run with it

### A. Bounce matrix (blocking, per PR)
Target {primary, replica, archive replica} × fault {SIGTERM, SIGKILL, pause} × phase
{streaming, mid catch-up, mid cutover}, plus primary × `mid_checkpoint` × {SIGKILL via the
kill point}. One primary, one ordinary replica, one archive replica. Each cell: reach the
phase, inject, restart, heal, quiet period, validate. Keep the whole matrix under about three
minutes on a hosted runner; say what it took.

### B. SIGKILL matrices (§15.5)
- Primary: every `--die-at` point, at an early and a late count.
- Replica: `on_durable` at an early and a late count; and 30 seeded random-time SIGKILLs while
  streaming and 30 while catching up. State in the spec that "before / after append" and
  "mid-commit" on the replica are reached statistically by the random kills, not by a hook,
  because the points are inside `Receiver` and RM7a adds no hook to `src/`.

### C. Wire corruption
Corrupt one `RECORD` payload on a link. Assert: the replica does not store the corrupt record
(rule 2), it ends the session with `WireCrc`, it reconnects and converges (rule 5).

### D. Partition and backoff
Partition mid-stream for longer than the reconnect backoff cap, heal, converge; no duplicate
at resume (the proxy's dense-LSN check and rule 2).

### E. Randomized schedules (scheduled workflow, not per PR)
A seeded schedule of the faults above over a few minutes. `replica-harness.yml`: nightly +
dispatch, modelled on `replica-model.yml`, uploads the evidence JSON and, on failure, the
directories.

## Negative controls (each must make the validator FAIL; show the message; the table goes in the PR)
| # | Mis-build | How | Run | Must fail |
|---|---|---|---|---|
| N1 | release on capture | `repl_primary --inject-release-on-capture` calls `on_commit(lsn)` right after `capture`. No `src/` change. | primary `--die-at after_append` with replicas streaming, restart | rule 2 (a replica holds an LSN above the primary's recovered `durable_lsn`, or bytes of a lost incarnation) |
| N2 | ACK before commit | a Cargo feature `inject_ack_before_commit` in `open-wal-replica` (**the one allowed `src/` change**: off by default, compiled out otherwise, modelled on the WAL's `inject_no_dir_fsync`; `repl_replica` built with it only for this control) | replica SIGKILL while streaming, 30 seeded times; report how many fail, require ≥ 1 | rule 3 |
| N3 | archive bound ignored | `repl_primary --inject-ignore-archive` drops the archive from the policy while it is partitioned | archive partitioned, primary rolls and checkpoints, heal | rule 4 |
| N4 | validator sanity | hand-made directories: a replica one record ahead; a replica with one flipped byte; an ACK file one above durable; a gap | `repl_validate` unit tests | rules 2, 2, 3, 2 |
| N5 | phase detection | a bounce cell run with the catch-up made impossible (huge ring) | the driver | INCONCLUSIVE, not PASS |

A default build must not contain the N2 code: add a CI check (for example, the feature is not
in `default`, and a test asserts `cfg!(feature = "inject_ack_before_commit")` is false in the
normal test build).

## Guardrails
- Root `src/` untouched. `crates/open-wal-replica/src/` untouched except the N2 feature gate.
- Existing tests untouched.
- No root, no `tc`, no `iptables`, no FUSE in RM7a: everything runs on a hosted runner.
- No sleeps as synchronization: wait on status files, ledgers or sockets with a deadline, and
  turn a missed deadline into INCONCLUSIVE or HARNESS-ERROR, as the rule says.
- A flaky cell is a harness bug. Run the bounce matrix 10 times, and 5 times under
  `taskset -c 0,1`, before pushing; report every non-PASS verdict.
- Record your reviewer-style mutation patches (N1–N3 and any others you use) under
  `docs/mutation-rows/seed/` in the PR, in the format of the files already there.

## Docs
- Spec: §14 (RM7 split into RM7a / RM7b, kickoff I), §15.5 (what RM7a covers, what waits for
  RM7b, the statistical replica kill points), §15.8 (as built: the proxy ACK file replaces the
  replica's own ledger; the ledger line format; the kill points; the new crate).
- `crates/open-wal-replica/CLAUDE.md`: a status entry. A short `README.md` in the new crate:
  how to run one cell, one schedule, and the validator by hand.

## Before pushing, run
`cargo test -p open-wal-replica-harness` three times; `cargo test -p open-wal-replica` and
root `cargo test`; clippy `-D warnings` and fmt for all three; MSRV check for the new crate;
the loom suite (the N2 gate touches `receiver.rs`); `actionlint` on new workflows if it is
available, else say it was not run.

## Definition of done
Harness, validator, bounce matrix, SIGKILL matrices, corruption and partition runs are green
with every cell's phase observed; N1–N5 shown; spec and status updated. Open a PR against
`main` titled "open-wal-replica RM7a: multi-process harness, bounce matrix, process faults
(§15.5, §15.8)". Report CI only after observing it. The designer reviews against the diff; the
owner merges.
