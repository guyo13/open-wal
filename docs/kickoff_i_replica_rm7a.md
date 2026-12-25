# Kickoff I — `open-wal-replica` RM7a: the multi-process harness and process-level faults

RM7 is split in two. **RM7a (this kickoff)** builds the §15.8 harness and uses it for
everything that needs real processes but no special filesystem: the bounce matrix, the SIGKILL
matrices, wire corruption, partitions. **RM7b (a later kickoff)** runs the same harness with
the primary on LazyFS (the power-loss headline, §15.5), under the EIO shim (split-batch commit
failure on the primary, and the replica-poison scenario), and adds a driven re-seed. Design
the harness so RM7b only has to add a mount, an environment variable and a fault, and so the
RM8 soak is the same driver run for hours.

## Read first
1. `crates/open-wal-replica/CLAUDE.md`, root `CLAUDE.md` (prime directives; the M8 entries on
   verdicts and anti-vacuity).
2. `docs/replica_design_v1.md` §4 (R1–R9), §7, §9–§12, §15.4, §15.5, §15.8.
3. The WAL's process-level precedents: `src/bin/power_pull_workload.rs`,
   `src/bin/power_pull_verify.rs`, `src/bin/crash_child.rs`, `tests/process_crash.rs`,
   `scripts/m8/evidence.sh`.
4. `crates/open-wal-replica/tests/common/mod.rs` (`Proxy`) and `tests/model/mod.rs` (RM6).
5. `docs/mutation-rows/` on the branch `claude/epic-hopper-2jb32q` (not on `main`): copy the
   directory into your branch; you add to it (see Guardrails).

## Where the code goes
A new workspace member `crates/open-wal-replica-harness` (`publish = false`, not a default
member, depends on `open-wal` and `open-wal-replica` by path). Nothing test-only is added to
the published crates' `src/bin`. It holds the node binaries, a library (driver, fault proxy,
ledger and status readers, validator) and the tests that run them.
- The driver library takes the binary paths as arguments; the `tests/*.rs` files pass
  `env!("CARGO_BIN_EXE_…")` (that variable exists only for integration tests).
- Allowed new dependencies, in the harness crate only: `libc` **or** `rustix` (signals,
  parent-death signal). Status and ledger files are plain `key=value` lines written by hand.
- Add the crate to CI explicitly (`-p open-wal-replica-harness`): test, clippy, fmt, the MSRV
  check. Commit the updated `Cargo.lock`. Root `cargo test` must still build only `open-wal`.

## Parts

### `repl_primary` (binary)
- Arguments: WAL dir, replica addresses, seed, `--incarnation k` (the driver increments it at
  every start), ledger path, status path, control path, workload rate, `--poll-interval`,
  WAL / shipper sizes and timeouts, retention policy (`margin`, `max_lag`, `pinned`), the
  kill / hold points and the negative-control flags below.
- **At start, before the first append:** append `START <incarnation> <recovered durable_lsn>`
  to the ledger and `fdatasync` it (the ledger's parent directory is fsynced when the file is
  created).
- Loop: append a batch, `shipper.capture` each, `wal.commit()`, **then** append
  `BATCH <incarnation> <first_lsn> <last_lsn>` to the ledger and `fdatasync` it, **then**
  `shipper.on_commit(w)`, `poll`. Checkpoint every N commits: `poll`, `checkpoint_bound`
  (snapshot LSN = durable), `wal.checkpoint`.
- Payload = a pure function of `(seed, incarnation, lsn)`; the length varies and includes 0
  and `max_record_size`.
- Status file (appended, rate-limited): `durable`, `oldest`, checkpoints done, and per replica
  `status`, `acked`, `catch_up_events`. **For phase detection and coverage only, never an
  oracle.**
- **Quiesce** (the control file says `quiesce`): stop appending; commit, ledger, `on_commit`;
  keep `poll`ing and heartbeating; write `quiesced durable=D` to status.
- SIGTERM: stop appending; commit, ledger, `on_commit(w)`, `poll`; `shipper.shutdown()`;
  exit 0.
- Exit codes, distinct: clean stop; `commit` returned `Err` (poisoned: **no** `on_commit`);
  `poll` returned `Err`; `Shipper::new` / `Wal::open` failed; bad arguments.
- `--die-at <point>:<n>`: at the n-th time the point is reached, `abort()`.
  `--hold-at <point>:<n>`: write `hold point=<point> lsn=<L>` to status and block there.
  Points: `after_append`, `after_commit_before_ledger`, `after_ledger_before_on_commit`,
  `after_on_commit`, `at_cutover` (the loop saw a replica go `CatchingUp → Streaming` across
  one `poll`).

### `repl_replica` (binary)
- Arguments: WAL dir, status path, sizes and timeouts, `--die-at on_durable:<n>`.
- It binds **port 0 on every start** and writes the port to status; the driver points the
  proxy's upstream at it. The proxy's own listen address, which the primary dials, never
  changes.
- `Receiver::open_seeded(dir, cfg, None, …)`, then **its own accept loop over the public
  `serve_connection`** with the same fatal results as `Receiver::run` (`Wal`,
  `ReseedRequired`, `LsnExhausted`). `run` cannot be used: it blocks in `accept` and a signal
  handler cannot wake it. On SIGTERM a watcher thread shuts down a `try_clone` of the live
  stream (so `serve_connection` commits, ACKs and returns) and connects once to its own
  listener to unblock `accept`; then exit 0.
- Exit codes, distinct: clean stop; told to re-seed; poisoned; listener error.
- Its `DurabilityObserver` (test code, in the binary) holds the replica-side kill point:
  `on_durable:<n>` aborts inside the n-th call, which is after the replica's `fdatasync` and
  before the ACK is sent. In a split batch `on_durable` fires once per segment, so the n-th
  call can be mid-commit; that is a legal crash point. Say in the header that a production
  observer must never do this.
- Status file: port, `durable`, `last`, sessions.

### Fault proxy (library; one per link)
Write it for the harness (`tests/common`'s `Proxy` is the model, but it forwards whole read
buffers, needs an in-process tap, has a fixed upstream and flags every `ERR`):
- forward **frame by frame**: parse the original bytes with the crate's public `wire` module,
  then forward, mutate or cut the copy;
- controls: pass, refuse + cut (partition), heal, delay, throttle, cut in the middle of the
  next primary→replica `RECORD`, **corrupt** (flip one payload byte of the n-th `RECORD` that
  has a non-empty payload, forwarded with its original CRC), set upstream;
- a per-link file, appended as frames are forwarded, so it survives the driver: session
  starts, `HELLO.d`, the first answer (`SERVING{from, oldest}` / `RESEED_REQUIRED`), every
  `ACK` and replica heartbeat value, every `ERR` with its direction. **This file is the ACK
  ledger**: it is independent of the receiver, so the validator does not trust the replica's
  own account;
- wire checks per session: `SERVING.from == HELLO.d + 1`, dense `RECORD` LSNs. An
  `ERR(WireCrc)` from the replica is expected in the session where the proxy corrupted a
  frame, and only there.

### Driver (library)
Starts the processes, waits for phases, applies a fault schedule, restarts, quiesces, stops,
calls the validator. Every run prints its seed and schedule; a failure prints both and leaves
the directories in place.
- Children: stdout / stderr go to files (a full pipe looks like a pause). They are killed on
  every exit path: a `Drop` guard that SIGKILLs (which works on a stopped child) and waits,
  and a parent-death signal set by the child itself with a `getppid` check (the signal follows
  the spawning *thread*, so do not rely on setting it from the parent).
- Matrix timing configuration: heartbeat 50 ms, `io_timeout` 500 ms, receiver `idle_timeout`
  1 s, reconnect backoff 10 ms → 200 ms. The defaults (5 s each) make the matrix take many
  minutes.
- **No sleeps as synchronization.** Wait on status files, ledgers, proxy files or sockets,
  with a deadline; a missed deadline is INCONCLUSIVE or HARNESS-ERROR as the rules below say.
- Readers of status, ledger and proxy files tolerate one torn final line.

Faults:
- per node: clean stop (SIGTERM), SIGKILL, a `--die-at` point, pause (SIGSTOP, then SIGCONT):
  for a replica longer than `max(3 × heartbeat, io_timeout)`, for the primary longer than the
  receiver's `idle_timeout`; each followed by a restart where the node died (the primary
  restarts with `incarnation + 1`);
- per link: partition and heal, slow link, mid-frame cut, payload corruption.

Phases, **observed, never assumed**:
- `streaming`: the last status line shows `Streaming` and `acked` rose within the window.
- `mid_catch_up`: build a backlog of B records with the replica partitioned (or restart the
  primary: its ring is empty, so any replica that is behind catches up from the log). Use
  `catchup_chunk_records` ≤ 8 and a poll interval so the episode lasts B / chunk polls
  (target ≥ 1 s). Observed = `CatchingUp` in the last status line before the fault and, for
  faults that do not kill the primary, no `Streaming` line between that and the first
  `Connecting`. A throttled link does not hold this phase: small backlogs fit in the socket
  buffers.
- `cutover_storm` (replaces "mid cutover", which is one `attach` inside one `poll` and cannot
  be observed from outside): a ring of 2–4 slots under load, so `catch_up_events` rises
  continuously. Observed = it rose by at least k in the window before the fault. For the
  primary as target also use the `at_cutover` kill point.
- **A cell whose phase was not observed is INCONCLUSIVE.**

End of a run: heal everything; quiesce the primary; wait (deadline) until every link's proxy
file shows an ACK or heartbeat equal to the quiesced `D`; SIGTERM all; validate.

### Validator (library + a `repl_validate` binary; runs on stopped directories only)
Inputs: the primary's WAL dir and ledger, each replica's WAL dir and its link's proxy file,
the seed, which replica is the archive, and whether the run ended quiesced.
1. **Primary (WAL D1):** recovery succeeds and `durable_lsn` ≥ the last `BATCH.last_lsn`.
   Ledger shape: every incarnation begins with `START`; the batches of one incarnation are
   dense and begin at its `START.durable + 1`; incarnations increase.
2. **Replicas (R1, R2, R5, R9):** each log is a dense run `base ..= durable_r` with
   `durable_r ≤` the primary's recovered `durable_lsn`. Every LSN has exactly one incarnation:
   that of the `BATCH` line covering it; or, for an LSN in
   `(last BATCH.last of incarnation k, START(k+1).durable]`, incarnation `k` (written, never
   ledgered: a kill between `commit` and the ledger write, or a partly written batch); or, for
   the tail after the final line, the last incarnation. The record's bytes equal the payload
   derived from `(seed, incarnation, lsn)`, and, where the primary still holds the LSN, equal
   the primary's record byte for byte.
3. **Ack honesty (R4):** every `HELLO.d`, `ACK` and replica-heartbeat value in a link's proxy
   file is ≤ that replica's recovered `durable_lsn`.
4. **Archive (§11.1):** its `oldest_lsn` is its starting LSN and its log is complete from
   there.
5. **Liveness** (quiesced runs only): every replica's `durable_lsn` equals the primary's.
6. **Nothing RM7a does not drive:** no `RESEED_REQUIRED` and no `ERR` from the primary in any
   proxy file; no `.stale.` directory; every `base` unchanged. RM7a runs never re-seed (there
   is no way to call `begin_reseed` from outside the primary; RM7b adds one), and with
   `max_lag: None` a correct primary never strands a replica.

Verdicts and exit codes as in M8: `PASS 0`, `FAIL 1`, `INCONCLUSIVE 2`, `HARNESS-ERROR 4`. A
node that fails to start, a missing file, a phase never observed: never PASS, never FAIL.
Emit an evidence file per run (seed, schedule, phases observed, verdict, per-rule results).

## What to run with it

### A. Bounce matrix (blocking, per PR)
One primary, one ordinary replica, one archive replica; `max_lag: None` (say in the spec that
`pinned` has no effect there). Target {primary, replica, archive} × fault {SIGTERM, SIGKILL,
pause} × phase {streaming, mid catch-up, cutover storm}. Each cell: reach the phase, inject,
restart, heal, quiesce, validate. Run the cells **serially** (one test, or
`--test-threads=1`): small timeouts under parallel `fdatasync` load cause session churn.
Target: under about three minutes on a hosted runner; report the measured time.

### B. SIGKILL matrices (§15.5)
- Primary: every `--die-at` point at an early and a late count; 30 seeded random-time SIGKILLs
  while streaming ("mid-send"); 30 seeded random-time SIGKILLs while it checkpoints a log of
  many small segments ("mid checkpoint": the kill must be able to land between unlinks).
- Replica: `on_durable` at an early and a late count; 30 seeded random-time SIGKILLs while
  streaming and 30 while catching up. State in the spec that "before / after append" and
  "mid-commit" on the replica are reached statistically by the random kills, not by a hook:
  the points are inside `Receiver`, and RM7a adds no hook to `src/`.

### C. Wire corruption
Corrupt one `RECORD` payload on a link. Assert: the corrupt record is not stored (rule 2), the
proxy file shows `ERR(WireCrc)` from the replica in that session only, the replica is served
again and converges (rule 5).

### D. Partition and backoff; mid-frame cut
Partition mid-stream for longer than the backoff cap, heal, converge; no duplicate at resume
(the proxy's dense-LSN check and rule 2). A mid-frame cut likewise.

### E. Archive under a lag policy
`max_lag: Some(m)`, the archive `pinned`. The archive is seen, then partitioned (no primary
restart). The driver waits until `durable − acked[archive] > m` and several segments have
rolled, lets the primary checkpoint, then heals. The archive must be served with no
`RESEED_REQUIRED` and pass rule 4. Anti-vacuity: the status file must show a checkpoint while
the archive was partitioned and beyond the lag, else INCONCLUSIVE.

### F. Randomized schedules (scheduled workflow, not per PR)
A seeded schedule of the faults above over a few minutes. `replica-harness.yml`: nightly +
dispatch, modelled on `replica-model.yml`; uploads the evidence and, on failure, the
directories.

## Negative controls (each must make the validator FAIL; the table, with messages, goes in the PR)
| # | Mis-build | How | Run | Must fail |
|---|---|---|---|---|
| N1 | release on capture | `repl_primary --inject-release-on-capture` calls `on_commit(lsn)` right after `capture`. No `src/` change. | Replicas `Streaming`; `--hold-at after_append` with a non-empty payload in the batch; the driver waits until a proxy file shows an ACK ≥ the held LSN (deadline ⇒ INCONCLUSIVE); SIGKILL the primary; **validate without restarting it** | rule 2, `durable_r >` primary durable. The same cell on the correct build must show no ACK ≥ the held LSN for the whole wait, then PASS |
| N2 | ACK before commit | Cargo feature `inject_ack_before_commit` in `open-wal-replica` (**the one allowed `src/` change**: off by default, compiled out otherwise, modelled on the WAL's `inject_no_dir_fsync`): the receiver sends `ACK{last_lsn}` right after each `append` | replica with a huge `batch_records` and `batch_interval` ≥ 200 ms; 30 seeded SIGKILLs while streaming; report the count, require ≥ 25 | rule 3 |
| N3 | archive not protected | run E with the archive left out of `pinned` | as E; anti-vacuity: status shows `oldest > acked[archive] + 1` before the heal, else INCONCLUSIVE | rule 6 (`RESEED_REQUIRED`) and rule 4 |
| N4 | validator sanity | hand-made directories and files: a replica one record ahead; one flipped byte; a gap; a proxy file with an ACK one above durable; a ledger with a hole inside an incarnation | `repl_validate` unit tests | rules 2, 2, 2, 3, 1 |
| N5 | phase detection | a catch-up cell with a ring that holds everything and no primary restart, so no catch-up happens | the driver | INCONCLUSIVE, not PASS |

- N2 is its own cargo invocation and CI step
  (`cargo test -p open-wal-replica-harness --features inject_ack_before_commit --test n2`);
  the N2 test is compiled out of the normal build, and a normal-build test asserts the feature
  is off.
- With N1's mis-build, a replica that is catching up makes `poll` return
  `PrimaryLogUnreadable`; the binary reports it through its exit code and the control still
  counts on rule 2.

## Guardrails
- Root `src/` untouched. `crates/open-wal-replica/src/` untouched except the N2 feature gate.
- Existing tests untouched.
- No root, no `tc`, no `iptables`, no FUSE in RM7a: everything runs on a hosted runner. But
  the driver must accept a per-child environment and arbitrary directory paths (RM7b needs
  `LD_PRELOAD` and a LazyFS mount), and the validator's unledgered-tail clause must not assume
  the tail survived.
- A flaky cell is a harness bug. Run the bounce matrix 10 times, and 5 times under
  `taskset -c 0,1`, before pushing; report every non-PASS verdict.
- Add your mutation patches for N1–N3, and any others you apply, under
  `docs/mutation-rows/seed/` in the format of the files there, and a line in its README.

## Docs
- Spec: §14 (RM7 split into RM7a / RM7b, kickoff I), §15.5 (what RM7a covers; what waits for
  RM7b: LazyFS power loss, the EIO split-batch failure, replica poison, a driven re-seed; the
  statistical replica kill points), §15.8 as built (the proxy file replaces the replica's own
  ledger; `START` / `BATCH`; quiesce; kill and hold points; `cutover_storm`; the new crate;
  the matrix no longer crosses every target with "mid checkpoint").
- `crates/open-wal-replica/CLAUDE.md`: a status entry. A short `README.md` in the new crate:
  how to run one cell, one schedule, and the validator by hand.

## Before pushing, run
`cargo test -p open-wal-replica-harness` three times, plus the N2 invocation;
`cargo test -p open-wal-replica` and root `cargo test`; clippy `-D warnings` and fmt for all
three; MSRV check for the new crate (`--locked`); the loom suite (the N2 gate touches
`receiver.rs`); `actionlint` on new workflows if it is available, else say it was not run.

## Definition of done
Harness, validator, runs A–E green with every cell's phase observed; N1–N5 shown; spec and
status updated. Open a PR against `main` titled "open-wal-replica RM7a: multi-process harness,
bounce matrix, process faults (§15.5, §15.8)". Report CI only after observing it. The designer
reviews against the diff; the owner merges.
