# Kickoff H — `open-wal-replica` RM6: the model / oracle test (§15.4)

You are building one test harness for `crates/open-wal-replica`. RM6 adds **no library
feature**. A defect the harness finds in `src/` is reported in the PR and fixed only after the
designer agrees; do not change `src/` on your own.

## Read first
1. `crates/open-wal-replica/CLAUDE.md` and root `CLAUDE.md` (prime directives).
2. `docs/replica_design_v1.md` §4 (R1–R9), §9–§12, §15.3, §15.4, §15.8.
3. The WAL's model harness, which this one copies in shape: `tests/model_oracle.rs` and
   `tests/model/mod.rs` at the repository root.
4. `crates/open-wal-replica/tests/common/mod.rs` (`Proxy`, `SeededServer`, `DurableTap`,
   `payload_epoch`, `read_dir`, `stale_dirs`) and how `tests/reseed.rs` and `tests/policy.rs`
   use them.

## What to build
- `crates/open-wal-replica/tests/model/mod.rs`: a **proptest-free executor**
  `run(cfg: &ModelConfig, ops: &[Op]) -> Coverage`. It drives the real components and panics,
  with the full op list and the step index in the message, on any oracle breach. RM8 reuses it
  as a fuzz target, so it must not depend on proptest.
- `crates/open-wal-replica/tests/model_oracle.rs`: the proptest generator, the directed
  scripts, and the coverage test.

### The system under test
One primary (`Wal` + `Shipper`) and **two** replicas. Each replica is a real `Receiver` run by
`SeededServer` behind its own `Proxy`; the shipper dials the proxies. Small configuration so
that every mechanism fires within a short script: small segments (a few records each), a ring
that holds only a handful of records, small catch-up chunks, short heartbeat and backoff.
Payloads come from `payload_epoch(epoch, lsn, len)`; `epoch` increases at every primary crash,
so an LSN that is lost and assigned again carries different bytes.

### Operations
| Op | What the executor does |
|---|---|
| `Append(len)` | `wal.append`, `shipper.capture`. Staged only. |
| `Commit` | `wal.commit`, `shipper.on_commit(w)`, `shipper.poll(&wal)`. |
| `Poll` | `shipper.poll(&wal)` only. |
| `Burst(n)` | `n` appends then one commit: more records than the ring holds. |
| `CheckpointBounded(margin)` | `poll`, then `checkpoint_bound(&wal, durable, policy)`, then `wal.checkpoint(up_to)`. |
| `CheckpointRaw(k)` | `wal.checkpoint(durable − k)`, ignoring the replicas. This is how a replica gets stranded. |
| `PrimaryCrash` | Drop the `Shipper` and the `Wal` without committing; reopen the WAL; build a new `Shipper` on the same proxy addresses; bump `epoch`. |
| `ReplicaRestart(i)` | End replica `i`'s session and stop its `Receiver`; deep-check its log (below); start it again with `installed = None`. |
| `Partition(i)` / `Heal(i)` | `proxy.refuse()` + `proxy.cut_all()` / `proxy.accept_again()`. |
| `Reseed(i)` | Stop replica `i`; pick `s` in `[max(oldest − 1, d_i) ..= durable]` from the op's argument; `begin_reseed(&wal, i, s)`; start it with `installed = Some(s)`. |
| `Settle` | Poll until every replica that is up, healed and not in need of a re-seed has acked the primary's `durable_lsn`; fail on timeout. |

An op whose precondition does not hold (for example `Heal` on a replica that is not
partitioned) is a no-op that the executor counts; it is never an error. The crash model is the
**process-crash state machine**: a dropped handle loses staged records and nothing else. No
SIGKILL, no power loss, no torn write: those are RM7. Say so in the file header.

### The oracle (independent of the shipper's own counters)
State: `committed: BTreeMap<u64, Vec<u8>>` (inserted only when `commit` returns), `staged`,
the primary's `oldest`, and per replica `base_i` (the first LSN of its current log; changes
only at a re-seed) and the last deep-checked `d_i`.

**After every step** (cheap, no receiver stopped):
- **R1, watermark form:** each replica's `DurableTap` ≤ the oracle's highest committed LSN.
- **R4 and the wire rules:** every proxy's `violations()` is empty. The proxy already checks
  `SERVING.from == HELLO.d + 1`, dense `RECORD` LSNs, ACK ≤ tap at forwarding time, and no
  `ERR`.
- **R6, both directions:** for every new proxied session, the first frame is `RESEED_REQUIRED`
  **iff** `HELLO.d + 1 <` the primary's `oldest_lsn` when the join was answered. Checkpoints
  only run on the executor's thread, and the join is answered inside `poll`, so the executor
  knows the two values `oldest` can have had for a session it has not classified yet; a
  session whose `HELLO.d + 1` lies between them is accepted either way and counted as
  `ambiguous`.
- **Bounded checkpoints never strand:** after a `CheckpointBounded`, no replica outside
  `unprotected` is answered `RESEED_REQUIRED` until the next `CheckpointRaw` or `PrimaryCrash`.
- The replica's `durable_lsn` never decreases except across a `Reseed` that set the log aside.

**Deep check** (whenever a replica's receiver is stopped: `ReplicaRestart`, `Reseed`, and for
both replicas at the end of every script, after a final `Heal` + `Settle`):
- **R5:** the replica's log is exactly the dense run `base_i ..= d_i`.
- **R2 + R9:** every record equals `committed[lsn]` byte for byte. A record whose LSN is not in
  `committed` is an **R1** breach.
- After the final `Settle`: `d_i ==` the primary's `durable_lsn` for every replica that did not
  need a re-seed (convergence; without it a shipper that ships nothing would pass).
- After a `Reseed` that reported `set_aside`, the set-aside directory still holds the old log,
  readable and a dense run that matches `committed`.

Asserts must hold in **every** thread interleaving. Never assert on a transient status or an
exact session count.

### Generator
Weighted ops, at most about 40 per script, boundary-biased lengths (0, 1, 8,
`max_record_size`). `PROPTEST_CASES` overrides the case count. Default 24 per PR. Add a
scheduled workflow `replica-model.yml` (nightly + dispatch, not per PR) that runs it at 2,000
cases with a banner saying what it is, modelled on `replica-loom-deep.yml`.

### Coverage (anti-vacuity)
`Coverage` counts, per script: ring-overflow catch-up episodes (from the proxy: a session that
continued across a `Burst`, or a session whose `SERVING.from` is below the ring's oldest),
`RESEED_REQUIRED` answers, completed re-seeds, set-asides, primary crashes that lost staged
records whose LSNs were later committed again, replica restarts mid-stream, heals followed by
a resumed session, no-op ops, ambiguous R6 sessions.

- **Directed scripts:** one hand-written `&[Op]` per mechanism, each asserting its own counter
  is non-zero. They run on every `cargo test`.
- **Corpus test:** a fixed-seed run of the generator (a few hundred scripts, `#[ignore]` if it
  takes more than about 60 s, and then run by the scheduled workflow) asserts every counter is
  non-zero across the corpus and that no-op ops are under half of all ops.

### Mutation rows
Apply each to `src/`, show the named directed script failing with its message, revert. Put the
table in the PR. The designer re-derives them.

| # | Mutation | Must fail on |
|---|---|---|
| 1 | `capture` also releases (release on capture) | R1 (tap above committed, or a record not in `committed`) |
| 2 | catch-up ceiling is `wal.last_lsn()` instead of `released` | R1 |
| 3 | receiver ACKs `last_lsn` before its `commit` | R4 (proxy) |
| 4 | join decision never answers `RESEED_REQUIRED` | R6 "iff" |
| 5 | join decision answers `RESEED_REQUIRED` at `d + 1 == oldest` | R6 "iff" |
| 6 | catch-up starts one record late (`d + 2`) | proxy `SERVING.from`, or R5 |
| 7 | the first live record after a catch-up is sent twice | proxy dense LSNs |
| 8 | `open_seeded` keeps the log when `durable < s` | R5 or `SERVING.from` after `Reseed` |
| 9 | `checkpoint_bound` ignores the re-seed hold | bounded checkpoints never strand |
| 10 | `checkpoint_bound` ignores `acked` (returns `snapshot_lsn`) | bounded checkpoints never strand |
| 11 | a payload byte is changed on the wire after the CRC is computed over the original | R9 deep check must not be the only guard: state which check fires |
| 12 | (harness) the oracle inserts into `committed` at `Append` | directed script for row 1 must then PASS under mutation 1: show it, to prove the oracle's independence matters |

If a row cannot be made to fail, say so and say why. Do not weaken the row.

## Guardrails
- Root `src/` and root tests untouched. `crates/open-wal-replica/src/` untouched (see top).
- Existing replica tests untouched, except additive helpers in `tests/common/mod.rs`.
- No new runtime dependency. Dev-dependencies: only what is already there.
- A flaky assert is a harness bug. Run the directed scripts 20 times, and 20 times pinned to
  one CPU (`taskset -c 0`), before pushing; report the counts.

## Docs
- Replace the body of spec §15.4 with a summary of the above (ops, oracle, coverage, crash
  model) and add "kickoff H" to the RM6 line in §14.
- Copy this file to `docs/kickoff_h_replica_rm6.md` in your branch.
- `crates/open-wal-replica/CLAUDE.md`: a status entry.

## Before pushing, run
`cargo test -p open-wal-replica` three times; `cargo test` at the root; clippy `-D warnings`
for the replica (normal and `--cfg loom`); `cargo fmt --all -- --check`;
`cargo +1.85.0 check -p open-wal-replica --all-targets --locked`; the loom suite;
`PROPTEST_CASES=500` on the model test once; `actionlint` on the new workflow.

## Definition of done
The executor, generator, directed scripts and corpus test are green; every mutation row is
shown failing (or explained); the 500-case run is clean; spec and status updated. Open a PR
against `main` titled "open-wal-replica RM6: model / oracle test (§15.4)". Report CI only after
observing it. The designer reviews against the diff; the owner merges.
