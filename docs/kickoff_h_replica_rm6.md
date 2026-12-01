# Kickoff H — `open-wal-replica` RM6: the model / oracle test (§15.4)

You are building one test harness for `crates/open-wal-replica`. RM6 adds **no library
feature**. A defect the harness finds in `src/` is reported in the PR and fixed only after the
designer agrees; do not change `src/` on your own.

## Read first
1. `crates/open-wal-replica/CLAUDE.md` and root `CLAUDE.md` (prime directives).
2. `docs/replica_design_v1.md` §4 (R1–R9), §9–§12, §15.3, §15.4, §15.8.
3. The WAL's model harness, which this one copies in shape: `tests/model_oracle.rs` and
   `tests/model/mod.rs` at the repository root. **Do not copy its pruning** of `committed`
   below `oldest`: replica logs and set-aside directories hold older records.
4. `crates/open-wal-replica/tests/common/mod.rs` (`Proxy`, `SeededServer`, `DurableTap`,
   `payload_epoch`, `read_dir`, `stale_dirs`), and `Site` / `Site::halt` in `tests/policy.rs`
   (private there; the executor needs its own equivalent).

## What to build
- `crates/open-wal-replica/tests/model/mod.rs`: a **proptest-free executor**
  `run(cfg: &ModelConfig, ops: &[Op]) -> Coverage`. It drives the real components and panics,
  with the full op list and the step index in the message, on any oracle breach. RM8 reuses it
  as a fuzz target, so it must not depend on proptest. It tears everything down before it
  returns (shipper dropped, servers stopped, proxies stopped): 2,000 scripts run in one
  process.
- `crates/open-wal-replica/tests/model_oracle.rs`: the proptest generator, the directed
  scripts, and the corpus coverage test.

### The system under test
One primary (`Wal` + `Shipper`) and **two** replicas. Per replica, for the whole script: one
`Arc<TcpListener>`, one `DurableTap`, one `Proxy`; the real `Receiver` is run by
`SeededServer`; the shipper dials the proxies.

- `ReplicaId` is the index in `ShipperConfig.replicas`. Set `ReceiverConfig.replica_id` to the
  same index.
- Small configuration, so every mechanism fires in a short script: segments of a few records,
  a ring of a handful of records, small catch-up chunks.
- Set the timeouts explicitly (as `tests/policy.rs` does): heartbeat, `reconnect_backoff` and
  `max_reconnect_backoff` in the tens of milliseconds at most, a short `io_timeout`, and a
  receiver `idle_timeout` longer than any executor stall. The defaults make `Settle` time out
  and make a `Shipper` drop block for seconds.
- Payloads come from `payload_epoch(epoch, lsn, len)`; `epoch` increases at every primary
  crash, so an LSN that is lost and assigned again usually carries different bytes.
- Retention policy for bounded checkpoints: `max_lag: None`, nothing pinned or excluded, the
  op's `margin`.

### Operations
| Op | What the executor does |
|---|---|
| `Append(len)` | `wal.append`, `shipper.capture`. Staged only. |
| `Commit` | `wal.commit`; insert the batch into the oracle's `committed`; **then** `shipper.on_commit(w)`; `shipper.poll(&wal)`. |
| `Poll` | `shipper.poll(&wal)` only. |
| `Burst(n)` | `n` appends then one `Commit`: more records than the ring holds. |
| `CheckpointBounded(margin)` | `poll`, then `checkpoint_bound(&wal, durable, policy)`, then `wal.checkpoint(up_to)`. |
| `CheckpointRaw(k)` | `wal.checkpoint(durable − k)`, ignoring the replicas. This is how a replica gets stranded. |
| `PrimaryCrash` | Drop the `Shipper` and the `Wal` without committing; reopen the WAL; build a new `Shipper` on the same proxy addresses; bump `epoch`; forget the executor's holds. |
| `ReplicaRestart(i)` | `proxy.refuse(); proxy.cut_all(); server.stop()`; deep-check the log (below); start it again with the same `installed_i`; `accept_again()` unless `i` is partitioned. |
| `Partition(i)` / `Heal(i)` | `proxy.refuse()` + `proxy.cut_all()` / `proxy.accept_again()`. |
| `Reseed(i, x)` | Stop replica `i` as in `ReplicaRestart`; deep-check; pick `s` in `[max(oldest − 1, d_i) ..= durable]` from `x`; `begin_reseed(&wal, i, s)`; set `installed_i = Some(s)`; start it; `accept_again()` unless partitioned. The partition flag is preserved. |
| `Settle` | See below. |
| `Wait(ms)` | Sleep. Directed scripts only. |

- `installed_i` starts as `None` and is passed on **every** start of replica `i` (the
  integrator rule).
- **A receiver whose `run` has returned is down.** `run` returns on `RESEED_REQUIRED`. After
  every step, check `server.finished()`; for a finished server call `proxy.refuse()` at once.
  A down replica comes back only through `Reseed(i)`; `ReplicaRestart(i)` on it is a counted
  no-op.
- An op whose precondition does not hold (for example `Heal` on a replica that is not
  partitioned) is a counted no-op, never an error.
- **`Settle`:** poll about every millisecond until, for every replica that is up and not
  partitioned, either its tap equals `wal.durable_lsn()`, or the proxy's latest answered
  session for it starts with `First::Reseed`, or its server has finished. Fail after 20 s.
- **End of every script:** `Heal` both; `Reseed` every replica that is down or whose latest
  answer was `RESEED_REQUIRED`; `Commit`; `Settle`; stop both receivers and deep-check; require
  `d_i == wal.durable_lsn()` for **both**.

**Crash model, to be stated in the file header and in spec §15.4:** the process-crash state
machine. A dropped primary handle loses staged records and nothing else. A replica restart is
always clean (the receiver commits at session end), so a replica losing appended-but-
uncommitted records is not modelled. No SIGKILL, no power loss, no torn write, and a receiver
that did not really fsync would pass. All of those are RM7.

### The oracle (independent of the shipper's own counters)
State: `committed: BTreeMap<u64, Vec<u8>>` (never pruned), `staged`, the executor's own history
of `wal.oldest_lsn()` values, the executor's holds (`s` per replica: set at `Reseed`, cleared
when the proxy shows a served session with `HELLO.d == s`, or at `PrimaryCrash`), and per
replica `base_i` (first LSN of its current log) and the last deep-checked `d_i`.

**After every step, and inside `Settle` and `Burst`** (cheap, no receiver stopped):
- **R1, watermark form:** each replica's tap ≤ the oracle's highest committed LSN.
- **R4 and the wire rules:** every proxy's `violations()` is empty. The proxy checks
  `SERVING.from == HELLO.d + 1`, dense `RECORD` LSNs, ACK ≤ tap at forwarding time, frame
  parse and CRC, and that there is no `ERR` frame. No op here produces a legal `ERR`. In
  particular a correct replica is never ahead of a reopened primary in this crash model, so an
  `ERR(Contiguity)` after `PrimaryCrash` is a real breach: do not whitelist it.
- **R6, both directions**, per proxied session that has a first frame:
  `First::Reseed{oldest: o}` ⇒ `hello + 1 < o`; `First::Serving{oldest: o, ..}` ⇒
  `hello + 1 ≥ o`; and `o` is one of the values in the executor's `oldest` history between the
  session first being absent and now. Sessions with no first frame (cut, crash) are allowed.

**At each `CheckpointBounded`** (with `o0` / `o1` = `wal.oldest_lsn()` before / after, and
`t_i` = replica `i`'s tap read before the call):
- `unprotected` ⊆ the replicas whose latest proxied answer was `RESEED_REQUIRED` and that have
  no executor hold; `excluded`-style entries never appear.
- For every replica not in that expected set: `o1 ≤ max(o0, t_i + 1)`.
- For every replica with an executor hold `s`: `o1 ≤ max(o0, s + 1)`.

**At each `Reseed`:** `report.set_aside.is_some() == (d_i < s)`, and the started server's
`watermarks.durable_lsn() == max(d_i, s)`.

**Deep check** (whenever a receiver is stopped):
- `receiver.durable_lsn()` ≥ the previous deep-checked `d_i` and ≥ the tap read just before
  the stop, unless this start set the log aside.
- **R5:** the log is exactly the dense run `base_i ..= d_i`.
- **R2 + R9:** every record equals `committed[lsn]` byte for byte. An LSN not in `committed` is
  an **R1** breach.
- A set-aside directory still holds the old log: readable, dense, matching `committed`.

Asserts must hold in **every** thread interleaving. Never assert on a transient status or an
exact session count.

### Generator
Weighted ops (no `Wait`), at most about 40 per script, boundary-biased lengths (0, 1, 8,
`max_record_size`). `PROPTEST_CASES` overrides the case count; default 24 per PR. Add a
scheduled workflow `replica-model.yml` (nightly + dispatch, not per PR) that runs 2,000 cases
and the corpus test, with a banner saying what it is, modelled on `replica-loom-deep.yml`.

### Coverage (anti-vacuity; these are counters, not oracles, so shipper counters are fine)
- catch-up episodes without a new session (`Shipper::catch_up_events(i)` delta with an
  unchanged proxy session count; sum before each `PrimaryCrash`, which resets it);
- sessions that delivered records with no catch-up episode (pure ring streaming);
- `RESEED_REQUIRED` answers; completed re-seeds; set-asides; re-seeds that kept the log;
- primary crashes that lost staged records whose LSNs were later committed with **different
  bytes**;
- replica restarts with a live session; heals followed by a resumed session;
- bounded checkpoints that advanced `oldest_lsn`; bounded checkpoints with a hold in place;
- no-op ops.

- **Directed scripts:** one hand-written `&[Op]` per mechanism, each asserting its own counter
  is non-zero. They run on every `cargo test`. One of them also asserts, after a `Settle` with
  both replicas converged and no hold, that `checkpoint_bound(..)` returns
  `up_to == durable − margin` with both lists empty (a bound that always returns 0 must not
  pass).
- **Corpus test:** a fixed-seed run of the generator (a few hundred scripts; `#[ignore]` if it
  takes more than about 60 s, and then run by the scheduled workflow) asserts every counter is
  non-zero across the corpus and that no-ops are under half of all ops.

### Mutation rows
Apply each to `src/`, show the named directed script failing on the named check with its
message, revert. Put the table in the PR. The designer re-derives them.

| # | Mutation | Script and the check that must fire |
|---|---|---|
| 1a | `capture` also releases | `Settle, Append, Wait(50), Commit`: tap above committed at the step after `Wait` |
| 1b | same | `Settle, Append, Wait(50), PrimaryCrash, Poll…`: the proxy's `ERR(Contiguity)` from the primary |
| 3 | receiver ACKs `last_lsn` before its `commit` | proxy ACK ≤ tap. A race: `batch_records = 1`, many small commits, run 20 times, report the failure count, require ≥ 1 |
| 4 | join never answers `RESEED_REQUIRED` | R6 (`Serving` with `hello + 1 < o`) |
| 5 | join answers `RESEED_REQUIRED` at `d + 1 == oldest` | R6, reached by `Reseed(i)` with `s = oldest − 1` after a checkpoint |
| 6 | catch-up starts one record late | state which fires: the proxy's `SERVING.from` (mutation in `from`) or `ERR(Contiguity)` (mutation in the cursor) |
| 7 | the first live record after a catch-up is sent twice | with `send_check` intact: `ERR(Contiguity)`; say whether dense-LSN can be reached without also disabling `send_check` |
| 8 | `open_seeded` keeps the log when `durable < s` | the `Reseed` assert on `set_aside` |
| 9 | `checkpoint_bound` ignores the re-seed hold | the hold clause (`o1 > s + 1`). Script: `Settle`, `Partition(1)`, bursts, `CheckpointRaw(0)`, `Heal(1)`, poll until `First::Reseed`, `Partition(1)`, `Reseed(1, s = durable)`, bursts, settle replica 0, `CheckpointBounded(0)` |
| 10 | `checkpoint_bound` ignores `acked` | the tap clause, with replica 1 partitioned but served before |
| 11a | a payload byte is changed after the CRC is computed | the proxy's frame parse (`WireCrc`) |
| 11b | a payload byte is changed **before** the CRC is computed | only the R9 deep check: this row shows the deep check is needed |
| 12 | (harness) the oracle inserts into `committed` at `Append` | script 1a must then **pass** under mutation 1: show it, to prove the insertion point matters |

Not claimed here: a catch-up ceiling of `wal.last_lsn()` instead of `released`. In this crash
model `released == durable` at every `poll` and staged records are not readable, so it cannot
be observed; it needs on-disk records above `released` that are later lost (RM3's T8b, and
RM7). Say so in the spec.

If a row cannot be made to fail as stated, say so and say why. Do not weaken the row.

## Guardrails
- Root `src/` and root tests untouched. `crates/open-wal-replica/src/` untouched (see top).
- Existing replica tests untouched, except additive helpers in `tests/common/mod.rs`.
- No new runtime dependency. Dev-dependencies: only what is already there.
- A flaky assert is a harness bug. Run the directed scripts 20 times, and 20 times pinned to
  one CPU (`taskset -c 0`), before pushing; report the counts.

## Docs
- Replace the body of spec §15.4 with a summary of the above (ops, oracle, coverage, crash
  model, and that R2/R5/R9 are checked when a receiver is stopped and at script end, not after
  every step) and add "kickoff H" to the RM6 line in §14.
- Copy this file to `docs/kickoff_h_replica_rm6.md` in your branch.
- `crates/open-wal-replica/CLAUDE.md`: a status entry.

## Before pushing, run
`cargo test -p open-wal-replica` three times; `cargo test` at the root; clippy `-D warnings`
for the replica (normal and `--cfg loom`); `cargo fmt --all -- --check`;
`cargo +1.85.0 check -p open-wal-replica --all-targets --locked`; the loom suite;
`PROPTEST_CASES=500` on the model test once, with its wall time; `actionlint` on the new
workflow.

## Definition of done
The executor, generator, directed scripts and corpus test are green; every mutation row is
shown failing (or explained); the 500-case run is clean; spec and status updated. Open a PR
against `main` titled "open-wal-replica RM6: model / oracle test (§15.4)". Report CI only after
observing it. The designer reviews against the diff; the owner merges.
