# Kickoff J — `open-wal-replica` RM7b: power loss, failed commits, replica poison, a driven re-seed

RM7a built the multi-process harness (`crates/open-wal-replica-harness`, spec §15.8.1). RM7b
uses it for the faults RM7a could not produce: **power loss** (LazyFS), a **failed
`fdatasync`** (the EIO shim), a **poisoned replica**, and a **re-seed driven from outside**.
It finishes §15.5.

## Read first
1. `crates/open-wal-replica/CLAUDE.md`, root `CLAUDE.md` (prime directives; the M3 / M8
   entries on LazyFS, the EIO shim, verdicts and anti-vacuity).
2. `docs/replica_design_v1.md` §4, §10–§11, §15.5, §15.8 and §15.8.1.
3. The harness as merged: `crates/open-wal-replica-harness/` (driver, proxy, validator, the
   node binaries, `tests/`).
4. LazyFS tooling: `scripts/lazyfs-gate.sh`, `tests/lazyfs_gate.rs` (`clear_cache` and its log
   barrier), `.github/workflows/lazyfs.yml`.
5. The EIO shim: `tests/fault/eio_preload.c`, `scripts/m8/fsync-fault.sh`,
   `scripts/replica/poisoned-primary.sh`, `crates/open-wal-replica/tests/poisoned_primary.rs`.
6. `docs/mutation-rows/` on `claude/epic-hopper-2jb32q` (copy `seed/` and `README.md` over the
   ones on `main`; you add to them).

## Environment
- LazyFS needs FUSE. `scripts/lazyfs-gate.sh deps|build|mount` sets it up. In agent
  sandboxes the spdlog tarball download can be refused by the proxy while `git clone` works:
  the workaround is in root `CLAUDE.md` (the Spec v7 status entry).
- **If you cannot run LazyFS, stop and report it.** Do not mark the LazyFS cells done on a
  build that never mounted it. CI's FUSE job is evidence only for what its log shows ran.
- `clear-cache` is **global to the mount**. So: at most one node's WAL directory is on the
  mount in any run, the other nodes and **every ledger, status, control and proxy file** are
  on the ordinary filesystem, and the LazyFS runs are serial.

## A. Power loss on the primary (the §15.5 headline)
The primary's WAL directory is on the LazyFS mount. A **power cut** is: SIGKILL the primary,
then `lazyfs::clear-cache` (wait for the log barrier), in that order. The replicas keep
running: they are other machines.

- **A1, deterministic: a commit in flight.** A new `LD_PRELOAD` shim in the harness crate
  (**hold-in-fdatasync**): on the n-th `fdatasync` of a file whose path ends in `.wal`, write
  a marker file (path, count) and block forever. Run the primary under it with replicas
  `Streaming`. When the marker appears the batch is written into LazyFS's cache and not
  synced. Power-cut. Restart the primary without the shim; heal; quiesce; validate.
  - The driver must know, from files, the first and last LSN of the batch that was being
    committed (add a status line before `commit` for runs that ask for it).
  - **Anti-vacuity:** the primary's recovered `durable_lsn` is below that batch's last LSN
    (the cut really lost it) and at or above the previous `BATCH.last_lsn`; otherwise
    INCONCLUSIVE. No proxy file shows an ACK at or above the batch's first LSN before the
    restart.
  - Choose `n` so the held call is a record commit, not a segment's creation sync, and say
    how the cell proves which it was.
- **A2, split batch in flight.** Small segments so one batch spans two; hold the second
  segment's `fdatasync`. After the cut the first segment's records are durable and the
  second's are gone. Same asserts; the recovered `durable_lsn` is strictly inside the batch.
- **A3, random.** 30 seeded power cuts at random times under load with small segments (so
  rolls, splits and checkpoints are in flight), each followed by a restart; one validation at
  the end, plus rule 1 after every restart (`START.durable` ≥ the last `BATCH.last_lsn`: WAL
  D1 under power loss).
- **Validator.** Rule 2's incarnation rule already does not assume the unledgered tail
  survived; check that it holds when an incarnation's unsynced records vanish and the next
  incarnation writes the same LSNs with different bytes.

## B. Power loss on a replica
The replica's WAL directory is on the mount; the primary is not.
- **B1, deterministic:** the hold-in-fdatasync shim on the replica. Marker, power-cut,
  restart, heal, quiesce, validate. Anti-vacuity: the replica's recovered `durable_lsn` is
  below the highest `RECORD` LSN the proxy forwarded before the cut. Rule 3 is the point: no
  `HELLO.d`, ACK or heartbeat value above what survived.
- **B2, random:** 30 seeded replica power cuts while streaming, 30 while catching up.

## C. A failed `fdatasync` on the primary (split-batch commit failure)
The EIO shim returns a fake error and drops nothing, so by itself the "lost" segment survives
in the page cache. To make it really lost, **combine it with LazyFS**:
- **C1:** primary on the mount, small segments, EIO on the second segment's `fdatasync` of a
  split batch. Expect: the primary exits with its "commit failed" code, having written no
  `BATCH` line and called no `on_commit` for that batch. Then `clear-cache`. Restart without
  the shim; quiesce; validate. Anti-vacuity: the shim reports it injected; the recovered
  `durable_lsn` is the first segment's last LSN. No proxy file shows an ACK inside the batch
  before the restart.
- **C2 (per PR, no LazyFS):** the same without `clear-cache`. The records of the failed
  segment survive and are served after the restart; the run must still PASS (they are durable
  now). This is the cell that keeps running where FUSE is absent.

## D. A poisoned replica
EIO on a replica's `fdatasync` (no LazyFS needed). Expect: the replica sends `ERR(Poisoned)`
and exits with its "poisoned" code; restarted without the shim it is served again and
converges.
- Rule 7 gains a third allowed replica error: exactly one `ERR(Poisoned)` in a session the
  driver marked (a driver-written line in the proxy file, as for `corrupt` / `dup` / `drop`),
  and nowhere else.
- Rule 3 must hold: nothing acked above what the replica recovers.
- One more cell with the replica on LazyFS and `clear-cache` after its exit.

## E. A driven re-seed
- **Control.** A new primary control command, `reseed <replica> now`: the primary takes
  `s = wal.durable_lsn()`, calls `begin_reseed(&wal, id, s)`, and reports
  `reseed id=<id> s=<s>` (or the error) in its status file. Also `end_reseed <replica>`.
- **Flow (E1).** `max_lag: Some(m)`, the replica not pinned. Partition it until it is given
  up and a checkpoint has passed it (status shows `oldest > acked + 1`); heal; it is answered
  `RESEED_REQUIRED` and exits with its "told to re-seed" code; the driver sends `reseed`,
  reads `s`, starts the replica with `--installed s` (there is no snapshot to copy: payloads
  are derived); it says `HELLO{s}`, is served from `s + 1`, converges.
- **Validator, for a replica the run says was re-seeded at `s`:**
  - rule 6 expects, instead of "nothing": `RESEED_REQUIRED` only in sessions before the
    re-seed, exactly one `.stale.` directory, and `base == s + 1`;
  - rule 2 runs on the set-aside log too (dense, derived payloads) and on the new log from
    `s + 1`;
  - rule 3 checks each proxy value against the log that was current when it was sent;
  - rule 5 as usual.
- **E2, primary restart mid re-seed.** SIGKILL the primary after `begin_reseed` and before
  the replica's `HELLO{s}`; restart it (the hold is gone, R7). The replica must still be
  served at `HELLO{s}`: an unseen replica pins the bound at 0. Assert no second
  `RESEED_REQUIRED`.
- **E3, replica killed during its re-seed start.** 20 seeded SIGKILLs of the replica between
  its start with `--installed s` and its first ACK, each followed by a start with the same
  `--installed s`. Converges; exactly one `.stale.` directory at the end (the stateless rule
  of §10.1).
- **E4, re-seed while the old incarnation is still connected.** Send `reseed` for a replica
  that is `Streaming` (never stranded), then restart it with `--installed s`. The hold must
  be released only by the `HELLO{s}` join (RM4's `d == s` rule; a survivor of the RM6 model).
  Assert from the status file that `retention_floor` / the bound stays at `s` until then, and
  recovers after.

## Negative controls (each must FAIL; the table, with messages, goes in the PR)
| # | Mis-build | Cell | Must fail |
|---|---|---|---|
| N6 | `repl_primary --inject-release-on-capture` | A1 | rule 2: a replica is durable above the primary's recovered `durable_lsn` |
| N7 | feature `inject_ack_before_commit` (its own build, as N2) | B1 | rule 3 |
| N8 | `repl_primary --inject-on-commit-after-failed-commit`: on a commit error, call `on_commit(wal.last_lsn())` before exiting | C1 | rule 2 (and an ACK inside the batch before the restart) |
| N9 | `repl_primary --inject-no-reseed-hold`: `reseed` reports `s` without calling `begin_reseed` | E1, with the replica's start delayed until status shows `oldest > s + 1` (else INCONCLUSIVE) | rule 6: `RESEED_REQUIRED` after the re-seed |
| N10 | validator sanity, hand-made: a set-aside log with a flipped byte; a proxy value above the set-aside log's durable LSN in a pre-re-seed session; `base != s + 1` | `repl_validate` tests | rules 2, 3, 6 |
| N11 | LazyFS itself: a cell that writes without `fdatasync`, cuts, and reads back | the driver | the write is gone; if it is not, every LazyFS cell is HARNESS-ERROR |

Library mutation rows to show as well (apply, run the named cell, revert; add them to
`docs/mutation-rows/seed/`): hold released on any Serve (E4); `open_seeded` keeps a stale log
(E1); receiver does not exit on `RESEED_REQUIRED` (E1); receiver sends no `ERR(Poisoned)` (D).

**Not claimed, to be stated in the spec:** a catch-up ceiling above `released` on a poisoned
primary (the writer never polls again in these binaries; RM3's T8b covers it in-process).

## Where it runs
- **Per PR, hosted runner, no FUSE** (the existing harness job): C2, D, E1–E4, N9, N10.
- **The FUSE job** (`lazyfs.yml`, blocking): A1–A3, B1–B2, C1, D on LazyFS, N6, N7, N8, N11,
  through a script `scripts/replica/harness-lazyfs.sh` that reuses `lazyfs-gate.sh` for
  build / mount / unmount. A LazyFS test run without the mount environment must print
  "NOT EXERCISED" and the script must fail, never pass.
- Shims are compiled by the tests or the script with `cc`; no `cc` is HARNESS-ERROR.

## Guardrails
- Root `src/` and `crates/open-wal-replica/src/` untouched (the N2 feature already exists).
- Existing tests untouched; RM7a's cells and rules keep passing unchanged except where this
  kickoff extends a rule.
- No sleeps as synchronization; a missed deadline is INCONCLUSIVE; a real bug is FAIL (the
  triage rule of RM7a).
- A flaky cell is a harness bug: run each new test file 10 times (LazyFS files 5 times)
  before pushing; report every non-PASS.

## Docs
- Spec §15.5 (what is now covered, cell by cell, and what is still not claimed), §15.8.1
  (the hold shim, the `reseed` control, the re-seed-aware rules, where each cell runs), §14
  (RM7b, kickoff J).
- `crates/open-wal-replica/CLAUDE.md` status entry; the harness `README.md`.

## Before pushing, run
The harness suite three times and the N2 / N7 builds; `scripts/replica/harness-lazyfs.sh all`
(report its output); `cargo test -p open-wal-replica`; root `cargo test`; clippy and fmt for
all three crates; MSRV check for the harness; `shellcheck` on new scripts; `actionlint` on
changed workflows if available, else say so.

## Definition of done
A–E green with every anti-vacuity condition observed; N6–N11 and the four mutation rows
shown; spec and status updated. Open a PR against `main` titled "open-wal-replica RM7b: power
loss, failed commits, replica poison, driven re-seed (§15.5)". Report CI only after observing
it, including the FUSE job's log lines that show the LazyFS cells ran. The designer reviews
against the diff; the owner merges.
