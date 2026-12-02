# Kickoff K — `open-wal`: make the recovered tail durable before `open` reports it (D1)

You are fixing one durability bug in the root crate `open-wal`. It is small and independent
of the replica work, but the replica's RM7b tests depend on it.

## The bug (reproduced on LazyFS by the designer, 2026-12-02)
`Wal::open` reads the active segment, finds a clean dense run, and reports its last record as
`durable_lsn`. It never syncs that segment. The only data syncs are in `commit`
(`src/wal.rs`, the per-segment `sync_data_fully`), in `segment::create`, and in torn-tail
zeroing. So after a **process** crash between `commit`'s `pwrite` and its `fdatasync`, the
records are in the page cache, recovery accepts them (they are CRC-valid), and `open` calls
them durable although nothing ever synced them.

Sequence, 4096-byte segments, 18 records fill segment 1:
1. Two batches committed: `durable = 12`.
2. A third batch (13–18) is written; the process dies before `fdatasync` returns.
3. Restart: `open` reports `durable = 18`, tail `Clean`.
4. One more batch (19–23). It does not fit, so `commit` rolls with an **empty prefix**:
   segment 1 is sealed without a sync, segment 2 is created and synced. `commit` returns
   `Ok(23)`.
5. Power loss.
6. `open` fails with `ContiguityViolation`: segment 1 holds 1–12, segment 2 starts at 19.

That is a D1 / D2 / D9 violation after a returned `Ok`. Without step 4 the weaker form
already holds: `open` reported `durable = 18` and after a power loss it is 12, so anything
that acted on the reported value (a replica's `HELLO`, a shipper's release) was wrong. On a
real kernel the window is the page-cache writeback interval after the restart.

## Read first
1. Root `CLAUDE.md`: prime directives, D1–D12, the fsync discipline.
2. `docs/wal_design_v7.md` §4, §7.3–§7.4, §8.1–§8.2.1, §8.4, §12, §14.4.
3. `src/wal.rs` (`open_seeded`, `recover_all`, `commit`, `roll`), `src/recovery.rs`,
   `src/segment.rs` (`sync_data_fully`, `zero_to_eof`).
4. `tests/lazyfs_gate.rs`, `scripts/lazyfs-gate.sh`, `scripts/m8/dirfsync-presence.sh`,
   `scripts/m8/parent-dirfsync-presence.sh`.

## The rule to implement (NORMATIVE; write it into the spec as given)
**`open` never reports a `durable_lsn` that covers a record it has not made durable.** After
recovery has chosen the active segment and its tail, and before `open` returns `Ok`, the
active segment is synced once with `sync_data_fully` (so macOS gets `F_FULLFSYNC`).
- It applies to every `open` that recovers an existing log, whatever the tail state. Where
  torn-tail zeroing already synced the file, one sync is enough; do not sync twice.
- A cold start is unchanged (`segment::create` already syncs).
- A failure of this sync is returned from `open` as `WalError::FsyncFailed`. No handle exists
  yet, so nothing is poisoned.
- Sealed segments are not synced at open: in normal operation a segment is synced by the
  commit that filled it before the next one is created, and with this rule a recovered active
  segment is synced before it can be sealed. State that reasoning in the spec, and state the
  one residue: a log last written by a build **without** this fix, which rolled after an
  unsynced recovery and has not yet been through a power loss or writeback.

**Invariant for the spec (§8.1 / §4):** every LSN `≤` the `durable_lsn` reported by `open` is
on stable storage when `open` returns.

## Guardrails
- **No change** to `append`, `commit`, `roll`, `checkpoint`, `classify`, `record::decode`,
  the reader, the sentinel rule or the on-disk format. Recovery's classification is
  unchanged: the fix adds one sync after it.
- **Zero edits to existing tests, benches, bins and fuzz targets**, unless one asserts an
  exact syscall count that this rule changes; then name it in the PR and change only that
  number. Run the existing suite unchanged first and say what happened.
- Do not touch `crates/`. No new dependency. Do not bump the crate version.
- **Fuzz clock:** unchanged (designer decision: no classifier or decoder change).

## Tests
- **K1, the bug, on LazyFS (the gate).** In `tests/lazyfs_gate.rs` style (`#[ignore]`,
  LazyFS environment, serial). Build the "written, never synced" state without a crash:
  commit records normally, drop the handle, then `pwrite` further valid encoded records into
  the active segment through a plain file handle (the `fuzzing` feature's encoders, as the
  existing recovery tests fabricate records) and do **not** sync. Then:
  - K1a: `open` reports them durable; `clear-cache`; `open` again reports the same
    `durable_lsn` and replays them byte for byte.
  - K1b, the six-step sequence above: after the reopen, one commit that rolls with an empty
    prefix returns `Ok`; `clear-cache`; `open` succeeds and replays a dense
    `1 ..= durable_lsn` including the records of both segments.
  Wire both into `scripts/lazyfs-gate.sh run`.
- **K2, syscall presence (per PR, `strace`), the guard where FUSE is absent.** A script
  modelled on `parent-dirfsync-presence.sh`: reopening a log with records issues at least one
  `fdatasync` (or the platform's equivalent) on the active segment's file between the open of
  that file and the return of `Wal::open`; a cold start issues none beyond what it issues
  today. Add it to `ci.yml` beside the other presence jobs. No `strace` is a loud failure.
- **K3, unit:** a failing sync at open returns `FsyncFailed` (use the existing EIO shim
  machinery of `tests/fsync_fault_gate.rs` if it reaches `open`; if it cannot, say so and
  cover it by reading the code path in the PR).
- **Mutation rows — each applied, the named test shown failing with its message, reverted:**
  | Mutation | Must fail |
  |---|---|
  | no sync at open | K1a, K1b, K2 |
  | sync only when the tail was torn (the old behaviour, restated) | K1a, K1b, K2 |
  | sync the first segment instead of the active one | K1b (two segments), K2 |
  | sync after `open` has already built the report but swallow its error | K3 |
- **Negative control for K1 itself:** show K1b failing on unmodified `main` with
  `ContiguityViolation` (that is the reproduction), before the fix.
- Add the mutation patches to `docs/mutation-rows/seed/` (copy the directory from
  `claude/epic-hopper-2jb32q`) in the format of the files there.

## Docs
- `docs/wal_design_v7.md`: a changelog entry (durability fix, no format or API change); the
  rule in §8.1 / §8.2; the invariant; a §14.4 row for K1 and K2; §14.12 / §14.13 rows.
- Root `CLAUDE.md`: one line in the fsync-discipline rule ("recovery: `open` syncs the active
  segment before it reports `durable_lsn`") and a LATEST status entry with the mutation table.
- Book / README only if they describe what `open` syncs.

## Before pushing, run
`cargo test` and `cargo test --features fuzzing`; clippy `-D warnings` (both); fmt;
`cargo +1.85.0 check --all-targets --locked`; `cargo bench --no-run`;
`cargo test -p open-wal-replica` and `-p open-wal-replica-harness`; the fuzz smoke for all
four targets; `scripts/lazyfs-gate.sh all` (report its output; if LazyFS cannot be mounted,
stop and say so); all three strace presence scripts; `shellcheck` and `actionlint` on what
you add.

## Definition of done
The rule is implemented; K1–K3 green with every mutation row and the negative control shown;
the existing suite green; spec and `CLAUDE.md` updated. Open a PR against `main` titled
"open-wal: sync the recovered active segment before open reports durable_lsn (D1)". Report CI
only after observing it, including the LazyFS job's lines for K1. The designer reviews against
the diff; the owner merges.
