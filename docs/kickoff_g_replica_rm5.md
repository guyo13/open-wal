# Kickoff G — `open-wal-replica` RM5: checkpoint bound, promotion, former-primary rejection

> **Status: DRAFT (2026-11-28).** One independent critique pass is pending.

You are implementing **RM5** of `open-wal-replica`. It is mostly tests and documentation; the
only new code is one helper on `Shipper`.
- **`checkpoint_bound`**: turns the replicas' state into the `up_to` the integrator passes to
  `wal.checkpoint`, with an explicit policy for lagging, archive and abandoned replicas.
- **Promotion** (manual failover) and **former-primary rejection** already work with what
  RM3 and RM4 built. RM5 proves them with scenario tests and writes the operator runbook.

**Do not touch `open-wal`'s `src/`.** No wire-protocol change.

## Read first — in this order, before any code
1. `crates/open-wal-replica/CLAUDE.md`.
2. `docs/replica_design_v1.md`: **§11 and §11.1** in full (the build contract for the
   helper), **§12, §12.1, §12.2** (the procedure the tests enact), then §5 (R1, R5, R6, R7),
   §9 steps 1–3, §10–§10.2, §15.3.
3. `src/shipper.rs`: `Reseed` and `Reseed::on_answer`, `retention_floor`, `replica_acked_lsn`,
   `begin_reseed`; where a join is answered in `poll`.
4. `tests/common/mod.rs`: the proxy oracle, `SeededServer`, `Fake`, `DurableTap`; and
   `tests/reseed.rs` for how RM4 drives a real `Shipper` with a real `Receiver::run`.

## Scope (the spec is authoritative; this is the checklist)
1. **`RetentionPolicy`, `CheckpointBound`, `Shipper::checkpoint_bound(&self, wal, snapshot_lsn,
   &policy)`** exactly as §11 defines: the seven rows, first match wins; `up_to =
   min(snapshot_lsn, smallest term)`; saturating subtraction; `unprotected` ascending and
   without duplicates; `UnknownReplica` for an unknown id in `pinned` or `excluded`.
   - `RetentionPolicy` implements `Default` (margin 0, no `max_lag`, empty lists) and `Clone`.
   - The function is read-only: `&self`, no state change, no I/O beyond reading
     `wal.durable_lsn()`.
2. **`seen`**: writer-thread state beside `needs_reseed`, set inside the same
   `Slot::answer` closure when a join is answered Serve or `RESEED_REQUIRED`; not set by a
   rejected join or by any chunk answer. `Shipper::replica_seen(id) -> Option<bool>`.
3. **Operator runbook**: a new book chapter `book/src/replication.md` (add it to
   `SUMMARY.md`) covering, from §11–§12 and §10: the checkpoint policy and what each
   `RetentionPolicy` field trades; archive replicas; re-seeding a replica; promotion step by
   step; why a former primary must be wiped, and that the primary's rejection is only a
   tripwire; what is lost on failover. Mirror every code snippet in a test, as the existing
   `tests/book_examples*.rs` files do for the WAL (put it in the replica crate's tests).
4. **Docs**: crate `CLAUDE.md` (status entry with the mutation table; the integrator
   obligations for the checkpoint policy now name `checkpoint_bound`; the RM5 row), crate
   rustdoc.

## Edits allowed to existing tests
None to test bodies. Additive helpers in `tests/common` are allowed. If an existing test
needs an edit, stop and flag it.

## Anti-vacuity rule
Each test states what it observes that would differ on a broken build. Each mutation row is
applied, the named test shown failing with its message, and reverted; the table goes in the
PR and the crate `CLAUDE.md`. A test that passes with its mutation applied is too weak: fix
the test, never the mutation. A shipper-reported status or counter is reachability evidence,
never the oracle. A scenario that never reaches the state it claims to test (a replica that
was never actually behind, a checkpoint that deleted nothing) must fail, not pass: assert the
precondition.

## Tests — new file `tests/policy.rs` unless stated
- **G1 — the bound table (real WAL, fake replicas, one `poll` per step).** One row per §11
  rule and per boundary:
  - excluded ⇒ no term, listed;
  - a hold ⇒ exactly `s`, with `margin > 0` configured (the margin must not apply);
  - `needs_reseed` without a hold ⇒ no term, listed; with a hold ⇒ row 2 wins;
  - unseen ⇒ term 0, even with `max_lag = Some(0)`, and even when `pinned`; not listed;
  - pinned and far behind with `max_lag = Some(1)` ⇒ still protected;
  - `max_lag` boundary: `durable − acked == m` protected; `== m + 1` unprotected and listed;
  - `margin` larger than `acked` ⇒ term 0, no underflow;
  - every replica unprotected ⇒ `up_to == snapshot_lsn`;
  - `snapshot_lsn` below every term ⇒ `up_to == snapshot_lsn`;
  - an id in both lists ⇒ excluded; an unknown id in either list ⇒ `UnknownReplica`;
  - `unprotected` is ascending and has no duplicate;
  - `seen`: false before any join; true after Serve; true after `RESEED_REQUIRED`; still
    false after a rejected join (`d > durable`).
  - Mutations: margin applied to a hold; unseen treated as acked 0 under `max_lag`;
    `max_lag` compared with `>=`; pinned not exempt from `max_lag`; `excluded` ignored;
    `needs_reseed` given a term; `up_to` allowed above `snapshot_lsn`; `seen` set on a
    rejected join; `seen` never set on `RESEED_REQUIRED`. Each fails a named row.
- **G2 — archive replica keeps the whole log (real `Shipper`, real `Receiver::run`, proxy).**
  - Two replicas: A (archive, in `pinned`, never checkpoints) and B (ordinary). The primary
    uses small segments, appends, and after every roll calls
    `checkpoint(checkpoint_bound(wal, wal.durable_lsn(), &policy).up_to)` with
    `max_lag = Some(small)`.
  - During the run A is disconnected (proxy paused) for long enough that it falls more than
    `max_lag` behind, then reconnected; and the primary is restarted once in the middle (drop
    the `Shipper` and the `Wal`, reopen both).
  - Assert, from A's own WAL at the end: `oldest_lsn == 1`; records `1..=durable` are
    byte-identical to what the test appended; from A's proxy: no `RESEED_REQUIRED` in any
    session. Preconditions asserted: the primary's `oldest_lsn` advanced at least three times
    (checkpoints really deleted segments), and A really was more than `max_lag` behind while
    disconnected.
  - **Negative control:** the same run with A not pinned: A is listed in `unprotected` while
    it is behind, and its reconnect is answered `RESEED_REQUIRED`.
  - Mutation: pinned not exempt ⇒ the main test fails on the wire.
- **G3 — a primary restart does not strand healthy replicas.** Two real replicas streaming;
  the policy has `max_lag = Some(small)`. Restart the primary (new `Wal` handle, new
  `Shipper`) while both replicas are caught up, keep both proxies paused, append and roll
  several segments, and call `checkpoint_bound` after each roll: `up_to` must be 0 and
  `unprotected` empty for as long as the replicas are unseen, and `wal.oldest_lsn()` must not
  move. Then resume the proxies: both replicas are served (no `RESEED_REQUIRED`), and the
  bound rises.
  - Mutation: unseen treated as lagging ⇒ `up_to > 0` before the HELLOs, and the replicas
    are answered `RESEED_REQUIRED`.
- **G4 — promotion (the §12.1 procedure, end to end).**
  - Setup: primary P with replicas A and B, all real. Stop the stream so that A and B end at
    different durable LSNs (pause B's proxy, let A get further), with P holding a durable
    tail neither has. Record each node's durable LSN.
  - Promote: drop P entirely (its directory is kept for G5). Take the replica with the
    higher durable LSN (assert it is A, and that A's log is a byte-identical prefix of P's).
    Open A's directory as a writer (`Wal::open`), start a `Shipper` on it whose only replica
    is B, keep appending new records on A.
  - Assert: B is served from `B.durable + 1` (proxy: `SERVING.from`), no `RESEED_REQUIRED`,
    no `ERR`; B's records `≤` its pre-promotion durable LSN are unchanged byte for byte (read
    them before and after); at the end B's log equals A's; the records P had beyond A's
    durable LSN appear on neither (they are the lost tail), and the LSNs they occupied now
    hold A's new records.
  - Precondition asserted: `A.durable > B.durable` and `P.durable > A.durable` before the
    promotion.
  - Variant: promote the **lower** replica (B) and point A at it: A's HELLO is rejected with
    `ERR(Contiguity)` while B's durable LSN is below A's. This is the §12.1 step-2 rule seen
    from the wire; state in the test that it is the tripwire, not a guard.
- **G5 — a former primary is rejected, then re-seeded.** Continue from G4's state.
  - Open P's old directory as a `Receiver` and add it to A's `Shipper` as a replica (a new
    `Shipper` on A is fine). While `P.durable > A.durable`: P's HELLO is answered
    `ERR(Contiguity)`, no record is sent to it (proxy), `replica_seen` stays false for it,
    and P's log is unchanged.
  - Wipe and re-seed P the documented way: remove its directory, `begin_reseed` on A at
    `s = A.durable`, `open_seeded(dir, cfg, Some(s), ..)`, run. P is served from `s + 1` and
    converges on A.
  - Mutation: step 2 of the join decision removed (`d > durable` served) ⇒ the first half
    fails. (This row exists in RM3's T3; re-run it here against this scenario.)
- **G6 — book snippets compile and run** (`tests/book_replication.rs`): every code block of
  the new chapter mirrored as a test.

## Guardrails
- No change to `open-wal`'s `src/`, to `ring.rs`, to `slot.rs`, or to the wire protocol.
- `checkpoint_bound` never calls `checkpoint` and changes no state.
- `seen` is writer-thread state only; no new atomic.
- `checked_next()` for every LSN step; saturating subtraction only where §11 says so.
- Never weaken a test to make it pass.

## Before pushing, run
- `cargo test -p open-wal-replica` three times; G2–G5 twenty times each (they involve
  scheduling); `cargo clippy -p open-wal-replica --all-targets -- -D warnings` (also with
  `RUSTFLAGS="--cfg loom"`); `cargo fmt --all -- --check`; `cargo +1.85.0 check -p
  open-wal-replica --all-targets --locked`; the loom suite (unaffected: 12 of 12); `mdbook
  build`.
- Root `cargo test`; `git diff origin/main -- src tests benches fuzz` is empty.

## Definition of done
- §11 is implemented as specified; G1–G6 are green, every mutation row shown failing and
  reverted, the table in the PR and the crate `CLAUDE.md`.
- No existing test was edited.
- Open a PR against `main` titled "open-wal-replica RM5: checkpoint bound, promotion,
  former-primary rejection (§11–§12)". State what CI showed only after observing it. The
  designer reviews against the diff and re-derives the mutation rows; the owner merges.
