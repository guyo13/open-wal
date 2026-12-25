# Kickoff G — `open-wal-replica` RM5: checkpoint bound, promotion, former-primary rejection

> **Status: READY (2026-11-28).**
>
> **Critique pass 1** (independent, against the code, with experiments) found the term table
> safe (no state in which a protected replica loses a record it needs) and 2 blockers plus 7
> majors in the tests and the procedure, all fixed here and in §11–§12:
> - a paused proxy still lets the replica's HELLO through, so G3 could not keep replicas
>   unseen ⇒ the receivers are stopped instead;
> - G5 could not continue from G4's end state (the new primary has passed the old one by
>   then) ⇒ separate runs from one fixture, plus a test that pins the tripwire's limit;
> - bytes the old primary sent are still committed after it is gone, so a replica's durable
>   LSN can rise after it was "recorded" ⇒ §12.1 now says stop the receivers first;
> - a pause is not a disconnect, so G2's negative control could not fail ⇒ a real disconnect;
> - `max_lag` cut connected, catching-up replicas and could loop a re-seed ⇒ it now applies
>   only to a replica that is not in a session;
> - promotion ignored the promoted node's own `oldest_lsn` ⇒ a runbook step and a test;
> - an unseen replica pinned the log invisibly ⇒ `CheckpointBound.unseen`;
> - same-LSN payloads were identical on old and new primary, making "lost tail" unobservable
>   ⇒ payloads carry an epoch.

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
   min(snapshot_lsn, smallest term)`; saturating subtraction; `unprotected` and `unseen`
   ascending and without duplicates; `UnknownReplica` for an unknown id in `pinned` or
   `excluded`. "In a session" is `replica_status ∈ {Joining, CatchingUp, Streaming}`.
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
   obligations for the checkpoint policy now name `checkpoint_bound` and the "call `poll`
   first" cadence; the RM5 row), crate rustdoc. Replace the stale
   `min(snapshot, retention_floor() − margin)` formula in `src/shipper.rs`'s module and
   `retention_floor` docs and in the crate `CLAUDE.md` (it applies the margin to a hold and
   has no unseen / lag / pinned rule) with a pointer to `checkpoint_bound`.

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

## Test infrastructure notes (checked against the helpers)
- **`Proxy::pause` blocks only primary→replica bytes.** The replica's HELLO still reaches the
  primary and the join is answered. A pause is therefore neither "unseen" nor "disconnected".
  To make a replica unseen or absent, stop its receiver (or add a helper that refuses
  connections in both directions). To end an old session without delivering what is
  buffered, use `cut_current()`; never resume a paused old session afterwards.
- **The proxy records any `ERR` from the primary as a violation.** Tests that expect a
  rejection read the session log (`first == Err(Contiguity)`, zero records) and do not call
  `assert_clean` for that proxy.
- **Use `SeededServer`** (it seeds the tap from the opened WAL and runs `Receiver::run`) for
  any receiver opened on a directory that already holds records, and a fresh tap, proxy and
  `Shipper` after a wipe (a reused tap keeps the old, higher value).
- **`Receiver::run` does not return on `ERR`**: stop the server before removing its directory.
- **A `Shipper`'s replica list is fixed at `new`**: adding a replica means a new `Shipper`, on
  which every replica is unseen until its join is answered.
- **Payloads carry an epoch.** The shared `payload(lsn, len)` is a pure function of the LSN, so
  an old primary's record and a new primary's record at the same LSN would be identical. Add a
  helper that mixes in a per-primary tag, and use it wherever two primaries write.
- Passing `wal.durable_lsn()` as `snapshot_lsn` is a **test-only** shortcut for "checkpoint as
  much as the replicas allow". It must not appear in the book: WAL §9 forbids it as a policy.

## Tests — new file `tests/policy.rs` unless stated
- **G1 — the bound table (real WAL, fake replicas, `poll` immediately before each call).**
  Preconditions for every row: `durable > 0` and `snapshot_lsn` above the term under test,
  unless the row is about the snapshot. One row per §11 rule, ordering and boundary:
  - a hold ⇒ exactly `s`, with `margin > 0` configured (the margin must not apply);
  - a hold on an `excluded` replica ⇒ `s` (row 1 over row 2);
  - a hold on an unseen replica ⇒ `s`, not 0, and not in `unseen` (row 1 over row 4);
  - excluded ⇒ no term, in `unprotected`;
  - `needs_reseed` without a hold ⇒ no term, in `unprotected`; also when `pinned` (row 3
    over row 5);
  - unseen ⇒ term 0 and in `unseen`, even with `max_lag = Some(0)` and even when `pinned`;
    not in `unprotected`;
  - a replica whose join was rejected (`d > durable`) ⇒ still unseen, `up_to == 0`;
  - pinned, far behind, session ended, `max_lag = Some(1)` ⇒ still protected;
  - `max_lag` boundary, session ended: `durable − acked == m` protected; `== m + 1` not, and
    in `unprotected`;
  - **far behind but in a session** (a fake replica that was served and is still connected)
    ⇒ protected; the same replica after its session ended ⇒ unprotected;
  - margin exactness with `0 < margin < acked` ⇒ `acked − margin`; margin larger than `acked`
    ⇒ 0;
  - two protected replicas with different terms ⇒ the smaller; then swap which is smaller;
  - every replica unprotected ⇒ `up_to == snapshot_lsn`;
  - `snapshot_lsn` below every term ⇒ `up_to == snapshot_lsn`;
  - an id in both lists ⇒ excluded; an unknown id in either list ⇒ `UnknownReplica`;
  - `unprotected` and `unseen` ascending, no duplicate;
  - `replica_seen`: false before any join; true after Serve; true after `RESEED_REQUIRED`;
    still false after a rejected join. (`seen` after `RESEED_REQUIRED` affects only this
    accessor: row 3 comes before row 4. It has no mutation row.)
  - **Off-by-one, end to end:** with `acked` equal to the last LSN of a sealed segment, call
    `wal.checkpoint(up_to)` with `up_to == acked`, then let that replica say HELLO: it must be
    served, not answered `RESEED_REQUIRED`.
  - Mutations: margin applied to a hold; excluded checked before a hold; unseen checked before
    a hold; unseen treated as acked 0 under `max_lag`; `max_lag` compared with `>=`; pinned
    not exempt from `max_lag`; a replica in a session not exempt; `excluded` ignored;
    `needs_reseed` given a term; `max` instead of `min` over replicas; term `acked + 1`;
    `up_to` allowed above `snapshot_lsn`; `seen` set on a rejected join. Each fails a named
    row.
- **G2 — archive replica keeps the whole log (real `Shipper`, real `Receiver::run`, proxy).**
  - Two replicas: A (archive, in `pinned`, never checkpoints) and B (ordinary). Small
    segments. After every roll the primary calls `poll`, then
    `checkpoint(checkpoint_bound(wal, wal.durable_lsn(), &policy)?.up_to)`. `max_lag` is
    several times the largest commit batch.
  - Phase 1, both connected: assert the primary's `oldest_lsn` advanced at least three times.
  - Phase 2: disconnect A for real (stop its receiver after `cut_current()`), keep appending
    and checkpointing until A is more than `max_lag` behind. Assert: A is **not** in
    `unprotected`, and `wal.oldest_lsn() ≤ A.acked + 1` throughout.
  - Phase 3: restart the primary (drop the `Shipper` and the `Wal`, reopen both), then
    restart A's receiver. Keep going until A has caught up.
  - Assert at the end, from A's own WAL: `oldest_lsn == 1`; records `1..=durable` byte-identical
    to what the test appended. From A's proxies: no `RESEED_REQUIRED` in any session.
  - **Negative control** (same run, A not pinned): while A is away and more than `max_lag`
    behind it is listed in `unprotected`; assert `wal.oldest_lsn() > A.acked + 1` before A
    returns; A's next HELLO is answered `RESEED_REQUIRED`.
  - B's expected fate in both runs: connected throughout, never in `unprotected`, never
    answered `RESEED_REQUIRED`.
  - Mutation: pinned not exempt ⇒ the main run fails on the wire.
- **G3 — a primary restart does not strand healthy replicas.** Two real replicas, caught up;
  `max_lag = Some(small)`.
  - Stop both receivers, then restart the primary (new `Wal` handle, new `Shipper`).
    Precondition asserted: `replica_seen` is false for both and neither proxy has a new
    session.
  - Append and roll several segments. After each roll: `poll`, `checkpoint_bound`, **and
    `wal.checkpoint(up_to)`**. Assert each time: `up_to == 0`, `unseen == [0, 1]`,
    `unprotected` empty, `wal.oldest_lsn()` unchanged.
  - Restart both receivers: both are served (no `RESEED_REQUIRED`), `unseen` empties, the
    bound rises and a later checkpoint advances `oldest_lsn`.
  - Mutation: unseen treated as lagging ⇒ `up_to > 0` while unseen, the checkpoint deletes
    segments, and the replicas are answered `RESEED_REQUIRED`.
- **G4 — promotion (the §12.1 procedure, end to end).** Payloads tagged per primary.
  - Fixture (shared with G5 as a function, not as state): primary P with replicas A and B,
    all real. End B's session with `cut_current()` and stop its receiver while P keeps
    committing to A; then stop A's receiver the same way while P commits a tail neither has.
    Drop P; keep its directory. Read the three durable LSNs **after** both receivers are
    stopped. Preconditions asserted: `P.durable > A.durable > B.durable`, and A's log is a
    byte-identical prefix of P's.
  - Promote A: open A's directory with `Wal::open`, start a `Shipper` whose only replica is
    B, append new records (new epoch) past `P.durable`, restart B's receiver.
  - Assert: B's durable LSN did not change between the reading and the new `SERVING`; B is
    served from `B.durable + 1`; no `RESEED_REQUIRED`, no `ERR`; B's records `≤` its
    pre-promotion durable LSN are unchanged byte for byte; at the end B's log equals A's;
    at the LSNs of P's lost tail both A and B hold the new epoch's payloads, and P's old
    directory holds different bytes there (precondition for the comparison to mean anything).
  - Variant, lower replica promoted: promote B and point A at it. While `B.durable <
    A.durable`, A's HELLO is answered `ERR(Contiguity)` and A receives no record. The test
    says in a comment that this is the tripwire, not a guard.
  - Variant, promoted node has checkpointed: before the promotion, checkpoint A's own WAL so
    that `A.oldest_lsn > B.durable + 1`. B's HELLO to the promoted A is answered
    `RESEED_REQUIRED` (§12.1 step 2's `oldest_lsn` comparison).
- **G5 — a former primary is rejected, then re-seeded; and the limit of that rejection.**
  From the G4 fixture, in its own runs.
  - **Rejected while ahead.** Promote A but append fewer records than P's tail, so
    `P.durable > A.durable` (asserted at HELLO time). Open P's old directory with
    `SeededServer` behind a fresh proxy and start a `Shipper` on A with P as a replica. P's
    HELLO is answered `ERR(Contiguity)`; no record reaches P; `replica_seen(P)` is false; P's
    log is unchanged; and after a `poll`, `checkpoint_bound` gives `up_to == 0` with P in
    `unseen`.
  - **Wipe and re-seed.** Stop P's server, remove its directory, `begin_reseed` on A at
    `s = A.durable` (the bound becomes `s`), `open_seeded(dir, cfg, Some(s), ..)` with a fresh
    tap and proxy, run. P is served from `s + 1` and converges on A.
  - **The tripwire's limit, pinned.** Same start, but A appends past `P.durable` before P
    connects. P's HELLO is then **served**, and P's log now differs from A's at the lost-tail
    LSNs. The test asserts exactly that and names it the §12.2 hazard: it documents that only
    the operator's wipe prevents it. If a later change makes the primary detect this, the
    test must be updated deliberately.
  - Mutation: step 2 of the join decision removed (`d > durable` served) ⇒ "rejected while
    ahead" fails.
- **G6 — book snippets compile and run** (`tests/book_replication.rs`): every code block of
  the new chapter mirrored as a test.

## Guardrails
- No change to `open-wal`'s `src/`, to `ring.rs`, to `slot.rs`, or to the wire protocol.
- `checkpoint_bound` never calls `checkpoint` and changes no state.
- `seen` is writer-thread state only; no new atomic. Row 6 reads the existing status atomic.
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
