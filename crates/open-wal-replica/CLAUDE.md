# CLAUDE.md — `open-wal-replica` (crates/open-wal-replica)

Operating guide for this crate. Read fully before writing code. The build contract is
`docs/replica_design_v1.md` (re-read **§4.1–4.2, §5, §8, §9 (incl. §9.1–§9.3), §10 (incl.
§10.1–§10.2), §11 (incl. §11.1), §12 (incl. §12.1–§12.2), §15.5, §15.7** before touching the
shipper, receiver, catch-up, re-seed, the checkpoint bound or promotion). The WAL's own `CLAUDE.md` at the repo
root still applies to anything that touches `open-wal`; this file is the replica-specific
summary of what must never be violated.

---

## What this is

Async **master/slave** replication on top of `open-wal`: one static primary, N replicas, no
leader election, no sharding. It gives **data redundancy** — every record the primary durably
committed eventually exists byte-identical in each replica's own durable WAL — with **manual**
promotion. It is **not** availability redundancy, and the async lag window is **lost on primary
failure** (a deliberate product decision; the sync barrier is a designed surface, §13, not gated).

The crate sits **on top** of the WAL: no WAL invariant weakened, no on-disk format change, no
destructive operation. The one property that makes v1 tractable: **a replica only ever appends
records ≤ the primary's `durable_lsn`, in order, so it is always a dense prefix of the primary
and never needs to truncate.** Every design rule below exists to preserve that.

Depends on open-wal **spec v7** — **landed** (#52 v7, #54 v7.1): the cold-start seed is the
`Wal::options().seed(..)` builder (not a `WalConfig` field), plus `Wal::oldest_lsn()` and
containing-segment `reader_from`; v7.1 adds `LsnExhausted` — **sequencing uses
`Lsn::checked_next()`, never the saturating `next()`**. RM3 also uses **v7.2** (#56):
`Reader::position()` / `Wal::reader_at(pos)`, so only the first chunk of a catch-up episode pays
the containing-segment prefix scan. Tracker: issue #47.

---

## Prime directives

1. **Implement to the contract.** §5 (R1–R9) is normative. Nothing may weaken it. If a change
   would, stop and flag it.
2. **Tests are co-equal with code.** Each milestone lists its §15 tests; a milestone is not done
   until they pass. **Loom L1–L6 + all falsifiability mutations gate RM2 (do not start RM3 before).**
3. **When uncertain, ask — don't guess.** §16 lists what is deferred and why. A silent wrong
   guess here is a silent divergence bug.
4. **Never weaken a test to make it pass.** A failing fault-injection or loom test means the
   implementation is wrong, not the test.

---

## Invariants (R1–R9) — preserve all of these in every change

- **R1 Never ahead.** A replica's durable set ⊆ the primary's durable set. The shipper MUST NOT
  send any record with `lsn > w` where `w` is the latest `commit() → Ok(w)`. A captured record
  whose commit has not returned is **not shippable** (the §15.1 visibility gap applied to the ring).
- **R2 LSN mirroring.** Same LSN on primary and replica for every record (via `Wal::options().seed(..)` +
  R3). After `wal.append(payload)` on the replica, the returned LSN MUST equal the shipped LSN.
- **R3 Stream contiguity — hard check.** Receiver verifies `lsn == replica_wal.last_lsn() + 1`
  **before** `append`. Any other value ⇒ do NOT append, `ERR(Contiguity)`, close, re-HELLO.
  Never skip, never best-effort.
- **R4 Ack honesty.** Replica acks **only** its own `durable_lsn` after `commit() → Ok`. Never
  `last_lsn`. An ack means "durable on this replica."
- **R5 Prefix property.** Every replica is a dense prefix of the primary; promoting the highest
  replica makes all others prefixes of it ⇒ catch-up without truncation.
- **R6 Gap is fatal at catch-up.** `replica.durable_lsn + 1 < primary.oldest_lsn()` ⇒
  `RESEED_REQUIRED`. Never resume from anywhere else, never silent skip.
- **R7 Stateless primary.** No persisted shipping position. Resume from each replica's HELLO.
- **R8 Replica is durability-first.** Real `open-wal`, real commit discipline, same poison rules.
- **R9 Byte fidelity.** Payloads byte-identical; every `RECORD` frame carries CRC-32C over
  `(lsn ‖ payload)`; mismatch ⇒ `ERR(WireCrc)`, no append, reconnect.

### Non-guarantees (do not assume these)
- No loss-free failover; the lag window is lost. No automatic promotion.
- **A former primary MUST be re-seeded, never resumed.** It may hold durable records beyond the
  new primary (the only divergence v1 admits); there is no suffix-truncate. The primary rejects a
  HELLO whose `durable_lsn > own durable_lsn` (§9 step 2, §12.2).
- Ring overflow never loses anything durable — it only forces a catch-up from the log.

---

## Hard rules / footguns (these are the silent-divergence and latency traps)

- **Capture-at-append, release-at-commit. NEVER read-after-commit via `reader_from`.** `Wal` is
  `!Sync` (no other thread can read it) and `reader_from` rescans from a segment start — a
  per-commit `reader_from` rescans the retained log every commit (passes a 10-record test, dies
  in production). Records are memcpy'd into a preallocated ring at `append`; `on_commit(w)` only
  marks entries `≤ w` shippable and wakes the network thread. `reader_from` is for **rare
  catch-up only** (§9), on the writer thread.
- **`on_commit` sends nothing and decides nothing. The writer thread never blocks.** No socket
  I/O, no lock contention, no unbounded allocation on the `capture`/`on_commit` path. Network I/O
  lives on a separate thread **per replica** (§4.2). A slow replica fills its own ring cursor,
  then overflows ⇒ it falls back to catch-up **inside its session** (`CatchingUp`, §9.2); it never
  stalls `append`/`commit` or other replicas.
- **Catch-up (RM3, §9–§9.3) — the rules that keep it from becoming a divergence or a stall:**
  - **The serve ceiling is `Producer::released()`** — the clamped watermark. Never
    `wal.durable_lsn()` (it is ahead between `commit()` and `on_commit()`, and after a failed
    split commit), never the raw `on_commit` argument, never the reader's end. A poisoned primary
    handle may still be polled; the ceiling is what keeps its unsynced-but-readable tail off the
    wire (T8b).
  - **`reader_from` / `reader_at` run only inside `Shipper::poll(&wal)`, only to answer a chunk
    request (answer 3).** Never in `on_commit`, never on a network thread, never for a join, Wait,
    Deferred, Terminal or sticky-ReadFailed answer. A join never reads.
  - **`Producer::attach` is called only inside `Slot::answer`'s closure** (`Writer::decide`). The
    network thread always detaches before it posts. Nothing else attaches, so a session teardown
    can never race an attach.
  - **`Slot::await_answer` and `Slot::abandon` never give up before `DONE`** (shutdown aside). No
    timeout, no retry bound — that is exactly the stale-attach / buffer race the handshake exists
    to prevent (U1, L8).
  - **`None` from `Reader::next` below the ceiling is an unreadable committed record**, never an
    empty chunk ⇒ ReadFailed, sticky (data-level only; an I/O `Err` fails one answer and is not
    sticky). A reader started by `reader_at` never causes a failure by itself: discard and retry
    once with `reader_from`.
  - **One sending-side check (`send_check`) sits on every encoded record**, chunk or ring; `sent`
    is published before every write (R4).
  - **`checked_next()` everywhere**; the ring's LSN domain (`ring::MAX_LSN`) is enforced in
    `Shipper::new`, in `Shipper::capture` (before the ring is called) and on the ring's fast path.
  - The writer keeps **no per-session state**: the reader position travels in the handshake.
- **Release only to a commit-returned `w`.** Never `last_lsn`, never on `commit() → Err`
  (handle is poisoned; captured-but-unreleased entries are discarded; anything durable from a
  split batch is recovered by the replica's catch-up from the log).
- **`DurabilityObserver` is NOT required** for v1 (direct `on_commit(w)` is equivalent). Don't
  add observer plumbing you don't need.
- **The ring is a real concurrent structure — build it loom-ready from day one, not retrofitted:**
  `#[cfg(loom)]`-swappable `AtomicU64`/`UnsafeCell`/`Arc`/`Condvar`/`thread` (§15.7.1); slot
  contents in **`UnsafeCell`, not `Mutex`** (a Mutex serializes away the interleavings loom must
  explore — §15.7.2); `released` is an `AtomicU64` with **Release store / Acquire load**;
  per-consumer cursors published with Release, producer takes the **min** over all cursors with
  Acquire before reusing a slot; per-slot **generation tag** bumped on eviction. The loom tests
  (§15.7.4) pin this structure — **read §15.7 before designing the ring.** The loom test MUST
  import the crate's ring type; a hand-written model proves nothing.
- **Receiver: CRC first, then contiguity, then append, then assert returned LSN.** Never append
  on a CRC failure. Never ack `last_lsn`. Replica `WalConfig` `segment_size`/`max_record_size`
  MUST match the primary's.
- **Catch-up cutover has no gap and no duplicate** — `resume()` must return the answered cursor,
  and every record passes the sending-side check (§9.2).
- **No checkpoint observer, no writer-side gating, no WAL changes** beyond v7's three. Checkpoint
  coordination is the integrator's `checkpoint(up_to)` with `up_to` from
  `Shipper::checkpoint_bound` (§11).
- **`checkpoint_bound` (RM5, §11) is read-only and its row order is the contract.** `&self`; it
  never calls `checkpoint`, changes no state, and reads nothing from the WAL but `durable_lsn()`.
  The seven rows are checked in order, first match wins: hold ⇒ `s` exactly (no margin, and before
  `excluded` and before unseen); `excluded`; `needs_reseed`; **unseen ⇒ term 0** (before `pinned`
  and before `max_lag`: this is what makes a primary restart safe — never treat an unseen replica
  as lagging); `pinned`; `max_lag` only for a replica **not in a session**; else `acked − margin`
  (saturating). `up_to` never exceeds `snapshot_lsn`.
  - **`seen` is writer-thread state** (`Shipper::seen`, beside `reseed`), set by `mark_seen`
    inside the same `Slot::answer` closure as `Reseed::on_answer`, only when a **join** is answered
    Serve or `RESEED_REQUIRED`. A rejected join and every chunk answer leave it alone. No new
    atomic; row 6 reads the existing status atomic. Not persisted (R7).
- **Promotion and former-primary rejection (§12) have no code of their own.** §9 step 2 is a
  tripwire, not a guard: once the new primary's `durable_lsn` passes a former primary's, that
  node is served on top of its divergent tail, silently (`g5_the_tripwire_ends_…` pins this as
  today's behaviour — change that test only deliberately). The operator's fence-and-wipe is the
  only guard.
- **Re-seed (RM4, §10) — the crate owns two things and no more.** It never produces, transports
  or installs a snapshot (no snapshot trait, stream type or frame).
  - **Replica: `Receiver::open_seeded` is stateless.** Keep the log iff `durable_lsn ≥ s`;
    otherwise drop the WAL (and its `LOCK`) **first**, refuse a symlinked `dir`, **open the
    parent before the rename** (an unopenable parent must fail with nothing moved), rename the
    directory to `<dir>.stale.<k>`, fsync the parent through that handle, and open with the seed
    (the WAL creates `dir` and fsyncs its parent itself, WAL §8.4.1 — the crate creates no
    directory). Both opens carry the seed (that is what makes every crash state converge). **Never delete, never
    overwrite a `.stale.<k>`, never open one, never set aside on an open error, no probe open**
    (the observer factory is called exactly once per WAL open). The crate never calls the
    observer.
  - **Primary: the re-seed loop guard is the hold** (`begin_reseed`, §10.2) plus the integrator
    bounding every checkpoint by `checkpoint_bound` (row 1; `retention_floor()` carries the same
    hold). The hold is released only when a join with
    **`d == s`** is answered Serve (never `d ≥ s`: the replica's old incarnation can say HELLO
    above `s` and would re-open the loop), and the writer thread stores `acked[id] = d` **before** it clears
    `needs_reseed` and the hold (no window in which neither protects `s + 1`).
  - **The hold and `needs_reseed` are writer-thread state only** (`Reseed` in `shipper.rs`,
    updated inside `Slot::answer`'s closure). The `acked[id]` store at Serve is the one shared
    write. Not persisted (R7).
  - `checked_next()` for `s + 1`, as everywhere.
- **Wire decoder is attacker-facing:** bounded frame lengths, no OOB, no unbounded alloc. It is
  fuzzed (RM8a, `fuzz/`): `decode_frame` must stay allocation-free and `FrameReader` must never
  hold more than one maximal frame plus a read chunk (doubled by `Vec` growth) — the
  `wire_decode` target aborts on either. `FrameReader` passes every error of its source on
  (a timeout, `EINTR`) and keeps its buffered bytes; it never retries.
- **Every socket read of the receiver and the shipper goes through `timed::Timed` (§7,
  "Timeouts and signals").** A read that fails with `EINTR` is retried (a signal must not end
  a session), and **the total wait across the retries never exceeds the timeout that was set**
  (a retry that waits the full timeout again lets periodic signals keep a dead primary's
  session open and hold back the `batch_interval` commit). Set a read timeout with
  `rd.get_mut().set_timeout(..)`, never with `set_read_timeout` on the socket behind it.
  Guards: `timed::tests`, `fuzz/tests/signal.rs`.
- **Each fuzz target's gate clock restarts when its files change** (spec §15.6): `wire.rs` for
  `wire_decode`; `wire.rs`, `receiver.rs`, `timed.rs` for `receiver_peer`; `shipper.rs`,
  `slot.rs`, `receiver.rs`, `ring.rs`, `timed.rs` for `model`. After such a change, or a change
  to a script format in `fuzz/src/`, regrow the corpus and `cargo fuzz cmin` it. `fuzz/seeds/`
  is written by the generator test (`WRITE_SEEDS=1 cargo test --manifest-path
  fuzz/Cargo.toml`), never by hand.
- **A helper that a fuzz target uses joins every thread it starts before its teardown returns**
  (`fuzz/README.md`, "Threads and the leak check"): a thread that is still alive, or still
  exiting, when libFuzzer runs LeakSanitizer's check can be reported as a leak of its
  `Thread` handle. `tests/common`'s `Proxy::stop` shuts its sockets down and joins the accept
  loop and every pump, with a bounded wait. Never detach a thread there, and never answer
  such a report with `-detect_leaks=0` or a suppression. Guard: `tests/proxy_threads.rs`.
- **A fuzz gate run is a sequence of bounded libFuzzer processes, never one long one**
  (`scripts/replica/fuzz-segments.sh`; `fuzz/README.md`, "Memory growth under ASan"): under
  ASan every thread ever created costs about 0.2 KB that is never released, and
  `receiver_peer` and `model` create threads on every execution. A segment that exits
  non-zero, leaves an artifact or reports no executions ends its target and fails the gate:
  never retry one, never clear the artifact directory between segments. Never list
  `/proc/<pid>/fd` of a running fuzzer (it can make a WAL reopen fail with `Locked`).

---

## Integrator obligations (NORMATIVE — §9.1 cadence, §8.2)

- **Call `shipper.poll(&wal)` after every `on_commit`, and at least once per `heartbeat` when no
  commits occur.** Joins and catch-up chunks are answered only there. The join decision is
  therefore bounded by one commit or one heartbeat, and that bound must stay well under the
  receiver's `idle_timeout`: nothing the receiver accepts can be sent before `SERVING`. A `poll`
  with nothing pending is one atomic swap.
- **While `catching_up() > 0`, poll more often.** Catch-up advances about one chunk per opened
  reader per `poll` (`catchup_replicas_per_poll`, default 1).
- **Writer stall per reading `poll`:** at most one containing-segment prefix scan (first chunk of
  an episode only) plus one chunk. With small payloads, size segments by record count (~16 k
  records per segment keeps that one scan near 16 ms) — §9.1 "Residual stall".
- **Ring sizing (liveness only):** `ring_bytes / slot_bytes` ≥ the largest commit batch plus what
  is captured while one chunk is on the wire; an undersized ring only degrades to serving from
  the log.
- **After an in-process WAL reopen (§8.2):** before the next `append`, call
  `shipper.on_commit(wal.commit()?)` — the empty commit returns `Ok(durable_lsn)` and releases
  what a failed split commit left durable. (A `Shipper` built after a process restart needs
  nothing extra.)
- **`poll` returning `Err(PrimaryLogUnreadable{lsn})`** means a committed record could not be read
  (a WAL D5-class emergency for data-level failures); catch-up reads stay disabled until the
  `Shipper` is recreated. **`Err(LsnDomainExhausted)`** means the shipper is terminal.
- **Checkpoint policy (§11) — MUST, in this order on the writer thread:** `shipper.poll(&wal)`,
  then `let b = shipper.checkpoint_bound(&wal, snapshot_lsn, &policy)?`, then
  `wal.checkpoint(b.up_to)`. `snapshot_lsn` is the latest **durable snapshot** LSN (WAL §9; never
  `durable_lsn`). **Call `poll` immediately before**: the bound reflects joins already answered,
  and a `HELLO` still pending is not in it.
  - `RetentionPolicy { margin, max_lag, pinned, excluded }` (`Default`: 0, `None`, empty, empty).
    `max_lag: None` never gives a replica up for lag (an absent replica then holds the log
    forever); `Some(m)` gives up a replica more than `m` behind **and not in a session** — it is
    then answered `RESEED_REQUIRED` when it returns (R6, loud). `pinned` exempts a replica from
    `max_lag` (archive replicas, §11.1: list the archive in `pinned`, never in `excluded`, and do
    not checkpoint on the archive side). `excluded` drops a replica from the bound outright; an id
    in both lists is excluded; an unknown id in either is `Err(UnknownReplica)`.
  - **Watch `CheckpointBound.unseen`.** A replica no join from which has been answered since this
    `Shipper` started holds `up_to` at 0, whatever `max_lag` and `pinned` say. That is every
    replica right after a primary restart (it clears as they reconnect), and also a replica that
    never connects and an un-wiped former primary whose every HELLO is rejected (§12.2): those
    pin the log until fixed or listed in `excluded`.
  - `CheckpointBound.unprotected` names the replicas the bound does not protect (excluded, needing
    a re-seed, or given up for lag): each will need a re-seed.
  - `retention_floor()` and `min_replica_acked_lsn()` are unchanged and are **not** the bound: the
    floor has no unseen / lag / pinned / excluded rule and a margin must not be subtracted from
    it (it may be a hold). Use `checkpoint_bound`.
- **Promotion (§12.1) — the operator procedure, in this order:** fence the old primary; **stop
  every replica's `Receiver`, then** read each `durable_lsn` (a value read during a live session
  can still rise); promote the highest; compare its `oldest_lsn` with each other replica's
  `durable_lsn + 1` (below it ⇒ that replica will be answered `RESEED_REQUIRED`); open that
  directory as the writer and start a `Shipper`; point the others at it; discard every re-seed
  snapshot of the old primary that is not installed and served. The old primary's un-shipped tail
  is lost. **A former primary is wiped and re-seeded, never resumed** (§12.2). The runbook is
  `book/src/replication.md`.
- **Re-seed, primary side (§10.2) — call order (MUST):** once a snapshot LSN `s` is chosen for
  replica `id`, call `shipper.begin_reseed(&wal, id, s)` on the writer thread **before the next
  `checkpoint`** (it fails with `InvalidSnapshotLsn` if `s > durable_lsn` or `s + 1 <
  oldest_lsn`; an existing durable snapshot is a valid `s`). The hold releases itself when that
  replica's `HELLO{d == s}` is served; `end_reseed(id)` abandons it — bound how long a hold may pin
  the log. Holds are not persisted: after a primary restart, re-register a re-seed still in
  flight. On promotion, discard every snapshot not yet installed and served and start over
  against the new primary (§10, §12.1).
- **Re-seed, replica side (§10.1) — in this order:**
  1. `Receiver::run` returns `Err(ReseedRequired{oldest})` (or the replica is new). Drop the
     receiver.
  2. Obtain a snapshot with LSN `s` and install it into application state **durably, including
     `s` itself**. Only then:
  3. `Receiver::open_seeded(dir, cfg, Some(s), observer_factory)`, then `run`. The next `HELLO`
     carries `d = s`; the primary serves from `s + 1`.
  4. On every later start pass the same `installed` value, read back from durable state (`None`
     if never re-seeded). `installed` is the re-seed LSN, never a restore point.
- **The replica's `dir` MUST be dedicated to the WAL** (the set-aside renames the whole
  directory): keep the `installed` record and snapshot files elsewhere. Not a mount point, not a
  symbolic link; its parent must be writable and readable. One process owns it (the directory
  lock does not cover the set-aside window). If an error or crash follows the rename, no
  `SeedReport` names the stale directory: list `<dir>.stale.*`. The set-aside directory `<dir>.stale.<k>`
  (`SeedReport.set_aside`) is never deleted by the crate — removing it is the operator's call. A
  former primary (§12.2) is not covered: wipe it by hand before the install.
- **A consumer on a seeded replica (§7.1)** reads its starting watermark from
  `Receiver::durable_lsn()` after the open (`s` after a seeded cold start): the observer is not
  called at open.

---

## Workspace

`open-wal` is the **root package**; this crate is a workspace member at
`crates/open-wal-replica`. Existing root CI/scripts are unchanged and test only `open-wal`. Run
this crate with `-p open-wal-replica` (or `--workspace`). `fuzz/` is excluded (own workspace),
and so is this crate's own cargo-fuzz crate, `crates/open-wal-replica/fuzz/` (RM8a; its `README.md`).
Depend on the WAL via `open-wal = { path = "../..", version = "0.2" }`.

---

## Milestone order (gates are mandatory)

| M | Scope | Done when |
|---|---|---|
| **RM0** | workspace migration (root pkg + member, `exclude = ["fuzz"]`, **all existing gates unchanged & green**), crate skeleton, wire codec | §15.1 |
| **RM1** | `Receiver`: own WAL, R3 hard check, group commit, R4 ack | §15.1, §15.2 P1–P2 |
| **RM2** | `Shipper`: ring capture/release, per-replica net threads, overflow ⇒ `NeedsCatchUp`, R1 as Release/Acquire watermark | §15.2 P3–P4, §15.3 overflow, **§15.7 loom L1–L6 + all 7 mutations — GATE** |
| **RM3** | catch-up / resume (§9, §9.1–§9.3) *(WAL v7 + v7.2)*: request slot, join decision in `poll(&wal)`, chunked catch-up under the `released` ceiling, cutover, in-session overflow fall-back, LSN domain | §15.3, §15.2 P5, kickoff C T1–T18 + U1, **§15.7 L7/L7b/L8/L8b + all mutation rows** |
| **RM4** | re-seed (§10): `Receiver::open_seeded` (stale-log set-aside + `options().seed(..)` cold start) and the primary's re-seed hold (`begin_reseed` / `end_reseed` / `replica_needs_reseed` / `retention_floor`) | §15.3 re-seed, kickoff E E1–E10 + all mutation rows |
| **RM5** | checkpoint bound (§11): `RetentionPolicy` / `CheckpointBound` / `Shipper::checkpoint_bound` / `replica_seen`; promotion and former-primary rejection proven by scenario tests (§12); the operator runbook (`book/src/replication.md`) | §15.3 archive / promotion / former-primary, kickoff G G1–G6 + all mutation rows |
| **RM6** | model/oracle harness: `tests/model/mod.rs` (proptest-free executor, reused by RM8's fuzz target) + `tests/model_oracle.rs` | §15.4, kickoff H directed scripts + corpus test + all mutation rows |
| **RM7a** | the §15.8 multi-process harness (`crates/open-wal-replica-harness`: `repl_primary` / `repl_replica` / `repl_validate`, fault proxy, driver, validator) and the process-level faults: bounce matrix, SIGKILL matrices, wire corruption, partition, mid-frame cut, archive under a lag policy | §15.5 (process part), §15.8, kickoff I runs A–E + negative controls N1–N5 |
| **RM7b** | the same harness on LazyFS (replica-never-ahead power-loss headline + negative control), under a preload shim (a commit in flight, split-batch commit failure, replica poison), and a driven re-seed | §15.5 (rest), kickoff J cells A–E + negative controls N6–N11 |
| **RM8a** | fuzz targets (`fuzz/`): `wire_decode`, `receiver_peer`, `model`; per-PR smoke, nightly run, dispatchable gate workflow | §15.6, kickoff R mutation rows |
| **RM8b** | soak: the §15.8 harness for hours (primary + 2 replicas + 1 archive replica; `tests/soak.rs` of the harness crate, spec §15.8.2) | §15.6 |

### The RM2 gate (do not skip)
Do not start RM3 until loom L1–L6 pass **and** each of the seven §15.7.5 mutations is
demonstrated to make its model fail, then reverted. If a mutation does not fail its model, the
model is too weak — fix the model, do not ship it. Loom proves the in-memory handoff only; the
durability half of R1 is proven by the RM7 LazyFS headline (§15.7.6) — never conflate them.

---

## Environment & tooling

- Rust stable, edition 2024, MSRV 1.85 (same as the WAL). Deps minimal: `open-wal`, `crc32c`;
  `loom` under `[target.'cfg(loom)'.dependencies]` (NOT dev-deps — the lib itself is built with
  `--cfg loom` as a regular dependency of `tests/loom_ring.rs`); `proptest`, `tempfile`,
  `arbitrary`/`cargo-fuzz` for tests.
- Always before declaring done: `cargo test -p open-wal-replica`,
  `cargo clippy -p open-wal-replica --all-targets -- -D warnings`, `cargo fmt --check`,
  `RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom cargo test -p open-wal-replica --test
  loom_ring --release`, and the **root**
  `cargo test` to prove `open-wal` is untouched.
- **RM3 extras:** `scripts/replica/poisoned-primary.sh` runs T8b
  (`tests/poisoned_primary.rs`, `#[ignore]`) under the `LD_PRELOAD` EIO shim
  (`tests/fault/eio_preload.c`, shared with the WAL's H3 gate); CI: `replica-poisoned.yml`
  (paths-filtered, blocking). The writer-stall tests (T5 and friends) read
  `/proc/thread-self/io` and print a loud skip without it. **The replica's test builds compile
  `open-wal` with its `fuzzing` feature** (dev-dependency; `fuzzing::reader_pos` for T18(b) and
  loom L8b) — the non-test build of `open-wal`, and so the shipped library, stays without it.
- **RM4 extra:** `scripts/replica/reseed-dirops.sh` runs E9: it straces the two `#[ignore]`d
  `e9_target_*` tests of `tests/reseed.rs` and checks the order of `open_seeded`'s directory
  syscalls (needs `strace` + `python3`; exits 77 — not a pass — without strace). CI: the
  `replica — §10.1 directory ops (strace, E9)` job in `ci.yml`, per-PR, blocking.
- **RM7a extra:** the multi-process harness is its own crate, `crates/open-wal-replica-harness`
  (see its `README.md`): `cargo test -p open-wal-replica-harness`, plus the N2 build
  `cargo test -p open-wal-replica-harness --features inject_ack_before_commit --test n2`. The
  `inject_ack_before_commit` feature of **this** crate exists only for that control (a receiver
  that ACKs right after `append`): off by default, compiled out otherwise, **never enable it in
  a real build**. CI: `replica — multi-process harness (§15.8, RM7a)` (per-PR, blocking) and the
  scheduled `replica-harness.yml`.
- **RM7b extra:** the harness's LazyFS cells run through `scripts/replica/harness-lazyfs.sh`
  (`all` | `run` | `random`; needs FUSE, the same LazyFS as the WAL's §14.4; it fails unless
  every cell's test name appears as `ok`, and prints "NOT EXERCISED" and fails without the
  mount). The preload shim is compiled with `cc` by the tests. CI: the `power-loss gate
  (LazyFS)` job of `lazyfs.yml` (blocking) and the `power-cuts` job of `replica-harness.yml`
  (nightly). If FUSE is unavailable, say so and leave the gate open — never fake or skip it.
- **RM8b extra (the soak; spec §15.8.2, gate in §15.6):** `scripts/replica/soak.sh [SECONDS]
  [SEED]` runs `tests/soak.rs` of the harness crate (one primary, two ordinary replicas, one
  archive replica; a seeded fault per round; every round boundary validated without stopping
  the nodes; fd / memory / thread / disk gates; the whole archive checked at the end) and
  writes `target/tmp/rm8b/soak-evidence.json`. Default 60 s. **The release gate is one run
  of at least 4 hours on one seed with zero FAIL rounds and no monitor breach; a change to
  this crate's `src/`, to the WAL's `src/` or to the harness driver, node binaries or
  validator restarts the clock. Anything shorter is a smoke: never report it as the gate.**
  CI: `replica — soak smoke (§15.6, RM8b; NOT the gate)` in `ci.yml` (per-PR, 90 s, blocking)
  and `replica-soak.yml` (scheduled 600 s; dispatch `seconds ≥ 14400` on the dedicated runner
  for a gate-length run). A long run needs several GiB of disk (the archive grows by roughly
  1.5 GiB an hour). If a run FAILs, it is a finding: keep the run directory, do not rerun until
  it is understood.

---

## Working style

Vertical slices per milestone; failing test first where practical; reference R-invariants in
commit messages (e.g. "RM2: ring release watermark, R1 / loom L1"). If the design doc is wrong or
underspecified, flag it and propose a fix — do not silently diverge.

## Project status (keep updated)
- **RM0 — DONE.** Workspace migration: root `Cargo.toml` gains `[workspace] members =
  ["crates/open-wal-replica"], exclude = ["fuzz"]`; `open-wal` stays the root package and the
  only default member, so every existing workflow/script invocation is byte-identical (verified:
  root `cargo test` 137 passed and builds no replica code; root `clippy --all-targets`; MSRV
  `cargo +1.85.0 check --all-targets --locked`; `cargo package --list` ships no `crates/` file;
  `fuzz/` still resolves as its own workspace). `Cargo.lock` gained entries only (no existing
  version moved). The root `lint` job's `cargo fmt --all -- --check` already covers members.
  `publish.yml` now names `-p open-wal` for package+publish. New CI jobs (not edits to the
  open-wal ones): `replica — test + clippy`, `replica — MSRV (1.85)`. Crate skeleton:
  `ReplError` (§14, non-panicking, `#[non_exhaustive]`; adds `Remote{code,msg}` for a peer `ERR`),
  `wire` codec (§6): `len:u32` counts type+body; pure, allocation-free `decode_frame` (bounded
  `len` rejected from the prefix alone, unknown type / wrong fixed size / oversize payload /
  unknown ERR code / non-UTF-8 msg ⇒ `Protocol`, RECORD CRC mismatch ⇒ `WireCrc`), plus a
  bounded streaming `FrameReader` (keeps partial bytes across a read timeout). §15.1 codec tests
  incl. every-bit-flip ⇒ `WireCrc` and an arbitrary-bytes proptest. `loom` is a
  `[target.'cfg(loom)'.dependencies]` entry (NOT dev-deps: the lib itself is compiled with
  `--cfg loom` as a regular dependency of `tests/loom_ring.rs`, where dev-deps are invisible).
- **RM1 — DONE.** `Receiver<O: DurabilityObserver = NullObserver>` (§7): own WAL
  (`open`/`open_with` — the observer variant serves §7.1 replica-hosted consumers, added after
  PR #51; v7's `options().seed(..)` cold start is RM4), sends `HELLO{durable}`, accepts
  `SERVING{from}` only if `from == last+1`, per RECORD: CRC (decoder) → **R3 hard check before
  append** → append → R2 returned-LSN check; group commit on `batch_records`/`batch_interval`
  (socket read timeout = the interval clock); `ACK{w}` with the value `commit` returned (R4).
  On any error: commit+ACK what was validly appended, send `ERR(code)`, close (next HELLO then
  has `durable == last`). Commit `Err` ⇒ `ERR(Poisoned)` and the receiver refuses all later
  connections (reopen required). Tests (`tests/receiver.rs`, fake primary over loopback TCP):
  P1 mirroring proptest (op-scripts on a 4 KiB-segment primary ⇒ rolls/splits; byte-identical,
  same LSNs, ACKs survive reopen), P2 fault proptest (gap/dup/reorder/foreign/stale/bad-CRC ⇒
  never appended, right `ERR`, reconnect converges), SERVING mismatch, batch_interval, heartbeat,
  reseed, protocol/oversize, §7.1 observer-sees-only-committed. **Falsifiability shown:**
  deleting the R3 check makes P2 fail (shrinks to `n=2, Gap`), then reverted. **Not tested
  here:** the commit-failure ⇒ `ERR(Poisoned)` path (needs fault injection — §15.3 replica-poison
  scenario, RM7).
- **RM2 — DONE; the loom gate PASSES (L1–L6 green, all 7 mutations demonstrated to fail).**
  `ring` (pub, SPMC, §8/§15.7): `Producer::capture` (memcpy into a preallocated slot; no I/O, no
  syscall, no steady-state alloc; oversized payload grows its buffer once), `release(w)` (one
  `Release` store + unpark per consumer, sends nothing, clamped to the last capture),
  `Consumer::drain` (one `Acquire` load of `released` per pass, never emits past it), per-consumer
  `Release` cursors with an `Acquire` **min** before in-place reuse, per-buffer generation tag +
  reader pin (`tag<<8|readers`), eviction = tombstone CAS + spare buffer if pinned (never writes a
  pinned buffer, never blocks, never drops the new capture) ⇒ `NeedsCatchUp`; writer-thread
  `attach` (Ahead ⇒ §9 step 2 refusal, Behind ⇒ catch-up). Discontinuities are conservative
  (re-capture after a failed commit tombstones the discarded tail — never resurrected; a
  capture ≤ released writes nothing). All primitives via `src/sync.rs` (`cfg(loom)` swap).
  `Shipper` (`#[cfg(not(loom))]`): `capture`/`on_commit`/`poll` on the writer thread; one network
  thread per replica (+ an ack-reader) — connect/backoff, HELLO, join via the writer thread at
  `durable+1` (R7), SERVING, RECORD stream, heartbeats, `ACK` ⇒ `replica_acked[id]` (an ack beyond
  what was sent ends the connection), overflow ⇒ close + re-HELLO ⇒ rejoin if still in the ring
  else `NeedsCatchUp` (held; RM3 serves it). `min_replica_acked_lsn` (never-acked counts as 0),
  `replica_acked_lsn`, `replica_status`. **Tests:** ring unit tests; `tests/shipper.rs` — P3
  never-ahead proptest (real WAL + shipper + receiver; `replica.last ≤ primary.durable`,
  `acked ≤ replica.durable` at every step; converge byte-identical) **+ its negative control**
  (release-on-capture misuse is detected by the same check), stalled-replica overflow (socket
  really fills: ~34k records shipped, then `NeedsCatchUp` mid-stream and again on reconnect;
  shipped prefix dense/no-dup/byte-identical; worst `capture` ≈ 0.2–3 ms, `on_commit` < 0.3 ms
  vs a 30 s io_timeout), former-primary rejection, version mismatch, R7 primary restart;
  `tests/ring_overflow.rs` — P4 proptest (tiny ring + simulated log catch-up: stream exactly
  `1..=N`, no dup at any cutover; 273 `NeedsCatchUp` on a 2-slot ring). Disabling the consumer's
  generation check makes P4 fail (shown, reverted).
  **loom (`tests/loom_ring.rs`, imports the crate's ring):** L1 visibility, L2 never-ahead, L3
  slot reuse, L4 eviction, L5 no lost wakeup, L6a/L6b SPMC; **L2b** never-emits-unreleased
  (added at review). Bounds: L1/L2/L2b/L3/L5 exhaustive; **L4 bound 4** (raised at review — the
  shallowest bound catching the `Relaxed`-pin regression, ~5 s); L6a bound 3; L6b bound 2 per-PR
  (bound 3: 1.45M iterations, 669 s, green — now the scheduled `replica-loom-deep.yml` job). **Loom found a real bug**: `Relaxed` pins let the producer see a consumer's new
  pin without its earlier unpin ⇒ "spare always free" invariant panicked (L4) ⇒ pins are now
  `Release`. **Mutation results (each applied to `src/ring.rs`, run, reverted):**
  | Mutation | Model | Result |
  |---|---|---|
  | `released.store` Release→Relaxed | L1 | FAIL — stale slot read ⇒ "NeedsCatchUp without overflow" |
  | `released.load` Acquire→Relaxed | L1 | FAIL — same |
  | remove min-cursor check before in-place reuse | L3 | FAIL — loom `Causality violation` (UnsafeCell) |
  | free on ANY cursor (max) instead of min | L6b | FAIL — loom `Causality violation` |
  | drop generation bump (tombstone) on eviction | L4 | FAIL — loom `Causality violation` |
  | drop `unpark` in `release` | L5 | FAIL — loom deadlock (consumer parked forever) |
  | re-read `released` mid-drain, send to new value | L2 | FAIL — "emitted N past its pass watermark" |
  | *(review)* pin CAS `Release`→`Relaxed` (loom-found bug regressed) | L4 @ bound 4 | FAIL — "ring invariant: a spare buffer is always free" |
  | *(review)* release-on-capture inside the ring (`released.store(lsn)` in `capture`, private watermark untouched) | L2b | FAIL — "R1: emitted a captured-but-unreleased record" |
  Model-strength fixes made to get there (recorded in design §15.7.8): L1's first version did
  not catch the two L1 mutations because loom's `unpark` synchronizes the target immediately —
  non-L5 models now register no waker and do bounded drain passes (no spinning: a spin made the
  max-branch limit, not a real catch, fail M4). Spec refinements flagged in §15.7.8 (pinning
  instead of overwrite-then-detect for L4; park/unpark instead of Condvar for L5).
- **RM2 review follow-up (2026-10-27, designer review on #53).** Merged `main` (v7 + v7.1, clean).
  Required 1: L4 raised to preemption bound 4 so the `Relaxed`-pin regression fails per-PR.
  Required 2: new L2b (unreleased tail never emitted, checked against the producer's log, not
  `Drain.watermark`) + the release-on-capture-inside-the-ring mutation. All **nine** mutations
  re-run at the per-PR bounds — all FAIL their model, `ring.rs` restored. Non-blocking: sequencing
  `next()` → `checked_next()` in `receiver.rs`/`shipper.rs` with a dedicated
  `ReplError::LsnExhausted` (not poison; `Receiver::run` treats it as fatal) + tests; `hold()`
  heartbeats now carry the primary's `released` (§6), via a reporting-only
  `Consumer::released()`; L6b bound 3 moved to a scheduled job. Note 3 (proptest case counts)
  needed no change: `proptest!` runs every config through `contextualize_config`, so
  `PROPTEST_CASES` already overrides `cases: N` (verified: P4 0.10 s → 7.5 s at 2000). Notes 2
  (`MAX_LSN` vs `seed`, RM4) and 7 (0.3.0 bump must also bump this crate's `open-wal`
  requirement) are tracked, not done here.
- **RM2 review round 2 (2026-10-27, crate-wide review on #53; loom gate CONFIRMED by the
  designer at `b72a2fd` — all 9 mutations re-derived independently).** Five fixes, each with a
  regression test shown **failing on the unfixed code**, then passing:
  - **R1 (major) honest ACKs killed sessions:** `stream_records` published `sent` only after
    `write_all` returned, so a replica ACKing the front of a batch bigger than the socket buffers
    tripped `ack_reader`'s `durable > sent` check. Fix: store `sent` **before** the write (every
    receivable byte is already in `out`, so the R4 bound stays sound). Test
    `acks_during_a_blocked_batch_write_keep_the_session` (512 × 60 KB records, `send_batch` 256,
    real `Receiver` at `batch_records=1`): old ordering **144 sessions** ⇒ FAIL; fixed: 1 session,
    acked == durable, byte-identical.
  - **R2 (major) R4 had no independent oracle:** P3 compared acks with `ReplicaWatermarks.durable`,
    which the receiver writes itself. Tests now open the replica via `open_with(DurableTap)` — a
    `DurabilityObserver` the WAL fires inside `commit` after the sync — and assert every ACK is
    `≤` the tap at receipt (P1 via `FakePrimary::await_ack_tapped`; P3 via `ReplicaServer.tap`).
    **Mutation row (receiver, not ring):** `commit_and_ack` sends `ACK{last_lsn}` BEFORE
    `wal.commit()` ⇒ P1 FAIL "R4: ACK 4 received while the replica WAL is durable only to 0", P3
    FAIL (self-report check fired first). **Strong form** (also publish `watermarks.durable` early,
    so the self-report agrees with the lie) ⇒ P3 FAIL on the tap alone: "R4: acked 5 > what the
    replica WAL certified durable (0)". Reverted (file byte-compared).
  - **R3 (major) a silent primary wedged the replica:** `ReceiverConfig::new` now defaults
    `idle_timeout = Some(5 s)` (≥ 3× the 500 ms shipper heartbeat); `None` is documented as
    disabling dead-primary detection. Tests `default_idle_timeout_detects_a_dead_primary` +
    `half_open_primary_does_not_wedge_the_replica` (primary #1 acks then goes silent with its
    socket open; the restarted primary's connection must be served): with `None` the second HELLO
    never arrives ⇒ FAIL (20 s read timeout); fixed: served after ~5 s, resumes at durable 1.
  - **R4 (minor) stale `acked` after wipe/re-seed:** on an accepted (not `JOIN_AHEAD`) HELLO the
    shipper now `store`s the HELLO's `durable_lsn` into `acked` (doc comments updated). Test
    `acked_drops_when_a_wiped_replica_says_hello`: old ⇒ `acked` stays 5 ⇒ FAIL; fixed ⇒ drops to 0.
  - **R5 (minor) a poisoning commit could send no ERR:** `send_err` now sends `ERR(Poisoned)`
    whenever the receiver is poisoned. Finding while writing the test: a mid-stream `Io` commit
    failure was already reported as `Poisoned` (the end-of-session commit retry returns
    `WalError::Poisoned`); the real hole is a session ending on an in-band fault (contiguity) whose
    end-of-session commit then fails with `Io` — that error replaced the pending one and nothing
    was sent. Test `poisoning_end_of_session_commit_still_sends_err_poisoned` (planted
    next-segment file ⇒ the roll's `O_EXCL` create fails): old ⇒ `rest = []` ⇒ FAIL; fixed ⇒
    `ERR(Poisoned)`. (`io_commit_failure_is_reported_as_err_poisoned` covers the batch-full path.)
  - **Recommended, done:** reconnect backoff resets once a session reached Streaming, even if it
    ends in `Err`; new `two_replicas_stream_independently` (each replica byte-identical, own acks,
    each replica WAL's tap == w).
  - **Deferred to RM3 (not fixed here):** `hold()` sends HEARTBEAT before SERVING; the real
    `Receiver` answers that with `ERR(Protocol)`, so a held replica reconnect-loops. RM3's §9
    catch-up replaces `hold()` — add a real-`Receiver` interop test then.
  - Still tracked: ring `MAX_LSN` vs `seed` (RM4); the 0.3.0 commit must bump this crate's
    `open-wal` requirement to `"0.3"`.
  `ring.rs` untouched this round (all 9 loom mutation rows stand); loom gate 8/8 green; replica
  suite 58/58 (×3 runs); root `cargo test` 174/0.
- **RM3 — LANDED on a PR branch (2026-11-27; kickoff `docs/kickoff_c_replica_rm3.md`, contract
  `docs/replica_design_v1.md` §9–§9.3). Awaiting designer review + owner merge; RM4 not started.**
  `open-wal`'s `src/` is untouched; the only non-test `ring.rs` change is the fast-path bound
  check (`lsn != next || lsn > MAX_LSN` ⇒ cold path).
  - **`src/slot.rs` (new; built under `--cfg loom`)** — the §9.3 request slot: `IDLE → PENDING →
    TAKEN → DONE → IDLE`; request, answer, chunk buffer and waker in `crate::sync::UnsafeCell`;
    exports `post` / `answer(f)` / `await_answer` / `abandon(consumer)`, called verbatim by
    `shipper.rs`. `Request::{Join, Chunk{cursor, pos}}`; `Answer::{Reseed, Reject,
    Serve{Attached|Wait|NeedChunk}, Attached, Wait, Deferred, Chunk{next, Attached|More(pos)},
    BelowOldest, ReadFailed, Terminal, Internal}`.
  - **`src/shipper.rs`** — `poll(&mut self, &Wal<O>) -> Result<()>` answers joins first (§9
    steps 1–3; step 2 `d > wal.durable_lsn()` is the ONLY rejection; `Ahead` ⇒ Wait) and then
    chunk requests (§9.1): attach, else Wait above `released`, else sticky ReadFailed, else
    Deferred past `catchup_replicas_per_poll`, else one reader (`reader_at(pos)` iff
    `pos.next_lsn() == cursor`, falling back to `reader_from`) copying while `lsn ≤ released`,
    `bytes < catchup_chunk_bytes` (payload + 32 per record) and `records <
    catchup_chunk_records`, always ≥ 1 record. The pass starts at a rotating replica, answers a
    replica at most once, always completes, and returns errors after it. Network thread: one
    served-session state machine (ring / post+await / wait), `send_check` on every record, `sent`
    before every write, one session-level heartbeat timer, nothing before `SERVING`, FIN on
    BelowOldest. Status `Connecting → Joining → CatchingUp ⇄ Streaming` + `Rejected` /
    `NeedsReseed` / `Failed`; `catching_up()`, `request_pending(id)`, `position_fallbacks()`.
    `on_commit` is release + wake only. **`hold()` and `SessionEnd::FellBehind` are deleted.**
    New config `catchup_chunk_bytes` (16 MiB) / `catchup_chunk_records` (16 384) /
    `catchup_replicas_per_poll` (1); new errors `PrimaryLogUnreadable{lsn}`,
    `LsnDomainExhausted`.
  - **Edits to existing RM2 tests — exactly the kickoff's five:** `sh.poll()` →
    `sh.poll(&wal).unwrap()`; a `poll` after each `on_commit` in the three named tests;
    `assert_no_inband_errors` also fails on `Remote{Contiguity|Protocol|WireCrc|Poisoned}`;
    `stalled_replica_overflows_without_blocking_the_writer` rewritten (1 MiB segments, 64 KiB /
    512-record chunks; non-reading poll < 50 ms, reading poll < 500 ms; measured: worst capture
    0.26 ms, on_commit 0.06 ms, non-reading poll 1.2 ms, 334 reading polls with worst 12.7 ms,
    one catch-up episode, one connection); `capture_at_or_below_released_writes_nothing`
    inspects the slot (shown failing on a build that proceeds with the write).
  - **Tests (all green; replica suite at the first push: 96 + 2 shim-only = 39 unit + 27 catch-up
    + 17 receiver + 2 overflow + 11 shipper; 98 + 2 after the review follow-up's T6b):** `tests/catchup.rs` T1–T6, T8a, T9–T13, T15–T17;
    `src/shipper.rs` tests T14, T18; `src/slot.rs` tests U1; `src/ring.rs` tests T12;
    `tests/poisoned_primary.rs` T8b (K=0: durable 12 / last 22, 6 records exposed above durable;
    K=2: durable 18 / last 22, 4 exposed; exactly `4..=12` served in both; §8.2 reopen then
    dense). Shared oracles in `tests/common`: the forwarding proxy, the `rchar`/`syscr` probe,
    the fake replica. **T5 measured (debug build):** 4 KiB records — join poll `rchar` 0; first
    reading poll 6 291 240 B (prefix 5 240 640 B); 66 later reading polls, max 1 054 740 B /
    513 `syscr`. 0-byte records — first poll 5 439 480 B / 453 290 `syscr`; 357 later polls, max
    196 632 B / 16 386 `syscr` (= 2·8192 + 2). **"≤ C + one record" fails a correct build:**
    C + one framed 4 KiB record = 1 052 696 < 1 054 740 (`reader_at` validates the first record
    and `Reader::next` reads it again), hence the spec's `C + 2·max framed`.
  - **Mutation table (each applied, the named test run and shown failing, reverted; `--release`
    reruns where a debug assertion fires first, to show the oracle itself):**
  | # | Mutation (applied, run, reverted) | Test | Failure observed |
  |---|---|---|---|
  | T1 | chunk-end `attach` at `next − 1` | T1 | proxy oracle: `ERR(Contiguity) from the primary` (the network thread's `resume() == answered cursor` check) |
  | T1 | chunk-end `attach` at `next + 1` | T1 | proxy oracle violation (same) |
  | T1 | advance past an un-copied record (`copy` skips a `chunk_push`) | T1 | proxy oracle: `ERR(Contiguity)` from the sending-side check; the record after the hole is never sent |
  | T1 | catch-up writes do not publish `sent` | T1 | `overflow must fall back in-session` (proxy session count 2: an honest ACK > `sent` killed the session) |
  | T2 | step 1 is `d+1 <= oldest` | T2 table + P5 | `in_ring=true d=P-1 (P=1135)`: got `RESEED_REQUIRED` |
  | T2 | step 1 is `d+2 < oldest` | T2 table | `in_ring=true d=P-2`: got `SERVING` |
  | T2 | `SERVING.primary_oldest = 0` | T2 table + P5 | `SERVING{from, oldest}` mismatch |
  | T2 | `primary_oldest` cached at `Shipper::new` | T2 table + P5 | `in_ring=true d=P-2`: served instead of `RESEED_REQUIRED` |
  | T3 | step 2 is `d+1 > durable` | T3 (i), (iv) | `(i) … d == durable must be served` |
  | T3 | step 2 is `d > durable+1` | T3 (ii) | `expected ERR(Contiguity), got Serving { from: 27, .. }` |
  | T3 | restore `Ahead ⇒ reject` | T3 (iv) | `durable-but-unreleased must be served, not rejected` |
  | T3 | refuse only `d > MAX_LSN` | T3 (iii) | `refused for the wrong reason: internal error deciding the join` (the writer's own defensive check; the test judges the frame's message) |
  | T3 | Wait re-posts on heartbeat only | T3 (iv) | `no RECORD within 1 s of the release` |
  | T4 | catch-up never starts (answer 3 ⇒ Wait) | T4 | `timed out waiting for both replicas to ack` |
  | T5 | unchunked | T5 4 KiB | `first reading poll read 75495040 B` |
  | T5 | no record cap | T5 0-byte | `a later reading poll made 65538 read syscalls (bound: 2·8192 + slack)` |
  | T5 | join reads its first chunk inline | T5 4 KiB | `the poll that answers the join must read nothing (rchar: 6291240)` |
  | T5 | Wait falls through to answer 3 | T5 companions | debug: `assertion failed: cursor <= released`; `--release`: `a chunk request above released must wait without opening a reader (rchar: 3608)` |
  | T5 | position ignored (always `reader_from`) | T5 4 KiB | `a later reading poll read 8507820 B (bound: C + 2·max framed + 4 KiB)` |
  | T5 | position not returned in the Chunk answer | T5 4 KiB | same, `8507820 B` |
  | T6 | swallow below-oldest and jump to `oldest` | T6 | proxy oracle: `ERR(Contiguity) from the primary` in session 1 |
  | T7 | receiver ACKs `last_lsn` **before** `commit()` and publishes its self-report early (strong form) | **T1** | `R4: acked 88 > what the replica WAL certified durable (80)` |
  | T7 | same | **T4** | `R4: acked 16 > what the replica WAL certified durable (8)` |
  | T8a | ceiling = `wal.durable_lsn()` | T8a | debug: `catch-up read past the released ceiling`; `--release`: `R1: nothing above the released watermark 40 may be served, got [Record(41, ..` |
  | T8b | K=0: read to the reader's end (ceiling = `last_lsn`, `None` ends the chunk) | T8b K=0 | debug: `catch-up read past the released ceiling`; with ceiling = `last_lsn` alone: `PrimaryLogUnreadable { lsn: 19 }` |
  | T8b | K=2: ceiling = `wal.durable_lsn()` | T8b K=2 | debug: same assert; `--release`: `K=2: R1 — nothing above the released watermark 12 may be served (durable 18, last 22), got Record(13, ..` |
  | T9 | `None` is the end of the chunk | T9 | `poll must return PrimaryLogUnreadable{77}, got Ok(())` |
  | T9 | per-cursor stickiness | T9 | `the sticky failure must be reported for B's request too: Err(PrimaryLogUnreadable { lsn: Lsn(80) })` (B's request was re-read) |
  | T9 | rescan per request (no stickiness) | T9 | same |
  | T9 | ReadFailed ends all sessions | T9 | `timed out waiting for a pending request` (B refused; C's session torn down) |
  | T9 | I/O errors made sticky | T9 non-sticky | `PrimaryLogUnreadable { lsn: Lsn(71) }` on the request after the file came back |
  | T10 | `poll` decides joins only when no release happened since its previous call | T10 | `the replica never reached SERVING under load` |
  | T11 | *(liveness)* the session never re-posts after a teardown | T11 | `timed out waiting for the reconnect` |
  | T12 | `Shipper::new` refuses only `last_lsn > MAX_LSN` | T12 | `matches!(Shipper::new(..), Err(LsnDomainExhausted))` failed |
  | T12 | no `Shipper::capture` pre-check | T12 | debug: ring `capture(2^56−1) at or below released`; `--release`: `matches!(poll, Err(LsnDomainExhausted))` failed |
  | T12 | drop the ring fast-path check | ring unit tests | debug: `r.is_err() == cfg!(debug_assertions)`; `--release`: `next must not move past the domain` |
  | T12 | a raw-`w` ceiling | `t12_the_ceiling_is_the_clamped_released_watermark` | debug: `catch-up read past the released ceiling`; `--release`: `timed out waiting for the cutover`. **The in-flight variant passes with this mutation** (see findings) |
  | T13 | Deferred not re-posted | T13 | `timed out waiting for a pending request` |
  | T13 | cap ignored | T13 | `round 0: exactly one replica must get one chunk, got [10, 10]` |
  | T13 | no round-robin | T13 | `the replicas must alternate: [0, 0, 0, 0, 0, 0, 0, 0]` |
  | T14 | delete the sending-side check | T14 | `send_check(5, 4) must be Contiguity, got Ok(Lsn(5))` |
  | T15 | heartbeat before `SERVING` | T15a | `nothing may be sent before SERVING` |
  | T15 | no heartbeat while awaiting an answer | T15b | `expected heartbeats while awaiting an answer, saw 0` |
  | T15 | a per-wait (not session-level) timer | T15c | `expected ≥ 3 heartbeats across the wait loop, saw []` |
  | T16 | return the first error immediately | T16 (chunk/chunk shape) | `b_is_join=false a_first=true: B's chunk request must be answered by the same poll`. **The specified join shape passes with this mutation** (see findings) |
  | T17 | drop "at least one" | T17 (budget 0) | `budget 0: exactly one record per chunk (at lsn 1)` |
  | T17 | accept a zero cap / zero records | T17 unit | `matches!(Shipper::new(..), Err(Protocol(_)))` failed |
  | T18 | (a) use `pos` without the `next_lsn == cursor` check | T18a | `a stale position must not end the session: got BelowOldest` |
  | T18 | (b) no `reader_from` retry | T18b | `no ReadFailed from a reader_at reader: got ReadFailed { lsn: Lsn(8) }` |
  | U1 | `abandon` gives up after a bounded wait while `TAKEN` | U1 | `abandon returned while the writer was still inside answer` |
  | U1 | `abandon` has no `IDLE` case | U1 | `abandon on an IDLE slot must return (it hung): Timeout` |
  | ring | `capture(≤ released)` proceeds with the write (the formerly vacuous test) | `capture_at_or_below_released_writes_nothing` | debug: `r.is_err() == cfg!(debug_assertions)`; `--release`: `a released record was overwritten` |
  - **Loom (`tests/loom_ring.rs`): L7 (bound 4), L7b (exhaustive), L8, L8b added; 12/12 green
    (~40 s). All nine RM2 rows re-run after the `ring.rs` change, plus the RM3 rows:**
  | Mutation | Model | Result |
  |---|---|---|
  | `released.store` Release→Relaxed | L1 | FAIL — "NeedsCatchUp without overflow" |
  | `released.load` Acquire→Relaxed | L1 | FAIL — same |
  | remove the min-cursor check before in-place reuse | L3 | FAIL — loom `Causality violation` |
  | free on ANY cursor (max) instead of min | L6b | FAIL — loom `Causality violation` |
  | drop the generation bump (tombstone) on eviction | L4 | FAIL — loom `Causality violation` |
  | drop `unpark` in `release` | L5 | FAIL — loom deadlock |
  | re-read `released` mid-drain | L2 | FAIL — "emitted N past its pass watermark" |
  | pin CAS `Release`→`Relaxed` | L4 @ bound 4 | FAIL — "ring invariant: a spare buffer is always free" |
  | release-on-capture inside the ring | L2b | FAIL — "R1: emitted a captured-but-unreleased record" |
  | *(RM3)* drop the generation bump on eviction | L7 | FAIL — loom `Causality violation` |
  | *(RM3)* pin CAS `Release`→`Relaxed` | L7 @ bound 4 | FAIL — "ring invariant: a spare buffer is always free" |
  | *(RM3)* `attach` does not clear the catch-up flag | L7b | FAIL — "spurious NeedsCatchUp on a caught-up cutover" |
  | *(RM3)* `attach` stores the cursor before clearing the flag | L7b | FAIL — same |
  | *(RM3)* `attach`'s cursor store `Release`→`Relaxed` | L7b | FAIL — same |
  | *(RM3)* `resume`'s cursor load `Acquire`→`Relaxed` | L7b | FAIL — same |
  | *(RM3)* `abandon` uses a plain store instead of the CAS | L8 | FAIL — "the slot must be IDLE after abandon" / "stale attach" |
  | *(RM3)* writer stores `DONE` before it attaches | L8 | FAIL — loom `Causality violation` |
  | *(RM3)* `abandon` does not wait for `DONE` when the CAS fails | L8 | FAIL — loom `Causality violation` |
  | *(RM3)* writer writes the answer after storing `DONE` | L8 | FAIL — loom `Causality violation` (only with the scheduling point, see findings) |
  | *(RM3)* `await_answer`'s `DONE` load `Acquire`→`Relaxed` | L8b | FAIL — loom `Causality violation` (only with the scheduling point) |
  | *(RM3)* `post` stores `PENDING` before it writes the request | L8b | FAIL — loom `Causality violation` |
  - **Findings flagged to the designer (implemented as described; none weakens R1–R9):**
    1. **loom could not see two §15.7.5 rows** ("writer writes the answer after `DONE`" ⇒ L8,
       "`await_answer`'s `DONE` load `Relaxed`" ⇒ L8b): loom's `unpark` is not a scheduling point
       and joins causality eagerly, so no modelled execution ran the network thread between the
       `DONE` store and the unpark. Fix (model side, mutations untouched): a `cfg(loom)`-only
       `loom::thread::yield_now()` between them in `Slot::answer` (compiled to nothing
       otherwise). A `Relaxed` load there is a branch point too but loom's partial-order
       reduction does not reorder it against the network thread's load — the `Relaxed` row still
       passed with it. With the yield both rows fail.
    2. **`await_answer` takes an `idle` callback** (called before each park, with the detached
       consumer for `released()`): it is what runs the session-level heartbeat timer while a
       request is outstanding, and on a dead socket it returns `Idle::Abandon`, making
       `await_answer` run `abandon` itself. So there is still no exit with a request outstanding
       except shutdown, and a dead session can take its `PENDING` request back.
    3. **T16 as specified cannot fail under its mutation**: with joins answered first, B's join
       is answered before A's failing read whatever `poll` does afterwards. Added the
       chunk/chunk shape (both requests pending, one `poll`, both sessions must get their answer
       within 1 s), which does fail; the specified shape is kept.
    4. **T12 "raw-`w` ceiling": the in-flight variant does not panic here** — a terminal shipper
       answers Terminal before any ceiling is computed. The row is falsified by an added test
       (`t12_the_ceiling_is_the_clamped_released_watermark`: a record committed but not captured,
       so the raw `w` is above the clamp, exactly as at the crossing).
    5. **A `poll` pass answers each replica at most once.** Otherwise the chunk request a
       network thread posts right after its join is answered could be read in the same pass, and
       "the poll that answers the join reads nothing" (T5) was racy.
    6. **Joins-first needs the request kind without reading the request cell**: the slot keeps
       a `join` hint (`AtomicBool`, written before `PENDING`), used for ordering only.
    7. **ReadFailed / Internal on the wire** (the spec says only "its session ends"): as built,
       `ERR(Poisoned, "primary log unreadable at lsn N")`, then close; the replica reconnects
       under backoff and gets the same answer without a read.
    8. **T18 is writer-level** (`src/shipper.rs` tests): the request is posted to the slot by
       hand, because the network thread never forges or misplaces a position. (a)'s "session
       count stays 1, no FIN" is "the answer is Chunk, not BelowOldest".
    9. **T15(c) uses a fake replica**: a real `Receiver` cannot be durable above the primary's
       `released` for five heartbeats.
    10. **BelowOldest closes with a half-close** (`shutdown(Write)`) and waits for the replica's
        EOF (bounded by the ack reader's timeout), so the receiver sees a clean end
        (`results[0] == Ok(())` in T6) rather than a reset racing its final ACK.
    11. `acked` is set to the HELLO's `d` on `Serve` **and** on `Reseed` (RM2 review R4: every
        HELLO that is not "ahead"); the spec's §9.2 wording says "accepted".
    12. `Rejected` / `NeedsReseed` / `Failed` stay visible until the replica's next `HELLO`
        (RM2 reset to `Connecting` at once, which made them racy to observe).
    13. `ring.rs` doc comments still describe RM2 (`AttachError::Ahead` "§9 step 2 refusal",
        "resume from the log — RM3"): not edited, under the kickoff's ring guardrail.
    14. Debug builds hit `debug_assert!`s first on several ceiling mutations (T5 Wait
        fall-through, T8a, T8b, T12); the `--release` reruns in the table show the wire oracles.
    15. **T1's "exactly one overflow" needs test-side sequencing, not only ring sizing.** The
        cutover attaches wherever a chunk happens to end — possibly on the ring's very oldest
        record, which the next capture evicts (a second, legitimate, in-session fall-back,
        §9.2). No ring size removes that. T1 therefore lets the network thread act on each
        poll's answer before the writer appends again (it still appends and commits every
        iteration up to and including the cutover poll). Before this, 1 run in ~12 saw two
        episodes (all oracles still held).
    16. **Pre-existing flake in an RM2 test, NOT fixed (outside the allowed edits):**
        `p3_replica_is_never_ahead_and_converges` asserts `Streaming` after waiting for
        `acked == w`; with zero records (`ops = [Commit]`, the shrunk case) `acked == w == 0`
        holds before the replica has connected. Measured **2 failures in 25 runs on this
        branch and 2 in 25 on unmodified `main` (`a0c47bb`)**. Proposed fix for the designer:
        wait for `Streaming` as well. No `shipper.proptest-regressions` file is committed (it
        would pin the failing case).
- **RM3 review follow-up (2026-11-27, designer review of #59 at `fb67914`: no correctness defect;
  four required changes + a `main` merge, all landed on the same branch).**
  1. **T1 was flaky in CI** (`exactly one overflow … left: 2`): it asserted a shipper counter as
     an exact value. Now `episodes >= 1`; the in-session oracle stays the proxy's session count
     (exactly 1). **T1 run 50 times: 50 passed.**
  2. **A peer could hang `Shipper::shutdown`**: after BelowOldest the primary half-closed and
     waited for the ack reader, whose read timeout restarts on every frame. The post-FIN drain
     now has an `io_timeout` deadline, then `shutdown(Both)`; it also ends on shutdown. New test
     **T6b** (fake replica ACKing every 20 ms after the FIN, two shapes): the next HELLO gets
     `RESEED_REQUIRED` (measured 407 ms with `io_timeout` 400 ms) and `shutdown()` returns
     (0.6 ms). Mutations: remove the deadline ⇒ `no new session within 3.4s: the peer's ACKs
     pinned the old one`; no bounded drain at all (the code as reviewed) ⇒ that and
     `Shipper::shutdown did not return within 3.4s`.
  3. **P3 fixed** (edit to the RM2 test authorized in the review): it also waits for `Streaming`.
     With `ops = [Commit]` pinned: 0 failures in 6 runs (was 6 of 6). No regressions file
     committed. Finding 16 above is thereby closed.
  4. **`slot` is no longer public**: `pub` only under `cfg(loom)`, `pub(crate)` otherwise;
     `Slot::is_idle` is `cfg(any(test, loom))`. L8/L8b still drive the shipped sequences; all six
     L8/L8b rows and both U1 rows re-run and fail.
  - Also: the network thread drops its chunk buffer at the cutover (one chunk-sized buffer per
    replica, as §9.1 states); stale RM2 doc comments in `ring.rs` updated (comments only).
  - Gates after the follow-up: replica suite 98/98 in three runs of three (+2 shim-only),
    clippy normal and `--cfg loom`, fmt, MSRV 1.85, loom 12/12, T8b 2/2, root 191/0, root `src/`
    diff empty.
- **RM4 — LANDED on a PR branch (2026-11-28; kickoff `docs/kickoff_e_replica_rm4.md`, contract
  `docs/replica_design_v1.md` §10–§10.2). Awaiting designer review + owner merge.**
  `open-wal`'s `src/`, `ring.rs`, `slot.rs` and the wire protocol are untouched; no existing test
  was edited (`tests/common` gained helpers only; `src/shipper.rs`'s test module gained one test).
  - **`src/receiver.rs`** — `Receiver::open_seeded(dir, cfg, installed, observer: impl FnMut() ->
    O) -> Result<(Receiver<O>, SeedReport)>` and `SeedReport { set_aside }`. `None` ⇒ exactly
    `open_with(dir, cfg, observer())`. `Some(s)`: seed `s.checked_next()`; a missing `dir` is
    created (one level) and its parent fsynced; open with the seed; keep iff `durable_lsn ≥ s`;
    else drop the WAL, `rename(dir, <dir>.stale.<k>)` (smallest unused `k`), fsync the parent,
    create `dir`, fsync the parent, open with the seed again. An open error is returned unchanged.
    Module doc no longer says the seeded open "is RM4".
  - **`src/shipper.rs`** — `begin_reseed`, `end_reseed`, `replica_needs_reseed`,
    `retention_floor`. State is `Reseed { holds, needs_reseed }` on `Shipper` (writer thread),
    updated by `Reseed::on_answer` inside `Slot::answer`'s closure, right after `Writer::decide`
    returns and before the slot goes `DONE`: Reseed answer ⇒ `needs_reseed = true`; Serve answer ⇒
    `acked[id] = d`, then `needs_reseed = false`, then the hold if `d ≥ s`.
  - **`src/error.rs`** — `InvalidSnapshotLsn{s, oldest, durable}`, `UnknownReplica{id}`;
    `SnapshotFailed` removed.
  - **Tests (all green; replica suite 116 = 40 unit + 29 catch-up + 17 receiver + 17 re-seed + 2
    overflow + 11 shipper; + 2 shim-only + 2 strace targets):** `tests/reseed.rs` E1 (+ variants
    A, B), E2, E3 (11 on-disk states × 2 calls), E4, E5, E6 (validation table, floor table, R7,
    release, handover), E7 (+ negative control), E8, E9 targets, E10;
    `shipper::tests::e6_on_answer_release_rules`; `scripts/replica/reseed-dirops.sh` (E9,
    **executed**: on the head merged with #62, set-aside run 16 relevant syscalls / 5 parent
    fsyncs, missing-directory run 6 / 2; before that merge 13 / 2 and 5 / 1). New shared helpers in `tests/common`: `SeededServer` (a real `Receiver` opened with
    `open_seeded`, running `Receiver::run`, on a shared listener so a re-seeded receiver comes up
    on the same address; it seeds the shared `DurableTap` with the opened WAL's `durable_lsn()`),
    `stale_dirs`, `stale_path`.
  - **Mutation table (each applied in a separate worktree, the named test run and shown failing,
    reverted; the worktree was checked clean after every row). The whole table was run twice:
    before and after merging `main` at `e729934` (#62, which changed `Wal::open`'s directory
    creation). All 27 rows fail on both.**
  | # | Mutation (applied, run, reverted) | Test | Failure observed |
  |---|---|---|---|
  | E1 | seed = `s` | `e1_reseed_end_to_end` | `the new log starts at s + 1` (left 240, right 241) |
  | E1 | seed = `s + 2` | `e1_reseed_end_to_end` | `the new log starts at s + 1` (left 242, right 241) |
  | E1 | keep the stale log (no set-aside) | `e1_reseed_end_to_end` | `the re-seeded replica never converged: its run ended with Err(ReseedRequired { oldest: Lsn(232) })` |
  | E1 | delete instead of rename | `e1_reseed_end_to_end` | set-aside assertion: `left: []`, `right: [".../replica.stale.0"]` |
  | E2 | keep iff `durable > s` (`≤` instead of `<`) | `e2_keep_set_aside_boundary_table` | `d == s: the log's records must survive` (left `[]`) |
  | E2 | compare against `s + 1` | `e2_keep_set_aside_boundary_table` | `d == s: the log's records must survive` |
  | E2 | set aside on `None` | `e2_keep_set_aside_boundary_table` | `None: the log's records must survive` |
  | E2 | a probe open with a throwaway observer | `e2_keep_set_aside_boundary_table` | `d < s: two opens, two observers` (left 3, right 2) |
  | E3 | the first open is seed-less | `e3_every_crash_state_converges` | `(b) dir absent, .stale.0 present, call 1: .stale.* directories` (left 2, right 1) |
  | E3 | the re-open after the set-aside is seed-less | `e3_every_crash_state_converges` | `(a) old log intact, call 1: durable_lsn 0 < s` |
  | E4 | always `.stale.0` | `e4_set_aside_never_clobbers` | `open_seeded: Io(Os { code: 39, kind: DirectoryNotEmpty, .. })` |
  | E5 | set aside on open error | `e5_an_unrecoverable_log_is_never_set_aside` | `an unrecoverable log was opened (or replaced)` |
  | E6 | drop the `durable` check | `e6_begin_reseed_validation_table` | `s = 301: expected InvalidSnapshotLsn, got Ok(())` |
  | E6 | drop the `oldest` check | `e6_begin_reseed_validation_table` | `s = 99: expected InvalidSnapshotLsn, got Ok(())` |
  | E6 | clear the hold on any join | `e6_hold_release` | `a served join with d < s keeps the hold` (left 150, right 200) |
  | E6 | clear the hold on session end (in `poll`: a served replica whose status is `Connecting`) | `e6_hold_release` | `a session end keeps the hold` (left 150, right 200) |
  | E6 | never clear the hold | `e6_hold_release` | `Serve with d >= s releases A's hold (and only A's)` (left 200, right 210) |
  | E6 | no writer-side `acked` store | `e6_handover_has_no_unprotected_window` | `the writer must store acked = d when it answers Serve` (left 1000, right 500) — **30 of 30 runs here; by construction this row races with the network thread's own store** |
  | E6 | same | `shipper::tests::e6_on_answer_release_rules` | `the writer stores acked = d on Serve` (left 1000, right 500) — deterministic |
  | E6 | `needs_reseed` never cleared | `e6_retention_floor_table` | `a served replica counts again, at its HELLO value` (left `None`, right `Some(300)`) |
  | E6 | a needs-reseed replica is not excluded | `e6_retention_floor_table` | `a replica that needs a re-seed and has no hold is excluded` (left `Some(0)`, right `Some(295)`) |
  | E6 | *(extra)* release at `d > s` instead of `d ≥ s` | `e6_hold_release` | `d == s released the hold` (left 220, right 230) |
  | E7 | *(extra)* `retention_floor` ignores holds | `e7_the_hold_prevents_the_reseed_loop` | `the hold must keep s + 1 = 241 (oldest is 265)` |
  | E9 | no parent fsync after the rename | `reseed-dirops.sh` | `FAIL (set_aside): no fsync of the parent directory between the rename and the mkdir` |
  | E9 | no parent fsync after the mkdir | `reseed-dirops.sh` | `FAIL (set_aside)` and `FAIL (missing_dir)`: `no fsync of the parent directory between the mkdir and the first segment file` |
  | E9 | rename before the WAL is dropped | `reseed-dirops.sh` | `FAIL (set_aside): the WAL's LOCK descriptor is still open at the rename (2 opened, 1 closed before it)` |
  | E10 | `open_seeded` calls `on_durable(s)` itself | `e10_observer_on_a_seeded_replica` | `no observer call at open` (left `[40]`, right `[]`) |
  E7's own row is its negative control (same code, a policy that ignores holds): the session with
  `HELLO.d == s` is answered `RESEED_REQUIRED`, after `oldest_lsn > s + 1` was asserted. E8 has no
  mutation row (kickoff).
  - **Findings flagged to the designer (implemented as described; none weakens R1–R9):**
    1. **Spec typo:** §10.1 "Integrator procedure" step 3 writes `open_seeded(dir, cfg, observer,
       Some(s))`; the signature (and the kickoff) is `(dir, cfg, installed, observer)`. Built to
       the signature.
    2. **The re-seed state is not inside `Writer::join`.** The RM3 in-source tests build a
       `Writer` literal and call `decide` directly, so a new `Writer` field or `decide` parameter
       would edit existing tests. It lives in `Reseed` on `Shipper` and is updated inside the same
       `Slot::answer` closure, after `decide` returns and before `DONE` — the same thread, the
       same point in the handshake, before `poll` returns.
    3. **A missing `dir` is created one level deep** (`create_dir`, then one parent fsync): a
       missing *parent* is `ReplError::Io`, unlike `open` / `open_with`, whose `create_dir_all`
       builds the whole path. A multi-level create would leave ancestors' entries un-fsynced.
    4. **The handover row cannot be made deterministic from outside** (its mutation "reads 1000
       or races", as the kickoff says): 30 of 30 runs failed here. Added the writer-level unit
       test above as the deterministic falsifier.
    5. **"Clear on session end" has no natural mutation site** — the writer never learns that a
       session ended. The row's mutation is synthesized in `poll` (status `Connecting` and
       `acked ≠ 0`).
    6. **"Exactly one session after the re-seed" is asserted as "exactly one *answered* session
       with `HELLO.d ≥ s`".** While the receiver is down between `run` returning and
       `open_seeded`, the shipper's reconnect sits in the shared listener's backlog; if it timed
       out there (`io_timeout`), the proxy would log a session in which the primary said nothing.
       Such a session is ignored; any answered one counts.
    7. **`SeededServer` seeds the tap with the opened WAL's `durable_lsn()`** (equal to `s` after
       a seeded cold start) rather than the literal `s`, so the same helper serves the unseeded
       phase of a test.
    8. **`SeedReport.set_aside` is `None` when a call finishes an interrupted set-aside** (crash
       state "`dir` absent, `.stale.0` present"): that call moved nothing. The stale directory is
       then only discoverable by name.
    9. **A hold's term is `s` even while that replica is being served from `d < s`** (the spec's
       table). The floor is then above that replica's cursor, so the policy may checkpoint under
       it and it gets a BelowOldest FIN and `RESEED_REQUIRED` — which is the re-seed already in
       flight. Stated, not changed.
    10. **#62 (WAL §8.4.1) merged while this was in progress and makes part of §10.1 redundant.**
        `Wal::open` now creates a missing directory durably itself (parent fsynced before
        anything is put inside) and fsyncs the parent once more after a cold start (since WAL
        kickoff L: before every successful `open` returns, recovery included). §10.1's
        stated reason for the explicit create ("the WAL's own `create_dir_all` does not fsync the
        parent") no longer holds. `open_seeded` still does what §10.1 and the kickoff say (its
        own `mkdir` + parent fsync, in both the missing-directory and the set-aside path); the
        WAL's creation step then finds the directory and does nothing. Harmless; the designer may
        want to simplify §10.1 (the missing-directory branch could be left to the WAL; the
        post-rename parent fsync must stay). E9's three mutation rows still fail after the merge.
    11. **Pre-existing, not touched:** `cargo doc` with `-D warnings` fails on a private
        intra-doc link in `ring.rs:30` (ring guardrail).
  - Gates: replica suite 116/116 ×3 (+2 shim-only, +2 strace targets), clippy normal and
    `--cfg loom`, fmt, MSRV 1.85, loom 12/12, T8b 2/2, E9 script, root 202/0 (191 before the
    #62 merge), `git diff origin/main -- src tests benches fuzz` empty. `main` was merged in
    (`e729934`), not rebased.
- **RM4 CI follow-up (2026-11-28, #63; edit authorized by the designer, limited to
  `tests/ring_overflow.rs`).** The first CI run was red on the RM2 test
  `tiny_ring_marks_needs_catch_up_repeatedly` (`expected repeated NeedsCatchUp, got 1`): its
  producer was unpaced, so a consumer thread scheduled after the producer's 5,000 captures is
  evicted exactly once. Pre-existing: under `taskset -c 0` it failed 20 of 30 runs on this branch
  and 19 of 30 on unmodified `main` (`e729934`). Fix: `run` takes `gates` (P4 passes `&[]`, so it
  is unchanged); at each gate LSN the producer waits until the consumer is back in the ring at
  that cursor, and the consumer, on emitting the gate record, holds until the producer is more
  than a ring's worth ahead — one eviction per gate on any schedule, still decided and reported
  by the ring. Waits are bounded (30 s) and fail loudly. Assertions kept (`emitted == 1..=5000`,
  `catch_ups >= 2`). After: 50 of 50 under `taskset -c 0` (25–30 events), 50 of 50 unpinned.
  Mutations on `ring.rs` (worktree, reverted): `attach` does not clear the catch-up flag ⇒ FAIL
  `gate 1000: the consumer never caught up to 999 (at 997)`; dropping the eviction's flag store
  ⇒ **passes** (414 events: the consumer still detects the eviction from the slot itself), as it
  did before the edit — recorded, not claimed.
- **RM4 review round 1 (2026-11-28, designer review of #63 at `4a05ead`: three required code
  changes, one of them a hole in the spec's own rule; all landed on the same branch. The
  mutation table above is the first push's; the rows below replace or add to it).**
  1. **A symlinked `dir` is refused on the set-aside path** (it would have had the link renamed
     and the new log created beside the link). `Io(InvalidInput)`, nothing changed. Test
     `e11_a_symlinked_dir_is_never_set_aside`.
  2. **The hold is released only by a Serve with `d == s`** (was `d ≥ s`: the old incarnation's
     `HELLO{1000}` after `begin_reseed(500)` released it). Tests: `e6_hold_release` (a `d > s`
     row; the `d == s` release shown by the floor following A's acks to 230 and then stopping at
     B's hold, 250), `e6_the_old_incarnation_cannot_release_the_hold` (end to end with the
     policy and a checkpoint), the unit test.
  3. **The parent is opened before the rename** and fsynced through that handle. Test
     `e12_an_unopenable_parent_fails_before_the_rename` (mode-0300 parent; loud skip under
     root). **Executed here as uid 65534 via `setpriv`: passes; CI runs non-root.**
  4. **The crate no longer creates directories**: a missing `dir`, and `dir` after the rename,
     are created by `Wal::open` (WAL §8.4.1). E9's script and assertions are unchanged and pass
     (the syscalls are still issued, now by the WAL). Its row "no parent fsync after the mkdir"
     no longer has a mutation site in this crate (that fsync is the WAL's, guarded by #62's own
     strace gate).
  5. **Test strength:** E7's "replica started, not yet served" window is now held open (proxy
     paused) and its assertion runs 3 times, counted; `join_once` / the handover use
     `answer_request` (polls until the request is taken, so the `PENDING`-before-`net.pending`
     order cannot make a single poll miss); E4 also covers a plain file, an **empty directory**
     and a dangling symlink holding `.stale.<k>` names; E5 has a `Locked` row; E3 has state (j),
     an empty seeded log from a lower `s′` (set aside once); a bare relative `dir` row runs in a
     child process with its own cwd; `e13_…` pins the spellings that fail with nothing changed
     (`dir/.`, `x/..`, a symlink with a trailing slash).
  6. **Spec / kickoff edits made as the review asks:** §10.1 rule 2 (the WAL creates), the
     set-aside steps, symlink / spellings / `SeedReport` / lock-window bullets, the crash table
     row and its sentence, procedure step 3's argument order; §10.2 `d == s`, the removed "a
     stale replica cannot clear one" sentence, the unarrived-hold note, the floor table.
  - **Mutation rows after the review (the whole table re-run, 30 rows, all fail; unchanged rows
    keep their messages above):**
  | # | Mutation | Test | Failure observed |
  |---|---|---|---|
  | R1 | no symlink check | `e11_a_symlinked_dir_is_never_set_aside` | `symlinked dir: expected an error, got Ok (set_aside Some(".../wal.stale.0"))` |
  | R2 | release at `d >= s` (the old rule) | `e6_hold_release` | `a served join with d > s keeps the hold` (left 210, right 200) |
  | R2 | same | `e6_the_old_incarnation_cannot_release_the_hold` | `the old incarnation (d > s) must not release the hold` (left 1000, right 500) |
  | R2 | same | `shipper::tests::e6_on_answer_release_rules` | `a Serve with d = 501 != s must keep the hold` |
  | R3 | parent opened after the rename | `e12_…` (run as uid 65534) | `call 1: the directory was renamed although its parent cannot be fsynced` |
  | E6 | never clear the hold *(message changed)* | `e6_hold_release` | `Serve with d == s releases A's hold` (left 200, right 230) |
  | E9 | no parent fsync after the rename *(now `parent_handle.sync_all()`)* | `reseed-dirops.sh` | `FAIL (set_aside): no fsync of the parent directory between the rename and the mkdir` |
  | E9 | rename before the WAL is dropped | `reseed-dirops.sh` | `FAIL (set_aside): the WAL's LOCK descriptor is still open at the rename (2 opened, 1 closed before it)` |
  - Earlier findings 3 and 10 are thereby closed (the WAL creates every missing level; §10.1
    no longer duplicates it), and finding 1 (the argument-order typo) is fixed in the spec.
  - Gates: replica suite 123/123 ×3 (+2 shim-only, +2 strace targets); E1/E6/E7 25 of 25
    unpinned and 15 of 15 under `taskset -c 0`; clippy normal and `--cfg loom`; fmt; MSRV 1.85;
    loom 12/12; T8b; E9 script; root 202/0; root `src tests benches fuzz` diff empty.
- **RM5 — LANDED on a PR branch (2026-11-28; kickoff `docs/kickoff_g_replica_rm5.md`, contract
  `docs/replica_design_v1.md` §11–§12). Awaiting designer review + owner merge; RM6 not started.**
  `open-wal`'s `src/`, `ring.rs`, `slot.rs` and the wire protocol are untouched. No existing test
  body was edited (`tests/common` gained helpers only).
  - **`src/shipper.rs`** — `RetentionPolicy` (`Default`, `Clone`), `CheckpointBound`,
    `Shipper::checkpoint_bound(&self, &wal, snapshot_lsn, &policy)` (the seven §11 rows, first
    match wins; `up_to = min(snapshot_lsn, smallest term)`; saturating subtraction;
    `unprotected` / `unseen` ascending without duplicates; `UnknownReplica` for an unknown id in
    either list), `Shipper::replica_seen`. New writer-thread state `Shipper::seen`, set by
    `mark_seen` in the same `Slot::answer` closure as `Reseed::on_answer`. Row 6's "in a
    session" is `ReplicaStatus::in_session` on the existing status atomic. The stale
    `min(snapshot, retention_floor() − margin)` formula is gone from the module docs,
    `retention_floor`'s docs and this file.
  - **Book:** `book/src/replication.md` (checkpoint policy and what each field trades, `unseen`
    after a restart, archive replicas, re-seed, promotion step by step, what is lost, why a
    former primary must be wiped and why the rejection is only a tripwire), linked from
    `SUMMARY.md` and `external-access.md`. No snippet passes `durable_lsn` as the snapshot LSN.
  - **Tests (all green; replica suite 143 = 40 unit + 3 book + 29 catch-up + 17 policy + 17
    receiver + 24 re-seed + 2 overflow + 11 shipper; + 2 shim-only + 2 strace targets):**
    `tests/policy.rs` — G1 `g1_a` … `g1_h` (real WAL, fake replicas, `poll` before every call;
    each row compares the whole `CheckpointBound` with values computed from what the fakes said
    on the wire), G2 `g2_a_pinned_archive_keeps_the_whole_log` + `g2_negative_control_…` (one
    function, `pinned` true / false), G3, G4 (highest promoted; lower promoted; promoted node
    checkpointed), G5 (rejected while ahead; wiped and re-seeded; the tripwire's limit).
    `tests/book_replication.rs` — G6, one test per snippet group. New shared helpers in
    `tests/common`: `Proxy::refuse` / `accept_again` (a default-off flag: new primary
    connections are dropped at once, so not even a HELLO passes), `payload_epoch`.
  - **Mutation table (each applied to `src/shipper.rs` in a separate worktree, the named test
    run and shown failing, reverted; the worktree was clean after the run). All 14 mutations
    fail every test named for them (19 test runs):**
  | # | Mutation (applied, run, reverted) | Test | Failure observed |
  |---|---|---|---|
  | G1 | margin applied to a hold | `g1_a_hold_is_exact_and_comes_first` | `a hold on an unseen replica is s exactly` (left `up_to: 193`, right `200`) |
  | G1 | excluded checked before a hold | `g1_a_…` | `a hold protects its snapshot even for an excluded replica` (left `up_to: 293, unprotected: [1]`, right `200, []`) |
  | G1 | unseen checked before a hold | `g1_a_…` | `a hold on an unseen replica is s exactly` (left `up_to: 0, unseen: [1]`, right `200, []`) |
  | G1 | unseen treated as acked 0 under `max_lag` (row 4 removed) | `g1_c_an_unseen_replica_pins_the_log` | `an unseen replica pins the log and is named in unseen (default)` (left `unseen: []`, right `[1]`) |
  | G1 | `max_lag` compared with `>=` | `g1_d_max_lag_pinned_and_sessions` | `durable − acked == max_lag is still protected` (left `300, unprotected: [1]`, right `280, []`) |
  | G1 | pinned not exempt from `max_lag` | `g1_d_…` | `a pinned replica is never given up for lag` (left `300, [1]`, right `280, []`) |
  | G1 | a replica in a session not exempt | `g1_d_…` | `a replica in a session is protected however far behind` (left `300, [1]`, right `280, []`) |
  | G1 | `excluded` ignored | `g1_b_excluded_and_needs_reseed_have_no_term` | `an excluded replica has no term` (left `243, [2]`, right `293, [1, 2]`) |
  | G1 | `needs_reseed` given a term | `g1_b_…` | `a replica that needs a re-seed has no term` (left `up_to: 43, unprotected: []`, right `243, [2]`) |
  | G1 | `max` instead of `min` over replicas | `g1_e_margin_minimum_and_snapshot` | `term == acked` (left `300`, right `200`) |
  | G1 | term `acked + 1` | `g1_e_…` | `term == acked` (left `201`, right `200`) |
  | G1 | same | `g1_h_checkpointing_at_the_bound_keeps_the_replica_servable` | `up_to == acked` (left `201`, right `200`) |
  | G1 | `up_to` allowed above `snapshot_lsn` (starts at `u64::MAX`) | `g1_e_…` | `snapshot_lsn = 150` (left `220`, right `150`) |
  | G1 | same | `g1_b_…` | `no term at all: up_to is the snapshot LSN (300)` (left `18446744073709551615`) |
  | G1 | `seen` set on a rejected join | `g1_c_…` | `a rejected join does not make a replica seen` |
  | G1 | same | `g1_g_replica_seen` | `still false after a rejected join` (left `[true, true, true, false, None]`) |
  | G2 | pinned not exempt from `max_lag` | `g2_a_pinned_archive_keeps_the_whole_log` | `the archive never converged: its run ended with Err(ReseedRequired { oldest: Lsn(265) })` (the wire, as A's receiver saw it) |
  | G3 | unseen treated as lagging (row 4 removed) | `g3_a_primary_restart_does_not_strand_healthy_replicas` | `step 0: unseen replicas pin the log; they are not lagging` (left `up_to: 68, unprotected: [0, 1], unseen: []`, right `0, [], [0, 1]`) |
  | G5 | §9 step 2 removed (`d > durable` served) | `g5_a_former_primary_is_rejected_while_ahead` | `a former primary that is ahead must be answered ERR(Contiguity)` (left `Some(Serving { from: 131, oldest: 1 })`) |
  G2's negative control is the same function with A not pinned: it asserts `unprotected == [0]`
  at every checkpoint taken while A is more than `max_lag` behind, `oldest_lsn > A.acked + 1`
  before A returns, and `Err(ReseedRequired)` / `First::Reseed` when it does.
  - **Findings flagged to the designer (implemented as described; none weakens R1–R9):**
    1. **`seen` is a field of `Shipper`, not of `Reseed`.** The RM4 unit test
       `e6_on_answer_release_rules` builds a `Reseed { holds, needs_reseed }` literal, so a new
       `Reseed` field would edit an existing test body. `seen` sits beside `reseed` on `Shipper`
       and is set in the same `Slot::answer` closure, one statement after `on_answer`.
    2. **`Proxy::refuse` changes existing helper code by one field and one branch** in the
       accept loop (off by default; no existing test calls it). It is what "stop the receiver"
       needs: without it the shipper's 5 ms reconnect reaches the listener between the cut and
       the stop, and the stopped replica would say HELLO once more.
    3. **G2 and G5 put the wire first.** With "pinned not exempt" the main G2 run would
       otherwise fail on the primary-side checks made while A is away (`unprotected`, `oldest ≤
       acked + 1`); those are collected and asserted last, so the row fails on A's receiver
       ending with `ReseedRequired`. G5 asserts the proxy's first frame before `replica_seen`.
    4. **G3's row fails on the first observable of the chain** (`up_to > 0` while unseen). The
       deleted segments and the `RESEED_REQUIRED` the kickoff describes follow from it and are
       not reached.
    5. **G5 "wipe and re-seed" needs a new `Shipper`**: a fresh proxy has a new address and a
       shipper's replica list is fixed. `begin_reseed` is therefore called on the new shipper,
       on which the former primary is unseen: the bound is 0 before the hold and exactly `s`
       with it (row 1 over row 4), asserted both ways.
    6. **"B's durable LSN did not change between the reading and the new `SERVING`"** is
       asserted as: the proxy's first answered session has `HELLO.d` equal to the value read
       after the receivers were stopped, and `SERVING.from == d + 1`.
    7. **A replica rejected by a promoted lower node is rejected repeatedly** (the shipper
       reconnects under backoff): the test requires every answered session to be
       `ERR(Contiguity)` with zero records.
    8. **A G1 teardown detail:** a network thread waiting for a HELLO that never comes holds
       `Shipper::shutdown` for `io_timeout` (30 s in these tests, so that a silent fake is not
       dropped mid-test). `finish` closes the queued connections while shutting down.
    9. **Observation, not changed:** `Joining` counts as "in a session" (as §11 says), so a
       far-behind replica is protected from the moment its HELLO is read, before the join is
       decided; if that join is then answered `RESEED_REQUIRED` it moves to row 3 in the same
       `poll`.
    10. `mdbook build` was run with mdbook 0.5.4 (installed here); CI pins its own version.
  - Gates run here: replica suite 143/143 ×3 (+2 shim-only, +2 strace targets); G2–G5 20 of 20
    each unpinned, and the whole `policy` binary 10 of 10 under `taskset -c 0`; clippy normal and
    `--cfg loom`; fmt; MSRV 1.85 `check --all-targets --locked`; loom 12/12; root 202/0; `git
    diff origin/main -- src tests benches fuzz` empty; `mdbook build book`.
- **RM5 review round 1 (2026-11-28 review of #64 at `91d156d`, landed 2026-12-01: tests only —
  no defect found in the shipped code. Three required and two requested changes, all on the same
  branch. The mutation table above stands; the rows below add to it).**
  1. **Row 6's "in a session" has one deterministic row per status**
     (`g1_i_each_session_status_protects_a_lagging_replica`). Each brings a seen, far-behind
     replica to exactly that status and holds it there:
     - `Joining`: HELLO sent, join posted, **no `poll`** until the assertion (the bound is taken
       without the usual `poll` first, on purpose);
     - `CatchingUp`: the join is answered NeedChunk, the first chunk request is posted and left
       unanswered;
     - `Streaming`: attached at the tip, then 30 records appended that the replica never acks.
     The status is re-read after the bound and asserted unchanged.
  2. **Three rules gained rows:** `g1_j_lag_is_measured_before_the_margin` (boundary with
     `margin: 10`); `g1_k_ended_session_statuses_are_not_sessions` (`Rejected`, `NeedsReseed`)
     and `g1_l_a_failed_session_is_not_a_session` (`Failed`, by making the shipper terminal);
     `g1_a` now also serves the held replica **below** `s`.
  3. **`Site::halt` is deterministic.** The proxy re-checks `refusing` after it has registered a
     connection pair, and `Proxy::cut_all` shuts down every registered pair. `refuse` then
     `cut_all` therefore leaves no live connection: a pair registered before `cut_all` took the
     lock is cut by it, and one registered after sees the flag. `halt` uses both.
  4. **Book:** an excluded replica's *acknowledged position* no longer bounds; a `begin_reseed`
     hold on it still does (mirrored). The mirror of "the new primary's bound is 0 until every
     replica has connected" now asserts `up_to == 0` and `unseen == [0]` before any HELLO, also
     under `max_lag: Some(0)`.
  5. **`mark_seen` in `poll`'s second loop: a join CAN be answered there** (one posted after the
     first loop passed its replica), but only by that race, so no deterministic row exists. Both
     loops now answer through one closure (decide, `Reseed::on_answer`, `mark_seen`), so there is
     no second site to forget; behaviour is unchanged. Removing the one `mark_seen` call fails
     `g1_g` and G3.
  - **Mutation rows added (separate worktree, each applied, run, reverted; worktree clean):**
  | # | Mutation | Test | Result |
  |---|---|---|---|
  | R1 | `Joining` removed from `in_session` | `g1_i_…` | FAIL **10 of 10**: `Joining: a far-behind replica whose HELLO was read is protected` (left `300, unprotected: [1]`, right `280, []`) |
  | R1 | `CatchingUp` removed | `g1_i_…` | FAIL **10 of 10**: `CatchingUp: a far-behind replica being caught up is protected` |
  | R1 | `Streaming` removed | `g1_i_…` | FAIL **10 of 10**: `Streaming: a connected replica that stopped acking is protected` (left `330, [0, 1]`, right `300, []`) |
  | R2 | lag measured after the margin | `g1_j_…` | FAIL: `durable − acked == max_lag is protected whatever the margin` (left `290, [1]`, right `270, []`) |
  | R2 | everything except `Connecting` is a session | `g1_k_…` | FAIL: `Rejected is not a session: the far-behind replica is given up` (left `280, []`, right `300, [1]`) |
  | R2 | same | `g1_l_…` | FAIL: `Failed is not a session: the far-behind replica is given up` |
  | R2 | `Rejected` counts as a session | `g1_k_…` | FAIL (same message) |
  | R2 | `Failed` counts as a session | `g1_l_…` | FAIL (same message) |
  | R2 | `NeedsReseed` counts as a session | `g1_k_…` | **PASSES — an equivalent mutant, recorded, not claimed.** A replica reaches the `NeedsReseed` status only through a join answered `RESEED_REQUIRED`, which sets `needs_reseed` in the same `poll`; row 3 (or a hold, row 1) then decides before row 6 is reached |
  | R2 | a hold's term is `min(s, acked)` | `g1_a_…` | FAIL, at the earlier unseen row (`acked` is 0 there): left `up_to: 0`, right `200` |
  | R2 | a hold's term is `min(s, acked)` only once the replica is seen | `g1_a_…` | FAIL at the new row: `a hold on a replica served below s is s exactly` (left `150`, right `200`) |
  | R5 | `mark_seen` removed from `poll` | `g1_g_replica_seen` | FAIL: `true after Serve` |
  | R5 | same | `g3_…` | FAIL: `unseen empties, the bound rises` (left `0, unseen: [0, 1]`) |
  The 14 first-push mutations were re-run on the same head: all still fail every named test.
  - Gates: replica suite **147**/147 ×3 (40 unit + 3 book + 29 catch-up + 21 policy + 17 receiver
    + 24 re-seed + 2 overflow + 11 shipper; +4 ignored as before); `tests/policy.rs` 20 of 20, and
    10 of 10 under `taskset -c 0`; clippy normal and `--cfg loom`; fmt; MSRV 1.85; loom 12/12;
    root 202/0; root `src tests benches fuzz` diff empty; `mdbook build book`.
- **RM6 — LANDED on a PR branch (2026-12-01; kickoff `docs/kickoff_h_replica_rm6.md`, contract
  spec §15.4). Awaiting designer review + owner merge; RM7 not started.** A test harness only:
  **no `src/` change** (root or replica), no existing test edited, `tests/common/mod.rs`
  untouched, no new dependency.
  - **`tests/model/mod.rs`** — the proptest-free executor `run(&ModelConfig, &[Op]) -> Coverage`:
    one primary (`Wal` + `Shipper`), two real `Receiver`s (`SeededServer`) behind the forwarding
    `Proxy`, each with a `DurableTap`. Any breach panics with the step, the executor's state and
    the whole op list. `World::drop` tears everything down, also after a breach.
    **Crash model: the process-crash state machine** (a dropped primary handle loses staged
    records; replica restarts are clean; no SIGKILL, power loss or torn write — RM7).
  - **`tests/model_oracle.rs`** — the generator (`model_random_scripts`, 24 cases per PR,
    `PROPTEST_CASES` overrides), 16 directed scripts (`d01`–`d16`, one per mechanism, each
    asserting its own coverage counter) and the fixed-seed corpus test
    (`model_corpus_covers_every_mechanism`, 300 scripts, ~13 s, so not `#[ignore]`d).
    `.github/workflows/replica-model.yml`: nightly + dispatch, 2,000 cases + corpus.
  - **What is checked when:** R1 (tap ≤ highest committed), the proxy's wire rules + R4, and R6
    in both directions after every step and inside `Settle` / `Burst`; the §11 clauses at each
    `CheckpointBounded`; the set-aside rule at each `Reseed`; **R2, R5 and R9 only when a
    receiver is stopped** (restart, re-seed, a `run` that returned, end of script).
  - **Where the harness differs from the kickoff's wording (flagged in the PR; each is needed
    for "holds in every interleaving"):**
    1. The taps for the `CheckpointBounded` clauses are read **after** the call, not before:
       the shipper's `acked` at the moment of the bound can exceed a tap read earlier.
    2. The set `unprotected` must stay inside is "already below the log" (`tap + 1 < o0`), not
       "the proxy's latest answer was `RESEED_REQUIRED`": that frame is logged after the `poll`
       that decided it, and never if the session was cut.
    3. The hold clause asserts only for a hold the log has not already passed (`s + 1 ≥ o0`): a
       `CheckpointRaw` can pass a hold.
    4. One directed-only op was added, `ExpectFullBound(margin)`: it polls until
       `checkpoint_bound` is exactly `durable − margin` with both lists empty (asserting it
       never exceeds that). A single read after `Settle` is racy: the last ACK reaches the
       shipper after the tap moved.
    5. `Reseed` takes a `Pick` (`Lowest` / `Highest` / `At(x)`) so a directed script can name
       `s = durable` and `s = oldest − 1`.
  - **A harness race found by running it, and fixed:** the executor's hold recorded "sessions
    from index N on" after the receiver was started, so the re-seeded replica's first session
    could be skipped and the hold never cleared (corpus failed 5 of 12 runs on the hold clause).
    The index is now read while the proxy still refuses. After the fix: corpus 20 of 20.
  - **No defect found in `src/`.**
  - **Mutation table (each applied to `src/`, the named script run 3 times — row 3: 20 times —
    and shown failing on the named check, then reverted; `git status` clean after each):**
  | # | Mutation | Script | Check that fired (message) |
  |---|---|---|---|
  | 1a | `Shipper::capture` also releases | `d13` | 3/3 at the check after `Wait(50)`: `R1: replica 0 is durable to 2 but the primary has committed only up to 1` |
  | 1b | same | `d14` | 3/3, but on the **same R1 check** after `Wait(50)` — it fires before the crash. With that check switched off in the harness for the run: 3/3 `proxy oracle violations: ["session 1: ERR(Contiguity) from the primary"]` at the step after the first `Poll` that follows `PrimaryCrash` |
  | 3 | receiver sends `ACK{last_lsn}` before `commit` | `d15` (`batch_records = 1`) | **20 of 20**: `R4: ACK 1 forwarded while the replica WAL is durable only to 0` |
  | 4 | join never answers `RESEED_REQUIRED` | `d03` | 3/3: `R6: replica 1 session 1 said HELLO{1} and was SERVED although the primary's oldest_lsn is 40` |
  | 5 | join answers `RESEED_REQUIRED` at `d + 1 == oldest` | `d05` | 3/3 — at the very first join (`HELLO{0}`, `oldest` 1): `R6: … was answered RESEED_REQUIRED although the primary's oldest_lsn is 1`. Restricted to `oldest > 1` so that only the kickoff's route reaches it: 3/3 `R6: replica 1 session 1 said HELLO{39} and was answered RESEED_REQUIRED although the primary's oldest_lsn is 40` |
  | 6 | catch-up one record late, in `SERVING.from` | `d16` | 3/3: proxy `SERVING.from 2 != HELLO.d + 1 (Some(0))` |
  | 6 | same, in the chunk read's cursor | `d16` | 3/3: proxy `ERR(Contiguity) from the primary` (the sending-side check) |
  | 7 | first live record after a catch-up goes through the emit path twice (`send_check` intact) | `d16` | 3/3: proxy `ERR(Contiguity) from the primary` |
  | 7 | the duplicate is encoded after the check (`send_check` itself unchanged, bypassed for the copy) | `d16` | 3/3: proxy `RECORD 14 is not dense (expected Some(15))`. **Dense-LSN is reachable only when the duplicate does not pass `send_check`.** |
  | 8 | `open_seeded` keeps the log when `durable < s` | `d03` | 3/3: `§10.1: re-seeding replica 1 (durable 1) at s = 41 must set aside its log; open_seeded reported SeedReport { set_aside: None }` |
  | 9 | `checkpoint_bound` ignores the hold | `d10` | 3/3: `§10.2 hold: replica 1 is being re-seeded at s = 41 but the bounded checkpoint moved oldest_lsn 40 → 78 (> s + 1)` |
  | 10 | `checkpoint_bound` ignores `acked` | `d11` | 3/3: `§11 bound: replica 1 is durable to 1 but the bounded checkpoint moved oldest_lsn 1 → 40 (> its next record 2)` |
  | 11a | payload byte flipped after the CRC | `d16` | 3/3: proxy `unparseable frame (p2r=true): WireCrc` |
  | 11b | payload byte flipped before the CRC | `d16` | 3/3, **only at the deep check** (end of script): `R2/R9: replica 0's record 1 differs from the committed one` |
  | 12 | (harness) the oracle inserts into `committed` at `Append`, with mutation 1 applied | `d13` | **passes 3/3** — the insertion point is what makes row 1a visible |
  - **Not claimed** (also in spec §15.4): a catch-up ceiling of `wal.last_lsn()` instead of
    `released` — not observable in this crash model (RM3's T8b, RM7).
  - **Runs:** directed scripts 20 of 20, and 20 of 20 under `taskset -c 0`; the whole binary
    (directed + corpus + 24 random) 20 of 20 and 20 of 20 pinned (on the build before a
    rename-only lint fix); `PROPTEST_CASES=500`: clean,
    21.7 s; `PROPTEST_CASES=2000`: clean, 87 s; 300 cases pinned to one CPU: clean, 13 s.
    Corpus counters (300 scripts, 6,232 ops, 383 no-ops): in-session catch-ups 156, ring-only
    sessions 241, `RESEED_REQUIRED` answers 107, served re-seeds 314, set-asides 210, kept-log
    re-seeds 218, rewritten-after-crash 44, live restarts 120, resumed heals 219, bounded
    checkpoints advanced 75 / under a hold 123.
  - Gates: replica suite **165**/165 ×3 (40 unit + 3 book + 29 catch-up + 18 model + 21 policy +
    17 receiver + 24 re-seed + 2 overflow + 11 shipper; 4 ignored as before); root 202/0; clippy
    normal and `--cfg loom`; fmt; MSRV 1.85; loom 12/12. **`actionlint` was not run on the new
    workflow** (not installed here; fetching it was not permitted in this session).
- **RM6 review round 1 (2026-12-01, designer review of #65 at `8f0bd39`: needs work, harness
  only; no defect in `src/`; the deviations above accepted).** Still no `src/` change.
  1. **Proxy (`tests/common/mod.rs`, edit authorized by the review):** the `SessionLog` is
     pushed only after the accept loop's second `refusing` check. Before, a connection accepted
     just before `refuse()` could be counted by `session_count()` under `refuse()` and still go
     live after `accept_again()`, so `Hold.from` skipped the re-seeded replica's `HELLO{s}`
     session (the reviewer reproduced it 4 of 60 with a scheduling delay). No other change to
     that file. Whole replica suite run three times after it: 168 passed each time.
  2. **`up_to` itself is asserted**, after `observe`: a held replica (hold not passed by the
     log) ⇒ `up_to ≤ s`; any other replica not already below the log ⇒ `up_to ≤ tap − margin`
     (saturating). The passed-hold exemption applies here too (kept from the first version).
  3. **`unprotected`, the other direction:** a replica whose latest proxied answer since the
     last `PrimaryCrash` is `RESEED_REQUIRED`, with no executor hold, must be listed. Read
     before the bound call. No failure on a correct build in any run below.
  4. **A receiver told to re-seed must stop:** `Settle` no longer accepts "was told to
     re-seed"; the replica must be down (its `run` returned), else `Settle` fails with
     `replica i was answered RESEED_REQUIRED but its Receiver::run did not return`. Not a hard
     assert at the moment the proxy logs the frame: a cut can drop the frame after the proxy
     logged it, and the replica is then answered again.
  5. **New directed scripts:** `d17` (a stranded replica is reported `unprotected`), `d18`
     (re-seed, settle, `ExpectFullBound(2)`: the hold is released and the bound recovers;
     `ExpectFullBound` no longer requires "no hold" up front), `d19` (snapshot cap).
  - **Requested, done:** `CheckpointBounded(margin, behind)` passes `durable − behind` as the
    snapshot LSN and asserts `up_to ≤` it; `Coverage.idle` counts a `Commit` with nothing
    staged and a `Settle` already satisfied, and the corpus test asserts no-ops + idle are
    under half (measured 324 + 1,141 of 5,916 = 25%, under a third, so no reweighting); spec
    §15.4 "not claimed" extended; the workflow is stated as unexecuted and unlinted.
  - **Mutation rows added (each applied, run, reverted; `src/` clean after each):**
  | # | Mutation | Script | Result |
  |---|---|---|---|
  | R2 | rows 5/7 term is `acked + 1` | `d11` | FAIL 3/3: `§11 bound: replica 1 is durable to 1 and the margin is 0, but the bound is … up_to: Lsn(2) … (> durable − margin)` |
  | R2 | margin ignored | `d19` | FAIL 3/3: `replica 0 is durable to 40 and the margin is 3, but the bound is … up_to: Lsn(40)` |
  | R2 | a hold's term is `s + 1` | `d10` | FAIL 3/3: `§10.2 hold: replica 1 is being re-seeded at s = 41 but the bound is … up_to: Lsn(42) … (> s)` |
  | R3 | `needs_reseed` never set | `d17` | FAIL 3/3: `replica 1 was answered RESEED_REQUIRED and has not been re-seeded, but is not listed as unprotected; bound = … up_to: Lsn(1)` |
  | R4 | `ReseedRequired` not fatal in `Receiver::run` | `d03` | FAIL 2/2 (after the 20 s settle timeout): `replica 1 was answered RESEED_REQUIRED but its Receiver::run did not return within 20s` |
  | R5 | the hold is never released | `d18` | FAIL 2/2 (after 20 s): `§11 bound: both replicas are converged at 21 but checkpoint_bound stays at … up_to: Lsn(1) … (want … Lsn(19))` |
  | req. | `up_to` starts from `wal.durable_lsn()` instead of the argument | `d19` | FAIL 3/3: `checkpoint_bound returned … up_to: Lsn(40) … above the snapshot LSN 10 (durable 40)` |
  The 17 first-push rows were re-run on the revised harness: all still fail on the same checks
  (row 12 still passes, as intended).
- **RM7a — LANDED on a PR branch (2026-12-02; kickoff `docs/kickoff_i_replica_rm7a.md`, contract
  spec §15.5 and §15.8 / §15.8.1). Awaiting designer review + owner merge; RM7b not started.**
  Root `src/` untouched. The only change under this crate's `src/` is the N2 gate: the
  off-by-default `inject_ack_before_commit` feature (`Cargo.toml`) and one `#[cfg(feature)]`
  block in `receiver.rs` (after `append`, send `ACK{got}`). No existing test edited.
  - **New crate `crates/open-wal-replica-harness`** (`publish = false`, workspace member, not a
    default member; deps `open-wal`, `open-wal-replica`, `libc`):
    - `repl_primary`: per batch `append` + `capture`, `commit`, ledger `BATCH` (fdatasynced),
      `on_commit`, `poll`; `START` before the first append; status file; quiesce via a control
      file; `--die-at` / `--hold-at` at `after_append`, `after_commit_before_ledger`,
      `after_ledger_before_on_commit`, `after_on_commit`, `at_cutover`;
      `--inject-release-on-capture` (N1); distinct exit codes.
    - `repl_replica`: `Receiver::open_seeded(dir, cfg, None, …)`, its own accept loop over
      `serve_connection` (same fatal results as `run`), port 0 on every start, SIGTERM watcher
      (read-side shutdown of the live stream, then a self-connect), `--die-at on_durable:<n>` in
      its own test-only observer.
    - `proxy`: frame-by-frame forwarder, one per link; its file is the ACK ledger; wire checks
      (`SERVING.from == HELLO.d + 1`, dense `RECORD`s); partition / heal / delay / throttle /
      mid-frame cut / payload corruption / set upstream.
    - `driver`: children's output to files, SIGKILL-and-reap on drop, parent-death signal set
      by the child; every wait is on a file or a process with a deadline; phases observed from
      the status file; `Stop::Inconclusive` / `Stop::Harness`; an evidence JSON per run.
    - `validate` + `repl_validate`: rules 1–7 (spec §15.8.1), PASS 0 / FAIL 1 / INCONCLUSIVE 2
      / HARNESS-ERROR 4.
  - **Runs (all green here):** A bounce matrix, 27 cells, every phase observed, **48.4–49.0 s
    per pass** on this 4-CPU sandbox; B: 10 `--die-at` runs (5 points × counts 2 and 45), 30
    random primary SIGKILLs while streaming, 30 aimed at a checkpoint (2 KiB segments,
    checkpoint every 40 commits; coverage note: 8, 8, 9 and 11 of 30 kills in four runs landed
    inside or right after a checkpoint), `on_durable:1` and `:80`, 30 random replica SIGKILLs while streaming, 30
    with the replica `CatchingUp` in the last status line before the kill; C wire corruption; D
    partition (6 refused reconnects, longer than the backoff cap), mid-frame cut on both links,
    slow link; E pinned archive under `max_lag: Some(200)`; F one 40 s randomized schedule (90
    faults) — F is `#[ignore]`d and runs in the scheduled `replica-harness.yml`.
  - **Stability:** the bounce matrix (with N5) run **10 times, and 5 times under
    `taskset -c 0,1`: 15 of 15 runs, 27 of 27 cells PASS each time; no non-PASS verdict.**
  - **Negative controls (each run, with the message observed):**
  | # | Mis-build | Run | Result |
  |---|---|---|---|
  | N1 | `repl_primary --inject-release-on-capture` | held at `after_append:60` (LSN 480), replicas Streaming, ACK 480 seen on the wire, primary SIGKILLed, validated without a restart | FAIL rule 2: `replica r0: durable_r 480 > the primary's durable_lsn 472 (R1)` (same for `a1`). Correct build, same cell: no ACK ≥ 480 for the whole 2 s wait, then PASS |
  | N2 | feature `inject_ack_before_commit` | one replica, `batch_records` 1 000 000, `batch_interval` 250 ms, 30 seeded SIGKILLs while streaming | **29 of 30** FAIL rule 3 in the final gate run (kill delay up to 400 ms; the 30th kill left no ACK above durable and PASSed), 30 of 30 in an earlier run with delays up to 100 ms; e.g. `replica r0: ACK (session 0) = 1 > its recovered durable_lsn 0 (R4)`. Required: ≥ 25. Normal build, same scenario ×5: PASS |
  | N3 | run E with the archive not in `pinned` | checkpoints 21 → 23 while the archive was partitioned and 1 544 behind; `oldest_lsn 1655 > acked[archive] + 1 = 297` before the heal | FAIL rules 4 and 6: `archive a1: was answered RESEED_REQUIRED 1 time(s)`, `replica a1: RESEED_REQUIRED in its proxy file (1 time(s))` |
  | N4 | hand-made directories | a replica one record ahead; one flipped byte; a deleted middle segment; an ACK one above durable; a ledger hole | FAIL rules 2, 2, 2, 3, 1: `durable_r 121 > the primary's durable_lsn 120`; `record 50 differs from the primary's record`; `recovery failed`; `ACK (session 0) = 97 > its recovered durable_lsn 96`; `batches are not dense: BATCH starts at 49, expected 41`. `repl_validate` exits 1 for each, 0 for the correct directories, 4 for a missing input |
  | N5 | a catch-up cell with a 65 536-slot ring, no primary restart | the driver | INCONCLUSIVE: `mid_catch_up: the replica went straight to Streaming (the ring held its backlog)`; the validator did not run |
  - **Source mutations run against the harness** (`docs/mutation-rows/seed/m_rm7a.py`; each
    applied, run, reverted; `git status` clean after):
  | Mutation | Test | Result |
  |---|---|---|
  | `Shipper::capture` also releases | `n1_the_correct_build_ships_nothing_before_commit` | FAIL rule 2: `durable_r 480 > the primary's durable_lsn 472 (R1)` |
  | the decoder skips the `RECORD` CRC | `c_wire_corruption_…` | FAIL rule 2: `replica r0: record 309 is not the payload of (seed, incarnation 1, lsn) (R9)` (this row survived RM6) |
  | `pinned` not exempt from `max_lag` | `e_a_pinned_archive_…` | FAIL rules 4 and 6 (`RESEED_REQUIRED`) |
  - **Where the harness differs from the kickoff's wording (flagged in the PR):**
    1. `mid_catch_up`'s "no `Streaming` before the first `Connecting`" also accepts `Joining`
       as the end of the session: the reconnect (10 ms backoff) can be faster than one status
       sample, so `Connecting` is never written. Without this, primary-pause × catch-up was
       INCONCLUSIVE on a correct run.
    2. The validator has a **rule 7** for the proxy's wire checks and for replica `ERR`s (the
       kickoff lists those checks under the proxy, without a rule number).
    3. Rule 1 also requires each `START.durable` to be at or above every earlier ledgered LSN
       (D1 at every restart, not only at the end) and checks the primary's own records against
       the derived payloads.
    4. N3 is validated as a non-quiesced run, so that it fails on exactly rules 4 and 6 (a
       stranded archive cannot converge; rule 5 would fail too).
    5. `at_cutover` is "`CatchingUp → Streaming` between two consecutive status samples" (one
       sample per `poll`): the status a network thread publishes after an `Attached` answer
       is not yet visible when that same `poll` returns.
    6. Random kills are validated **once, at the end of the run**, not per kill: the ledger
       and proxy files carry every incarnation and session, and a replica never truncates.
       N2 is the exception (30 separate runs, so the count is per kill).
    7. "Mid checkpoint" kills are aimed (one checkpoint period after the last one observed,
       ± a seeded few ms). Whether a kill landed between two unlinks cannot be observed from
       outside; the run reports how many recovered with `oldest_lsn` above the last value the
       dead incarnation reported.
    8. Each bounce cell also waits for 400 durable records before the phase and for progress
       after the restart (durable + 400, every replica's `acked` risen), so a cell is not a
       100 ms run.
    9. The N2 normal-build test (`n2_control`) runs the N2 scenario 5 times and requires PASS;
       its "feature is off" assertion is a compile-time `const` assert.
  - **Gates run here (final head):** `cargo test -p open-wal-replica-harness` ×3 (28 passed, 1
    ignored = run F, each time); the N2 invocation; `cargo test -p open-wal-replica` (168 passed, 4 ignored) and
    root `cargo test` (202 passed); clippy `-D warnings` for all three crates (and the N2 feature
    build, and `--cfg loom`); fmt; MSRV 1.85 `check --all-targets --locked` for the harness
    and this crate; loom 12/12; `actionlint` on `ci.yml` and `replica-harness.yml` (clean);
    `git diff origin/main -- src tests benches fuzz` empty. **`replica-harness.yml` itself has
    not been executed** (scheduled / dispatch only); its test was run by hand for 40 s.
  - **Not covered (RM7b):** power loss (the page cache survives every fault here), the EIO
    split-batch failure, replica poison, a driven re-seed.
- **RM7a review round 1 (2026-12-02, designer review of #66 at `7dc20e8`: needs work, harness
  only; no defect found in the library; the nine deviations above accepted).** Still no `src/`
  change beyond the N2 gate. All six required items and the requested ones landed on the same
  branch:
  1. **Pause cells show the pause did something**: `Cluster::pause` ends with `confirm_pause`
     — from the proxy file, a session open at the SIGSTOP ended after it, and the replica said
     HELLO in a later session; otherwise INCONCLUSIVE. (First attempt, "a `session` line after
     the SIGCONT", was wrong: the proxy accepts the primary's reconnect into a stopped
     replica's backlog during the pause. Six replica / archive pause cells were INCONCLUSIVE
     on a correct build until the check became the later session's HELLO.)
  2. **Both timeouts, isolated**: the proxy has a **blackhole** fault (frames read, the
     replica's still logged, nothing forwarded, nothing closed; with primary → replica
     blackholed the primary's close is not passed on) and logs `close s= side= t=`. Cells
     `t_the_receiver_drops_a_silent_primary_within_idle_timeout` (measured: closed 1007 ms
     into the silence, timeout 1000 ms) and
     `t_the_shipper_drops_a_silent_replica_within_its_ack_timeout` (520 ms, timeout 500 ms),
     each judged while the blackhole is still on. Not closed ⇒ FAIL (`Stop::Fail`, new);
     closed before 0.8 × timeout ⇒ INCONCLUSIVE.
  3. **R4 on heartbeat values**: `r4_heartbeats_answered_with_uncommitted_records_carry_durable`
     — one replica, `batch_interval` 1.5 s, primary quiesced after the replica's first ACK,
     three heartbeats answered, replica SIGKILLed inside the batch window, validated
     unquiesced; anti-vacuity from the proxy file (no value ≥ the quiesced LSN in the window).
  4. **R3**: the proxy can forward one `RECORD` twice or drop one; cells
     `r3_a_duplicated_record_is_refused`, `r3_a_dropped_record_is_refused`. Rule 7 now
     requires exactly one `ERR(Contiguity)` in such a session (and exactly one `ERR(WireCrc)`
     in a corrupted one), and no replica `ERR` elsewhere.
  5. **A real bug is FAIL, not INCONCLUSIVE**: whenever a step ends INCONCLUSIVE, `run`
     kills the nodes and runs the validator unquiesced (`Cluster::triage`); a FAIL replaces
     the verdict. N5 still ends INCONCLUSIVE (its triage validation passes).
  6. **The proxies drain before validation** (`FaultProxy::drain`: every session's pumps
     finished and logged; a pump still blocked after 5 s is cut and the run notes it).
  - **Requested, done:** rule 7's exact-one check lives in the validator; rule 6 gained the
    retention clause for `max_lag: None` runs (primary's final `oldest_lsn` ≤ the highest
    value in each replica's proxy file + 1; `repl_validate --max-lag-none`); spec §15.8.1
    says rule 4's `oldest_lsn` clause cannot fail in RM7a and has a "not claimed" list; new
    rows in `docs/mutation-rows/seed/m_rm7a.py`. The randomized schedule also draws
    duplicate / drop / blackhole.
  - **Mutation rows (each applied, run, reverted; `git status` clean after):**
  | Mutation | Test | Result |
  |---|---|---|
  | (harness) SIGSTOP is a no-op | the 9 pause cells | all 9 **INCONCLUSIVE**: `link r0: the paused node's session to end after the stop: not observed within 5s` |
  | receiver `idle_timeout` not applied while idle | `t_the_receiver_drops_…` | FAIL: `receiver idle_timeout: the replica did not close session 0 within 4s of silence (timeout 1000 ms)` |
  | shipper ACK timeout × 1000 | `t_the_shipper_drops_…` | FAIL: `shipper ACK timeout: the primary did not close session 0 within 2.5s of silence (timeout 500 ms)` |
  | heartbeat answered with `last_lsn` | `r4_heartbeats_…` | FAIL rule 3: `replica r0: replica heartbeat (session 0) = 1256 > its recovered durable_lsn 1209 (R4)` |
  | both receiver `Contiguity` checks removed | `r3_…` (both) | FAIL rules 2 and 7: `record 305 is not the payload of (seed, incarnation 1, lsn) (R9)`, `8 records differ in all` (duplicate) / `3935 records differ in all` (drop) |
  | `checkpoint_bound` ignores `acked` | the 3 SIGKILL catch-up cells | FAIL rules 4 and 6 (was INCONCLUSIVE): `RESEED_REQUIRED in its proxy file`, `the primary's oldest_lsn is 4881, past the highest LSN this replica ever reported (416) + 1, with max_lag: None`; reason `(after an inconclusive step: CatchingUp after the heal: not observed within 5s)` |
  | decoder skips the `RECORD` CRC (re-run) | `c_wire_corruption_…` | FAIL rules 2 and 7 (`… answered 0 ERR(WireCrc), expected exactly 1`) |
  | shipper records `acked + 1` | the 9 streaming cells | **PASSES 9 of 9 — not claimed** (segment granularity; spec §15.8.1 "not claimed"; the RM6 model's `d11` pins it) |
  - **Finding (spec §15.8.1 integrator note):** the shipper ends a session when the replica
    sends nothing for `max(3 × heartbeat, io_timeout)`, and a busy primary sends no heartbeat
    for the replica to answer. A receiver `batch_interval` at or above that timeout churns
    sessions under load (each ends with a commit and an ACK; nothing is lost). The heartbeat
    cell first showed it (ACKs every ~0.5 s with a 1.5 s `batch_interval`); the cell now runs
    with `io_timeout` 4 s.
  - **Gates after the round:** bounce matrix 10 runs + 5 under `taskset -c 0,1`: 15 of 15,
    27/27 PASS (48.7–49.9 s); `--test link` 10 runs + 5 pinned: 15 of 15, 9/9; harness suite
    ×3 (33 passed, 1 ignored); N2 30 of 30; replica 168; root 202; clippy (all three crates,
    N2 build, `--cfg loom`); fmt; MSRV 1.85 (harness, replica); loom 12/12; root `src tests
    benches fuzz` diff empty.
- **RM7b — LANDED on a PR branch (2026-12-25; kickoff `docs/kickoff_j_replica_rm7b.md`,
  contract spec §15.5 and §15.8.1 "RM7b"). Awaiting designer review + owner merge; RM8 not
  started.** Root `src/` and this crate's `src/` are untouched. The only edit to an existing
  test is the neutral-field one the kickoff allows (`tests/validator.rs`: three new
  `ReplicaInput` fields). **No defect found in the WAL or in this crate.**
  - **Harness additions** (`crates/open-wal-replica-harness`):
    - `shim/rm7b_preload.c` (+ `src/shim.rs`): wraps libc `fdatasync` for `.wal` files;
      `hold` / `eio` / `delay:<ms>` at `path:<file>:<k>` or `all`; a marker file.
    - `src/layout.rs`: which batch splits, by writing through a real `Wal`.
    - `src/lazyfs.rs`: `clear-cache` + barrier, the mount check, the precondition (N11).
    - `repl_primary`: `--announce-commits`, `--start-idle`, `commit_err durable=`,
      `start … tail=`, an append-only control file (`quiesce`, `resume`, `reseed <id>`,
      `end_reseed <id>`), `--inject-on-commit-after-failed-commit` (N8),
      `--inject-no-reseed-hold` (N9). `repl_replica`: `--installed <s>`,
      `--status-interval-ms`.
    - driver: per-replica directory and environment, per-start environment, `power_cut`,
      `powercut_marker`, `link_marker`, `control` / `reseed`, `spawn_replica_unwatched`;
      `Stop::RecoveryFailed` (a node that does not start after a power cut is FAIL, and the
      validator still runs); a `clear-cache` before any validation when the node on the
      mount died without one.
    - validator: rule 1 (`START.durable` never decreases), rule 3 (`powercut recovered=`
      markers; the set-aside log before `reseed_installed`), rule 6 (a driven re-seed; a
      hold in force), rule 7 (the poison window). `ReplicaInput` gained `reseed_driven`,
      `reseeded_at`, `hold_at_end` (the kickoff names only `reseeded_at`; see "flagged").
  - **Cells, all PASS here (seed 5, 4 KiB segments, 256-byte records, 8-record batches; the
    numbers equal the designer's prototype):**
    | Cell | Observed |
    |---|---|
    | A1 | held at `…001.wal:4`, batch 17..=24 in flight, replicas `Streaming`; after the cut `START.durable = 16`; highest wire value 16 |
    | A2 data / creation | batch 25..=32, new segment base 29; `START.durable = 28` for both; creation leaves `…029.wal.discarded` |
    | A3 | 30 cuts: 28 lossy, 1 zero-length new segment (7 s). 300 cuts (10 runs): 23–29 lossy per run |
    | A4 | SIGKILL, idle restart `START.durable = 24`, replica ACK 24, power cut, `START.durable = 24` |
    | B1 first / second segment | status `last=16`, recovered 9 / status `last >= 29`, recovered 28 |
    | B2 | 30 + 30 cuts: 26–30 lossy per run after the 1 ms status sampler (20 s + 23 s) |
    | C1 data / creation | `commit_err durable=28`, `os error 5`, no `BATCH`, highest wire value 24; after the cut `START.durable = 28` |
    | C2 data / creation | the same without a cut: `START.durable = 32` / `28` |
    | D | one `ERR(Poisoned)`, exit 21; last ACK 9, `HELLO.d` 16 after the restart; with a power cut: recovered 9, `HELLO.d` 9 |
    | E1 | left behind (`oldest 105 > acked 25 + 1`), `RESEED_REQUIRED`, exit 20, `s = 176`; a1 acked ≥ 276 and two more checkpoints with `oldest = 152`; `HELLO{176}` served |
    | E2 | primary SIGKILLed after `reseed`; two checkpoint calls of incarnation 2; `HELLO{176}` served |
    | E3 | (a) directory missing, (b) only `LOCK`, (c) zero-length `.wal` (a `.wal.discarded` remains): all converge with one `.stale.` directory; 20 seeded SIGKILLs: 5 "old log not set aside yet", 15 "set aside, new log started" |
    | E4a | `s = 104`; old incarnation's `HELLO{120}` served; every replica acked ≥ 204, two more checkpoints, `oldest = 105`; continuation: after `end_reseed`, `oldest = 294` |
    | E4b | stopped at 104, `s = 128`, `HELLO{128}` served, then `oldest = 161` |
  - **Negative controls (each run; message observed):**
    | # | Result |
    |---|---|
    | N6 | FAIL rule 2: `replica r0: durable_r 24 > the primary's durable_lsn 16 (R1)`. The same cell without the `clear-cache`: PASS |
    | N7 | FAIL rule 3 only: `replica r0: ACK (session 0) = 10 > the durable_lsn 9 it recovered after power cut #1 (R4)` |
    | N8 | FAIL rule 2: `replica r0: durable_r 32 > the primary's durable_lsn 28 (R1)` |
    | N9 | FAIL rule 6: `replica r0: RESEED_REQUIRED after the reseed_installed marker (1 time(s))` (anti-vacuity: `oldest 333 > s + 1 = 177`) |
    | N10 | rules 2, 3, 6, 3, 1, 7, 7 (and 7 for a closed window with no `ERR`); the same inputs without the defect PASS |
    | N11 | HARNESS-ERROR: `the node directory … is not on the FUSE mount …`; the cell body does not run |
  - **Mutation rows (`docs/mutation-rows/seed/m_rm7b.py`; each applied, run, reverted; `git
    status` clean after):**
    | Mutation | Cell | Result |
    |---|---|---|
    | hold released on any Serve | E4a | FAIL rule 6: `a re-seed hold at s = 104 was in force, but the primary's oldest_lsn is 266 (> s + 1)` |
    | `open_seeded` keeps a stale log | E1 | FAIL rule 6: `RESEED_REQUIRED after the reseed_installed marker`, `new log's base is 1, not s + 1`, `expected exactly one .stale. directory, found []` |
    | the receiver sends no `ERR(Poisoned)` | D | FAIL rule 7: `0 ERR(Poisoned) from the replica between poison_armed and poison_done, expected exactly 1` |
    | the receiver answers `RESEED_REQUIRED` with a protocol error and re-joins | E1 | FAIL rules 6 and 7, by the triage (`after an inconclusive step: replica 0 did not exit within 20s`) |
    | WAL kickoff K reverted (`m_k.py none`) | A4 | FAIL rules 1 and 2: `incarnation 3 recovered durable_lsn 16, below incarnation 2's START.durable 24: what an open reported durable did not stay durable` |
  - **Flagged to the designer (built as described; none weakens a rule):**
    1. **`RM7B_CUTS=300` is ten runs of 30 cuts on consecutive seeds, not one run of 300.** A
       node's log only grows during a run and every restart recovers all of it through FUSE:
       one 300-cut A3 run took 348 s (30 cuts: 7 s), and a 300-cut B2 catch-up run had done
       180 cuts after 10 minutes. As ten runs: 506 s for A3 + both B2 cells.
    2. **B2's lossy count needed a faster status sampler** (`--status-interval-ms 1`, B2
       only). With the 10 ms sampler a catch-up run counted 6 to 15 lossy cuts of 30 and one
       run of four was INCONCLUSIVE; with 1 ms, 26 to 30.
    3. **Two more `ReplicaInput` fields than the kickoff names:** `reseed_driven` (one
       `RESEED_REQUIRED` is expected before the marker; needed so that the triage of an E1
       run that stopped before the marker is not a FAIL) and `hold_at_end`.
    4. **Rule 7 also fails a closed poison window with no `ERR(Poisoned)`**, and the
       INCONCLUSIVE case is "the primary's close is the first close or error in the window";
       the driver then does not write `poison_done`.
    5. **A1, A4, N6, N8 use a 100 ms batch interval** until the shim fires, so that the
       replicas are observed `Streaming` before the third batch.
    6. **E3's 20 kills saw two states only** (old log not set aside yet; new log started).
       The three intermediate states are covered by the constructed cases.
    7. **A4's second restart is idle too**, then `resume`. With K reverted the cell fails
       rule 2 through the primary's own records as well (incarnation 3 rewrites 17..).
    8. In the per-PR job the LazyFS tests show as ignored; the FUSE job is the only place
       they run.
  - **Not claimed:** the list in spec §15.5. Every recovering `open` in these runs reported
    a `Clean` tail (about 1,100 opens across the 300-cut runs).
  - **Gates run here:** harness suite ×3 (53 passed, 17 ignored: the 16 LazyFS tests and
    run F; 107–111 s wall, of which RM7b's per-PR tests take about 6.5 s), each new per-PR
    test file ×10, `harness-lazyfs.sh run` ×5 before and ×5 after the B2 change (16 + 1
    each time), the N2 build, `cargo test -p open-wal-replica` (168), root `cargo test`
    (231), clippy for all three crates and the feature build, fmt, MSRV 1.85 for the
    harness, `shellcheck` on the new script. **Not run:** `actionlint` (not installed here);
    the changed workflows themselves.
- **RM7b review round 1 (2026-12-25, designer review of #78 at `7c23612`: approved, four
  small items; all landed on the same branch).** `main` (`0a7b9e2`, WAL #76) merged in.
  1. **Re-run on the merged head:** harness suite ×2 (56 passed, 17 ignored),
     `harness-lazyfs.sh run` ×3 (16 + 1 each), N2, replica, root, clippy, fmt, MSRV: green.
     No cell's observed numbers changed (16 / 28 / 28 / 24 / 9 / 28, C2 32 / 28), and every
     recovering open still reported a `Clean` tail.
  2. **Two real bugs that ended INCONCLUSIVE are FAIL now.** Cell D waits for the shim
     marker first; a replica that then does not exit as poisoned is FAIL. E1 reads the healed
     replica's `HELLO.d`; below the `oldest` seen before the heal and not answered
     `RESEED_REQUIRED` within 10 s is FAIL (not below it: INCONCLUSIVE). Rows added to
     `m_rm7b.py`:
     | Mutation | Cell | Result |
     |---|---|---|
     | a failed receiver commit is a transport error, not poison | D | FAIL: `the replica's commit failed (shim marker: 00000000000000000001.wal count 3) but it did not exit as poisoned: replica 0 did not exit within 10s` |
     | a join below `oldest` is not answered `RESEED_REQUIRED` | E1 | FAIL: `the healed replica said HELLO{32}, below oldest 105, and was not answered RESEED_REQUIRED within 10s (R6); it was answered SERVING` |
  3. **N10 gained three hand-made cases** (rule 6 each): a hold in force with the log past
     `s + 1`; two `.stale.` directories; `RESEED_REQUIRED` after the marker.
  4. Spec §15.5 "not claimed": no cell leaves an unsynced sealed segment on the mount; E3's
     constructed states never reach `open_seeded`'s second open. README: seeds 1 and 7 give
     an empty-prefix first roll.
- **RM8a — LANDED on a PR branch (2026-12-25; kickoff `docs/kickoff_r_replica_rm8a.md`, spec
  §15.6). Awaiting designer review + merge. The fuzz gate (24 CPU-hours per target) has NOT
  been run.**
  - **`fuzz/`** (own workspace): targets `wire_decode` (R-F1), `receiver_peer` (R-F2), `model`
    (R-F3); a library with the counting allocator, a reference frame parser written from §6
    (`refwire`), the two script formats, a watchdog and the seed generator. No `fuzzing`
    feature was needed: `wire` is public and the receiver is driven through
    `serve_connection`. `tests/model/mod.rs` and `tests/common/mod.rs` are included by
    `#[path]`, unedited. No existing test edited.
  - **One `src/` change: every socket read goes through `timed::Timed`** (new `src/timed.rs`;
    `receiver.rs` and `shipper.rs` read through it; `FrameReader` gained `get_mut`). With
    `SO_RCVTIMEO` set (always, on the receiver and on the shipper's ACK reader) `recv` fails
    with `EINTR` for any handled signal. Before this PR that error ended a healthy session
    (nothing lost; one session per signal) — found while building the targets, when libFuzzer's
    timer interrupted the target's own read. The first fix retried the read as it was; the
    review showed that periodic signals then kept every timeout from firing (a silent
    primary's session alive at 6 s under `idle_timeout` 500 ms). `Timed` retries and bounds the
    total wait by the timeout (spec §7, "Timeouts and signals").
  - **Mutation rows** (`docs/mutation-rows/seed/m_r.py`; each applied, fuzzed from the
    committed seeds and corpus, observed, reverted; all caught within 10 s including the
    build):
    | Mutation | Target | Failure |
    |---|---|---|
    | decoder skips the RECORD CRC | `receiver_peer` | `the session must end with Some(WireCrc) …, serve_connection returned Err(Protocol("expected SERVING after HELLO"))` |
    | decoder allocates the claimed length before validating | `wire_decode` | `ALLOCATION CAP EXCEEDED: a single allocation of 1028 bytes, cap 0 bytes` |
    | decoder accepts a length above the maximum | `wire_decode` | `max 0: an incomplete frame announces 1032 bytes, above the limit 1031` (`receiver_peer`: `ALLOCATION CAP EXCEEDED: a single allocation of 134283426 bytes, cap 262144 bytes`) |
    | *(extra)* per-RECORD payload bound removed | `wire_decode` | `max 0: decoder accepted Record { lsn: Lsn(2), payload: [7] }, reference says Protocol` |
    | receiver drops the R3 check | `receiver_peer` | `the replica WAL certified durable_lsn 1; before that it was 0, and the model has accepted records up to 0 only` (same with the R2 check removed too) |
    | receiver ACKs `last_lsn` before `commit()` | `receiver_peer` | `R4: ACK 1 was sent when the replica WAL had certified durable_lsn 0 (session started at 0)` |
    | *(extra)* HEARTBEAT answered with `last_lsn` | `receiver_peer` | `R4: a HEARTBEAT answer carries 1 but the replica WAL has certified durable_lsn 0` |
    | encoder writes a wrong length field | `wire_decode` | `max 0: Err { code: Poisoned, msg: "" } re-encodes to 7 bytes that differ from the 7 it was decoded from` |
    | `Shipper::capture` also releases | `model` | `R1: replica 0 is durable to 2 but the primary has committed only up to 1` |
    | *(extra)* `Timed` returns `EINTR` | `fuzz/tests/signal.rs` | `the session ended after the signal: serve_connection returned Err(Io(Os { code: 4, kind: Interrupted, .. }))`. Not caught by `receiver_peer`: libFuzzer's signal lands on the main thread |
    | *(review)* `Timed` retries without the bound | `fuzz/tests/signal.rs`; `timed::tests` | `a silent primary's session was still open after 4 s under a signal every 100 ms (39 signals; idle_timeout 500 ms)`; `no ACK within 3 s for a record pending under batch_interval 400 ms and a signal every 100 ms`; `the read is still being retried after 60 signals: nothing bounds it` |
    | *(review)* `Timed` swallows `WouldBlock` / `TimedOut` | `receiver_peer` | `HANG: the receiver sent nothing while the peer waited for the batch_interval commit of records that are pending (nothing further was sent)` |
    | *(review)* `FrameReader` swallows `WouldBlock` / `TimedOut` | `wire_decode` | `the source timed out 1 times and was interrupted 0 times; read_frame reported 0 timeouts and 0 interruptions` |
  - **Review round 1 (2026-12-25, designer review of #75 at `fc74c3f`): three required changes,
    done.** (1) The gate workflow's evaluate step read the wrong `awk` field and could never
    pass; fixed, and run locally on a passing input (PASS), a short-CPU input and a crash input
    (FAIL, FAIL). (2) The `EINTR` retry is bounded (`Timed`, above). (3) "Timeouts never fire"
    is caught by both targets (the two rows above). R-F2's gate clock also counts
    `receiver.rs`. `main` merged in (#77 fixes the T1 test that was red on the first head).
  - **Review round 2 (2026-12-25, at `7b7c645`: the code accepted; three test / gate items,
    done).** (1) `timed::tests::a_signal_after_the_timeout_is_used_up_is_timed_out` pins the
    `TimedOut` branch (mutation "a used-up timeout starts over": `unwrap_err() on an Ok value`).
    (2) `receiver::tests::timed_out_with_records_pending_commits_acks_and_keeps_the_session`: a
    scripted `TimeoutRead` source behind `Receiver::session_on` (the session's read side is now
    a parameter; production passes the socket) — mutation "`is_timeout` is `WouldBlock` only":
    `the session ended with Err(Io(Kind(TimedOut)))`. (3) The gate fails a target that reports
    no executions (run locally: no stats line with enough CPU seconds ⇒ FAIL). `main` merged in
    (RM7b's entry kept above).
  - **Measured (4-vCPU sandbox, ASan, tmpfs):** `wire_decode` 471 exec/s, `receiver_peer` 105
    exec/s, `model` 14 exec/s. Corpora after `cmin`: 134 / 364 / 506 entries; seeds 48 / 42 / 17.
  - **CI:** per-PR blocking job `replica — fuzz smoke (R-F1/R-F2/R-F3)` in `ci.yml`
    (25,000 / 6,000 / 700 runs, about a minute each here); nightly `replica-fuzz.yml`;
    dispatchable `replica-fuzz-gate.yml` (never executed: it needs the dedicated runner).
- **Current milestone:** RM8a — implemented, PR open, review rounds 1 and 2 addressed, awaiting
  merge. RM7b: see its entry above. RM8b is NOT started.
- **RM2 loom gate:** confirmed by the designer at `b72a2fd`; the nine rows were re-run for RM3
  after the `ring.rs` fast-path change (table above).
- **WAL dependency:** v7 (#52), v7.1 (#54), v7.2 (#56) all on `main`.
- Still tracked: the 0.3.0 commit must bump this crate's `open-wal` requirement to `"0.3"`.
- **RM8b (2026-12-26, kickoff S): the soak is BUILT; its release gate has NOT been run.** On
  a PR branch (`claude/replica-rm8b-soak`), awaiting designer review and owner merge.
  - **What:** `tests/soak.rs` and `src/soak.rs` of the harness crate, `scripts/replica/soak.sh`,
    the per-PR smoke job and `replica-soak.yml`; spec §15.8.2 (as built) and §15.6 (the gate).
    No change to this crate's `src/` or to the WAL's `src/`.
  - **Additive harness changes:** `repl_primary` control lines `unquiesce`, `burst <n>`,
    `checkpoint`; `repl_replica --checkpoint-keep`; `validate_with` / `Options::may_checkpoint`;
    `Cluster::{pid, exited, crash_marker, trim_history, start_deadline}`. `validate` and every
    existing test are unchanged.
  - **Measured here (one sandbox, ext4 on a virtual disk, dev build; not the gate):** a
    30-minute run on the default seed at `18cd330`: 1,986 rounds (66 a minute), all PASS, 0
    INCONCLUSIVE; 52 re-seeds, 42 archive-lag rounds, 248 replica kills, 168 primary kills;
    highest LSN 2,681,363; no descriptor or thread growth in any process, at most 2.2 MiB of
    resident growth; the primary's directory one segment after every boundary checkpoint, the
    ordinary replicas' at most 10.0 MiB (gate 32 MiB), the archive's 718 MiB; an archive start
    took 8 ms at first and 6.8 s at the end. The smoke (90 s) passed ten times in a row.
  - **Falsifiability (each applied, a 600 s run observed to FAIL, reverted;
    `docs/mutation-rows/seed/m_s.py`):** fd leak per session ⇒ fd gate after 6 s; a replica
    that never checkpoints ⇒ disk gate after 352 s; `pinned` ignored ⇒ the `archive_lag` round
    after 5 s (rules 4 and 6 and the archive check on the stopped directories); release on
    capture ⇒ rule 2 at a boundary after 6 s; `inject_ack_before_commit` ⇒ rule 3 at the third
    boundary.
  - **Known cost of a long run (not measured beyond 30 minutes):** the archive grows by
    about 1.5 GiB an hour and every start of it recovers the whole log (twice per archive
    kill: the crash marker, then the node), so archive-kill rounds get slower with time; the
    validator reads the whole ledger at every boundary (130 ms mean at 30 minutes, rising).
