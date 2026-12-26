# `open-wal-replica` — Design, Implementation & Test Specification

**Status:** Draft **v1** — async master/slave, static primary, no election, no sharding.
**Depends on:** `open-wal` at **spec v7.2**: v7's `Wal::options().seed(..)` cold-start seed,
`oldest_lsn()` and containing-segment `reader_from`; v7.1's `checked_next`; and v7.2's
resumable reader position (`Reader::position`, `Wal::reader_at`), which RM3's catch-up uses.
All three have landed on `main`.
**Intended audience:** a coding agent implementing the crate, plus a human reviewer.
**Crate name:** `open-wal-replica` (owner's call; the name is not load-bearing).
**Revisions:** 2026-10-27 — §9 step 2 off-by-one fixed: the "ahead of the primary" test is
`d > durable_lsn` (as §12.2 always said), not `d + 1 > durable_lsn`, which rejected every
fully caught-up replica as a former primary. 2026-10-27 (RM3 prep) — §9 step 3 now requires
**bounded, chunked** catch-up (§9.1) with an explicit cutover rule and ring-sizing constraint
(§9.2). The old step 3 copied the whole lag range in one writer-thread call, an unbounded
writer stall and memory spike for a replica gigabytes behind. 2026-10-27 (RM3 prep, after an
adversarial critique, each finding re-verified against the RM2 code) — §9 rewritten:
- a request/answer writer↔network handshake (§9.3), so an attach can never race a session
  teardown;
- a serve ceiling of `released` (R1's own watermark), with `Ahead` ⇒ wait, never reject;
- below-oldest ⇒ close and re-HELLO, so R6 still answers at join;
- loud, sticky failure on an unreadable committed record;
- in-session fall-back on ring overflow;
- an honest writer-stall bound (the containing-segment rescan);
- a normative `poll(wal)` cadence;
- the ring LSN domain enforced at RM3.

Hardened over three critique rounds (28 + 27 + 32 findings). Rounds 2–3 added:
- joins that never read;
- a Deferred answer;
- framed and record-capped chunk budgets;
- per-record stall accounting (measured);
- data-level-only stickiness;
- an `abandon` that never gives up;
- a session-level heartbeat timer;
- the §16 resumable-reader recommendation.

2026-11-27 — WAL v7.2 landed, so §9.1 now carries a `ReaderPos` between chunks: only the
first chunk of a catch-up episode pays the segment-prefix scan.

This is a build contract in the same style as the WAL spec: invariants are normative,
tests are co-equal deliverables, and **the crate is "done" only when its fault-injection tests
pass** — a replication layer that has not been *executed* against crash and power-loss
injection is not trustworthy. Normative keywords MUST / MUST NOT / SHOULD / MAY per RFC 2119.

---

## 1. Goals and Non-Goals

### Goals
- **Data redundancy** for an `open-wal` log: every record the primary has durably committed
  eventually exists, byte-identical, in one or more replicas' own durable WALs.
- **Async**: the primary's `commit()` latency is **never** affected by replication. Client
  acknowledgement remains gated on *local* durability exactly as today.
- **Never diverge**: a replica is always a **dense prefix** of the primary's durable log.
- **Bounded loss on primary failure**: at most the un-shipped durable tail (bounded by lag).
- **Manual promotion** that is safe and mechanical (no destructive ops needed).
- Sits **on top** of the WAL: no WAL invariant weakened, no on-disk format change.

### Non-Goals (v1)
- **Not availability redundancy.** No failure detection, no leader election, no automatic
  failover. If the primary dies, an *operator* promotes a replica (§12).
- **Not synchronous replication.** The ack-barrier *surface* is designed (§13) so an
  integrator can gate on replica durability later, but v1 does not gate.
- **Not sharding / multi-primary.** One primary, N replicas.
- **Not a snapshot system.** Re-seeding a replica needs an application snapshot, which the
  application produces, moves and installs; the crate only swaps the replica's log and holds
  the primary's retention (§10).
- **Not cross-process tailing.** The shipper runs in the primary's process (§15.7 of the WAL
  spec, and forced by `Wal` being `!Sync` — see §4.1).

---

## 2. What redundancy this gives — read this first

Async replication protects the **data**, not the **service**. With a primary and replicas:

- **Primary disk dies, primary process survives** → nothing is lost that was shipped; the
  operator promotes the most-advanced replica; loss = un-shipped tail (typically milliseconds).
- **Primary machine dies** → same; a human promotes; the service is down until they do.
- **A replica dies** → nothing lost; it resumes from its own `durable_lsn` on return, or is
  re-seeded if it fell behind the primary's retention floor.

The **loss window** on primary failure is the replication **lag**: records the primary
committed (and acknowledged to clients) but had not yet shipped. This is inherent to async.
The integrator MUST decide whether that window is acceptable; if not, the sync barrier
(§13) is the v2 path and it costs a network round-trip + remote fsync per commit — which
fights the LMAX latency goal, so it is a genuine product decision, not a default.

---

## 3. Grounding

| Source | What we borrow |
|---|---|
| **PostgreSQL streaming replication** | WAL shipping by LSN; the standby's own WAL; catch-up from the primary's retained WAL; `pg_basebackup` re-seed when the standby falls behind retention. |
| **open-wal §15** | The substrate: immutable sealed segments (D12), `durable_lsn` as the only ship ceiling (§15.1), gap-is-fatal (§15.4), "replica must never be ahead of the primary" (§15.7). |
| **Raft (what we deliberately don't do yet)** | Election, terms, fencing, and **log truncation on reconciliation** — the exact machinery this v1 avoids by keeping replicas always-prefixes. Named so the v2 boundary is explicit. |

Guiding insight: **with a static primary and a ship-only-≤-`durable_lsn` rule, a replica can
never hold a record the primary did not durably commit, so it is always a prefix and never
needs to truncate.** Every hard problem in replication comes from breaking that property;
v1 keeps it, which is why v1 is tractable.

---

## 4. Architecture

```
PRIMARY PROCESS (writer thread = LMAX event loop)          REPLICA PROCESS
 ┌────────────────────────────────────────────────┐        ┌───────────────────────────┐
 │  wal.append(ev)  ──► shipper.capture(lsn, ev)  │        │  Receiver                 │
 │      ...           (memcpy into ring, no I/O)   │  TCP   │   verify lsn == last+1    │
 │  wal.commit() → Ok(w) ─► shipper.on_commit(w)  │ ═════► │   wal.append(payload)     │
 │      (release ring entries ≤ w for sending)     │        │   group commit()          │
 │                                                 │ ◄═════ │   ack(durable_lsn)        │
 │  [network thread]: drain ring → send RECORD     │  ACK   │  (own open-wal, own dir)  │
 │  [catch-up, rare]: wal.reader_from(n) on writer │        └───────────────────────────┘
 │     thread → copy → ring/net                    │
 └────────────────────────────────────────────────┘
```

Three components:
- **`Shipper`** (primary, in-process): a ring of captured records + per-replica cursors; a
  network thread per replica (or one multiplexed) that sends released records and receives acks.
- **`Receiver`** (replica): a TCP acceptor that validates stream contiguity, appends to the
  replica's own `Wal`, group-commits, and acks its `durable_lsn`.
- **Wire protocol** (§6): length-prefixed, CRC-protected frames.

### 4.1 Why capture-at-append, not read-after-commit (NORMATIVE rationale)
Two facts about the WAL force this design:
1. `Wal` is `!Sync` and `reader_from(&self)` borrows it, so **no other thread can read the
   log** through the `Wal` handle.
2. `reader_from(from)` scans from a segment start (and in v6 from the *oldest* segment), so
   calling it after every commit would rescan the log per commit — fine in a 10-record test,
   fatal in production.

Therefore the shipper MUST obtain record bytes by **capturing them at append time** (a memcpy
into a preallocated ring, on the writer thread, no I/O) and MUST **release** them for sending
only when `commit()` returns `Ok(w)` covering them. `reader_from` is used **only** for the
rare catch-up path (§9). The network I/O runs on a separate thread. The writer thread's cost
per record is one bounded memcpy; per commit, one ring release + one wake.

`DurabilityObserver` is **not required** for v1: the integrator calls
`shipper.on_commit(w)` with `commit()`'s returned watermark, which is the same value the
observer would deliver (§15.3 fires after durability). Using the observer to trigger the same
call is permitted and equivalent. (The observer becomes the wake mechanism for the v2
off-thread `WalReader`-based shipper — §16.)

### 4.2 Thread model (NORMATIVE)

"In the primary's **process**" is not "on the writer **thread**." The only hard constraint is
that anything touching `&Wal` is pinned to the writer thread (`Wal` is `!Sync`). Everything
else runs on separate threads — that is what makes the design *async*: the writer never waits
on the network.

| Operation | Thread | Touches `&Wal`? | May block? | Cost on writer |
|---|---|---|---|---|
| `capture(lsn, payload)` | **writer** (after `append`) | no (just the lsn) | **never** | one bounded memcpy into a ring slot |
| `on_commit(w)` | **writer** (after `commit` Ok) | no | **never** | Release-store `released = w` + one wake; **sends nothing** |
| Catch-up read (§9) | **writer**, inside `poll(wal)` | **yes** (`reader_from`) | I/O, bounded per call (§9.1) | ≤ one containing-segment prefix + one chunk per opened reader; ≤ `catchup_replicas_per_poll` readers per `poll` |
| Drain ring → send `RECORD` | **network** (one per replica) | no | yes (socket) | none |
| Read `ACK`/`HEARTBEAT`, reconnect/backoff | **network** | no | yes | none |
| Slot free (all cursors passed) | **writer** (on `capture`, lazily) | no | never | Acquire-load of consumer cursors |
| Overflow evict (§8.3) | **writer** (on `capture`) | no | **never** | mark affected replicas `NeedsCatchUp` |

- **One network thread per replica** (the default). A slow replica fills only its own send
  path and can never head-of-line-block the others or the writer. A single multiplexed thread
  with non-blocking sockets is permitted but MUST preserve "writer never blocks."
- The ring is therefore a **single-producer (writer) / multi-consumer (one per replica)**
  structure with per-consumer cursors. Its cross-thread correctness is the subject of §15.7
  (loom).

---

## 5. Replication Contract (NORMATIVE) — R1–R9

Each maps to tests in §15.

- **R1 — Never ahead (divergence guard).** At all times, for every replica: the set of
  records in the replica's durable log ⊆ the set of records the primary has durably
  committed. Concretely, the shipper MUST NOT send a record with `lsn > w` where `w` is the
  latest `commit() → Ok(w)` watermark. A CRC-valid captured record whose commit has not
  returned is **not shippable** (the §15.1 durability-visibility gap, applied to the ring).
- **R2 — LSN mirroring.** Every record has the **same LSN** on primary and replica. The
  replica's `Wal` is cold-started at the primary LSN it begins from (`Wal::options().seed(..)`), and
  because `append` assigns `last_lsn + 1`, mirroring holds iff R3 holds.
- **R3 — Stream contiguity (hard check).** The receiver MUST verify each incoming record's
  `lsn == replica_wal.last_lsn() + 1` **before** `append`. Any other value (gap, duplicate,
  reorder) is a protocol violation ⇒ the receiver MUST NOT append; it MUST close the
  connection with `ERR(Contiguity)` and re-HELLO from its `durable_lsn` (§9). Never skip,
  never "best effort". (The WAL's dense-LSN invariant becomes the stream-integrity check.)
- **R4 — Ack honesty.** A replica acks **only** its own `durable_lsn` (after its
  `commit() → Ok`), never `last_lsn`. An ack of `n` means "records ≤ n are durable on this
  replica" — the same meaning `durable_lsn` has on the primary.
- **R5 — Prefix property / bounded loss.** Every replica's durable log is a dense prefix
  `oldest_r..=durable_r` of the primary's durable log. On primary failure, promoting the
  replica with the highest `durable_lsn` loses at most the primary's un-shipped tail, and
  every other replica is a prefix of the new primary (so it catches up without truncation).
- **R6 — Gap is fatal at catch-up.** If `replica.durable_lsn + 1 < primary.oldest_lsn()`,
  the records the replica needs were checkpointed away ⇒ the primary MUST answer
  `RESEED_REQUIRED`, and the replica MUST NOT resume from any other point. Never silent skip.
- **R7 — Stateless primary.** The shipper persists **no** shipping position. On primary
  restart, each replica's HELLO carries its `durable_lsn`, and shipping resumes from there.
  (No manifest, no side file, no new crash-consistency surface — same philosophy as the WAL.)
- **R8 — Replica is durability-first.** The replica writes a real `open-wal` with the same
  commit discipline; its ack is a durability claim (R4) with the WAL's D1 behind it.
- **R9 — Byte fidelity.** Shipped payloads are byte-identical to the primary's; each wire
  frame carries CRC-32C over `(lsn, payload)`; a mismatch is `ERR(WireCrc)` ⇒ reconnect and
  re-HELLO (defense in depth over TCP's weak checksum; the replica's WAL re-frames and
  re-CRCs on its own append regardless).

### 5.1 Non-guarantees
- **No loss-free failover.** The lag window is lost on primary failure (async).
- **No automatic promotion.** An operator promotes (§12).
- **A former primary MUST be re-seeded, never resumed as a replica** (§12.2). It may hold
  durable records beyond the new primary — the *only* divergence case v1 admits — and v1
  has no suffix-truncate, so wipe-and-reseed is the only safe path.
- **The primary detects a returning former primary only while it is ahead.** §9 step 2
  rejects a HELLO with `durable_lsn > primary.durable_lsn`. Once the new primary's log passes
  that value, an un-wiped former primary looks like an honest replica and is served on top of
  its divergent tail. The operator wipe (§12.2) is the guard; step 2 is a tripwire (§16).
- **Ring overflow drops nothing durable** — it only forces a catch-up from the log (§8.3).

---

## 6. Wire protocol (NORMATIVE)

TCP. All frames: `len:u32 | type:u8 | body`. Little-endian. Protocol version negotiated in
HELLO; unknown type ⇒ `ERR(Protocol)`.

| Type | Direction | Body | Meaning |
|---|---|---|---|
| `HELLO` | R→P | `proto_ver:u16, replica_id:u64, durable_lsn:u64` | "I am durable to `durable_lsn`; serve me from `+1`." Sent on every (re)connect. |
| `SERVING` | P→R | `from_lsn:u64, primary_oldest:u64` | Primary will stream from `from_lsn` (= `durable_lsn+1`). |
| `RESEED_REQUIRED` | P→R | `primary_oldest:u64` | `durable_lsn+1 < oldest_lsn` (R6). Replica must re-seed (§10). Only ever sent **in place of** `SERVING`; a mid-stream below-oldest ends the session instead, and the re-HELLO gets this frame (§9.1). |
| `RECORD` | P→R | `lsn:u64, crc:u32, payload:[u8]` | One record; `crc = crc32c(lsn ‖ payload)`. Strictly ascending `lsn`. |
| `ACK` | R→P | `durable_lsn:u64` | Replica's durable watermark (R4). Monotonic. |
| `HEARTBEAT` | both | `durable_lsn:u64` | Keepalive; carries the sender's watermark. |
| `ERR` | both | `code:u16, msg` | `Contiguity`, `WireCrc`, `Protocol`, `Poisoned`. Then close. |

- `RECORD` batching: the sender MAY pack several records per TCP write; framing is per-record.
- **Framing details (as built, RM0):** `len` counts the bytes *after* the length prefix (the
  type byte plus the body), so a frame occupies `4 + len` bytes. `len = 0`, or `len` above the
  receiver's bound (`1 + 12 + max_record_size`, or the `ERR` bound if larger), is `ERR(Protocol)`
  and is rejected from the 4-byte prefix alone — no body is buffered. Type bytes are 1–7 in the
  table's order. `ERR.code`: `Contiguity=1, WireCrc=2, Protocol=3, Poisoned=4` (unknown code ⇒
  `ERR(Protocol)`); `ERR.msg` is UTF-8, ≤ 1024 bytes. `SERVING.primary_oldest = 0` means "not
  reported" (RM2 sends 0; RM3 fills it from v7's `oldest_lsn()`).
- Backpressure is TCP's; the shipper never blocks the writer thread waiting on the socket (§8.3).

---

## 7. Receiver (replica) — NORMATIVE

1. **Open** its own `Wal` in its own directory (`WalConfig` with the primary's
   `segment_size`/`max_record_size`; via `Wal::options().seed(Lsn(s_lsn + 1)).open(dir, cfg)`
   on a fresh seed per §10, else plain `Wal::open`; add `.observer(o)` if the replica hosts
   downstream consumers — §7.1).
   Recovery runs as usual; `durable_lsn` is the resume point.
2. **Connect** to the primary; send `HELLO{durable_lsn}`.
3. On `SERVING{from}`: assert `from == last_lsn() + 1`, else `ERR(Contiguity)`.
4. For each `RECORD{lsn, crc, payload}`:
   - verify `crc` (R9) — mismatch ⇒ `ERR(WireCrc)`, close, reconnect;
   - verify `lsn == wal.last_lsn() + 1` (R3) — else `ERR(Contiguity)`, close, reconnect;
   - `wal.append(payload)`; the returned LSN MUST equal `lsn` (assert — mirroring, R2).
5. **Group commit:** `wal.commit()` when either `batch_records` or `batch_interval` is
   reached (config). After `commit() → Ok(w)`, send `ACK{w}` (R4). A `commit()` `Err`
   poisons the replica WAL per §12 of the WAL spec ⇒ send `ERR(Poisoned)`, close, and the
   replica process must reopen (recovery) before reconnecting.
6. **Checkpoint** its own WAL on the replica-integrator's policy (independent of the primary;
   bounded by *its* snapshot LSN per WAL §9 — a replica with no snapshots keeps everything or
   uses `oldest_lsn` of a promoted-from-snapshot seed).

The receiver MUST NOT accept records out of order, MUST NOT append on a CRC failure, and
MUST NOT ack `last_lsn`.

**Timeouts and signals (NORMATIVE).** The receiver reads its socket under a read timeout
(`idle_timeout`, or what is left of `batch_interval` while records are pending), and the
shipper reads a replica's `ACK`s under its ACK timeout. With such a timeout set, a blocking
socket read fails with `EINTR` for any signal the process handles, whatever `SA_RESTART` says.
Two rules, both on every socket read of the receiver and of the shipper:
- **A signal does not end a session.** A read that fails with `EINTR` is retried; it is never
  returned as an error of the stream.
- **A signal does not stretch a timeout.** The total wait of one read, across all its retries,
  MUST NOT exceed the timeout that was set for it: the time already spent is measured from the
  first attempt, each retry waits only for the rest, and with nothing left the read times out.
  (A retry that waits the full timeout again lets any signal source faster than the timeout — a
  profiler, an interval timer — keep a dead primary's session open for ever, keep a silent
  replica from being dropped, and hold back the `batch_interval` commit.)

As built: `src/timed.rs` (`Timed`), which both sides read through. Tests: its unit tests, and
`fuzz/tests/signal.rs` (signals delivered to a real receiver's thread).

### 7.1 Replica-hosted downstream consumers (NORMATIVE where marked)

A replica is a full `open-wal` node, so it MAY host downstream consumers (read models,
subscribers, a further replication tier) off its **own** `DurabilityObserver` or its own
`on_commit`-style hook, instead of the primary publishing to every consumer. This is not just
fan-out offload — it has a stronger safety property than primary-hosted publishing:

- **What a replica publishes is durable on at least two nodes.** A replica's observer fires
  after the *replica's* `commit() → Ok`, and by R1 every such record is already durable on the
  primary. A consumer fed from a replica therefore never sees a record durable on only one node.
- **It survives failover.** Under the §12.1 promotion rule (highest `durable_lsn` wins),
  everything any replica has published is retained by the new primary. A consumer fed from the
  *primary's* observer, by contrast, can see the un-shipped tail — records that are **lost**
  when the primary dies — and act on data that does not survive. Replica-hosted publishing
  bounds consumers to the 2-durable prefix at zero cost to primary latency: a poor-man's
  semi-sync for the consumer path.
- **Consequence (NORMATIVE):** the §12.1 rule "promote the replica with the highest
  `durable_lsn`" is **load-bearing for consumer correctness**, not only for log density.
  Promoting a lower replica while a higher one has published would make that higher replica's
  consumers diverge from the new primary. Operators MUST NOT promote below the highest
  publishing replica.
- **Latency:** replica-fed publish latency = replication lag + the replica's group-commit
  interval (`batch_records`/`batch_interval`). Tune the replica's batch for the consumer SLA.
- **Consumer rule (NORMATIVE):** a replica-hosted consumer MUST act only on records the
  replica has **committed** (observer / post-`commit` hook), never on `append` — the replica-side
  analogue of R1.
- **Chain replication** (a replica running its own `Shipper` fed by its own commits, i.e.
  primary → A → B) is permitted by this architecture and needs no new mechanism; it is
  deferred as a documented v1.x pattern, not built in v1.

---

## 8. Shipper (primary) — NORMATIVE

### 8.1 Capture (writer thread)
`capture(lsn, payload)` — called by the integrator immediately after each `wal.append` returns
`lsn`. Copies `(lsn, payload)` into a **preallocated ring** (bounded `ring_bytes`). No I/O, no
syscall, no allocation in steady state (a ring of fixed slots; oversized payloads MAY use a
fallback allocation — document it). The record is **not shippable yet**.

### 8.2 Release (writer thread)
`on_commit(w)` — called with `commit()`'s returned `Ok(w)`. Marks every ring entry with
`lsn ≤ w` as **shippable** and wakes the network thread. This is the R1 gate: the network
thread MUST only ever send entries with `lsn ≤ released_watermark`. It MUST NOT be called on
`commit() → Err` (the handle is poisoned; captured-but-unreleased entries are discarded on
reopen — they were never durable-acknowledged, and any that *were* durable in a split batch
are recovered by the replica's catch-up from the log, §9). A `Shipper` MAY outlive an in-process
WAL reopen: `capture` discards the stale captured-but-unreleased tail on re-capture (§8.1, as
built). After the reopen, and before the next `append`, the integrator MUST call
`shipper.on_commit(wal.commit()?)`. An empty `commit()` on the reopened handle returns
`Ok(durable_lsn)`, so this releases the split-batch survivors under R1's own wording. A new
`Shipper` built after a process restart starts at `released = wal.durable_lsn()` and needs
nothing extra.

### 8.3 Network thread & overflow — never block the writer
- Drains shippable entries per replica cursor, sends `RECORD`s, reads `ACK`s, updates
  `replica_acked[id]`.
- A ring slot is **freed** once every connected replica's *send* cursor has passed it.
- **Overflow rule:** if `capture` finds the ring full, it MUST evict the oldest slot and mark
  every replica whose cursor still pointed at it as **`NeedsCatchUp`**. It MUST NOT block, MUST
  NOT drop the capture of the *new* record, and MUST NOT affect `append`/`commit`. A
  `NeedsCatchUp` replica falls back, **within its session**, to catch-up from the log (§9.1),
  then cuts back over to the ring (§9.2). There is no reconnect. Nothing durable is ever lost
  by overflow: the log is the source of truth and the ring is a fast path.
- A disconnected replica re-HELLOs and is caught up from its `durable_lsn` (R7, §9).

### 8.4 Shipper API surface (informative shape)
```rust
pub struct Shipper { /* ring, cursors, acked map, net handles */ }
impl Shipper {
    pub fn new(cfg: ShipperConfig, wal: &Wal<O>) -> Result<Self>;  // Err past ring::MAX_LSN (§9.2)
    pub fn capture(&mut self, lsn: Lsn, payload: &[u8]);          // after append
    pub fn on_commit(&mut self, durable: Lsn);                     // after commit Ok: release + wake only
    pub fn poll(&mut self, wal: &Wal<O>) -> Result<()>;            // §9: joins + catch-up; MUST be called
                                                                   // after every on_commit and ≥ once per
                                                                   // heartbeat when idle (§9.1 cadence)
    pub fn catching_up(&self) -> usize;                            // replicas in CatchingUp (poll faster)
    pub fn min_replica_acked_lsn(&self) -> Option<Lsn>;            // raw minimum; the policy entry point is checkpoint_bound (§11)
    pub fn replica_acked_lsn(&self, id: ReplicaId) -> Option<Lsn>; // §13 sync surface
}
```

---

## 9. Catch-up / resume (NORMATIVE)

Triggered by a replica `HELLO{durable_lsn = d}` on every (re)connect.
- A HELLO with `d ≥ ring::MAX_LSN` lies outside the crate's LSN domain (§9.2). The network
  thread refuses it with `ERR(Protocol, "LSN domain exhausted")` and does not post a join.
- Otherwise the network thread posts a **join request** carrying `d`. The writer thread
  answers it inside `Shipper::poll(&mut self, wal)`, because the decision needs `&Wal`
  (§9.3).

Let `released` be the ring's released watermark, `Producer::released()`.
- It is the latest `on_commit(w)`, **clamped to the last captured LSN**, or
  `wal.durable_lsn()` at `Shipper::new`.
- Use the clamped value, never the raw `w`. The ring clamps, and a raw `w` above the last
  capture would make the "impossible" `Ahead` reachable.

1. If `d + 1 < wal.oldest_lsn()` ⇒ send `RESEED_REQUIRED{oldest}` (R6). Stop.
2. Else if `d > wal.durable_lsn()` ⇒ the replica claims more than we have durably ⇒ send
   `ERR(Contiguity)`. The replica MUST NOT be served (§12.2). Log loudly.
   - `d == wal.durable_lsn()` is a **fully caught-up** replica, not an ahead one, and step 3
     serves it.
   - Step 2 is the **only** source of this rejection. A ring `AttachError::Ahead` never
     rejects (see the serve ceiling below).
   - Step 2 is a **tripwire, not a guard**. It catches a former primary only while that
     primary is still ahead of this one. Once this primary's `durable_lsn` passes its `d`,
     nothing in the protocol can tell it from an honest replica. The §12.2 operator wipe is
     the only guard (§5.1, §16).
3. Else send `SERVING{from = d+1, primary_oldest = wal.oldest_lsn()}` (read at decision
   time) and serve `d+1..`. Serve from the ring if it holds the cursor. Otherwise serve from
   the log in bounded chunks (§9.1) until the replica can cut over to the ring (§9.2).
   - **A join answer never opens a reader**, so it is never deferred and never capped. Step 3
     applies §9.1 answers 1–2 at `cursor = d + 1` (Attached, or Wait).
   - Where answer 3 would read, the join answers **NeedChunk** instead. The network thread
     sends `SERVING`, which lets heartbeats flow, and then posts `Chunk{d + 1}`.
   - A HELLO is therefore decided, and `SERVING` sent, within one `poll` of the join request.

`d + 1` is always computed with `Lsn::checked_next()` (WAL v7.1), never the saturating
`next()`. The same holds for every cursor advance below.

**Serve ceiling (R1).** Every record shipped, from the ring or from the log, has
`lsn ≤ released`, which is exactly R1's "latest `commit() → Ok(w)`". Catch-up reads stop at
`released`. They never stop at `wal.durable_lsn()` or at the reader's end.
- `released ≤ wal.durable_lsn()` always holds.
- The two differ between `commit()` and `on_commit()`, and after a `commit()` `Err`: records
  durable in a split batch that no `Ok` returned. §8.2 says how those are released.
- The ceiling makes every cutover cursor `≤ released + 1` by construction.
  `AttachError::Ahead` can therefore only mean `released < d ≤ wal.durable_lsn()`. That
  replica **waits**, served nothing, until `released ≥ d`. It is never rejected.

### 9.1 Bounded, chunked catch-up (NORMATIVE — RM3)

A lagging replica may be gigabytes behind. Copying the lag in one writer-thread call would
stall the writer for the whole lag and buffer it in memory. Therefore:

- **Where.** Catch-up reads run **only** inside `Shipper::poll(&mut self, wal)` on the writer
  thread, and only to answer a **chunk request** posted by the replica's network thread
  (§9.3).
  - Never in `on_commit`. It is a release plus wakes and nothing else (§4.2). RM2's
    `on_commit` also decided joins; RM3 moves that into `poll(wal)`.
  - Never on a network thread (`Wal` is `!Sync`).
- **Answering a chunk request.** A chunk request names `cursor`, the next LSN the network
  thread will put on the wire, and optionally `pos`: the WAL `ReaderPos` returned with the
  previous Chunk answer of this session (see "Reader position" below).
  1. If `attach(id, cursor)` succeeds ⇒ **Attached{cursor}**, with no records. This is also
     the fast path for a replica whose `d + 1` is still in the ring.
  2. Else if `cursor > released` ⇒ **Wait**, **without opening a reader**. A replica that is
     caught up but outside the ring, or one that is ahead of `released`, costs no log I/O.
  3. Else, if catch-up is disabled by a sticky ReadFailed ⇒ **ReadFailed{first lsn}** (no
     read). Else, if this `poll` has already opened `catchup_replicas_per_poll` readers ⇒
     **Deferred**. Nothing is read, and the network thread re-posts the same request at once.
     Otherwise open a reader at `cursor` (by `reader_at(pos)` when the request carries a
     usable `pos`, else by `reader_from(cursor)`; see "Reader position") and copy records
     into the replica's chunk buffer, always taking at least one record, while all of these
     hold:
     - `lsn ≤ released`;
     - the size accumulated so far is `< catchup_chunk_bytes`. This is checked **before**
       each read, because a payload's length is unknown until it is read; a chunk may
       therefore exceed the budget by at most one record. The size counts **each record as
       `payload.len() + 32` bytes**: the WAL's 20-byte header and padding on the read side,
       and the 17-byte `RECORD` frame on the wire;
     - the record count so far is `< catchup_chunk_records`.

     Every record read is shipped. Reading a record and then discarding it for budget
     would leave the reader's position one record past the chunk.

     Reading costs two `pread`s per record, so a log of tiny payloads is bounded by the
     record cap, not the byte budget.

     The loop decides whether to read the next record from its LSN alone (`last + 1`), which
     it knows without reading. It never calls `Reader::next` for a record it will not ship.
     After the last record it takes `reader.position()`. Then call `attach(id, last + 1)`:
     - Ok ⇒ **Chunk{records, attached}**;
     - `Behind` ⇒ **Chunk{records, pos}**, carrying that position;
     - `Ahead` cannot occur, because of the ceiling.
  - `AlreadyAttached` cannot occur either, because the network thread always detaches before
    it posts a request. If it does occur, it is an internal bug: end the session loudly and
    `debug_assert!`.
- **Reader position (WAL v7.2).** `reader_from(cursor)` scans the containing segment from
  its base on every call. Carrying a `ReaderPos` between chunks removes that scan for every
  chunk after the first.
  - The writer still keeps no per-session state. The position travels in the handshake: a
    Chunk answer returns it, and the network thread sends it back in its next chunk request.
  - A Chunk answer is **Chunk{records, attached}** or **Chunk{records, pos}**: a position
    is returned exactly when the replica must ask for another chunk.
  - The network thread keeps its copy of the latest `pos` for the rest of the session,
    across Wait and Deferred re-posts, and sends it with every chunk request. It drops it
    when the session ends.
  - The writer uses `pos` only if `pos.next_lsn() == cursor`. Otherwise it ignores it and
    uses `reader_from(cursor)`. This check is what makes a stale position harmless: after
    a cutover and a ring fall-back, the kept position no longer matches the cursor unless
    the ring served nothing, in which case it is still correct.
  - `reader_at(pos)` results:
    - `Ok` ⇒ read from it;
    - `ContiguityViolation` ⇒ **BelowOldest**, exactly as for `reader_from`;
    - `InvalidPosition`, or any other `Err` (e.g. an I/O error opening the segment) ⇒ fall
      back to `reader_from(cursor)` for this answer; that result decides. This is not
      expected for a position this shipper handed out.
  - **A reader started by `reader_at` never causes a sticky failure by itself.** If it
    yields `None`, an `Err`, or an unexpected LSN below the ceiling, the writer discards
    what that reader produced and retries the answer once with `reader_from(cursor)`. Only
    the `reader_from` result can lead to ReadFailed.
  - Both fallbacks bump one `#[doc(hidden)]` read-only counter,
    `Shipper::position_fallbacks()`. It is observability, and reachability evidence for the
    position-safety test; it is never an oracle.
  - A position is valid across `append`, `commit`, roll and `checkpoint` on the same `Wal`
    handle (WAL §8.7). After an in-process WAL reopen, the WAL requires positions with
    `next_lsn > durable_lsn + 1` to be discarded. Every position here has
    `next_lsn = cursor ≤ released + 1 ≤ durable_lsn + 1`, so that holds by construction.
- **Below oldest (R6).** If the reader cannot be opened because of the below-oldest gap
  error, the integrator checkpointed past the replica (§11) ⇒ **BelowOldest**.
  - The network thread closes the session with a FIN (no `ERR`) and reconnects immediately.
  - The replica's next HELLO is decided by step 1, which answers `RESEED_REQUIRED`.
  - This is loud and skips nothing. It needs no new frame and no new receiver state:
    `RESEED_REQUIRED` is only ever sent in place of `SERVING` (§6).
- **Unreadable committed record ⇒ loud.** If the reader returns `None`, an `Err`, or an LSN
  `≠` the expected one while the expected LSN is `≤ released`, a record the primary durably
  committed could not be read ⇒ **ReadFailed{lsn}**.
  - An `Err` (an I/O error, e.g. `EMFILE` on the segment open) is **not sticky**. That one
    answer fails loudly, and the replica's reconnect backoff bounds any retries.
  - `None` or an LSN mismatch is data-level corruption. It is sticky, as below.
  - `Reader::next` ends with `None`, not `Err`, on an invalid record or an LSN-continuity
    break. "`None` below the ceiling" MUST therefore be treated as this failure, never as an
    empty chunk.
  - A `poll` returns `Err(ReplError::PrimaryLogUnreadable{lsn})` exactly when its pass
    answered at least one request ReadFailed. The sticky state alone is not an error.
  - The replica's status becomes `Failed` and its session ends.
  - `lsn` is the LSN catch-up expected and did not get. The record that is actually corrupt
    may be earlier in the same segment, because the reader's skip-scan passes through it and
    the API does not say where it stopped.
  - **Catch-up reads are then disabled for the whole shipper (sticky; data-level only).**
    Answers 1 (attach) and 2 (Wait) still run, because they read nothing. Every request that
    would reach answer 3 is answered ReadFailed{first lsn} without reading. There is no
    rescan loop, and no ring copy is used to paper over a corrupt log.
  - Replicas already streaming from the ring are unaffected.
  - The condition persists until the integrator recreates the `Shipper`. A primary whose
    committed log cannot be read is a WAL D5-class emergency: its next `open()` will refuse
    it too.
- **Poisoned primary.** `poll(wal)` MAY be called on a poisoned primary handle; the crate
  cannot detect poison through `&Wal`. The ceiling still binds: nothing above `released` is
  served, even though the file may hold CRC-valid records above it.
- **Never blocks; bounded memory.**
  - The chunk buffer is owned by whichever side the §9.3 handshake says, so the writer never
    waits on a lock or a queue.
  - At most one request per replica is outstanding.
  - Memory is one reused buffer per catching-up replica: `≤ catchup_chunk_bytes +
    max_record_size + 32` bytes, counted in the same per-record units as the chunk budget.
- **`poll` always finishes its pass.**
  - It answers every request it takes: answers, Deferred, errors.
  - It collects errors and returns them after the pass, never part-way through with a
    request left `TAKEN` or unanswered.
  - Its pass starts at a rotating replica index, so a replica deferred by the cap is answered
    first by a later `poll`.
  - **Joins first.** Within a pass, `poll` answers every pending join before it opens any
    reader. `SERVING` latency therefore never includes a log read.
  - Every `poll` that has a chunk request opens at least one reader, unless catch-up is
    disabled by a sticky ReadFailed. Catch-up therefore always makes progress.
    `Shipper::new` rejects `catchup_replicas_per_poll == 0` and `catchup_chunk_records == 0`.
  - **Terminal shipper** (LSN domain, §9.2). Every request taken is answered **Terminal**
    (no read), and the network thread turns it into `ERR(Protocol)`.
- **Writer stall per `poll` (honest bound).**
  - A `Reader` borrows `&Wal`, so it cannot be kept across calls. Each answer opens one.
  - **The first chunk of a catch-up episode** has no position, so it uses
    `reader_from(cursor)`. That starts at the base of the segment containing `cursor` and
    reads and CRC-checks every earlier record in that segment, inside its first `next`
    (WAL §8.5). It costs at most:
    - **bytes:** `segment_size + catchup_chunk_bytes + max framed record`;
    - **syscalls:** `2 · (records in the containing segment before cursor) +
      2 · catchup_chunk_records`. Each `pread` costs about 1 µs hot.

    For small payloads the syscall term dominates.
  - **Every later chunk of the episode** uses `reader_at(pos)` and costs at most:
    - **bytes:** `catchup_chunk_bytes + 2 · max framed record` (`reader_at` validates the
      first record, and `Reader::next` then reads it again);
    - **syscalls:** `2 · catchup_chunk_records + 2`, plus one per segment boundary crossed.
  - An episode is one run of catch-up for one replica: from a join that needs the log, or
    from a ring fall-back, until the cutover.
  - `poll` opens a reader for at most `catchup_replicas_per_poll` replicas, round-robin
    (default 1). Answers that read nothing are not limited: join decisions, NeedChunk,
    Attached, Wait, Deferred, and a sticky ReadFailed.
  - The per-`poll` stall is therefore bounded by the chunk and segment sizes, not by the
    number of lagging replicas.
  - Total log reads for a lag `L` are about `L + S` per episode, where `S = segment_size`:
    the one prefix skip plus the records shipped. (Without positions it was about
    `L · (1 + S/(2C))`.)
  - Measured hot-cache cost of a full containing-segment scan via `reader_from`, 32 MiB
    segment, release build:

    | Payload | Rescan time |
    |---|---|
    | 4 KiB | 19.6 ms |
    | 100 B | 284 ms |
    | 0 B | 1.34 s (1.4 M records, about 0.96 µs each) |

    The scan is O(records before the cursor in its segment).
  - **Residual stall.** The first chunk of each episode can still stall the writer for one
    such scan: up to hundreds of ms, or seconds for a large segment of tiny records. It
    happens once per episode, not once per chunk.
  - A replicated WAL with small events SHOULD therefore still size segments by record
    count. About 16 k records per segment keeps that one scan near 16 ms.
  - Removing the residual needs a chunked skip in the WAL reader (§16).
  - Defaults: `catchup_chunk_bytes = 16 MiB`, `catchup_chunk_records = 16 384`,
    `catchup_replicas_per_poll = 1`. Neither the shipper nor `Wal` can read `segment_size`,
    so the documentation states the formulas and the recommendation.
- **Cadence (integrator obligation, NORMATIVE).**
  - The integrator MUST call `shipper.poll(&wal)` after every `on_commit`, and at least once
    per `heartbeat` when no commits occur. A `poll` with nothing pending is one atomic swap.
  - This bounds the join decision to one commit or one heartbeat. That bound MUST stay well
    under the receiver's `idle_timeout`, because nothing the receiver accepts can be sent
    before `SERVING`.
  - While `catching_up() > 0`, an idle integrator SHOULD poll more often. Catch-up proceeds
    at about one chunk per opened reader per `poll`.
  - A Wait answer is served one `poll` after the release that unblocks it: the re-post lands
    after the integrator's post-`on_commit` poll.

### 9.2 Cutover to the live ring (NORMATIVE — RM3)

- **Attach only when answering.** The writer calls `Producer::attach` only while answering a
  pending request (§9.3), at that request's cursor (answer 1), or at the end of the chunk it
  just copied for it (answer 3). Nothing else attaches. A session teardown therefore never
  races an attach.
- **Ordering on the wire.**
  - On **Chunk{…, attached}**, the network thread sends the chunk's records, then resumes the
    ring consumer.
  - On **Attached{c}**, it resumes the consumer directly.
  - On **Chunk{records, pos}**, it sends the records and posts the next chunk request,
    carrying `pos`.
  - On **Wait**, it re-posts **as soon as `Consumer::released() ≥ cursor`**. That is a
    condition re-checked before every park, not an event: a release wake can coalesce with
    the `DONE` wake. Otherwise it parks for up to `heartbeat` and re-checks.
  - On **Deferred**, it re-posts the same request at once.
  - On **NeedChunk** (a join answer), it sends `SERVING`, then posts `Chunk{d + 1}`.
  - On **Terminal**, it sends `ERR(Protocol, "LSN domain exhausted")` and closes.
  - `Consumer::resume()` MUST return the answered cursor. Otherwise the session ends with
    `ERR(Contiguity)`.
- **Sending-side contiguity (R3, primary side; defence in depth).**
  - The network thread keeps `next = d + 1` for the session. It checks every record it
    encodes against `next`, whether the record came from catch-up or from the ring.
  - A record with `lsn ≠ next` is **never sent**. The session ends with
    `ERR(Contiguity)`, so the replica sees an in-band error, not a silent EOF.
  - Otherwise it sets `next = lsn.checked_next()`.
  - The tests' oracles stay independent of this check (§15.3).
- **Overflow falls back in-session.**
  - Suppose the ring evicts the consumer's cursor (`NeedsCatchUp`), either before the first
    drain after a cutover or at any time while streaming.
  - The network thread detaches the consumer and posts a chunk request at its own `next`.
  - The session continues: no reconnect, no re-HELLO. This replaces RM2's close-and-re-HELLO
    (`SessionEnd::FellBehind`).
  - `catch_up_events` counts entries into `CatchingUp`.
- **Sizing (liveness, not safety).** A cutover sticks if the ring still holds the cursor when
  the consumer first drains, i.e. after the network thread has sent one chunk.
  - Size `ring_bytes / slot_bytes ≥` the largest commit batch plus the records the primary
    captures while one chunk is on the wire. That is about `A · (C / R + poll interval)`,
    where `A` is the append rate and `R` the replica's ingest rate.
  - Convergence also needs `A < R`.
  - An undersized ring degrades to serving from the log. It never causes loss, a gap, or a
    reconnect storm.
- **Retention.** `acked` is set to the HELLO's `d` when the session is accepted, and raised
  only by ACKs within the session (RM2 R4). The §11 `acked` term therefore
  protects the catch-up range. An integrator that checkpoints past it gets BelowOldest, which
  leads to step 1 and R6.
- **LSN domain.** The ring tags LSNs `≤ ring::MAX_LSN` (2^56 − 2). This rule is pulled forward
  from RM4, because RM3 makes mid-stream attach the normal path.
  - `Shipper::new` MUST return `Err` when `wal.last_lsn() ≥ ring::MAX_LSN`, i.e. when the
    next record could not be captured. It checks `checked_next` (`LsnExhausted`) first, then
    the domain, so a WAL at `u64::MAX` keeps its RM2 error.
    - A WAL seeded at `MAX_LSN + 1` (`last_lsn = MAX_LSN`) is refused.
    - A WAL seeded at `MAX_LSN` (`last_lsn = MAX_LSN − 1`) is accepted and ships exactly the
      record `MAX_LSN`.
  - `Shipper::capture` MUST test `lsn > ring::MAX_LSN` itself, **before** calling the ring. On
    a crossing it enters the terminal state without calling `Producer::capture`. The ring's
    cold path `debug_assert!`s on that input, so it must never receive it.
  - `Producer::capture` MUST also check the bound on its fast path (`lsn != next || lsn >
    MAX_LSN` goes to the cold path). This is defence in depth for direct ring users: a
    producer-local compare that touches no atomic. Ring unit tests prove it, in the existing
    `catch_unwind` + `is_err() == cfg!(debug_assertions)` style.
  - Once a capture crosses the bound at runtime, the shipper is **terminal**:
    - every session ends with `ERR(Protocol, "LSN domain exhausted")`;
    - statuses become `Failed`;
    - `poll` returns `Err(ReplError::LsnDomainExhausted)`.
  - It never answers Ahead⇒reject and never catches up forever.

### 9.3 Writer ↔ network handshake (NORMATIVE — RM3)

The writer keeps **no per-session state** between polls. Every interaction is a request the
network thread posts and the writer answers in a later `poll`.

- **The slot.** Each replica has one request slot holding a request (`Join{d}` or
  `Chunk{cursor, pos}`), its answer, and the chunk buffer.
  - A state word moves `IDLE → PENDING → TAKEN → DONE → IDLE`.
  - The writer touches the slot only between `TAKEN` and `DONE`.
  - The network thread touches it only in `IDLE`, or after it has observed `DONE`.
  - The slot lives in its own module, written against the crate's loom-swappable
    primitives. The request, the answer and the chunk buffer sit in `crate::sync::UnsafeCell`, so loom
    reports any unsynchronized access (the §15.7.2 analogue). The module is built under
    `--cfg loom`; `shipper.rs` is not.
  - The slot holds the network thread's waker, registered once.
  - The module exports the **whole sequences**, and `shipper.rs` calls them verbatim:
    - `post(req)`;
    - `answer(f)`: CAS `PENDING → TAKEN`, run `f` (which may call `Producer::attach`), write
      the answer, store `DONE` (Release), then **unpark the waker**;
    - `await_answer()`: park (via `crate::sync`) until `DONE` (Acquire), re-checking the
      state after every wake, then read the answer and buffer;
    - `abandon(consumer)`:
      - try CAS `PENDING → IDLE`;
      - else, if the state is `IDLE` (no request outstanding), detach and return. Only the
        network thread leaves `IDLE`, so this check cannot race;
      - else, wait as `await_answer` does for `DONE`, detach if the answer attached, and
        store `IDLE`.
  - `await_answer` and `abandon` have **no exit before `DONE` except shutdown**. A
    give-up-after-N-retries or timeout in shipped code is exactly the stale-attach and
    buffer race this handshake exists to prevent. Bounded retries belong only in test
    harness loops.
  - A read-only, `#[doc(hidden)]` accessor `Shipper::request_pending(id) -> bool` reads the
    state word. It is a reachability aid for tests (T9, T13, T15), not a fault hook, and
    never an oracle.

    §15.7 L8 therefore drives the shipped sequences, and each L8 mutation is applied inside
    them.
- **Network thread.**
  - It detaches its consumer, fills the slot, and stores `PENDING` (Release). It then sets
    the shipper's pending flag and waits for `DONE` (Acquire).
  - **Heartbeats use one session-level timer.** After `SERVING`, whenever
    `now − last_frame_sent ≥ heartbeat` it sends `HEARTBEAT{released}`. The timer spans
    every post-`SERVING` wait: awaiting an answer, Wait parks, and Deferred/Wait re-post
    cycles. Before `SERVING` it sends nothing, because the receiver accepts nothing else
    first.
  - It MUST NOT end a session (socket dead, any error) with a request outstanding.
    - First it tries to take the request back with CAS `PENDING → IDLE`.
    - It calls `abandon(consumer)`. Usually that means taking the request back or finding
      the slot `IDLE`. If the writer holds the request, it waits for `DONE`, which can take
      as long as the answer's read (§9.1), and detaches if the answer attached.
    - Shutdown is the only exception: after shutdown nothing is served.
- **Writer (`poll`).**
  - For each replica, CAS `PENDING → TAKEN` (Acquire).
  - On success it answers. That is the **only** call site of `Producer::attach`.
  - It then stores `DONE` (Release) and wakes the network thread. Both happen inside
    `answer`.
- **R4.** The `sent` bound is published **before** every write, catch-up records included (RM2
  R1). The ACK reader runs from `SERVING` through catch-up and streaming.
- **Status.** `Connecting → Joining → CatchingUp ⇄ Streaming`, plus three terminal-for-session
  states: `Rejected` (step 2), `NeedsReseed` (step 1), and `Failed` (ReadFailed, LSN domain).
  `CatchingUp` replaces RM2's `NeedsCatchUp`; the crate is unpublished.

---

## 10. Re-seed (snapshot) — NORMATIVE (RM4)

A replica that is fresh on a primary whose `oldest_lsn > 1`, or that was answered
`RESEED_REQUIRED` (R6), must be initialized from an application snapshot.

**Who owns what.**
- **The integrator** owns the snapshot: its content, how it is produced on the primary, how
  it travels, and how it is installed into application state on the replica (§16: transport
  is not standardized in v1).
- **The crate** owns exactly two things, and no more:
  1. on the replica, replacing a stale WAL directory with a log cold-started at the snapshot
     LSN, crash-safely (§10.1);
  2. on the primary, the **re-seed hold**: validating a snapshot LSN and exposing it to the
     checkpoint policy so the re-seed cannot loop (§10.2).
- *Revision note (RM4).* Earlier drafts defined `SnapshotProvider` / `SnapshotApplier` /
  `SnapshotStream` traits. The crate never transports a snapshot, so nothing in the crate
  would call them; they are removed. The two functions below are the whole boundary.

**Snapshot LSN `s`** means: the snapshot reflects exactly the records `≤ s`.
- **`s ≤ primary.durable_lsn` (MUST, the R1 rule for snapshots).** A snapshot that reflects a
  record the primary has not durably committed can outlive that record. `begin_reseed`
  (§10.2) checks it against the primary it is called on.
- **A snapshot is bound to the primary that validated it.** On promotion (§12.1) every
  in-flight re-seed snapshot MUST be discarded and the re-seed restarted against the new
  primary: the snapshot may reflect records from the old primary's lost tail, and §9 step 2
  rejects `HELLO{s}` only until the new primary's `durable_lsn` passes `s`. After that the
  replica would be served on top of divergent application state, silently (the §12.2 hazard
  in another form; the operator procedure is the only guard).
- **`s + 1 ≥ primary.oldest_lsn`** when the replica says HELLO, or the answer is
  `RESEED_REQUIRED` again. The hold (§10.2) is what keeps this true.

### 10.1 Replica side: `Receiver::open_seeded` (NORMATIVE)

```rust
impl<O: DurabilityObserver> Receiver<O> {
    /// `installed`: the LSN of the most recent re-seed snapshot the application has
    /// DURABLY installed, read from the application's own durable state; `None` if it
    /// has never been re-seeded.
    pub fn open_seeded(dir: &Path, cfg: ReceiverConfig, installed: Option<Lsn>,
                       observer: impl FnMut() -> O)
        -> Result<(Receiver<O>, SeedReport)>;
}
pub struct SeedReport { pub set_aside: Option<PathBuf> }   // the stale log, if one was moved
```
`open` / `open_with` are unchanged.
- **Why a factory.** `Wal` takes its observer by value and has no way to give it back, and the
  set-aside path opens twice. `observer()` is called once per open: once on every normal
  start, twice only when a stale log is set aside. (No probe open with a throwaway observer:
  that would run recovery twice on every restart.)
- **The WAL never calls the observer at open**, seeded or not; its first call is the first
  commit. A consumer that needs a starting watermark reads `durable_lsn()` after the open
  (after a seeded cold start it is `s`).
- **`dir` MUST be dedicated to the WAL.** The set-aside renames the whole directory; the
  application's own `installed` record and snapshot files live elsewhere.

**The rule (stateless; the same code path serves a re-seed and a crash in the middle of one):**
1. `installed = None` ⇒ exactly `open_with(dir, cfg, observer())`.
2. `installed = Some(s)`: let `seed = s.checked_next()` (`None` ⇒ `LsnExhausted`).
   Open the WAL with
   `Wal::options().seed(seed).observer(observer()).open(dir, cfg.wal_config)`. The WAL ignores
   the seed when the directory already holds a log. **A missing `dir` is created by the WAL
   itself** (WAL §8.4.1, since #62): each missing level is created and its parent fsynced
   before anything is put inside, and the parent is fsynced once more before every `open`
   returns (after a cold start and, since WAL kickoff L, after a recovery too),
   so the new log's directory entry is durable before the replica acks records in it. The
   crate does not create directories. (A missing grandparent therefore behaves the same with
   `Some(s)` as with `None`.)
   - If the opened log has `durable_lsn ≥ s` ⇒ keep it. This is every normal restart: a log
     seeded at `s + 1` has `durable_lsn = s` from its first instant and never goes below.
   - If the opened log has `durable_lsn < s` ⇒ the log **predates the snapshot** (a re-seed
     was requested, or was interrupted after the install). Close the WAL, **set the directory
     aside**, and open again; the directory is now empty, so the WAL cold-starts at `seed`
     (`oldest_lsn = s + 1`, `durable_lsn = s`).
   - If the open fails ⇒ return the error unchanged. A log that cannot be recovered is never
     set aside automatically (its `durable_lsn` is unknown; the operator decides).

**Set-aside (never delete).**
- **Open the parent directory first.** If it cannot be opened it cannot be fsynced: return
  the error with nothing changed. Then `rename(dir, <dir>.stale.<k>)` with the smallest
  unused `k ≥ 0` and fsync the parent through that handle; then open the WAL again, which
  creates `dir` (fsyncing the parent, WAL §8.4.1) and cold-starts at the seed. The WAL
  handle (and its directory lock) MUST be dropped before the rename.
- The crate never deletes or reopens a set-aside directory. It still holds the replica's old
  durable prefix (which an archive replica may want, §11.1); removing it is the operator's
  call. `SeedReport.set_aside` names it.
- `dir` must not be a mount point and its parent must be writable and readable; a failed
  rename is `ReplError::Io` and changes nothing. A bare relative `dir` has parent `.`.
- **`dir` must not be a symbolic link.** A rename would move the link and the new log would
  be created beside it, silently relocating the replica's log. On the set-aside path a
  symlinked `dir` is `ReplError::Io` with nothing changed (the operator sets the stale log
  aside by hand). The keep path and the missing-directory path are unaffected.
- **Spellings that fail on the set-aside path with nothing changed:** `.`, `x/..` (no final
  name), `dir/.` and a symlink with a trailing slash (the rename itself is refused).
- **`SeedReport.set_aside` is not returned when an error or a crash follows the rename.**
  The stale directory has been moved; the operator finds it by listing `<dir>.stale.*`.
  Calling again converges (and reports `None`: that call moved nothing).
- **The directory lock does not cover the set-aside window** (between the old log's close
  and the new log's open). One process must own the replica directory.
- The crate assumes this process is the only one creating `<dir>.stale.*` (no
  `RENAME_NOREPLACE` is available to it; the existence check is not atomic).
- **Every crash state converges** when `open_seeded(dir, .., Some(s))` is called again:
  | State on disk | Result |
  |---|---|
  | old log intact (rename not durable) | `durable < s` ⇒ set aside, cold start at `s + 1` |
  | an **empty log at base 1** (a new replica that was once opened without a seed) | `durable = 0 < s` ⇒ set aside (it is a valid log; the crate never deletes), cold start at `s + 1` |
  | `dir` absent (renamed, not yet recreated) | created, cold start at `s + 1` |
  | `dir` empty, or holding only `LOCK` | cold start at `s + 1` |
  | `dir` with an incomplete first segment (zero-length, any base name; or full-size all-zero) | WAL §8.4 discards it ⇒ cold start at `s + 1` |
  | seeded log complete, with or without later records or checkpoints | kept (`durable ≥ s`) |
  | an empty seeded log left from an earlier, lower `s′` | `durable = s′ < s` ⇒ set aside, cold start at `s + 1` |
  Repeating the call with the same `s` never sets a second directory aside, and no state
  loses the snapshot's position. (Verified
  by experiment against the WAL at `2705cf0`, seed 501. States `segment::create` cannot
  produce, such as a 1–63-byte segment file, fail the open and are returned unchanged.)

**Integrator procedure (MUST, in this order):**
1. `Receiver::run` returns `Err(ReseedRequired{oldest})` (or the replica is new). Drop the
   receiver.
2. Obtain a snapshot with LSN `s` (the primary side has called `begin_reseed`, §10.2) and
   install it into application state **durably, including `s` itself**, before step 3. If the
   process dies after step 3 with the install not durable, the application is behind a log
   that starts at `s + 1` and cannot be rebuilt.
3. `Receiver::open_seeded(dir, cfg, Some(s), observer)`, then `run`. The next `HELLO` carries
   `durable_lsn = s`; the primary serves from `s + 1` (§9).
4. On every later start, pass the same `installed` value read back from durable state.

**Limits (stated, not solved).**
- **A former primary (§12.2) is not covered.** Its log may have `durable_lsn ≥ s`, so the rule
  keeps it. The operator wipes that directory by hand *before* the install, as §12.2 already
  requires.
- `open_seeded` trusts `installed`. A value from another deployment sets a healthy log aside
  (recoverable: nothing is deleted).
- **`installed` is the re-seed LSN, never a restore point.** The rule keeps any log with
  `durable_lsn ≥ s` without looking at `oldest_lsn`, so restoring the application to an older
  snapshot and passing its LSN does not rebuild the log below the replica's own checkpoints.
- A replica-hosted consumer (§7.1) that reads below `s + 1` gets the WAL's fatal gap (WAL
  §15.4), as after any checkpoint.

### 10.2 Primary side: the re-seed hold (NORMATIVE)

```rust
impl Shipper {
    pub fn begin_reseed<O>(&mut self, wal: &Wal<O>, id: ReplicaId, s: Lsn) -> Result<()>;
    pub fn end_reseed(&mut self, id: ReplicaId);
    pub fn replica_needs_reseed(&self, id: ReplicaId) -> Option<bool>;   // None: unknown id
    pub fn retention_floor(&self) -> Option<Lsn>;                        // the §11 replica term
}
```
- **`begin_reseed`** validates, against the live WAL, in this order: `id` is configured
  (else `Err(ReplError::UnknownReplica{id})`); `s ≤ wal.durable_lsn()`;
  `s + 1 ≥ wal.oldest_lsn()` (else `Err(ReplError::InvalidSnapshotLsn{s, oldest, durable})`).
  A failure records nothing. On success it records hold `s` for replica `id`, replacing an
  earlier hold for that replica. (`s < ring::MAX_LSN` follows from `s ≤ durable` on any WAL
  `Shipper::new` accepted.)
- **Call order (MUST).** `begin_reseed` runs on the writer thread before the next
  `checkpoint` after `s` is chosen; the `s + 1 ≥ oldest` check is what enforces it. An
  existing durable snapshot is a valid `s`. From then on every `checkpoint` is bounded by
  `retention_floor()` (§11).
- **`needs_reseed[id]`** (writer-thread state) is set when a join from `id` is answered
  `RESEED_REQUIRED` and cleared when a join from `id` is answered Serve. It is the
  deterministic form of the `NeedsReseed` status, which a network thread publishes later.
- **`retention_floor()`** is the minimum, over all configured replicas, of that replica's
  term:
  | Replica state | Term |
  |---|---|
  | has a hold `s` | `s` — even while its old incarnation is being served below or above `s` (that session may be cut by a checkpoint; the re-seed is coming) |
  | no hold, `needs_reseed` | none (excluded: no retention can help it; it is below `oldest` already) |
  | otherwise | its `acked` (0 until its first HELLO since this `Shipper` started, R7) |
  `None` when every replica is excluded. `min_replica_acked_lsn()` is unchanged.
- **Release, with no unprotected window.** Inside `poll`, when a join from replica `id` with
  `d == s` is answered Serve (§9 step 3), the writer thread, in this order: stores
  `acked[id] = d`; clears `needs_reseed[id]`; clears the hold. The network thread's own later
  store of the same `d` (§9.2) is then redundant. Without the writer-side store, a `poll`
  followed by a `checkpoint` in the same loop iteration would see the hold gone and `acked`
  still at its previous value, which can be stale-high (a replica that acked 1000, lost its
  disk, and is re-seeded at 500).
  - **Only `d == s` releases.** A re-seeded replica's first HELLO carries exactly `s` (its
    seeded log has `durable_lsn = s`). A join with `d < s` or `d > s`, a `RESEED_REQUIRED`
    answer, a rejection and a session end do **not** clear a hold. In particular the
    replica's **old incarnation** can still say HELLO with `d > s` (it acked 1000, the
    re-seed is at 500): releasing on it would raise the floor to 1000 and let a checkpoint
    delete `s + 1` before the re-seeded replica arrives.
  - A hold whose replica never arrives at `s` (a newer snapshot was used instead) is
    replaced by the next `begin_reseed` for that replica or cleared by `end_reseed`.
  - `end_reseed` clears the hold explicitly (the re-seed was abandoned); the integrator
    SHOULD bound how long it lets a hold pin the log.
- **The hold and `needs_reseed` are plain writer-thread state.** The one shared write is the
  `acked[id]` store above, on the existing atomic.
- **Not persisted (R7).** A primary restart drops every hold. The integrator re-registers a
  re-seed that is still in flight (`begin_reseed` re-validates it); otherwise that re-seed
  may be answered `RESEED_REQUIRED` once more — loud, never unsafe.
- The crate does not call `checkpoint` and does not gate it (§11). A policy that ignores the
  holds gets the loop; the §15.3 negative control shows it.

---

## 11. Checkpoint coordination (integrator policy — NOT a WAL hook)

The WAL's `checkpoint(up_to)` is called by the **integrator** (WAL §17.3). The crate never
calls it and never gates it. It offers one helper that turns the replicas' state into a bound
(RM5):

```rust
pub struct RetentionPolicy {
    /// Keep this many LSNs behind each protected replica's acked LSN. Default 0.
    pub margin: u64,
    /// A replica more than this many LSNs behind `wal.durable_lsn()` is no longer
    /// protected (it will be answered RESEED_REQUIRED). `None`: never give up for lag.
    pub max_lag: Option<u64>,
    /// Replicas never given up for lag: archive replicas (§11.1).
    pub pinned: Vec<ReplicaId>,
    /// Replicas the integrator has given up on outright (decommissioned, known dead).
    pub excluded: Vec<ReplicaId>,
}
pub struct CheckpointBound {
    pub up_to: Lsn,                    // pass this to wal.checkpoint
    pub unprotected: Vec<ReplicaId>,   // replicas this bound does not protect, ascending
    pub unseen: Vec<ReplicaId>,        // replicas pinning the log at 0 (row 4), ascending
}
impl Shipper {
    pub fn checkpoint_bound<O>(&self, wal: &Wal<O>, snapshot_lsn: Lsn,
                               policy: &RetentionPolicy) -> Result<CheckpointBound>;
    pub fn replica_seen(&self, id: ReplicaId) -> Option<bool>;   // None: unknown id
}
```

**`snapshot_lsn`** is the integrator's latest durable snapshot LSN (WAL §9: the binding
rule). `up_to` never exceeds it.

**Per-replica term, first matching row wins** (`durable = wal.durable_lsn()`):
| # | Replica state | Term | Reported in |
|---|---|---|---|
| 1 | has a re-seed hold `s` (§10.2) | `s` exactly (no margin) | — |
| 2 | in `excluded` | none | `unprotected` |
| 3 | `needs_reseed` (answered `RESEED_REQUIRED`, no hold) | none | `unprotected` |
| 4 | not **seen** yet: no join from it has been answered Serve or `RESEED_REQUIRED` since this `Shipper` started | `0` | `unseen` |
| 5 | in `pinned` | `acked − margin` | — |
| 6 | `max_lag = Some(m)`, `durable − acked > m`, and **not in a session** | none | `unprotected` |
| 7 | otherwise | `acked − margin` | — |

`up_to = min(snapshot_lsn, the smallest term)`; with no term at all, `up_to = snapshot_lsn`.
Subtractions saturate at 0. `acked` is the value `replica_acked_lsn` reports. "In a session"
means `replica_status` is `Joining`, `CatchingUp` or `Streaming` at the moment of the call.

- **Safety of a term.** `wal.checkpoint(up_to)` keeps every record `> up_to`. A replica with
  `acked = a` next needs `a + 1`, so a term of `a` (or of a hold's `s`) always leaves it
  servable. `acked ≤ durable` always holds.
- **Row 1 comes first**: a hold protects its snapshot even for a replica listed in `excluded`
  (a re-seed that was begun is honoured until `end_reseed`). The term is `s` even when the
  replica's old incarnation is still being served below `s`; that session may be cut.
- **Row 4 is what makes a primary restart safe.** The primary persists nothing (R7), so after
  a restart every replica's `acked` is 0 until its first HELLO. Treating that as "lagging"
  would checkpoint past every healthy replica that has simply not reconnected yet. An unseen
  replica therefore pins the log (term 0) whatever `max_lag` says, and is named in `unseen`.
  - `seen[id]` is writer-thread state, set when a join from `id` is answered Serve or
    `RESEED_REQUIRED`. A rejected join does not set it.
  - **A replica that is never served pins the log forever**: one that never connects (a wrong
    address), and one whose every HELLO is rejected (an un-wiped former primary, §12.2). The
    integrator sees it in `unseen` and releases it with `excluded`, or fixes the replica.
- **Row 6 is the availability-versus-disk trade**, made explicit. It applies only to a
  replica that is far behind **and not connected**: a replica that is connected and catching
  up is protected however far behind it is, so a checkpoint never cuts a live catch-up and a
  freshly re-seeded replica is never re-seeded again for lag alone.
  - The session test reads a status that a network thread publishes, so a far-behind
    replica caught between two sessions (a reconnect) can be given up. An integrator that
    wants a grace period passes `max_lag: None` until its own timer says the replica is gone.
  - A replica given up for lag is listed in `unprotected`, and when it returns it is
    answered `RESEED_REQUIRED` (R6, loud). A `pinned` replica is never given up this way.
- **Cadence (MUST).** Call `poll` immediately before `checkpoint_bound`. The bound reflects
  joins already answered; a HELLO still pending is not in it.
- **Errors.** An id in `pinned` or `excluded` that is not a configured replica is
  `Err(UnknownReplica{id})`. An id in both lists is excluded (row 2).
- `retention_floor()` and `min_replica_acked_lsn()` (RM4, RM2) are unchanged; this helper is
  the recommended entry point and is defined in terms of the same state.
- There is **no** "checkpoint observer" and no writer-side gating; WAL §15.4 stays
  gap-is-fatal.

### 11.1 Archive replicas (supported use; owner decision 2026-11-28)

A replica MAY keep the log while the primary checkpoints: its WAL is its own, and nothing the
primary deletes is propagated (§7 step 6). An **archive replica** is a replica whose
integrator never checkpoints (or checkpoints on a much longer horizon). No protocol or crate
mode distinguishes it; it is a policy on both sides:

- **Archive side:** do not call `checkpoint`. The archive then holds a dense, byte-identical
  run `start..=durable_r` (R5, R9), where `start` is 1 for a replica that joined an empty
  primary and `seed` for a re-seeded one.
- **Primary side (integrator, MUST for a gap-free archive):** bound every checkpoint by the
  archive's acked LSN, with no "disconnected too long" exception for that replica:
  `up_to ≤ replica_acked_lsn(archive)`. With `checkpoint_bound` (§11) that is: list the
  archive in `RetentionPolicy.pinned` and never in `excluded`. After a primary restart the
  archive is unseen until its HELLO (row 4), so nothing is checkpointed before it reconnects.
- **A pinned replica that needs a re-seed** (row 3) is reported in `unprotected`: the
  archive's continuity is already broken, and the integrator must know.
- **Failover.** An archive's continuity survives a promotion only if the promoted node still
  holds `archive.durable + 1` (§12.1 step 2). A promoted replica that has checkpointed, or
  that was itself re-seeded above that point, answers the archive `RESEED_REQUIRED`; pinning
  on the new primary cannot bring those records back. To keep an archive gap-free across
  failover, promote the archive, or keep the other replicas from checkpointing past it.
- **If the primary checkpoints past the archive anyway**, the archive gets `RESEED_REQUIRED`
  (R6, loud). A re-seed starts a new log at the snapshot's seed, so the archive then has a
  **hole** between its old `durable_r` and the seed. The crate cannot repair that; the old
  directory must be kept by the operator if the prefix still matters.
- **Limits.** The archive is asynchronous: it lags, and on primary loss it lacks the
  un-shipped tail like any replica. Disk on the primary grows while the archive is down.

---

## 12. Promotion (manual failover) — NORMATIVE procedure

### 12.1 Promote a replica
1. **Fence the old primary**: stop its process (kill), and ensure it cannot restart as primary
   (config/orchestration). Async has no in-band fencing; this step is operational and MUST
   happen first.
2. **Stop every replica's `Receiver` first** (or wait until its session with the old
   primary has ended), then read each one's `durable_lsn`. Bytes the old primary already
   sent sit in socket buffers and are still appended and committed after it is gone, so a
   value read during a live session can rise.
   Choose the replica with the **highest `durable_lsn`**. Because of R5, every
   other replica is a prefix of it.
   Then compare the candidate's `oldest_lsn` with each remaining replica's `durable_lsn + 1`:
   a replica below it will be answered `RESEED_REQUIRED` by the new primary (the candidate
   checkpointed, or was re-seeded, past what that replica needs). **This choice is also load-bearing for any replica-hosted
   consumers (§7.1):** promoting a lower replica would make consumers on a higher one diverge.
3. That replica's `Wal` **is already a valid primary log** — the same directory, opened as the
   writer. Start the application as primary on it; start its `Shipper`.
4. Point the remaining replicas at the new primary; they `HELLO` with their `durable_lsn` and
   catch up (§9) — no truncation needed (R5).
5. **Discard every re-seed snapshot produced by the old primary that is not yet installed and
   served** (§10): restart those re-seeds against the new primary.
6. Loss = the old primary's un-shipped tail (records > new primary's `durable_lsn` that the
   old primary had committed). The integrator MUST treat those as lost.

### 12.2 The former primary MUST be re-seeded
If the old primary machine returns, its WAL may contain durable records **beyond** the new
primary's log (the lost tail). It is the one node that is *not* a prefix. v1 has no
suffix-truncate. Therefore it MUST NOT be resumed as a replica. The operator MUST wipe it and
re-seed (§10); resuming it would create divergence. The primary's §9 step 2 (reject a HELLO
with `durable_lsn > primary.durable_lsn`) is only a **tripwire**: it fires while the former
primary is still ahead. Once the new primary's `durable_lsn` passes it, the former primary is
indistinguishable from an honest replica and would be served silently on top of its divergent
tail. While it is being rejected it is also unseen, so it pins the new primary's
`checkpoint_bound` at 0 until it is wiped and re-seeded or listed in `excluded` (§11). The operator fence-and-wipe is the only guard (§5.1; v1.x hardening in §16). (A `truncate_after` that lets it rejoin
without re-seed is a v2 WAL item — WAL v7 §17 Decision 7.)

---

## 13. Sync-replication surface (designed, not gated in v1)

`replica_acked_lsn(id)` and a `wait_for_ack(lsn, quorum, timeout)` MAY be provided so an
integrator can gate its *own* client acknowledgement on replica durability. v1 MUST NOT put
this on the WAL commit path and MUST NOT change what `commit()` means. If adopted, it is an
additional barrier in the integrator's daisy chain (WAL §15.7 "synchronous replication"),
costing a round-trip + remote fsync per acknowledged batch — documented as such.

---

## 14. Configuration, errors, milestones

**`ShipperConfig`:** `ring_bytes` (e.g. 64 MiB), `replicas: Vec<Addr>`, `heartbeat`,
`reconnect_backoff`. *(As built: plus `slot_bytes` — the ring is `max(2, ring_bytes / slot_bytes)`
fixed slots — and `max_reconnect_backoff`, `io_timeout`, `send_batch`.)* **`ReceiverConfig`:** `listen`, `wal_dir`, `wal_config`
(`segment_size`/`max_record_size` MUST match the primary's), `batch_records`,
`batch_interval`.

**`ReplError`** (non-panicking): `Wal(WalError)`, `Contiguity{expected, got}`, `WireCrc`,
`Protocol`, `ReseedRequired{oldest}`, `PrimaryPoisoned`, `Io`,
`InvalidSnapshotLsn{s, oldest, durable}`, `UnknownReplica{id}` (RM4; `InvalidSnapshotLsn`
replaces the never-used `SnapshotFailed`).

**Milestones** (each gated on its §15 tests):
- **RM0** — crate skeleton, wire codec (frames, CRC, HELLO/SERVING/RECORD/ACK/ERR). *§15.1.*
- **RM1** — `Receiver`: own WAL, R3 contiguity, group commit, R4 ack. *§15.1, §15.2 P1–P2.*
- **RM2** — `Shipper`: ring capture/release, network thread, overflow ⇒ `NeedsCatchUp`, R1
  gate. Ring written against loom-swappable primitives (§15.7.1). *§15.2 P3–P4, §15.3
  ring-overflow, **§15.7 loom L1–L6 + all falsifiability mutations** (gate — do not start RM3
  until the ring's cross-thread barrier is model-checked).*
- **RM3** — catch-up (§9, §9.1–§9.3) using WAL v7 `oldest_lsn()` + containing-segment
  `reader_from` and v7.2 `Reader::position` / `reader_at`: the request/answer handshake,
  chunked catch-up under the `released` ceiling, in-session overflow fall-back, the ring LSN
  domain (pulled forward from RM4). Adds `ShipperConfig` `catchup_chunk_bytes`,
  `catchup_chunk_records`, `catchup_replicas_per_poll`, and `ReplError`
  `PrimaryLogUnreadable{lsn}`, `LsnDomainExhausted`.
  *§15.3 catch-up, §15.2 P5, §15.7 L7/L7b/L8/L8b.*
- **RM4** — re-seed (§10): `Receiver::open_seeded` (stale-log set-aside + `options().seed(..)`
  cold start) and the primary's re-seed hold. *§15.3 re-seed; kickoff E.*
- **RM5** — `checkpoint_bound` / `RetentionPolicy` (§11, incl. the §11.1 archive pin) + the
  promotion runbook + former-primary rejection (§12.2). No protocol change.
  *§15.3 promotion, rejoin-rejected, archive replica; kickoff G.*
- **RM6** — model/oracle test (§15.4). *Kickoff H.*
- **RM7** — fault injection (§15.5), built on the §15.8 multi-process harness. Split in two:
  - **RM7a** (kickoff I, `docs/kickoff_i_replica_rm7a.md`) — the harness itself (the
    `open-wal-replica-harness` crate) and everything that needs real processes but no special
    filesystem: the bounce matrix, the SIGKILL matrices, wire corruption, partition and
    mid-frame cut, the archive under a lag policy, and negative controls N1–N5.
  - **RM7b** (kickoff J, `docs/kickoff_j_replica_rm7b.md`) — the same harness with one
    node's WAL directory on LazyFS (the power-loss headline, on the primary and on a replica),
    under a preload shim that holds or fails one chosen `fdatasync` (a commit in flight; the
    split-batch commit failure on the primary; replica poison), and a re-seed driven from
    outside the primary. Negative controls N6–N11. It finishes §15.5.
- **RM8** — hardening: fuzz the wire decoder; the soak = the §15.8 harness run for hours
  (primary + 2 replicas + 1 archive replica); CI.

---

## 15. Testing suite (co-equal deliverable)

### 15.1 Unit
Wire codec round-trip + CRC detection (flip a byte ⇒ `WireCrc`); frame length bounds (no
OOB, no unbounded alloc — fuzz the decoder in RM8); `HELLO`/`SERVING` arithmetic; ring
slot accounting (capture/release/free/evict).

### 15.2 Property (proptest)
- **P1 Mirroring (R2/R9):** arbitrary primary op-script (append/commit/roll) ⇒ replica log
  byte-identical with identical LSNs.
- **P2 Contiguity (R3):** inject gaps/dups/reorders into the stream ⇒ receiver never appends,
  always `ERR(Contiguity)`, and after reconnect converges to the correct log.
- **P3 Never-ahead (R1):** with commits interleaved arbitrarily, at every instant
  `replica.durable_lsn ≤ primary.durable_lsn` and the replica is a dense prefix (R5).
- **P4 Overflow (§8.3):** tiny ring ⇒ replicas repeatedly `NeedsCatchUp` ⇒ final logs still
  identical; no record duplicated at the ring/catch-up cutover.
- **P5 Catch-up after checkpoint (R6):** primary checkpoints past a lagging replica ⇒
  `RESEED_REQUIRED` as the **frame** answering the next HELLO, never a silent skip; a replica
  *within* retention catches up exactly. Plus a deterministic boundary table:
  - set up `P = wal.oldest_lsn() > 1`;
  - check `d ∈ {P−2, P−1, P}`, both with `d+1` in the ring and not;
  - `SERVING.primary_oldest == P`.

### 15.3 Scenario / integration
- **Ring overflow → catch-up → live cutover** with no gap/dup (assert at cutover).
  - **Oracles independent of the shipper:**
    - a loopback **forwarding proxy** between `Shipper` and the real `Receiver` checks, per
      session:
      - `SERVING.from == HELLO.d + 1`;
      - dense `RECORD` LSNs;
      - no `ERR` frame;
      - every `ACK` ≤ the replica WAL's `DurableTap` at forwarding time;
    - the proxy also counts sessions;
    - the receiver's exact session-result count;
    - no in-band `Err`/`Remote{code}` on the receiver side.
  - **A self-reported shipper counter is never the oracle.** With in-session overflow
    fall-back (§9.2), a session end in this test is itself a failure.
- **Re-seed end to end (RM4):** replica behind floor ⇒ `RESEED_REQUIRED` ⇒ `begin_reseed(s)` ⇒
  install ⇒ `open_seeded(.., Some(s))` ⇒ `HELLO{s}` ⇒ served from `s + 1` ⇒ converges, with
  the old log set aside intact. Every §10.1 crash state converges. With `retention_floor()`
  in the checkpoint policy, no session whose `HELLO.d ≥ s` is answered `RESEED_REQUIRED`,
  even though the primary checkpoints throughout the re-seed and the catch-up after it;
  **negative control:** the same run with the holds ignored is answered `RESEED_REQUIRED` at
  `HELLO{s}`.
- **Promotion:** kill primary; promote highest replica; others catch up without truncation;
  content = dense prefix of old primary's durable log.
- **Former primary rejoin is REJECTED:** old primary (ahead) sends HELLO ⇒ `ERR(Contiguity)`,
  never served; after wipe+reseed it joins cleanly.
- **Primary restart (R7):** primary crashes and reopens; replicas re-HELLO; shipping resumes
  from each replica's `durable_lsn` with no persisted state on the primary.
- **Replica poison:** replica `commit()` fails ⇒ `ERR(Poisoned)`; after reopen it resumes.
- **Archive replica (§11.1, RM5):** the primary rolls many segments and checkpoints repeatedly
  under the `up_to ≤ replica_acked_lsn(archive)` bound while the archive never checkpoints,
  including an archive disconnect/reconnect and a primary restart mid-run. Assert, from the
  archive's own WAL: `oldest_lsn` unchanged, a dense byte-identical run `1..=durable_r` equal
  to the records the test appended, and no `RESEED_REQUIRED` on the wire (proxy oracle).
  Negative control: with the bound removed the archive is told `RESEED_REQUIRED`.

### 15.4 Model / oracle (centerpiece, like WAL §14.3)
*(RM6; kickoff H. Executor `crates/open-wal-replica/tests/model/mod.rs`, proptest-free so
RM8 can drive it from a fuzz target; generator, directed scripts and corpus test
`tests/model_oracle.rs`.)*

**System under test.** One primary (`Wal` + `Shipper`) and **two** replicas, each a real
`Receiver` (`open_seeded` + `run`) behind the §15.3 forwarding proxy, with a `DurableTap` on
its WAL. Small configuration so every mechanism fires in a short script: 512-byte segments,
an 8-record ring, 3-record catch-up chunks, timeouts in the tens of milliseconds.

**Crash model: the process-crash state machine.** A dropped primary handle loses its staged
records and nothing else. A replica restart is always clean (the receiver commits at session
end), so a replica losing appended-but-uncommitted records is not modelled. No SIGKILL, no
power loss, no torn write; a receiver that did not really fsync would pass. All of those are
RM7 (§15.5, §15.8).

**Operations.**

| Op | What the executor does |
|---|---|
| `Append(len)` | `wal.append`, `shipper.capture`. Staged only. |
| `Commit` | `wal.commit`; the batch enters the oracle's `committed`; **then** `on_commit(w)`; `poll`. |
| `Poll` | `shipper.poll(&wal)`. |
| `Burst(n)` | `n` appends, then one `Commit` (more records than the ring holds). |
| `CheckpointBounded(margin, behind)` | `poll`, `checkpoint_bound(&wal, durable − behind, {margin})`, `wal.checkpoint(up_to)`. |
| `CheckpointRaw(k)` | `wal.checkpoint(durable − k)`, ignoring the replicas (this strands a replica). |
| `PrimaryCrash` | Drop the `Shipper` and the `Wal` without committing; reopen both; holds are forgotten. |
| `ReplicaRestart(i)` | Stop replica `i` (proxy refuses, session cut, `run` returns); deep-check; start it with the same `installed`. |
| `Partition(i)` / `Heal(i)` | The proxy refuses and cuts / forwards again. |
| `Reseed(i, pick)` | Stop; deep-check; pick `s` in `[max(oldest − 1, d_i) ..= durable]`; `begin_reseed(&wal, i, s)`; start with `installed = Some(s)`. |
| `Settle` | Poll until every reachable replica's tap equals `durable_lsn` or its `run` has returned. A reachable replica answered `RESEED_REQUIRED` whose `run` does not return is a breach. |

A receiver whose `run` has returned is **down** and comes back only through `Reseed`. An op
whose precondition does not hold is a counted no-op. Every script ends with: heal both;
re-seed every replica that is down or was told to; commit; settle; stop both receivers and
deep-check; both must be at the primary's `durable_lsn`.

**The oracle** is the executor's own state — the records it committed (never pruned: replica
logs and set-aside directories hold records the primary checkpointed away), the values
`oldest_lsn` took, the holds it registered, each replica's log base and last deep-checked
`durable_lsn` — plus the taps, the proxies' session logs and the replica WALs read back. No
shipper counter is an oracle.

- **After every step, and inside `Settle` and `Burst`:**
  - **R1, watermark form:** each replica's tap ≤ the highest committed LSN.
  - **R4 and the wire rules:** the proxy's violations are empty (`SERVING.from == HELLO.d + 1`,
    dense `RECORD` LSNs, every ACK ≤ the tap at forwarding time, frame parse and CRC, no `ERR`
    frame — no op here produces a legal one; in particular a correct replica is never ahead
    of a reopened primary in this crash model).
  - **R6, both directions,** per proxied session with a first frame: `RESEED_REQUIRED{o}` ⇒
    `hello + 1 < o`; `SERVING{.., o}` ⇒ `hello + 1 ≥ o`; and `o` is a value `oldest_lsn` had
    while the session existed.
- **At each `CheckpointBounded`** (`o0` / `o1` = `oldest_lsn` before / after; taps and holds
  read **after** the call):
  - `up_to ≤` the snapshot LSN passed (`durable − behind`);
  - a replica with a hold `s` the log has not already passed (`s + 1 ≥ o0`): `up_to ≤ s`
    and `o1 ≤ s + 1`;
  - any other replica not already below the log (`tap + 1 ≥ o0`): `up_to ≤ tap − margin`
    (saturating) and `o1 ≤ max(o0, tap + 1)`;
  - `unprotected` names only replicas already below the log (`tap + 1 < o0`);
  - conversely (read **before** the call): a replica whose latest proxied answer since the
    last `PrimaryCrash` is `RESEED_REQUIRED`, and for which the executor has no hold, is
    listed in `unprotected`.
- **At each `Reseed`:** a log is set aside iff `d_i < s`; the receiver starts at `max(d_i, s)`.
- **R2, R5 and R9 are checked when a receiver is stopped** (restart, re-seed, a `run` that
  returned, the end of every script) — **not after every step:** the log is exactly the dense
  run `base_i ..= d_i`, every record equals the committed one byte for byte, an LSN that was
  never committed is an R1 breach, `d_i` never goes back and equals the tap. A set-aside
  directory still holds the old log.

Asserts hold in every thread interleaving; none reads a transient status or an exact session
count. Two consequences (the kickoff's first wording of these checks was racy):
- the taps are read after the bounded checkpoint (the shipper's `acked` at the moment of the
  bound can exceed a tap read earlier, never one read later);
- "the replica is beyond help" is `tap + 1 < o0`, not the proxy's last answer (a
  `RESEED_REQUIRED` frame is logged after the `poll` that decided it, or never if the session
  was cut); and a hold the log already passed (a raw checkpoint) asserts nothing.

**Coverage (anti-vacuity).** The executor returns counters (not oracles): in-session
catch-ups, ring-only sessions, `RESEED_REQUIRED` answers, served re-seeds, set-asides,
re-seeds that kept the log, primary crashes whose lost LSNs were committed again with
different bytes, replica restarts on a live session, resumed heals, bounded checkpoints that
advanced `oldest_lsn`, bounded checkpoints under a hold, no-ops. One **directed script** per
mechanism asserts its own counter; one asserts that with both replicas converged and no hold
`checkpoint_bound` reaches exactly `durable − margin` with both lists empty, and one that it
does so again after a re-seed (the hold is released). A fixed-seed **corpus test** asserts
every counter is non-zero and that no-ops plus idle ops (a `Commit` with nothing staged, a
`Settle` already satisfied) are under half of all ops (measured: 25%).

**Runs.** 24 random scripts (≤ 40 ops) per PR, `PROPTEST_CASES` overrides; the scheduled
`replica-model.yml` runs 2,000. RM8 reuses the executor as a fuzz target.

**Not claimed:** a catch-up ceiling of `wal.last_lsn()` instead of `released`. In this crash
model `released == durable` at every `poll` and staged records are not readable, so the
difference cannot be observed; it needs on-disk records above `released` that are later lost
(RM3's T8b, and RM7). Also not observed by this harness:
- the `d == s` hold-release rule against a replica's **old incarnation** saying HELLO above
  `s` (RM4's tests cover it; here every stopped replica restarts at or above `s`);
- a **lower** HELLO from a wiped replica (no op wipes a replica; `durable_lsn` never goes
  back here);
- a **missing** ACK: ACK frames have no lower bound, and the replica's heartbeat answers
  carry the same watermark, so they mask one;
- the watermark in the **primary's** heartbeats;
- wire-format errors both ends agree on: the proxy parses frames with the crate's own decoder;
- `max_lag`, `pinned` and `excluded` (always `None` / empty here; RM5's G1 covers them).

The scheduled `replica-model.yml` has **not been executed or linted** (`actionlint` was not
available to the implementer or the reviewer): dispatch it once after merge.

### 15.5 Fault injection (core — the gate)
- **Headline — replica-never-ahead under power loss (LazyFS on the primary).** Primary
  appends + captures a batch; `commit()` is in flight (write done, `fdatasync` not yet
  returned or lost via `clear-cache`); inject power loss. Assert the replica **never received
  and never durably stored** those records (R1) — because `on_commit` was never called with a
  covering watermark. Then assert the contrapositive: a *mis-built* shipper that releases on
  `capture` (or reads `last_lsn`) **would** have shipped them ⇒ divergence — the negative
  control proves the test can fail. This is the analogue of WAL §15.8's watermark-divergence
  test, applied to the shipper.
- **Split-batch commit failure:** first segment synced, second fails ⇒ primary poisoned,
  `on_commit` not called; after reopen the replica catches up **exactly** the durable
  prefix (R1/R5) and nothing from the lost segment.
- **Crash matrices (SIGKILL):** primary killed before/after `on_commit`, mid-send, mid
  catch-up; replica killed before/after `append`, mid-`commit`, before `ACK`. Assert R1–R5
  hold after every recovery; INCONCLUSIVE ≠ PASS (same discipline as M8).
- **Wire corruption:** flip bytes on the socket ⇒ `WireCrc`, no append, converges after reconnect.
- **Partition/backoff:** partition mid-stream; heal; converges; no duplicate at resume.

**What RM7a covers, and what waits for RM7b (as built).**
- **RM7a (done by the §15.8 harness, no special filesystem):** the SIGKILL matrices, wire
  corruption, partition / backoff and a mid-frame cut; and the headline's **process-crash
  form** (N1): a primary held between `append` + `capture` and `commit` ships nothing, while a
  mis-built one that releases on capture leaves the replicas durable past the primary.
  - *Primary:* every kill point (`after_append`, `after_commit_before_ledger`,
    `after_ledger_before_on_commit`, `after_on_commit`, `at_cutover`) at an early and a late
    count; 30 seeded random-time SIGKILLs while streaming ("mid-send"); 30 aimed at a
    checkpoint of a log of many small segments ("mid checkpoint").
  - *Replica:* `on_durable` (after its `fdatasync`, before the ACK) at an early and a late
    count; 30 seeded random-time SIGKILLs while streaming and 30 while catching up.
    **"Before / after `append`" and "mid-`commit`" on the replica are reached statistically by
    the random kills, not by a hook:** those points are inside `Receiver`, and RM7a adds no
    hook to `src/`.
- **RM7b (done by the same harness; kickoff J; the details are in §15.8.1 "RM7b").** A power
  cut is: SIGKILL the node, reap it, LazyFS `clear-cache` (every file reverts to its last
  synced content), wait for the log barrier. Cell by cell:
  - **A1, the headline.** The primary is held by the shim inside the `fdatasync` of a commit
    (the write is done, the sync never returns), the replicas `Streaming`; power cut. The
    restart reports `START.durable == first − 1` of that batch and no proxy file shows a value
    inside it. **N6** is its negative control: a primary that releases on capture leaves the
    replicas durable past the primary (rule 2); the same cell without the `clear-cache` passes,
    which shows the cut is what is tested.
  - **A2, a split batch in flight:** held at the new segment's first data sync, and once at
    its creation sync: the restart reports the split LSN (and, for the creation sync, the
    zero-length new segment is set aside as `<name>.wal.discarded`).
  - **A3, 30 seeded power cuts of the primary under load** (300 nightly), checkpoints on.
  - **A4, process crash, restart, then power loss** (WAL §8.1 step 5 at the replication
    level): the held batch survives a SIGKILL in the page cache; an **idle** restart reports
    it durable and a replica ACKs it; a power cut follows. The next `START.durable` must not
    be lower. With WAL kickoff K reverted this cell fails rules 1 and 2.
  - **B1, B2, power loss on a replica:** a replica held inside its commit (first segment;
    second segment's data sync), and 30 + 30 seeded power cuts while streaming and while
    catching up. After every cut the driver records the recovered `durable_lsn` in the proxy
    file; every value the replica sent before that marker must be at or below it (rule 3).
    **N7** (a receiver that ACKs before it commits) fails exactly that clause.
  - **C1 / C2, the split-batch commit failure:** the shim returns `EIO` from the second
    segment's data sync (and once from its creation sync). The primary exits poisoned,
    `on_commit` was not called, `commit_err durable=` is the split LSN and nothing of the
    batch reached a replica. C1 adds a power cut: the restart reports exactly the split LSN.
    C2 has none: the data target's records are in the page cache and are recovered (`last`);
    the creation target's were never written (the split LSN). **N8** (`on_commit` after a
    failed commit) fails rule 2.
  - **D, replica poison:** `EIO` from a replica's commit ⇒ exactly one `ERR(Poisoned)`,
    exit; restarted it is served again and converges; once more with a power cut after the
    exit.
  - **E1–E4b, a driven re-seed** (`reseed <id>` on the primary's control file calls
    `begin_reseed`; `repl_replica --installed <s>`): the flow under a lag policy; a primary
    restart in the middle; the crash states of the replica's re-seed start; the hold
    survives joins of the old incarnation and is released by `HELLO{s}`. **N9** (no hold)
    fails rule 6.
- **Not claimed (RM7b):**
  - torn writes and stale tails: `clear-cache` does not model them (the WAL's own
    `scripts/lazyfs-torn.sh` does). Under `clear-cache` every recovering `open` in these
    cells reported a `Clean` tail; the cells record any other value as evidence only;
  - a failed directory fsync (a raw syscall the shim cannot see);
  - rename / set-aside and `.wal.discarded` durability under power loss (LazyFS does not
    model metadata loss);
  - both nodes losing power together; a failed `write` as the cause of poison; a power cut
    during a re-seed;
  - an unsynced **sealed** segment: no cell leaves one on the mount (a recovering `open`
    that skips the sealed segments' syncs passes A3, A4 and B2). The WAL's own K1d
    (`tests/lazyfs_recovered_tail.rs`) and K2 (`scripts/m8/open-sync-presence.sh`) cover it;
  - `open_seeded`'s second open in E3's constructed states: the driver does the rename
    itself, so those three cases never reach it. Only the seeded kills do (and E1, E4b);
  - a real kernel's page state after a failed sync: the shim returns `EIO` without calling
    the kernel (WAL audit F1);
  - a catch-up above `released` on a poisoned primary (RM3's T8b covers it in-process; since
    WAL #73 a `Reader` also stops at `durable_lsn` by construction).

### 15.6 Definition of done
Every R1–R9 has a passing test; §15.5 headline + negative control pass; §15.4 oracle
high-iteration clean; crash matrices green; **§15.7 loom L1–L6 pass and each falsifiability
mutation is demonstrated to fail**; the fuzz gate below passed (contingent, dedicated
runner); the §15.8 bounce matrix green with its negative controls;
soak clean. Nothing self-certified without execution.

**Fuzz targets and the fuzz gate (RM8a; `crates/open-wal-replica/fuzz`, its `README.md`).**
Three cargo-fuzz targets:

- **R-F1 `wire_decode`** — the raw fuzzer bytes as the input stream, through `decode_frame`
  and through `FrameReader` with split, timed-out and interrupted reads (every timeout and
  interruption of the source must come out of `read_frame`, once, with nothing lost). No panic or out-of-bounds; an
  allocation cap derived from the configured `max_record_size` (a counting global allocator
  aborts the run); round trip of every accepted frame; every verdict equal to a reference
  parser written from §6 that shares no code with the decoder.
- **R-F2 `receiver_peer`** — a hostile primary against a real `Receiver` on a real `Wal`. The
  oracle is a model written from §6 and §7: the replica's log is exactly the accepted records
  (R3, R2, R9), every `ACK` follows the commit that covers it (R4, judged at send time by a
  marker the replica WAL's `DurabilityObserver` writes into the same stream), every session ends
  with the predicted `ReplError`, a refused frame appends nothing, and records left pending
  under a short `batch_interval` are committed and ACKed by the timer alone.
- **R-F3 `model`** — the §15.4 executor driven from fuzzer bytes. Its crash model is §15.4's:
  the process-crash state machine. It says nothing about SIGKILL, power loss or torn writes.

**The gate is 24 CPU-hours per target with zero crashes**, measured (real user + system time,
one pinned core per target) on a dedicated runner. Each target's clock starts at the last
commit that changed the code it is about: `src/wire.rs` for R-F1; `src/wire.rs`,
`src/receiver.rs` or `src/timed.rs` for R-F2; `src/shipper.rs`, `src/slot.rs`,
`src/receiver.rs`, `src/ring.rs` or `src/timed.rs` for R-F3. A later change to those files
restarts that target's clock, and a change to a script format or to those files calls for a
corpus regrow and `cargo fuzz cmin`. The dispatchable workflow `replica-fuzz-gate.yml` runs the
gate and records the evidence (baselines read from git history, CPU seconds, executions, crash
count); a target that reports no executions fails the gate whatever its CPU seconds. The per-PR smoke (`ci.yml`, a fixed run count per target) and the nightly time-boxed
`replica-fuzz.yml` are not the gate: a green run of either is contingent. Not covered by any of
the three targets: a failing `commit` on the replica (RM7b), and everything §15.5 and §15.8 are
for.

**The soak gate (release gate; kickoff S).** "Soak clean" means one run of the §15.8.2 soak
that meets all of the following, with its evidence file kept:
- **at least 4 hours** of rounds (`REPL_SOAK_SECONDS ≥ 14400`) **on one seed**, in one run
  (shorter runs are not added up);
- **zero FAIL rounds**, **no monitor breach** (descriptors, resident memory, threads, and the
  directory gates of the primary and the ordinary replicas), and a run verdict of PASS: the
  final validation of the stopped directories passes, the archive check passes, and the
  INCONCLUSIVE rounds are within the stated share (§15.8.2);
- on the commit that is released, with the default build (no feature).

**What restarts the clock:** any change to `crates/open-wal-replica/src/`, or to the harness
driver, node binaries or validator (`crates/open-wal-replica-harness/src/` and
`tests/soak.rs`). A change to the WAL's `src/` restarts it too (the soak runs the WAL under
both roles). Documentation, CI and the other test files do not.

A run shorter than 4 hours is a **smoke**: it shows that the driver, the monitors and the
validator work, and it is never the gate. `scripts/replica/soak.sh` prints a SHORT-RUN banner
for it and records `gate_length_run: false` in the evidence. A failure of any length is a
real finding. **Status: the gate has not been run** (it needs a dedicated runner: hours of
wall time and several GiB of disk for the archive replica's log).

### 15.7 loom — model-checking the ring barrier (RM2 gate; NORMATIVE)

The capture/release/drain ring (§8, §4.2) is this crate's one genuine shared-memory
concurrency boundary: the writer thread produces, network thread(s) consume, and the R1
divergence guard is enforced across that boundary by a Release/Acquire watermark. **This is
exactly where loom earns its place** — unlike the WAL, where `!Sync` made a loom harness
moot. What loom proves here is the *memory-model half* of R1:

> If a consumer Acquire-observes `released = w`, it sees exactly the records with `lsn ≤ w`,
> each fully written, and never a record `> w`, never torn data, never a reused slot's new
> contents mistaken for the old record.

#### 15.7.1 Model the production ring — never a copy (the lesson from the WAL loom PR)
The ring MUST be written against **loom-swappable primitives** so the loom test drives the
**same ring code that ships**:
```rust
#[cfg(loom)]      use loom::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
#[cfg(not(loom))] use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
#[cfg(loom)]      use loom::cell::UnsafeCell;   // loom tracks every access
#[cfg(not(loom))] use crate::cell::UnsafeCell;  // thin std wrapper with the same API
// likewise loom::sync::{Arc, Mutex, Condvar} and loom::thread under cfg(loom)
```
A hand-written model of the ring inside the test proves nothing about the ring. The test
file MUST import the crate's ring type and drive it; it MUST NOT reimplement it.

#### 15.7.2 Slot storage is `UnsafeCell` so loom detects races directly
Each slot's payload bytes and its `(lsn, generation)` header live in an `UnsafeCell`. Loom
instruments every `UnsafeCell` access and **reports any unsynchronized concurrent
read/write as a data race by itself** — a torn read is found by loom, not inferred from an
assertion that might be too weak. This is the strongest form of the check and is why the
ring must not hide slot contents behind `Mutex` in the model (that would serialize away the
very interleavings we want explored).

#### 15.7.3 Model bounds (keep it tiny — loom is exhaustive *within* the bound)
- Ring: **2–3 slots.** Records: **3–4** (so overflow/eviction and slot reuse both occur).
- Threads: **1 producer + 1 consumer** for L1–L5; **1 producer + 2 consumers** for L6.
- Payloads modeled as a small fixed pattern derived from the lsn (e.g. `[lsn as u8; 4]`) so a
  torn/reused read is detectable by value, not just by loom's race report.
- Bounded by `loom::model` defaults; if a model exceeds the preemption bound, shrink the
  model — do not raise the bound silently (document any change).

#### 15.7.4 Properties — one `loom::model` test each
- **L1 Visibility (the core R1 edge).** Producer writes slots, then `released.store(w,
  Release)`. Consumer `released.load(Acquire)`, then reads every slot with `lsn ≤ w`. Assert
  each reads as fully written (value == expected pattern) and loom reports no race. This is
  the happens-before edge that makes "released" mean "safe to read."
- **L2 Never-ahead.** With the producer advancing `released` concurrently *while the consumer
  is mid-drain*, assert the consumer never emits a record whose `lsn` exceeds the `released`
  value it loaded for that drain pass. (Guards against re-reading `released` mid-pass and
  sending past the watermark that was actually checked.)
- **L3 Slot-reuse safety.** Each consumer publishes its cursor with `Release` ("I am done with
  slots `< cursor`"); the producer `Acquire`-loads the **minimum** over all consumer cursors
  before overwriting a slot. Loom must find **no race** when a consumer is mid-read of a slot
  the producer wants to reuse — i.e. the producer must be forced to wait/evict, never overwrite
  in place.
- **L4 Eviction consistency (overflow).** Ring full ⇒ producer evicts the oldest slot and
  overwrites it, bumping the slot's **generation tag** and marking the affected consumer
  `NeedsCatchUp`. A consumer whose cursor pointed at that slot MUST observe the generation
  mismatch and MUST NOT emit the overwritten contents as the old record. Assert: no emitted
  record has `(lsn, payload)` inconsistent with the producer's log of what it wrote.
- **L5 No lost wakeup (liveness via end-state).** Consumer sleeps (Condvar) only when nothing
  is shippable; producer does release-then-notify. Loom explores the interleaving
  "consumer checks empty → producer releases+notifies → consumer sleeps." End-of-model
  assertion: **every released record was emitted.** A lost wakeup leaves records unsent ⇒ the
  assertion fails. (Loom won't flag this as a deadlock because the producer completes, so the
  *end-state* assertion is what catches it — make it explicit.)
- **L6 SPMC.** Two consumers with independent cursors on one ring: a slot is freed only when
  **both** cursors have passed it. Loom must find no race and both consumers must emit the
  full released set. (Catches a producer that frees on *any* cursor instead of the min.)
- **L7 Late re-attach after fall-behind (RM3).** RM3 makes mid-stream attach the normal path.
  - **Shared prelude**, run sequentially on the main thread:
    - build a 2-slot, 1-consumer ring and attach at 1;
    - capture 1–2 and release 2;
    - capture 3 (this evicts 1) and release 3;
    - `drain` returns `NeedsCatchUp` with nothing emitted, then detach;
    - capture and release 4 while detached;
    - assert `oldest_valid == 3`.
  - **Spawn order and handoff.** Spawn the consumer **before** the attach. It polls
    `resume()` with bounded `yield_now` retries, so the cursor's Release/Acquire is the only
    edge. Use no waker and no side flag: a spawn-after-attach or a separate flag masks the
    ordering mutations below.
  - **L7** cuts over at `oldest_valid`: `attach(0, 3)`, then capture and release 5 and 6.
    - Both captures can evict a pinned record.
    - Oracle: the emitted LSNs are dense from the **constant** 3, each `payload == pat(lsn)`,
      and every LSN is ≤ its pass watermark.
    - `Streaming` ⇒ exactly 3..=6. `NeedsCatchUp{n}` ⇒ `n == 3 + emitted`.
    - Preemption bound 4.
  - **L7b** is a caught-up cutover (`d == durable`): `attach(0, 5) = released + 1`, then
    capture and release 5 and 6.
    - No eviction is possible, so assert exactly `[5, 6]` and `Streaming`. A spurious
      `NeedsCatchUp` fails it.
    - Exhaustive.
  - **Finish step (both models), on the main thread after `join`.**
    - If the consumer never resumed, assert that `resume()` returns the attach cursor.
    - If its last status was `Streaming`, run one final drain.
    - Then apply the oracle.
    - Without this step, executions that end before resuming, or before 6 is released, fail
      a correct ring or have no oracle. The join edge hides ordering bugs only in those
      executions; the others still catch them (measured).
- **L8 Handshake teardown (RM3, §9.3).** It drives the crate's request-slot module and its
  exported sequences (`post`, `answer`, `abandon`), never a copy.
  - The network thread registers itself as the slot's waker and posts.
  - The writer thread calls `answer` with an `f` that attaches.
  - Concurrently, the network thread calls `abandon`, which parks via `crate::sync`. It
    never uses a bounded retry: shipped code has none.
  - The check-before-park interleaving still exposes a race on the answer, despite loom's
    eager `unpark` causality (§15.7.8).
  - End state: the consumer's cursor is `PARKED` (no stale attach) and the slot is `IDLE`.
    Loom reports no race on the slot's answer or buffer.
- **L8b Request and answer handoff (RM3, §9.3).** The network thread `post`s a request
  (with a `pos`) and runs `await_answer → read buffer`. The writer runs `answer`, whose `f`
  reads the request and writes the buffer. Assert: no race, `f` saw exactly the posted
  request, and the buffer read equals what `f` wrote.

#### 15.7.5 Falsifiability — REQUIRED, each mutation demonstrated to fail, then reverted
The gate is only meaningful if it can fail. Apply each mutation, run the corresponding model,
confirm loom reports a race or an assertion trips, revert, and record it in the PR:
| Mutation | Must fail |
|---|---|
| `released.store(w, Release)` → `Relaxed` | **L1** (loom race, or a stale/torn slot read) |
| `released.load(Acquire)` → `Relaxed` | **L1** |
| Remove the min-cursor `Acquire` check before slot reuse | **L3** (loom `UnsafeCell` race) |
| Free a slot on *any* consumer cursor instead of the min | **L6** |
| Drop the generation bump on eviction | **L4** (overwritten data emitted as old record) |
| Drop the `Condvar::notify` in `on_commit` | **L5** (unsent records at end) |
| Re-read `released` mid-drain and send up to the new value | **L2** |
| *(RM3)* Drop the generation bump on eviction | **L7** |
| *(RM3)* Consumer pin CAS `Release` → `Relaxed` | **L7** at bound 4 |
| *(RM3)* `attach` does not clear the consumer's catch-up flag | **L7b** (spurious `NeedsCatchUp`) |
| *(RM3)* `attach` stores the cursor **before** clearing the catch-up flag | **L7b** |
| *(RM3)* `attach`'s cursor store `Release` → `Relaxed` | **L7b** |
| *(RM3)* `resume`'s cursor load `Acquire` → `Relaxed` | **L7b** |
| *(RM3)* Network thread abandons a request with a plain store instead of the CAS | **L8** (stale attach) |
| *(RM3)* Writer stores `DONE` before it attaches | **L8** |
| *(RM3)* Network thread does not wait for `DONE` when the CAS fails | **L8** |
| *(RM3)* Writer writes the answer **after** storing `DONE` | **L8** (loom `UnsafeCell` race) |
| *(RM3)* `await_answer`'s `DONE` load `Acquire` → `Relaxed` | **L8b** (loom `UnsafeCell` race) |
| *(RM3)* `post` stores `PENDING` before it writes the request | **L8b** (loom `UnsafeCell` race) |
| *(RM3)* `abandon` gives up after a bounded wait while `TAKEN` | **std unit test** of the slot module, not loom. Loom always schedules the writer within the bound. The test runs `answer` with an `f` that signals, then sleeps 300 ms, then attaches; `abandon` called meanwhile must return only after `f` finishes, with the cursor `PARKED` and the slot `IDLE`. |

If a mutation does **not** make its model fail, the model is too weak — fix the model, do
not ship it.

#### 15.7.6 What loom does NOT prove (state this in the test file header)
- It proves the **in-memory handoff** is race-free and ordering-correct within the bound. It
  does **not** prove the *durability* half of R1 — that `released` is only ever advanced to a
  `w` returned by `commit() → Ok(w)`. That is a logic invariant of the integrator's call
  order, covered by the §15.5 LazyFS headline and its negative control.
- It does not cover the network, the wire codec, the WAL, or catch-up's log reads (§9.1 runs
  on the writer thread). Its shared-memory parts are covered: the late attach (L7/L7b) and the
  writer↔network handshake (L8).
- Exhaustive only for the modeled ring size/record count; larger configurations are covered by
  the §15.4 oracle and §15.5 crash matrices, not by loom.

#### 15.7.8 As built (RM2) — refinements of §15.7.2–15.7.5, flagged for review
The RM2 implementation follows §15.7's structure; the points below are where the text was
underspecified or where loom showed it needed sharpening. None weakens R1.
- **Eviction never writes a pinned slot.** L4 as worded ("evict the oldest slot and overwrite
  it; a consumer whose cursor pointed at it observes the generation mismatch") is a data race
  if that consumer is *mid-copy* when the producer overwrites — a seqlock over `UnsafeCell`
  bytes, which loom (correctly) reports. As built, each payload buffer carries one atomic word
  `tag << 8 | readers`; a consumer **pins** it with a CAS that succeeds only if `tag` is the
  LSN it wants, copies out, then unpins (`Release`). Eviction **tombstones** the buffer with a
  CAS (this is the generation bump: no new pin can succeed), overwrites it in place only if no
  reader holds it, and otherwise retires it and remaps the slot to one of `consumers` spare
  buffers (each consumer pins ≤ 1 buffer, so a spare always exists). A consumer that pinned
  before the tombstone reads the genuine old record; every later one sees the mismatch ⇒
  `NeedsCatchUp`. The §15.7.4 min-cursor `Acquire` remains the gate for **in-place** reuse.
- **Pins are `Release` (found by loom).** With a `Relaxed` pin, the producer could observe a
  consumer's *new* pin without its earlier unpin, count a released spare as still pinned, and
  run out of spares (L4 hit the "spare always free" invariant). Pins stay non-`Acquire`, so
  `released` remains the only producer→consumer edge for record data (what L1 checks).
- **Wakeup is park/unpark, not `Mutex`+`Condvar`.** The writer must never take a lock a
  consumer can hold (§4.2). The park token makes "consumer sees nothing → producer releases +
  unparks → consumer parks" safe. The L5 mutation is "drop the `unpark` in `release`".
- **Model hygiene (loom over-approximation).** loom's `unpark` joins the unparker's causality
  into the target thread *immediately*, even if it never parks (`std` only orders memory for
  the `park` that consumes the token). Models other than L5 therefore register **no** waker and
  make a fixed number of concurrent drain passes (no spinning — a spin on `released` lets loom
  feed stale values until "max branches"), then finish draining after `join`. Without this the
  L1 `Release→Relaxed` mutations were masked; with it they fail.
- **Preemption bounds.** L1, L2, L2b, L3, L5 are exhaustive (no bound). L4 runs at preemption
  bound **4** — the shallowest bound at which a regression to `Relaxed` pins (the bug loom found)
  fails a model; at bound 3 every model passes it (~5 s at bound 4). L6a runs at bound 3, L6b at
  2 per-PR; L6b at bound 3 (≈ 1.45M interleavings / 11 min, green) runs in the scheduled
  `replica-loom-deep.yml` job. Unbounded, L4/L6a/L6b do not finish, and they are already at the
  §15.7.3 minimum size. Every mutation below was shown to fail at the per-PR bounds.
- **L2b — R1 checked independently of the ring's own report (added at review).** L2 compares
  emissions with `Drain.watermark`, a value the ring reports about itself, and every other
  model releases everything it captures — so a release-on-capture bug *inside* the ring kept
  every model green (L5 tripped only incidentally, via a skipped unpark). L2b captures 1..=3,
  releases 1 then 2, never 3, and asserts the end state is exactly records 1 and 2 against the
  producer's log.
- **Mutations added at review** (beyond the seven of §15.7.5; each shown to fail, reverted):
  | Mutation | Must fail |
  |---|---|
  | consumer pin CAS `Release` → `Relaxed` (regression of the loom-found bug) | **L4** at bound 4 — "ring invariant: a spare buffer is always free" |
  | release-on-capture inside the ring (`released.store(lsn, Release)` at the end of `capture`, producer's private watermark untouched so `release` still unparks) | **L2b** — "R1: emitted a captured-but-unreleased record" |
- **`loom` is a `[target.'cfg(loom)'.dependencies]` entry**, not a dev-dependency: the library
  itself is compiled with `--cfg loom` as a regular dependency of `tests/loom_ring.rs`, where
  dev-dependencies are invisible. The cfg is never set in a normal build.

#### 15.7.8 (cont.) As built (RM3) — refinements of §9.3 and §15.7.4–15.7.5, flagged for review
None weakens R1–R9. Recorded results: `crates/open-wal-replica/CLAUDE.md`, RM3 status.
- **A loom scheduling point in `Slot::answer`.** loom switches threads only at its own
  operations, and its `unpark` is not one (and it joins causality eagerly, as above). So no
  modelled execution ran the network thread between the `DONE` store and the unpark, and two
  §15.7.5 rows passed their model: "writer writes the answer after storing `DONE`" (L8) and
  "`await_answer`'s `DONE` load `Acquire` → `Relaxed`" (L8b). As built, `answer` has a
  `cfg(loom)`-only `loom::thread::yield_now()` between the store and the unpark (nothing in a
  normal build). A `Relaxed` load of the state word there is also a branch point, but loom's
  partial-order reduction does not reorder it against the network thread's load, and the
  `Relaxed` row still passed with it; with the yield both rows fail. The §15.7.4 claim "the
  check-before-park interleaving still exposes a race on the answer" holds only with this point.
- **`await_answer(consumer, buf, idle)`.** `idle` is called before every park. It runs the
  session-level heartbeat timer (§9.3) while a request is outstanding and reports a dead socket
  (`Idle::Abandon`), in which case `await_answer` runs `abandon` itself. `await_answer` therefore
  still has no exit with a request outstanding except shutdown, and a dead session takes a
  `PENDING` request back instead of waiting for a `poll`.
- **A `join` hint in the slot.** "Joins first" needs the request kind before the `PENDING → TAKEN`
  CAS, and reading the request cell before the CAS would be the race the slot forbids. `post`
  stores an `AtomicBool` hint before `PENDING`; `poll` uses it for ordering only (a stale hint
  can only delay a join to the pass's second phase).
- **One answer per replica per pass.** A network thread posts its first chunk request the moment
  its join is answered; without this rule the same pass could read for it, and "the poll that
  answers the join reads nothing" would be racy.
- **L7 parameters.** The late consumer polls `resume()` at most twice and then makes at most two
  concurrent drain passes; the main thread's finish step does the rest. L7 at preemption bound 4,
  L7b exhaustive, as specified; both rows of each fail at those bounds.
- **L8.** The network thread registers its waker, posts `Chunk{1}` and calls `abandon`; the
  writer calls `answer` once with an `f` that attaches. **L8b.** The writer retries `answer`
  (with `yield_now`) until the request is there, as successive `poll`s would.
- **Rows that did not behave as §15.7.5 / the kickoff expected** (details in the crate status):
  T16's specified shape cannot fail under "return the first error immediately" because joins are
  answered first (a chunk/chunk shape was added and does); T12's "raw-`w` ceiling" does not make
  the in-flight variant panic, because a terminal shipper answers Terminal before computing a
  ceiling (an added clamped-ceiling test falsifies the row).
- **Unspecified wire behaviour, as built.** ReadFailed ends the session with
  `ERR(Poisoned, "primary log unreadable at lsn N")`; an internal invariant failure
  (`AlreadyAttached`, an impossible answer) with `ERR(Protocol)`. BelowOldest half-closes and
  waits for the replica's EOF so the receiver sees a clean end.

#### 15.7.7 Where it runs
`RUSTFLAGS="--cfg loom" cargo test -p open-wal-replica --test loom_ring --release` (`--release`
only for speed; CI uses a separate `CARGO_TARGET_DIR`). Fast at this bound ⇒ **per-PR,
blocking** (a loom failure is a real concurrency bug). Also `cargo test` (non-loom) MUST still
build and run the ring's ordinary unit tests — the `cfg(loom)` swap must not change the
non-loom code path.

---

### 15.8 Multi-process harness (RM7 deliverable; the RM8 soak reuses it)

Everything through RM6 runs primary and replicas as threads of one test process. The crash
matrices (§15.5) and the soak need real processes, so they share one harness instead of two
sets of plumbing. The shape follows the system tests of replicated logs such as Kafka's
(verifiable clients, a bounce matrix, scheduled faults, one end-of-run validator), and this
repo's own H1 power-pull harness (ack ledger written strictly after `commit() → Ok`).

**Parts** (test-only binaries in `crates/open-wal-replica`, never part of the library API):
- **`repl_primary`** — opens a WAL, runs a `Shipper`, appends a seeded deterministic workload
  (payload derived from the LSN and the run seed, so any record can be re-derived), and after
  each `commit() → Ok(w)` appends `w` to an **ack ledger** outside the WAL directory, fsynced.
  It checkpoints on the §11 policy (with the §11.1 bound for the archive).
- **`repl_replica`** — opens a WAL, runs a `Receiver`; in archive mode it never checkpoints.
  It writes its own ledger of ACKs sent, each strictly after its `commit() → Ok`.
- **Driver** — starts the processes, applies a fault schedule from a seed, stops them, runs
  the validator. Every run prints its seed; a failure reproduces from it.
- **Fault proxy** — a loopback TCP forwarder per link, controlled by the driver: pass, drop
  (partition), delay, throttle, cut mid-frame. No root, `tc` or `iptables` needed, so it runs
  on hosted CI.

**Faults.** Per target {primary, replica, archive replica}: clean stop (SIGTERM), hard kill
(SIGKILL), pause (SIGSTOP … SIGCONT, longer than the peer's idle timeout), each followed by a
restart. Per link: partition and heal, slow link, mid-frame cut. The **bounce matrix** crosses
target × fault × phase, where phase ∈ {streaming, mid catch-up, mid cutover, mid checkpoint on
the primary}; phases are reached by configuration (small ring, small chunks, small segments)
and confirmed from the processes' status output, never assumed (anti-vacuity: a cell whose
phase was not observed is INCONCLUSIVE, not PASS).

**Validator** (runs on the stopped directories; independent of shipper counters):
1. Primary recovery succeeds; its `durable_lsn` ≥ the last ledger entry (WAL D1).
2. Each replica's log is a dense, byte-identical run ending at `durable_r ≤ primary durable`
   (R1, R5, R9), with payloads re-derived from the seed.
3. Every ACK in a replica's ledger is ≤ that replica's recovered `durable_lsn` (R4).
4. The archive replica's `oldest_lsn` is its starting LSN and it was never told
   `RESEED_REQUIRED` (§11.1).
5. Liveness, for runs that end with all faults healed and a quiet period: every replica
   reaches the primary's `durable_lsn`.
Verdicts are PASS / FAIL / INCONCLUSIVE / HARNESS-ERROR with distinct exit codes, as in M8.

**Negative controls** (each demonstrated to FAIL the validator, then reverted): a shipper
that releases on capture (rule 2, with a primary SIGKILL between append and commit); a
receiver that ACKs before `commit()` (rule 3, with a replica SIGKILL); a primary that ignores
the archive bound (rule 4).

**Where it runs.** Per PR: one short pass over the bounce matrix (blocking). Scheduled: longer
randomized schedules. The RM8 soak is this harness for hours on a dedicated runner with the
fd / RSS / disk monitors of WAL §14.10; a short run is never the soak gate. The soak as built
is §15.8.2; its gate is stated in §15.6.

**Not covered here:** power loss (that is the LazyFS headline, §15.5, and H1), and promotion
(a scenario test, §15.3; the harness may add it later).

#### 15.8.1 As built (RM7a, kickoff I)

Where this differs from the text above, this subsection is what exists.

- **A crate of its own:** `crates/open-wal-replica-harness` (`publish = false`, a workspace
  member but not a default one; depends on `open-wal` and `open-wal-replica` by path, plus
  `libc`). Nothing test-only was added to the published crates' `src/bin`. It holds the
  binaries `repl_primary`, `repl_replica`, `repl_validate`, a library (driver, fault proxy,
  file readers, validator) and the tests that run them.
- **The primary's ledger** is `START <incarnation> <recovered durable_lsn>` (written and
  fsynced before the first append; the driver increments the incarnation at every start) and
  `BATCH <incarnation> <first_lsn> <last_lsn>` (after `commit() → Ok`, fsynced, **before**
  `on_commit`). The payload is a pure function of `(seed, incarnation, lsn)`; its length
  varies and includes 0 and `max_record_size`.
- **The proxy file replaces the replica's own ledger.** The fault proxy forwards frame by
  frame (parsing the original bytes with the crate's `wire` module) and appends, before it
  forwards: session starts, `HELLO.d`, the first answer (`SERVING{from, oldest}` /
  `RESEED_REQUIRED`), every `ACK` and replica heartbeat, every `ERR` with its direction. That
  file is the ACK ledger: it is written by the driver's process, so the validator does not
  trust the replica's own account, and it survives any node being killed. The proxy also
  checks, per session, `SERVING.from == HELLO.d + 1` and dense `RECORD` LSNs. Controls: pass,
  partition (refuse + cut), heal, delay, throttle, cut in the middle of the next `RECORD`,
  flip one payload byte of the n-th non-empty `RECORD` (original CRC kept), forward the next
  `RECORD` twice, drop the next `RECORD`, **blackhole** (stop forwarding in one or both
  directions without closing anything; frames are still read, and the replica's are still
  logged; with the primary → replica direction blackholed the primary's close is not passed
  on either), set upstream. It also logs which side closed each session, and when. The
  replica binds port 0 on every start; the proxy's own address never changes.
- **Quiesce.** The driver writes `quiesce` to the primary's control file; the primary stops
  appending, keeps polling and heartbeating, and reports `quiesced durable=D`. A run ends:
  heal everything, quiesce, wait until every link's proxy file shows an ACK or heartbeat equal
  to `D`, SIGTERM all, validate.
- **Kill and hold points** (`--die-at <point>:<n>` aborts at the n-th time the point is
  reached; `--hold-at` reports `hold point=… lsn=…` and blocks there): `after_append`,
  `after_commit_before_ledger`, `after_ledger_before_on_commit`, `after_on_commit`,
  `at_cutover` (the loop saw a replica go `CatchingUp → Streaming` between two consecutive
  status samples); on the replica `on_durable:<n>`, in the binary's own test-only
  `DurabilityObserver`.
- **Phases, observed from the primary's status file (never an oracle):**
  - `streaming`: a status line shows the replica `Streaming`, and a later one shows it
    `Streaming` with a higher `acked`;
  - `mid_catch_up`: the replica is partitioned until it is 800 records behind a 32-slot ring,
    then healed; observed = `CatchingUp` in the last status line before the fault and, for
    faults that do not kill the primary, no `Streaming` line before its session ends (the
    first `Connecting`, or `Joining` when the reconnect was faster than one status sample);
  - **`cutover_storm` replaces "mid cutover"**, which is one `attach` inside one `poll` and
    cannot be observed from outside: a 4-slot ring under 8-record batches, so every commit
    evicts every replica; observed = `catch_up_events` rose by at least 5 within 2 s. For the
    primary as target the `at_cutover` kill point is used as well (run B).
- **The bounce matrix is target {primary, replica, archive} × fault {SIGTERM, SIGKILL, pause}
  × phase {streaming, mid catch-up, cutover storm}: 27 cells, run serially.** It no longer
  crosses every target with "mid checkpoint": that phase exists only on the primary and is
  run B's "30 SIGKILLs aimed at a checkpoint". The matrix runs with `max_lag: None`, where
  **`pinned` has no effect** (rows 5 and 7 of §11 give the same term); the archive's pin is
  exercised by run E (`max_lag: Some(m)`, the archive partitioned beyond the lag across at
  least two checkpoints) and its negative control N3.
- **Matrix timing:** heartbeat 50 ms, `io_timeout` 500 ms, receiver `idle_timeout` 1 s,
  reconnect backoff 10 ms → 200 ms. A pause lasts longer than `max(3 × heartbeat,
  io_timeout)` for a replica and longer than `idle_timeout` for the primary.
- **Validator rules as built.** Rules 1–5 are the ones above, with these precisions:
  - rule 1 also checks the ledger's shape (every incarnation begins with `START`,
    incarnations increase, the batches of one incarnation are dense and begin at its
    `START.durable + 1`, no `START.durable` below an earlier ledgered LSN) and the primary's
    own records against the derived payloads;
  - rule 2 assigns every LSN one incarnation — the one whose `START.durable < lsn ≤` the next
    incarnation's `START.durable` (the last incarnation owns everything above its `START`),
    which covers ledgered batches, records written but never ledgered, and the tail after the
    final line, without assuming that tail survived — and compares each replica record with
    the derived payload and, where the primary still holds the LSN, with the primary's bytes;
  - rule 3 covers `HELLO.d`, `ACK` and replica heartbeats;
  - **rule 6 (new): nothing RM7a does not drive** — no `RESEED_REQUIRED` and no `ERR` from
    the primary in any proxy file, no `.stale.` directory, every base unchanged (RM7a runs
    never re-seed, and with `max_lag: None` a correct primary never strands a replica);
  - **rule 6 also (review round 1):** for runs with `max_lag: None`, the primary's final
    `oldest_lsn` ≤ (the highest value in each replica's proxy file) + 1;
  - **rule 7 (new): the wire** — no proxy check failed; exactly one `ERR(WireCrc)` from the
    replica in a session where the proxy corrupted a frame; exactly one `ERR(Contiguity)` in
    a session where it duplicated or dropped a `RECORD`; no replica `ERR` anywhere else;
  - **rule 4's `oldest_lsn == starting LSN` clause cannot fail in RM7a** (no replica ever
    checkpoints, and a re-seed is already rule 6): it is kept for RM7b and the soak. What
    rule 4 decides today is "never told `RESEED_REQUIRED`" and "the log is dense".
  The validator runs only after the proxies have drained (every session's pumps finished
  and logged their last frames): the last ACKs before a kill are the ones most likely to
  break R4.
  A missing or unreadable input is HARNESS-ERROR; a phase not observed or a missed deadline
  is INCONCLUSIVE (from the driver); neither is ever PASS. **A real bug must be FAIL, not
  INCONCLUSIVE:** whenever a step ends INCONCLUSIVE the driver kills the nodes and runs the
  validator on what is there (unquiesced); if it fails, the run is FAIL with that report
  (a stranded replica, for instance, shows up as a phase that never arrives).
- **Cells added at review round 1** (`tests/link.rs`):
  - a pause cell must show, from the proxy file, that a session open at the SIGSTOP ended
    after it and that the replica said HELLO in a later session; otherwise INCONCLUSIVE;
  - **the two timeouts, each isolated by a blackhole and judged while it is still on:** with
    both directions silent the replica closes the session within its `idle_timeout`; with
    only replica → primary silent the shipper closes it within `max(3 × heartbeat,
    io_timeout)`. Closed too early is INCONCLUSIVE; not closed is FAIL;
  - **heartbeat values (R4):** one replica with a 1.5 s `batch_interval`, the primary
    quiesced (it still heartbeats), the replica SIGKILLed inside the batch window after it
    answered three heartbeats, validated unquiesced (rule 3 on heartbeat values);
  - **R3:** one `RECORD` duplicated, and one dropped: `ERR(Contiguity)`, nothing wrong
    stored, served again, converges.
- **Integrator note found while building that cell:** the shipper ends a session when the
  replica sends nothing for `max(3 × heartbeat, io_timeout)`, and a primary that is busy
  sending records sends no heartbeat for the replica to answer. A receiver `batch_interval`
  at or above that timeout therefore churns sessions under load (each ends with a commit and
  an ACK, so nothing is lost). Keep `batch_interval` well below the shipper's ACK timeout.
- **Not claimed by RM7a:**
  - release-on-capture *inside the library* is caught only by N1's cell (a hold between
    `append` and `commit`); the random primary SIGKILLs do not catch it;
  - a shipper that records `acked + 1`: rule 6's retention clause sees it only when a
    checkpoint boundary falls exactly there (segment granularity); the mutation passes
    most runs. The RM6 model pins that rule (`d11`);
  - power loss, EIO, replica poison, a driven re-seed (RM7b; see "RM7b (kickoff J), as
    built" below).
- **Negative controls as built:** N1 release on capture (`repl_primary
  --inject-release-on-capture`, held at `after_append`, validated without a restart ⇒ rule
  2); N2 ACK before commit (the off-by-default `inject_ack_before_commit` feature of
  `open-wal-replica`, 30 replica SIGKILLs ⇒ rule 3); N3 the archive left out of `pinned` ⇒
  rules 4 and 6; N4 hand-made directories ⇒ rules 2, 2, 2, 3, 1; N5 a catch-up cell in which
  no catch-up happens ⇒ INCONCLUSIVE (its triage validation passes, and it stays
  INCONCLUSIVE).
- **Where it runs:** per PR, `replica — multi-process harness (§15.8, RM7a)` in `ci.yml`
  (blocking; N2 is its own step). Scheduled: `replica-harness.yml` (randomized schedules,
  nightly + dispatch).

**RM7b (kickoff J), as built.**
- **The preload shim** (`crates/open-wal-replica-harness/shim/rm7b_preload.c`, compiled with
  `cc` by the tests; no `cc` is HARNESS-ERROR). It wraps libc `fdatasync` only and considers
  only descriptors whose path ends in `.wal` (the primary's ledger is synced with `fdatasync`
  too). Directory fsyncs are raw syscalls and are not seen. `RM7B_SHIM=<mode>@<target>`,
  `RM7B_MARKER=<path>`.
  - Modes: `hold` (write the marker, block forever without syncing), `eio` (write the
    marker, return `EIO` without syncing), `delay:<ms>` (sleep, then sync). `hold` and `eio`
    fire once per process.
  - Targets: `path:<file name>:<k>`, the k-th `fdatasync` of this process on that segment
    file (for a segment the process created, `k = 1` is its creation sync and `k = 2` its
    first data sync; for one that existed at process start, `k = 1` is the open-time sync);
    `all` (`delay` only), every `.wal` sync except each file's first in this process.
  - The marker (tmp + rename) reports mode, file name, per-file count and global count;
    every cell that uses `hold` or `eio` checks it. A shim-armed node always starts on a
    fresh directory.
- **Layout by execution.** Which batch splits, and where, is found by writing the same
  payloads with the same batch size and `WalConfig` through a real `Wal` in a scratch
  directory and listing the segment names (`layout.rs`); the WAL's fit rule is not
  re-implemented. An empty-prefix roll is INCONCLUSIVE at run time.
- **`repl_primary`:** `--announce-commits` (a status line `committing first= last=` before
  each `commit`); `commit_err` carries `durable=`; the `start` line carries `tail=` (the
  recovering open's `TailState`); `--start-idle` (no append until `resume`). **The control
  file is append-only lines consumed in order**, each answered by a status line: `quiesce`
  (`quiesced`), `resume` (`resumed`), `reseed <id>` (calls `begin_reseed(&wal, id,
  wal.durable_lsn())`; `reseed id= s=` or `reseed_err`), `end_reseed <id>` (`end_reseed
  id=`). Negative-control flags: `--inject-on-commit-after-failed-commit` (N8; then holds at
  `after_failed_commit`), `--inject-no-reseed-hold` (N9). `repl_replica`: `--installed <s>`.
- **Driver.** A per-replica WAL directory and environment, and a per-start environment;
  `power_cut(node)` (kill, reap, drain that node's links, `clear-cache`, barrier; the node's
  directory must be on the mount). **No `Wal::open` between a death and its cut:** an open
  makes the page cache durable (WAL §8.1 step 5), so before any validation — the triage of an
  INCONCLUSIVE step included — the driver runs `clear-cache` if the node on the mount died
  without one. **A node that does not start after a power cut is FAIL** (a failed recovery
  is the bug looked for), and the validator is still run. At most one node's WAL directory
  is on the mount (`<mount>/<cell>-<pid>/<node>`); every ledger, status, control, marker and
  proxy file is on the ordinary file system; LazyFS runs are serial.
- **Driver marker lines in a proxy file**, written through the proxy after a drain (one
  writer): `powercut recovered=<c>` (after a replica power cut the driver opens the replica's
  directory, reads the recovered `durable_lsn` and closes it), `poison_armed`, `poison_done`,
  `reseed_installed s=<s>`.
- **The LazyFS precondition (N11), once per run:** the node directory is on the FUSE mount
  (`/proc/self/mountinfo`); a write without `fdatasync` is gone after `clear-cache`; a synced
  write survives. Otherwise every LazyFS cell is HARNESS-ERROR. Each power cut waits for the
  LazyFS log barrier.
- **Validator rules changed by RM7b:**
  - **rule 1** also requires that `START.durable` never decreases from one incarnation to
    the next (what `open` reported durable stays durable; WAL §8.1 step 5);
  - **rule 3 with `powercut` markers:** every `HELLO.d`, ACK and heartbeat value before
    marker *i* is `≤ recovered_i`; values after the last marker are checked against the final
    recovered value. (Against the final value alone, an early ACK is hidden once the replica
    converges.)
  - **rule 6** is no longer "nothing re-seeds". For a replica the run does not re-seed it is
    unchanged. For one the run drives a re-seed of: at most one `RESEED_REQUIRED` before the
    `reseed_installed` marker (in the whole file when the marker was never reached), none
    after it; once installed at `s`, exactly one `.stale.` directory, the new log's
    `base == s + 1`, rule 2 on both logs, and rule 3 before the marker against the set-aside
    log's `durable_lsn`. For a run that says a hold at `s` was in force at the end: the
    primary's `oldest_lsn ≤ s + 1`;
  - **rule 7** also requires exactly one replica `ERR(Poisoned)` between a `poison_armed`
    line and the next `poison_done`, and none anywhere else. If the proxy shows that the
    primary closed that session before the replica erred or closed, the driver does not
    write `poison_done` and the cell is INCONCLUSIVE.
- **Cells:** §15.5 lists them. A1–A4 and N6, N8 hold the primary with a 100 ms batch
  interval, so that the replicas are `Streaming` (observed) before the targeted commit. A4's
  restart is idle (`--start-idle`): with the workload running, the next commit's `fdatasync`
  on the same segment would make the recovered tail durable whether or not `open` synced it.
  A3 and B2 count **lossy** cuts (A3: the next `START.durable` below the last announced
  batch; B2: the replica's status `last=` above the recovered value) and are INCONCLUSIVE
  with fewer than a third. E1, E2 and E4a wait, in this order, for another replica's ACK two
  segments past `s` and then for two more checkpoints before they judge the hold.
- **Negative controls as built:** N6 release on capture under a power cut ⇒ rule 2 (and the
  no-cut control passes); N7 ACK before commit in B1 run in full ⇒ rule 3, on the marker
  clause only; N8 `on_commit` after a failed commit ⇒ rule 2; N9 no re-seed hold in E1 ⇒
  rule 6 (`RESEED_REQUIRED` after the marker); N10 hand-made files ⇒ rules 2, 3, 6, 3, 1, 7,
  7; N11 a node directory off the mount ⇒ HARNESS-ERROR.
- **Where it runs:** per PR with no FUSE, in the existing harness job: C2, D, E1–E4b, N9,
  N10. In `lazyfs.yml` (blocking), through `scripts/replica/harness-lazyfs.sh`: N11, A1–A4,
  B1, B2, C1, D with a power cut, N6, N7 (its own build), N8; the script fails unless every
  one of those test names appears as `ok`, and a run without the mount is "NOT EXERCISED" and
  fails. Scheduled (`replica-harness.yml`, a second job with FUSE): A3 and B2 with
  `RM7B_CUTS` (default 300), in runs of 30 cuts on consecutive seeds (a node's log only grows
  during a run and every restart recovers all of it, so one long run costs quadratic time).

#### 15.8.2 The soak, as built (RM8, kickoff S)

`crates/open-wal-replica-harness/tests/soak.rs` (`#[ignore]`d), run by
`scripts/replica/soak.sh [SECONDS] [SEED]`. It is a driver mode of the §15.8 harness, not a
second harness: the same node binaries, fault proxy, ledgers and validator.

- **Cluster.** One primary, two ordinary replicas (`r0`, `r1`) and one archive replica (`a2`).
  The primary checkpoints every 20 commits with `checkpoint_bound` under
  `max_lag: Some(12 000)` with the archive in `pinned`. The archive never checkpoints. The
  ordinary replicas checkpoint their own logs to `durable_lsn − 2000` after every session
  (`repl_replica --checkpoint-keep`): a replica can checkpoint only between sessions, because
  the receiver owns the WAL inside `serve_connection`.
- **Rounds.** A seeded schedule (`REPL_SOAK_SEED`) repeats rounds until `REPL_SOAK_SECONDS`
  of wall time are used. A round is one fault, observed progress on every replica, and a
  boundary. The kinds and their weights (of 86; `soak::WEIGHTS`, printed at the start of a run
  and written to the evidence):

  | Kind | Weight | What it does |
  |---|---|---|
  | `kill_primary` | 8 | SIGKILL and restart of the primary; half of the time a few ms into a burst commit |
  | `kill_replica` | 12 | SIGKILL and restart of a replica, ordinary or archive; half of the time while a burst is in flight. Before the restart the driver records what the dead process's log recovers to (below) |
  | `pause` | 8 | SIGSTOP of a node for longer than its peers' timeout, then SIGCONT |
  | `partition` | 8 | the proxy refuses and cuts the link for 1–8 reconnects |
  | `slow_link` | 4 | the proxy delays and throttles the link |
  | `blackhole` | 6 | the proxy discards frames in one or both directions for 0.7–1.6 s |
  | `cut` | 8 | the proxy cuts the link in the middle of a `RECORD` |
  | `dup_drop` | 8 | the proxy forwards one `RECORD` twice, or not at all |
  | `corrupt` | 4 | the proxy flips one payload byte of a `RECORD` |
  | `burst` | 8 | one batch of 200–800 records (the ring holds 64): some replica must fall back to catch-up, or the round is INCONCLUSIVE |
  | `checkpoint` | 5 | one checkpoint of the primary, asked for through its control file |
  | `reseed` | 2 | an ordinary replica is partitioned and fed bursts until it is past `max_lag` and the log has passed it; healed, it is answered `RESEED_REQUIRED` and exits; the driver registers the re-seed (`reseed <id>`), lets the log move on and a checkpoint run, and restarts it with `--installed s`; it must say `HELLO{s}` and be served |
  | `archive_lag` | 2 | the same hold for the archive across two checkpoints; pinned, it must be answered `SERVING` |
  | `quiet` | 5 | 0.3–1.5 s undisturbed |

  If a link saw no new session for 8 rounds, or an ordinary replica's directory was above
  12 MiB at the last boundary, the next round is a `cut` of that link (counted as
  `forced_cuts`), so that the replica can checkpoint.
- **The boundary: quiesce, drain, validate, resume.** The primary is quiesced; every link must
  show an ACK or heartbeat equal to the quiesced LSN; the primary makes one checkpoint (its
  bound is then the durable LSN); the monitors are sampled; every node's
  files are **snapshot** (sealed segments hard-linked, the active segment copied; nobody
  writes at that point, and a recovering `open` of the snapshot writes only to the copied
  active segment); the validator's rules 1–7 (§15.8.1), unchanged, run on the snapshot as a
  quiesced run; the primary is resumed (`unquiesce`). **The nodes are not stopped**, so one
  process is watched over many rounds. What the soak tells the validator:
  - the proxy files are read from the last boundary that passed (an *epoch*); a boundary that
    does not pass leaves the epoch open, so nothing is validated less than once;
  - the ordinary replicas checkpoint, so rule 6's base clause is `oldest_lsn ≥ base` for them
    (`validate::Options::may_checkpoint`); rule 2 still requires a dense, byte-identical run
    from `oldest_lsn` to `durable_r`;
  - a re-seed that a boundary validated (marker, set-aside log, rule 6) is *retired*: the
    set-aside directory is removed and the replica's base becomes `s + 1`, so the replica can
    be re-seeded again;
  - the archive's snapshot holds its segments from the last validated boundary on. That its
    first segment is still LSN 1 is checked from the file names at every boundary. **Its whole
    log is read only at the end**: a hole in an already validated part of the archive is found
    by the final check, not by the next boundary;
  - after every SIGKILL of a replica the driver opens the dead replica's directory and writes
    the `durable_lsn` it recovers to into the proxy file (`powercut recovered=<c>`, the RM7b
    marker: rule 3 bounds every value before it by `c`). Without it a receiver that
    acknowledged an uncommitted record is healed by its own catch-up before the boundary.
- **Monitors and gates.** Sampled at every boundary, per node process, from `/proc`: open
  descriptors, resident memory, threads; and the size of each node's WAL directory. A process
  is compared with its own first sample: descriptors `≤ baseline + 4`, threads
  `≤ baseline + 2`, resident memory `≤ baseline + 64 MiB`. The primary's directory must be
  `≤ 256 KiB` (four segments; one is expected) right after the boundary's checkpoint; its
  size inside a round is not gated, because a pinned archive that is down keeps the primary's
  log by design. Each ordinary replica's directory must be `≤ 32 MiB` at every boundary. The
  archive's directory grows by design: it is reported (first, last, peak) and not gated. A breach is a FAIL round. Also recorded: sessions
  and catch-up episodes per replica, re-seeds, the highest LSN, the validator's time per
  boundary, and the wall time of every restart (the archive's grows with its log: its
  recovery reads every segment).
- **Verdicts.** A round is FAIL on a validator rule, a monitor breach, a property the round
  checks itself (a pinned archive or a re-seeded replica answered `RESEED_REQUIRED`; a
  replica below `oldest_lsn` not answered it), or a node that exited by itself. A round whose
  fault could not be shown (a phase not observed before its deadline) is INCONCLUSIVE: the
  links are healed, dead nodes restarted, and the boundary still validated. The run FAILs on
  any FAIL round and stops there; the stopped directories are then validated for the record.
  The run is INCONCLUSIVE (a failure of the job) when more than **5 %** of its rounds were
  INCONCLUSIVE (one is always allowed, so that one timing miss does not fail a 90 s smoke),
  or 3 in a row. The share is small because an inconclusive round exercised nothing that it
  lists; the harness's own cells are inconclusive far less often on a quiet machine.
- **The end.** Heal, quiesce, drain, SIGTERM every node (each must exit 0), then the validator
  on the real stopped directories (every log whole, the archive from LSN 1), then
  `soak::archive_check`, written independently of the validator: the archive starts at LSN 1,
  is dense to the primary's recovered `durable_lsn`, and every record is the payload of
  `(seed, incarnation, lsn)` with the incarnation the primary's ledger gives that LSN.
- **Evidence.** One JSON file per run, written through `scripts/m8/evidence.sh`: the commit,
  seed, duration, whether the run was gate-length, rounds and rounds per minute, the weights,
  rounds per kind, verdict counts, monitor baselines / peaks / largest growth, the gates,
  restart times, and the final validation with the archive check. A per-round log
  (`<run>.rounds.jsonl`) is written next to the run directory.
- **Falsifiability** (each mutation applied, a run of at most 10 minutes observed to FAIL,
  reverted; `docs/mutation-rows/seed/m_s.py`): one descriptor leaked per session in the
  receiver ⇒ the fd gate; an ordinary replica that never checkpoints ⇒ the disk gate;
  `checkpoint_bound` ignoring `pinned` ⇒ the `archive_lag` round, and rules 4 and 6 and the
  archive check on the stopped directories; release on capture in the shipper ⇒ a boundary's
  validation (rule 2, after a primary SIGKILL inside a burst); the
  `inject_ack_before_commit` build ⇒ rule 3 at a boundary. That build fails at the first
  boundaries without any kill, because the snapshot is taken as soon as the ACK is on the
  wire; with the snapshot delayed by 100 ms (an experiment, not kept) it fails rule 3 at the
  boundary after the first replica SIGKILL, through the crash marker.
- **Where it runs.** Per PR: `replica — soak smoke (§15.6, RM8b; NOT the gate)` in `ci.yml`,
  90 s on the fixed seed, blocking. Scheduled and by dispatch: `replica-soak.yml` (600 s by
  default on a hosted runner; a gate-length run is dispatched with `seconds ≥ 14400` on the
  dedicated runner).
- **Not covered.** Power loss (the page cache survives every fault here; §15.5, RM7b);
  promotion; a failing `fdatasync`; the first-open crash states of a re-seed (RM7b E3); more
  than one fault at a time.
- **Cost of a long run.** The archive's log grows by roughly 1.5 GiB an hour at these settings (718 MiB in a 30-minute run)
  (64 KiB segments), and every start of the archive recovers all of it; the final validation
  reads it twice. The harness's text files (status, proxy, ledger) grow by roughly 150 MiB an
  hour.

## 16. Deferred (explicit)
- **Sync replication** (barrier gating client acks) — surface in §13; v2.
- **Leader election / auto-failover** — requires fencing, terms, and **suffix-truncate** in
  the WAL; adopt Raft with `open-wal` as the log store rather than hand-roll; v2+.
- **`truncate_after` in the WAL** — needed for election and for former-primary rejoin without
  re-seed; touches D2/D8/D12; WAL v7 §17 Decision 7.
- **Off-thread / cross-process shipper via a read-only `WalReader`** (WAL §15.2 pattern) —
  moves capture/catch-up I/O off the writer thread; drop-in shipper swap (wire + receiver
  unchanged); v2.
- **Snapshot transport** — not part of the crate (owner decision 2026-11-28: it is
  application-specific). The integrator produces, moves and installs snapshots (§10).
- **Resumable WAL reader position: DONE** (WAL v7.2, `Reader::position` / `Wal::reader_at`,
  merged 2026-11-27). §9.1 uses it.
- **Chunked first skip** (WAL API; owner decision; not planned). The first chunk of a
  catch-up episode still scans the containing segment's prefix inside one `Reader::next`
  (§9.1 "Residual stall"). Bounding that needs a reader skip that returns periodically, or
  a coarse per-segment `(lsn → offset)` index kept by the writer (WAL §8.5 already allows
  one). Until then, record-count segment sizing is the mitigation.
- **Former-primary detection past the tripwire** (v1.x, heuristic). `HELLO` would carry the
  crc32c of the replica's record `d`, and the primary would compare it with its own record
  `d` before serving.
  - It needs a protocol-version bump.
  - It needs an explicit "unknown" value for `d == 0`, for `d` already checkpointed on either
    side, and for a freshly seeded replica.
  - It is probabilistic: equal payloads at `d` pass.
  - Not in RM3. The operator wipe (§12.2) stays the guard.

## 17. References
- open-wal `docs/wal_design_v7.md` §4 (D1–D12), §6 (`OpenOptions`), §8.5, §9, §15 (esp. §15.1, §15.4, §15.7).
- PostgreSQL streaming replication & `pg_basebackup`; Raft (Ongaro & Ousterhout) — for what v2 must add.
