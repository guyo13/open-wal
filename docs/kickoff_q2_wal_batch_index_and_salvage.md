**STATUS: DRAFT (2026-12-25). Written and critiqued once by an independent agent (design critique: `docs/research/f3_recovery_mode_design.md` section 11). NOT dispatched: waits on kickoff Q1's PR and on the designer's answers to "Decisions to confirm" at the end. THIS CHANGE EXTENDS THE ON-DISK FORMAT: it will be built and reviewed, and merged only after the owner confirms.**

# Kickoff Q2: `open-wal`: a batch index in every record, and a one-shot salvage of a diagnosed `TornMidLog` (audit F3, Parts B and C)

You are extending the record header of the root crate `open-wal` and adding one opt-in repair
path to `open`. Copy this file into your branch (it is on `claude/epic-hopper-2jb32q`, not on
`main`).

**Base.** Kickoff Q1 (`docs/kickoff_q1_wal_acknowledged_floor.md`) is a prerequisite, and Q1 is
itself based on `main` after kickoff P (`docs/kickoff_p_wal_f1_cache_drop_at_open.md`) has
merged. If Q1 has merged, base on `main`. If not, base on the head of Q1's branch
`claude/wal-acknowledged-floor` and open your PR against that branch. Branch:
`claude/wal-batch-index-and-salvage`. **A separate PR, stacked on Q1. Do not merge it. Nobody
merges it until the owner has confirmed the format extension; the PR title starts with
"[awaits owner confirmation]" and the first line of its description says so.**

Read first: `CLAUDE.md` (root), spec `docs/wal_design_v7.md` §4, §5, §7.1 to §7.3, §8.1, §8.2,
§8.2.1, §8.4, §12, §15.6, and `docs/research/f3_recovery_mode_design.md` (all of it; sections
7 and 11 are the ones this file is built from). Where the design file and this file differ,
this file wins.

## The problem

An unacknowledged batch can persist with a middle block missing. Recovery then finds an invalid
record followed by valid ones and fails with `TornMidLog`. The same bytes arise when an
acknowledged record is damaged. Owner decision: `open` stays strict by default; an opt-in mode
is added. Designer decisions (2026-12-25): the three-part shape of the design; no automatic
cut; the default scan unchanged; no copy for `StaleBytesCleared`; logs without the index are
refused; the replica crate's behaviour unchanged; no side watermark.

## Rules for this PR

- Two commits at least, in this order, each reviewable and revertible alone: **Part B** (the
  index is written; nothing reads it) and **Part C** (the salvage). Each part's spec, book and
  test edits go in that part's commit.
- Run the whole suite green on the unmodified base before the first edit, and say so.
- Never weaken a test. Edits to existing files outside `src/` are allowed only where this file
  says so. A byte-exact comparison stays byte-exact: do not mask bytes 18 and 19.
- **G1.** Without a salvage request, `open` returns the same result and leaves the same bytes
  as on the base for every directory content. The default classification, the forward scan
  and its bound, the F2 rule, kickoff P's calls, Q1's order of checks, §8.1 step 5 and §8.4.1
  do not change.
- `record::decode` stays byte-identical (F2 `decode` carries its fuzz clock over on that
  basis). `format_version` stays 1. `rflags` (byte 17) stays reserved and zero.
- `append` stays pure memory, allocation-free in steady state and segment-agnostic.
  `tests/zero_alloc.rs` and `tests/zero_alloc_position.rs` pass unedited.
- No change to `commit`'s write, split, roll and sync logic, to `checkpoint`, to the reader, or
  to a sealed segment's bytes (D12).
- No change to `crates/` other than a compile fix named below. No version bump, no new
  dependency. No environment variable is read by `src/` outside `src/bin/`.
- **Do not edit the root `CLAUDE.md`.** Put proposed text in the PR description.
- If anything here contradicts the code or the spec, stop and report.
- Every mutation row is applied, observed failing on the named test, and reverted. Patches go
  to `docs/mutation-rows/seed/m_q2.py` with an index row in `docs/mutation-rows/README.md`
  (and in the issue #58 manifest format if it is on the base).

---

## Part B: the batch index

### Format (§5.3)

The two bytes at record offset 18 become `batch_index`, little-endian `u16`. The CRC already
covers them.

- `0`: not recorded. Every record written before this change, and every record built by
  `fuzzing::encode_record_into`.
- `n` in `1..=65534`: this record was the n-th record in the staging buffer when it was
  appended. The buffer is empty after `open` and after every `commit` that returns `Ok`.
- `65535`: the 65535th or later.

For a valid record Q with index `n`: `batch_first(Q) = lsn(Q) - (n - 1)` for `n` in
`1..=65534`; `batch_first(Q) <= lsn(Q) - 65534` for `n = 65535`; unknown for `n = 0`.

Facts the spec must state, because recovery's verdict rests on them:
- A failed `commit` poisons the handle, so a batch is never continued after a failure. A failed
  `append` (`RecordTooLarge`, `LsnExhausted`) and an empty `commit` change no index.
- The index is relative to the commit batch, not to a segment. When a batch is split (§7.3),
  the records in the next segment continue the count.
- The index restarts at 1 after every `open`.
- A commit writes the part of a batch that lands in one segment before that segment's one
  `fdatasync`, and never writes a record of the next batch before that sync has succeeded.

### Write path

- `Wal` gains one counter. `append` writes `min(counter, 65534) + 1` and then increments it
  (saturating); the counter is reset where `commit` clears the staging buffer.
- The record is encoded once, with one CRC computation. Do not encode and patch.
- `fuzzing::encode_record_into` keeps its signature and writes index 0. Add
  `fuzzing::encode_record_indexed_into(buf, lsn, batch_index, payload)` and
  `fuzzing::record_batch_index(frame) -> u16` for tests and fuzz targets. No public accessor
  outside `fuzzing`.

### Compatibility (run by the critic, design section 11 E1)

With the index written by every `append`: the root suite, the differential test,
`-p open-wal-replica` and `-p open-wal-replica-harness` pass unedited, **except** the tests that
compare segment bytes with the independent encoder in `tests/torn_common`. Those are the
authorized edits below. A binary without this change reads indexed records as it reads any
record, and writes zeros, which the salvage treats as "no information".

### Authorized edits (Part B)

- `tests/torn_common/mod.rs`: `encode` gains the index; `encode_run` takes the batch layout
  (which LSNs were appended before which `commit`). The encoder stays independent: it must not
  call the crate's encoder.
- The call sites of those two functions, arguments only: `tests/torn_fabricated.rs`,
  `tests/stale_tail.rs`, `tests/lazyfs_torn.rs`, `tests/fsync_fault_gate.rs`. A stale record a
  test plants by hand may keep index 0 where the test's point does not depend on it; say which.
- `scripts/lazyfs-torn.sh` and `scripts/lazyfs-torn.manifest`: nothing in Part B if the Rust
  harness encodes the index (the script compares verdict lines, not bytes). Run
  `scripts/lazyfs-torn.sh run` and show every case matches the manifest; with an unfixed
  harness every case is `INCONCLUSIVE` (seen by the design's author).
- `fuzz/fuzz_targets/structure.rs`: build records with indexes that follow a fuzzer-chosen
  batch layout. This re-maps the corpus: regrow and `cmin`, and record it in the regrow log.

### Tests (Part B)

- **B1, unit:** a record appended first has index 1; the n-th has n; after `commit` the next
  has 1; after a reopen the next has 1; a failed `append` between two good ones leaves no gap
  in the indexes; an empty `commit` changes nothing.
- **B2, split:** a batch split across two and across three segments keeps counting (read the
  indexes from the segment images).
- **B3, saturation:** a batch of 65,540 empty records: indexes `1..=65534`, then `65535` six
  times.
- **B4, property** (`proptest`): any script of appends, commits, rolls, split batches and
  reopens; the test's own model knows each record's position in its batch; every record on
  disk carries `min(position, 65535)`.
- **B5, old reader:** a log written with indexes is recovered and replayed byte-identically,
  and the differential test passes with its reference parser unedited for the default
  classification.
- **B6, cost:** the `throughput` bench before and after, medians reported. No gate; say if the
  change is outside the noise.

---

## Part C: the salvage

### API

```rust
/// A request to repair one diagnosed `TornMidLog`. Build it from the error a strict `open`
/// has just returned and from a floor read at that moment. Do not store it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Salvage {
    /// `segment` of the `WalError::TornMidLog`.
    pub segment: Lsn,
    /// `offset` of that error.
    pub offset: u64,
    /// As `OpenOptions::acknowledged_floor`. Mandatory here. `Lsn(0)` states that the caller
    /// knows of no acknowledged record.
    pub acknowledged_floor: Lsn,
}

impl<O: DurabilityObserver> OpenOptions<O> {
    pub fn salvage(self, request: Salvage) -> Self;
}

// TailState (exhaustive by the owner's decision of 2026-12-09; the new variant is a breaking
// change on purpose).
Salvaged {
    segment_base: Lsn,
    /// The cut point X. `[offset, segment_size)` was copied aside, then zeroed.
    offset: u64,
    /// Lowest LSN removed; equals the reported `durable_lsn + 1`.
    first_dropped: Lsn,
    /// Highest LSN of an intact record that was removed; `first_dropped - 1` if none.
    last_valid_dropped: Lsn,
    /// Number of intact records removed. Damaged ones cannot be counted.
    valid_dropped: u64,
    /// `n` in the evidence file's name.
    evidence_seq: u32,
}

// WalError. Returned by `open` only; nothing was modified; no handle.
SalvageRefused { segment: Lsn, offset: u64, reason: SalvageRefusal }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SalvageRefusal {
    /// An intact record of a later commit batch follows the damage, so the damaged record had
    /// been synced. `lsn` and `offset` name that record.
    AcknowledgedDataFollows { lsn: Lsn, offset: u64 },
    /// An intact record after the damage has no usable batch index (index 0, or a saturated
    /// index that does not decide).
    NoBatchInformation { lsn: Lsn, offset: u64 },
    /// More unparseable stretches after the cut point than the scan budget.
    TooDamaged,
}
```

The effective floor of an `open` is the larger of `Salvage::acknowledged_floor` and
`OpenOptions::acknowledged_floor`. **It applies to every outcome of that `open`**, also when
the request has no effect and on a cold start.

### Normative order of checks (an `open` with a request)

Steps 1 to 4 are Q1's (validation, pre-check, lock, read phase) with one addition in the read
phase:

- When the active segment's scan reaches the state the base classifies as
  `TornMidLog { segment, offset: X }` (an invalid record at X, expected LSN `e`, and the
  unchanged bounded forward scan finds a valid record with `lsn >= e`), and
  `request.segment == segment` and `request.offset == X`: run the **coverage scan** below.
  A refusal returns `SalvageRefused`. An acceptance yields the result "cut at X", `k = e - 1`.
- In every other state the request has no effect: a `TornMidLog` at other coordinates,
  `Corruption` (a sealed segment, or anything after a `u64::MAX` record), `BadSegmentHeader`,
  `ContiguityViolation` and I/O errors are returned as on the base, and a log that recovers
  without reaching the named damage returns its ordinary result.

5. Floor check (Q1 step 5) with the effective floor. On a cut, a floor above `k` returns
   `BelowAcknowledgedFloor { recovered: k, tail_state: Salvaged { .. } }` with `evidence_seq`
   the number step 6b would use.
6. Write phase, in this order:
   a. the pending §8.4 rename and its directory fsync (Q1);
   b. **evidence** (only on a cut): create or truncate `<base, 20 digits>.wal.salvaging` in the
      WAL directory, copy `[X, min(file length, segment_size))` of the active segment into it,
      sync its data with the call §8.1 step 5 uses, rename it to
      `<base, 20 digits>.wal.salvaged.<X, 20 digits>.<n>` with `n` the smallest `u32` from 0
      for which no such name exists, fsync the directory. A failure returns `Io`; the active
      segment has not been written. If no `n` is free, return `Io` (`AlreadyExists`);
   c. the zero write over `[X, segment_size)` of the active segment, not synced here;
   d. §8.1 step 5 and §8.4.1, unchanged.
7. `Ok` with `durable_lsn = k`, `tail_state = Salvaged { .. }`.

Refusals and the floor check precede every write: a refused request leaves the directory as a
refused floor does in Q1.

Evidence names do not match segment discovery. Recovery, `checkpoint` and rolls never read,
write or delete them (as `.discarded`, §8.4). A leftover `.salvaging` file is truncated by the
next attempt and otherwise ignored.

### The coverage scan (read-only; positions are file offsets)

Constants: `F = round_up_8(20 + max_record_size)` (largest frame), 24 (smallest frame),
`BUDGET = 8`. Position `y` starts at `X + 8`. All LSN arithmetic is checked or saturating.

**Plausible.** A valid record with LSN `l` at offset `p` is plausible iff
`e + ceil((p - X) / F) <= l <= e + (p - X) / 24`. The record at X is `e` and LSNs are dense, so
every real record of this log is plausible; a valid frame that is not plausible is a frame
inside a payload or a foreign record, and is treated as bytes.

1. Find the first non-zero byte at or after `y`. None: **accept**. Otherwise set
   `y = max(y, round_down_8(that offset - 16))`. (Byte 16 of a record is `rec_type = 1`, so a
   record that owns the byte starts at most 16 bytes before it.) A zero header ends nothing.
2. Window: decode at `y, y + 8, ...` up to `y + max_record_size + 28` and below
   `segment_size`. The first valid, plausible record is the hit. The LSN bounds are those of
   "plausible"; **they are never changed by what the scan has found**.
3. If the window has no hit, or its hit is not at `y`: charge one unit. The ninth unit:
   refuse `TooDamaged`. With no hit, set `y` to the window's end and go to 1.
4. Walk from the hit while each next offset holds a valid, plausible record with the next LSN.
   For each record Q walked, in this order:
   - index 0: refuse `NoBatchInformation`;
   - index `1..=65534` and `batch_first(Q) > e`: refuse `AcknowledgedDataFollows`;
   - index `65535` and `lsn(Q) - 65534 > e`: refuse `NoBatchInformation`;
   - otherwise count Q (`valid_dropped`, `last_valid_dropped`).
   A `u64::MAX` record is judged like any other; the walk then stops because no LSN follows.
   When the walk stops, set `y` to the offset where it stopped (not 8 past it) and go to 1.

The scan allocates one bounded buffer and reads each byte of `[X, segment_size)` a bounded
number of times (D11, §8.5). Under the `fuzzing` feature, count the charged units and assert
the count never exceeds `BUDGET + 1`, on the production loop, as `scan_probe` does for the
forward scan.

### Guarantees (each is tested below)

- **G3.** A request changes the outcome only when recovery reaches `TornMidLog` in the active
  segment at exactly `(segment, offset)`.
- **G4.** A salvage succeeds only if the scan found no plausible record with `batch_first > e`
  and none without a usable index in `[X, segment_size)`.
- **G5.** After a salvage: `durable_lsn = e - 1`; `[0, X)` of the active segment and every byte
  of every sealed segment are unchanged (D12); a reader returns exactly
  `oldest_lsn..=durable_lsn`, byte-identical (D6).
- **G6.** When the first zero is written to the active segment, a file with its final name
  holds exactly the tail as this `open` found it, its data is synced and the directory is
  fsynced.
- **G7.** When `open` returns, `[X, segment_size)` is zero and synced. No record with LSN
  `>= e` from before the salvage is returned by any reader or recovered by any later `open`,
  whatever is appended afterwards (D10).
- **G8.** The report is `TailState::Salvaged` with `first_dropped = e`, never another variant.
- **G9.** The next `open` without options reports `Clean` and the same `durable_lsn` (D7).
- **G10.** After a crash at any point inside a salvaging `open`, a strict `open` returns the
  same `TornMidLog` or `Ok` with `durable_lsn = e - 1`. Every `.salvaged.` file is complete;
  the lowest-numbered one for the coordinates equals the pre-salvage tail; each later one
  equals it except where it is zero.
- **G11.** No salvage in a sealed segment, and none once recovery has accepted a `u64::MAX`
  record before the damage.
- **G12.** Every intact record removed belongs to the commit batch that contains `e`, and no
  intact plausible record of a later batch exists in `[X, segment_size)`.

### Limits the spec and the book must state in plain words

- The mode can remove acknowledged records in two cases the WAL cannot see: the damaged batch
  was the last one written and had been acknowledged (or reported by an earlier `open`); or
  every later batch was destroyed completely. **Only the floor refuses these.** A floor of
  `Lsn(0)` accepts them.
- The coordinates do not identify one incident: after a salvage at X the next record starts at
  X, and damage to that record later gives the same coordinates. A stored request would apply
  again with its old floor (run by the critic: 7 acknowledged, cut to 4).
- A batch of more than 65,534 records can be refused with `NoBatchInformation`.
- A torn write with more than about 8 lost blocks is refused with `TooDamaged`.
- A payload built to contain a frame whose `length` runs over the records that follow it can
  hide them from the scan (design section 8.3). The evidence file still holds everything.
- Logs written before the index existed are refused. No fallback mode exists.
- For a primary with replicas the floor must be at least the highest durable LSN of any
  replica, read with the receivers stopped (replica spec §12.1 step 2). A replica that is
  ahead of a salvaged primary is a former primary (§12.2). This PR changes nothing in the
  replica crate.
- Evidence files are not part of a backup set (§15.6), are full-tail-sized, and are the
  operator's to delete.

### Authorized edits (Part C)

- A `TailState::Salvaged { .. }` arm where a `match` stops compiling: `tests/book_examples.rs`,
  `fuzz/fuzz_targets/structure.rs`, the `fuzzing` accessor in `src/lib.rs` (map it to an
  unreachable arm there: the accessor passes no request), the book. If a file under `crates/`
  stops compiling for this reason, add the arm and nothing else, and list it.
- `tests/differential.rs`: the reference parser gains an **independent** implementation of the
  coverage scan and the verdict, written from this file and not from `src/`, and new scenario
  cases. No existing case is changed.
- `tests/torn_fabricated.rs`: the strict pin
  `f3_middle_block_of_unacked_batch_lost_characterization` stays; add the salvage tests next
  to it.
- `tests/lazyfs_torn.rs`, `scripts/lazyfs-torn.sh`, `scripts/lazyfs-torn.manifest`: the case
  `op-f3-middle-block-lost` runs strict, then salvages, then runs `verify_m4`; its manifest
  entry changes from `UNDECIDED(F3:TornMidLog)` to a `PASS` whose detail names both results.
  New cases as listed below. Remove the `UNDECIDED(F3:...)` explanation from the manifest
  header and the script's banner only if no case uses it any more.
- `scripts/m8/open-sync-presence.sh` and `src/bin/power_pull_workload.rs` (an optional
  environment variable carrying a request): the cases of C5.
- `fuzz/fuzz_targets/recovery.rs`, `structure.rs`, `model.rs` and `tests/model/mod.rs`
  (additive: one new op) as C14 says.

### Tests (Part C)

Fabricated states live in `tests/salvage.rs` unless stated. Segment size at least
`4 x 64 KiB` where a tail is copied or zeroed.

- **C1, the F3 state:** strict `TornMidLog`; salvage; all of `verify_m4`; evidence file equals
  the old tail; `[0, X)` unchanged; tail zero from the image; `Salvaged` fields; reopen `Clean`
  with the same `durable_lsn`; new records of the old sizes, reopen, no old payload. G5 to G9.
- **C2, LazyFS `op-f3-middle-block-lost`** as described above.
- **C3, LazyFS, new cases:** two lost blocks in the last write; a lost block when the torn
  record is the first of its batch (the header at X partly persisted); a hole longer than the
  scan bound inside the last write. Each has a fabricated twin in `tests/salvage.rs`, so that
  the mutation rows can be checked without a mount.
- **C4, crash inside the salvage (LazyFS):** tear the zero write of step 6c (`torn-seq`, as
  `seq-f2b-torn-zeroing` does), remount, strict `open`, salvage again if it fails. Assert G10
  as worded above. Fabricated twins: evidence present and nothing zeroed; evidence present and
  only a later part zeroed (the same `TornMidLog` remains and the second evidence file is not
  the original tail); only the first 512 bytes zeroed (`StaleBytesCleared`).
- **C5, system calls** (the `strace` script): `openat` + writes + `fdatasync` of the
  `.salvaging` file, the rename, the directory fsync, and only then the first `pwrite64` on the
  active segment; exactly one `fdatasync` on the active segment, after its last `pwrite64`; no
  `pwrite64` on a sealed segment (use a three-segment log). A refused request: no `pwrite64`,
  `fdatasync`, `fsync`, rename, unlink, `mkdir`, and no `openat` with `O_CREAT` other than
  `LOCK`. G6.
- **C6, refusals leave no trace:** for each `SalvageRefusal` and for the floor: file hashes and
  listing equal before and after; then a strict `open` returns the same `TornMidLog`. G4.
- **C7, unchanged errors:** with a request present: damage in a sealed segment, data after
  `u64::MAX`, a bad header, a contiguity gap, a `TornMidLog` at another offset and at another
  segment base, and a clean log each return what they return without it. A clean log with a
  request whose floor is above `durable_lsn` returns `BelowAcknowledgedFloor`. G3, G11.
- **C8, the verdict table:** M1 to M10 of the design, plus: damage in the last record of a
  batch with exactly one later batch (refused); the torn record is the first of its batch
  (accepted); a log without indexes (refused); the acknowledged-then-damaged last batch
  (accepted with floor 0, refused with the true floor); the double-damage state of critique C1
  (accepted with floor 0, refused with the true floor).
- **C9, verdict property** (`proptest`): a random multi-commit log and a random damaged range.
  Only for cases in which the strict `open` returned `TornMidLog`: damage confined to the last
  batch is accepted and the result is the model's prefix; damage after which a whole record of
  a later batch survives is refused with `AcknowledgedDataFollows`. Count both arms and fail
  below a minimum.
- **C10, embedded frames:** the damaged record's payload holds a CRC-valid frame (a) claiming
  the same batch with a real later batch after it (refused: the real witness is found, M8);
  (b) with a far LSN and index 1, in a torn last batch (accepted: not plausible, critique C2);
  (c) with LSN `u64::MAX`; (d) with an LSN inside the plausible range and index 1 (refused:
  documented limit, safe direction).
- **C11, long holes:** M9 and M10 with a pinned small `max_record_size`.
- **C12, the budget:** 9 unparseable stretches separated by same-batch records is
  `TooDamaged`; 8 is accepted. The same with a valid same-batch record after each stretch.
- **C13, `u64::MAX`:** S5 of the design; and a log seeded near the end whose batch 1 ends at
  `MAX - 1` and whose batch 2 is the single record `MAX`, damaged in `MAX - 1`: refused with
  `AcknowledgedDataFollows { lsn: MAX }`.
- **C14, differential and fuzz:** the reference parser's verdict agrees with production on the
  C8 table and on generated cases. F3 `structure` gains mutations that damage one or several
  ranges, passes a request built from the strict error, and asserts the verdict against the
  batch layout it built. F1 `recovery` passes a fuzzer-chosen request and asserts G3, the
  refusal-leaves-no-trace property and the budget probe. F4 `model` gains the op "tear the
  last batch and salvage" through `tests/model/mod.rs`.
- **C15, evidence details:** a second salvage at the same coordinates writes `n + 1`; a gap in
  the numbers is filled; a `.salvaging` leftover is truncated; a physically short active
  segment (the file ends before `segment_size`) is copied up to its end and then zero-extended;
  the evidence copy with a tail of more than one 64 KiB chunk is complete; `checkpoint` and a
  later roll never touch an evidence file; a reopen with evidence files present is `Clean`.
- **C16, the request's floor without effect:** a clean log, a request at coordinates that do
  not match, floor above `durable_lsn`: `BelowAcknowledgedFloor`; cold start likewise.

### Mutation rows

| # | Mutation | Must fail |
|---|---|---|
| 1 | evidence file not synced before the rename | C5 |
| 2 | no directory fsync after the rename | C5 |
| 3 | zeros written before the evidence is durable | C5 |
| 4 | evidence copy reads only the first chunk | C15 |
| 5 | floor check skipped on the salvage path | C6, C8 (true-floor rows) |
| 6 | floor compared with `last_valid_dropped` instead of `e - 1` | C8 (true-floor rows) |
| 7 | floor check placed after the evidence step | C6 (an evidence file exists) |
| 8 | request coordinates ignored | C7 |
| 9 | request offset compared, segment base not | C7 (other base) |
| 10 | the sealed check does not precede the salvage branch | C7 |
| 11 | scan's lower LSN bound raised to the last LSN walked | C10 (a) |
| 12 | scan stops at a zero header | C11 (M9) |
| 13 | scan stops at a window without a hit | C11 (M9 variant with a torn fragment at the hole's edge) |
| 14 | scan resumes 8 bytes after a walk's stop | a C8 case whose only later-batch record sits exactly at the stop and is the last record in the segment (add it) |
| 15 | `batch_first > e` changed to `>= e` | C8 (the torn record is the first of its batch) |
| 16 | `batch_first > e` changed to `> e + 1` | C8 (last record of a batch, exactly one later batch) |
| 17 | index 0 treated as "same batch" | C8 (log without indexes) |
| 18 | saturated index treated as exact | a batch of 70,000 records damaged at its 10th: the reason must be `NoBatchInformation` |
| 19 | saturated index always "same batch" | a batch of 70,000 acknowledged records, damage in the batch before it: must be refused |
| 20 | a `u64::MAX` record ends the walk without being judged | C13 (second case) |
| 21 | budget removed | C12 |
| 22 | windows with a late hit not charged | C12 (second form) |
| 23 | plausibility test removed | C10 (b) |
| 24 | plausibility upper bound divides by more than 24 | C8 M2 with 0-byte payloads (a real witness must still refuse) |
| 25 | plausibility lower bound divides by less than `F` | C8 M2 with `max_record_size` payloads |
| 26 | salvage reported as `TruncatedAt` | C1 |
| 27 | zeroing after the cut limited to a window | C1 (tail from the image) |
| 28 | active segment not synced after the cut | C5; C4 on LazyFS |
| 29 | the request's floor ignored when the request has no effect | C16 |
| 30 | `n` always 0 (an older evidence file is replaced) | C15 |
| 31 | counter not reset by `commit` | B1 |
| 32 | index is 0-based | B1 |
| 33 | counter incremented by a failed `append` | B1 |
| 34 | index restarts in the part of a batch that lands in the next segment | B2, B4 |
| 35 | saturation at 65534 instead of 65535, or wrap to 0 | B3 |
| 36 | default `open` consults the index (any behaviour change without a request) | B5, the unedited differential cases |

Re-run Q1's rows that touch the floor check and the write phase, and kickoff N's and P's rows
that touch the zero write, and list each as in Q1.

---

## Fuzz clock (designer ruling, to confirm at merge)

- F2 `decode`: carries over (the decoder is byte-identical; show the diff of `record::decode`
  is empty).
- F3 `structure`: resets to this PR's merge commit (its generators change, and it reaches the
  new arm). Corpus regrow and `cmin`.
- F1 `recovery`: resets to this PR's merge commit (a new classification arm that it now
  drives). Corpus regrow and `cmin`.
- F4 `model`: resets to this PR's merge commit (a new op). Corpus regrow and `cmin`.
- Do not edit the baseline defaults in `.github/workflows/fuzz-gate.yml`; the designer moves
  them after the merge. Because the merge waits on the owner, say in the PR that no fuzz hours
  count toward §14.13 for F1, F3 and F4 until it happens.

## Docs

- Spec `docs/wal_design_v7.md`:
  - the **v7.3 changelog entry** gains this change, marked "format extension, awaiting the
    owner's confirmation" until it is merged;
  - §4 D5 (one sentence: the opt-in exception and its conditions) and §4's non-guarantees (the
    index is not atomicity: no logic may treat a batch as indivisible);
  - §5.3 (`batch_index`; `rflags` still reserved; compatibility in both directions);
  - §6 (API); §7.1 (the counter); §8.1 (the write-phase order with the evidence step);
  - §8.2 step 5 (the salvage branch and the coverage scan, normative, with the constants);
  - §8.2.1 (the evidence step precedes the zero write); §8.4 (the two file names);
  - §10 and §12 (two errors, neither poisons);
  - §14.4, §14.5, §14.9, §14.12 (rows for D5, D9, D10, D11, D12);
  - §15.6 (evidence files and backups) and §15.7 (the replica rule);
  - **§17, a new decision** recording: the options considered (design sections 5.1 to 5.3),
    what was chosen and why, the limits listed above, and that **the format extension awaits
    the owner's confirmation and this change is not merged before it**. Record the open items
    of "Decisions to confirm" there as open.
- Book: the recovery chapter (the operator procedure, with the floor), the on-disk format
  page, the external-access page (replicas, backups). `README.md`. `src/lib.rs` docs.
- `docs/research/crash_consistency_audit.md` §4: F3 status, with the PR number.

## Gates before the PR

`cargo test` and `--features fuzzing`; clippy `--all-targets -D warnings` (both); fmt; MSRV 1.85
check (both); `cargo bench --no-run`; the `throughput` and `recovery` benches before and after;
`cargo +nightly fuzz build` and the four smoke runs at the CI counts, after the regrow;
`-p open-wal-replica` and `-p open-wal-replica-harness`; `scripts/replica/poisoned-primary.sh
run`; the three `strace` scripts and kickoff P's script; `scripts/m8/fsync-fault.sh` (it runs
the two `fsync_fault_gate.rs` comparisons this PR edits); `scripts/lazyfs-gate.sh all` and
`scripts/lazyfs-torn.sh run` (every case against the manifest); Miri on the codec subset;
`mdbook build` if installed; `shellcheck`; `actionlint`.

## The PR description must state

- First line: that the PR extends the on-disk format and must not be merged before the owner
  confirms; and what it is stacked on.
- Per part: what changed in `src/`; the authorized edits made, file by file, and that nothing
  else under `tests/`, `benches/`, `crates/` or `fuzz/` changed except new files.
- The tests added and the mutation table with the observed failure message of each row.
- Bench medians before and after; the cost of the coverage scan on a full 128 MiB segment
  (one measurement, cache state named).
- The LazyFS counts, case by case, against the manifest.
- The limits list above, copied, so the owner reads it where the decision is made.
- The text proposed for the root `CLAUDE.md` (not edited by you).
- Anything in this file that turned out wrong.
- **A plain list headed "Not run"**, with the reason for each item. Real hardware, ext4 or XFS
  under a block-level fault, and macOS belong there unless a named CI job covered them.

## Decisions to confirm (designer or owner)

1. **Owner:** the format extension itself (two reserved bytes get a meaning; `format_version`
   stays 1).
2. The plausibility test in the coverage scan is the critic's addition to the accepted design
   (design section 11, finding 4). Striking it brings back the false refusal of C10 (b).
3. A stored request applies again to later damage at the same coordinates. This file documents
   it and adds no guard. Options are in design section 11.4.
4. The budget of 8 and the 16-bit saturating index (design decisions 10 and 11).
5. Evidence: a retry writes a new file each time; there is no reuse and no size cap.
6. The fuzz-clock ruling above, and F4 gaining an op in this PR.

## Designer rulings (2026-12-25)

The critic's open decisions are settled as this contract is written: the §8.4 rename is deferred behind the floor check; the LSN plausibility test stays; the stored-request hazard is documented only; the fuzz-clock rulings stand as proposed; the default classification is unchanged (the embedded-frame `TornMidLog` side finding is recorded separately and is not part of this work); the scan budget of 8 and the 16-bit index stand.
