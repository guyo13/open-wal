**STATUS: DISPATCHED 2026-12-05** (critique pass 1 folded in: 2 blockers, 4 majors).

# Kickoff N — `open-wal`: every recovering `open` clears the active segment's tail (D10 / D6, audit F2)

You are fixing audit finding F2 in the root crate `open-wal`. Copy this file into your branch
(it is on `claude/epic-hopper-2jb32q`, not on `main`). Base your branch on `main` (at or after
`cf03548`).

## The defect (reproduced: fabricated states, and LazyFS on the WAL's own writes)
Recovery accepts a clean end (an all-zero 20-byte header at offset `X` of the active segment)
without looking at `[X + 20, segment_size)`. Valid stale records can sit there:

- **F2:** an unacknowledged multi-block batch persisted without its first block.
- **F2(b):** a crash interrupted `zero_to_eof` (zeros written front to back; the back is stale).

`open` reports `durable_lsn = k` and `TailState::Clean`. The next commits write forward from `X`
and can end exactly where a stale record starts with the expected LSN. The live reader then
yields stale records, and the next recovery reports them as durable (D10, D6).

Evidence on `main`: `tests/torn_fabricated.rs` (`known_failing_f2_first_block_lost_…`,
`known_failing_f2b_crash_inside_zeroing_…`, both `#[should_panic(expected = "AUDIT-F2:")]`) and
five `VIOLATION(F2)` entries in `scripts/lazyfs-torn.manifest`. Audit:
`docs/research/crash_consistency_audit.md` (F2). Prior art: `docs/research/prior_art_f1_f2_f3.md`
(etcd zeroes beyond the tail at every write-mode open) and
`docs/research/prior_art_f9_f10_sector.md` (etcd issue #22709: that zeroing is not fsynced and
a second crash resurrects the residue; do not repeat it).

## Owner decision (2026-12-05): verify, report, then always zero
On every `open` that recovers an existing log, for the **active segment only**, with `X` the
offset where recovery ended (the clean end, or the truncation point of a torn tail):

1. **Verify (clean end only):** read `[X, segment_size)` and note whether any byte is non-zero.
2. **Zero, always:** `pwrite` zeros over `[X, segment_size)` and `fdatasync`, whether or not
   step 1 found anything, and also when the tail was torn (as today).
3. **Report:** if step 1 found a non-zero byte, `open` reports it (see "Report" below). It is
   **not** an error: `open` succeeds.

Why always zero and not "zero only if step 1 found something": the read in step 1 is served
from the page cache. After a failed sync of an earlier zeroing in the same boot, ext4 and XFS
leave clean zero pages in the cache over stale bytes on disk (audit F1; Rebello et al.,
ATC '20). A conditional zeroing would skip; an unconditional one rewrites and really syncs.
Step 1 exists only to produce the report.

Measured by the designer (Python script doing the same I/O, this sandbox's ext4 on a virtual
disk, tail = the whole segment): zero + `fdatasync` 110–135 ms at 128 MiB and 0.8–1.5 s at
1 GiB; the cold read 32–52 ms and 0.42–0.48 s. The owner accepted this cost.

## Rules
- **Active segment only.** A sealed segment is never written (D12). Stale bytes beyond a clean
  end in a sealed segment are out of scope: nothing is appended there, and the reader moves to
  the next segment at the clean end. Say so in the spec.
- **Cold start is unchanged** (a segment `open` just created is not re-zeroed).
- **To EOF**, never a bounded window. `segment_size` is the configured size; a physically
  shorter file is extended, as `zero_to_eof` does today for a truncated file.
- **One sync, the existing one (designer decision after the critique).** Recovery writes the
  zeros and does **not** sync them itself, on the clean-end path **and** on the torn-tail path
  (today `zero_to_eof` syncs). §8.1 step 5 (`sync_recovered_log`) runs after it and issues the
  only `fdatasync` on the active segment, before `durable_lsn` is reported. Reason: with two
  syncs each masks the other's mutation (the critic removed the zeroing's sync and the whole
  suite passed; kickoff K's "no sync at open" rows would likewise pass on the active segment).
  Consequences you must handle:
  - `open-sync-presence.sh`: every reopen case, torn included, has **exactly one** `fdatasync`
    on the active segment, and it comes after the last `pwrite64` on that file.
  - Re-run every row of `docs/mutation-rows/seed/m_k.py` and of the §14.4g durability-of-zeroing
    LazyFS test's mutation (zeroing not durable) and record the outcomes in the PR. Each must
    still fail the test it failed before. If one no longer fails, stop and report.
  - `recover_segment` is also called directly by unit tests and the `fuzzing` accessor; none
    of them can observe durability, so they need no sync.
- **Errors:** a failed verify read or zero write ⇒ `Io`; a failed sync ⇒ `FsyncFailed`. From
  `open`: no handle, nothing poisoned, lock released. New failure modes to state in the spec:
  an active segment that cannot be written (read-only medium) now fails `open`; a physically
  short file is extended, which can fail with `ENOSPC`.
- **Short file:** a verify read that hits physical EOF treats the missing bytes as zero.
- **After a §8.4 discard** the former sealed segment becomes the active one and is zeroed like
  any active segment (K2's discard case gains a `pwrite64` on it).
- **Memory:** the verify read uses one bounded buffer; no allocation proportional to the
  segment (D11, §8.5).
- **Determinism (D7):** a second `open` right after the first reports no stale bytes.
- **Where:** `recovery::recover_segment`'s clean-end arm (it already owns the torn-tail
  zeroing) or `wal.rs` after it; your choice. `classify`, the forward scan, the sentinel rule
  and `record::decode` do not change.
- **`fuzzing::recover_segment_classify` (`src/lib.rs`)** maps `StaleBytesCleared` to
  `SegClass::Clean`. With that, `tests/differential.rs` passes unedited (critic-run); if it
  does not for you, stop and report.
- **Accepted equivalent:** verifying and zeroing from `X + 20` instead of `X` is not
  distinguishable (those 20 bytes are the all-zero header). Build it from `X`.

## Report
`TailState` (pub, not `#[non_exhaustive]`, pre-1.0) gains one variant for "clean end, but
non-zero bytes were found beyond it and cleared":

```rust
/// The records ended cleanly, but non-zero bytes were found after the end of
/// records in the active segment and were durably zeroed (§8.2.1).
StaleBytesCleared {
    segment_base: Lsn,
    /// Offset of the end of records (where zeroing started).
    offset: u64,
    /// Offset of the first non-zero byte found.
    first_stale: u64,
},
```

- A torn tail stays `TruncatedAt` (non-zero bytes after a torn record are expected; no verify
  read is needed there).
- If you think a different shape is better (a field on `RecoveryReport`, a different name),
  propose it in the PR but build this one.
- ~~Make `TailState` `#[non_exhaustive]` in the same change, and say so in the changelog.~~ **Reversed by owner decision, 2026-12-09:** `TailState` stays an exhaustive enum (the owner prefers the compiler check and accepts a breaking release whenever a variant is added). The attribute and the catch-all arms it required were removed on the PR branch.
- **What the report means (use this wording in the spec and the book; do not write "the log
  is intact"):** non-zero bytes followed the end of records in the active segment and were
  erased. Nothing at or below the reported `durable_lsn` was removed. Three known causes:
  the storage lost or reordered writes of an unacknowledged batch; an earlier recovery's
  zeroing was interrupted; the directory was restored from a copy taken while the writer was
  running (the critic produced it in 1 of 60 hot copies on ext4). The same bytes can also
  come from a zeroed block **inside acknowledged data**: the format cannot tell these apart,
  the records after the hole are erased, and the report is the only trace. The integrator
  must compare `durable_lsn` with what it was acknowledged. Add a line to §15.6 (restore).

## Read first
1. Root `CLAUDE.md`: prime directives, D1–D12, the fsync discipline, torn-tail invalidation.
2. `docs/wal_design_v7.md` §4 (D10, D12), §6 (`RecoveryReport`, `TailState`), §8.1, §8.2,
   §8.2.1, §12, §14.4b, §14.4g, §14.12, §15.
3. `src/recovery.rs` (all), `src/segment.rs` (`zero_to_eof`, `write_zeros`, `read_record_at`),
   `src/wal.rs` (`recover_all`, `sync_recovered_log`), `src/reader.rs` (clean-end handling).
4. `tests/torn_fabricated.rs`, `tests/torn_common/mod.rs`, `tests/lazyfs_torn.rs`,
   `scripts/lazyfs-torn.sh`, `scripts/lazyfs-torn.manifest`.
5. `scripts/m8/open-sync-presence.sh`, `tests/sealed_immutability.rs`,
   `tests/recovery_resurrection.rs`, `tests/lazyfs_gate.rs` (§14.4g durability of zeroing).

## Scope
**`src/`:** `src/recovery.rs`, `src/segment.rs`, `src/wal.rs` (the `TailState` variant and, if
needed, the recovery call site), `src/lib.rs` (the `fuzzing` accessor's mapping only), doc comments. Nothing in `append`, `commit`, `roll`,
`checkpoint`, the reader, the codec or the on-disk format. No new dependency, no version bump,
`crates/` `src/` untouched.

**Run the whole suite on unmodified `main` first and record the result.**

**Existing tests and scripts you may edit, and only as stated:**
- `tests/torn_fabricated.rs`: remove `#[should_panic]` from the two F2 pins and rename them
  (drop `known_failing_`). Their bodies and `enforce` stay. They must now pass.
- `scripts/lazyfs-torn.manifest`: the five `VIOLATION(F2)` entries become `PASS`. Nothing else.
  If any of the five does not become `PASS`, stop and report; do not write another verdict.
- `scripts/m8/open-sync-presence.sh`: reopen cases now see `pwrite64` on the active segment
  and exactly one `fdatasync` on it (torn case: two ⇒ one). Its `PWRITE` regex records the path
  only: extend it to capture offset and length. Keep every existing assertion about sealed
  segments (no `pwrite64`, exactly one `fdatasync` each).
- `tests/book_examples.rs` (line ~165) and `book/src/recovery.md` (line ~52): an exhaustive
  `match` on `TailState` no longer compiles. Add the `StaleBytesCleared` arm (no wildcard:
  the enum is exhaustive, owner decision 2026-12-09); keep book and test in step.
- `fuzz/fuzz_targets/structure.rs` (two exhaustive matches): add the arm. F3 builds a valid
  dense segment plus one localized mutation, so the new variant must not occur: make it an
  oracle failure (the critic ran 8,000 runs with a panic there, none hit). If you find a
  mutation that legitimately produces it, stop and report.
- `fuzz/fuzz_targets/recovery.rs`: the secondary single-file probe opens the file read-only,
  so every active clean end would now return `Io` and the probe would lose that path. Open it
  read-write.
- `src/recovery.rs::clean_run_recovers_all_records_without_zeroing`: rename only (its
  assertions do not encode "no write"). Any other unit test whose assertion encodes "a clean
  reopen writes nothing": adjust to the new rule and list it in the PR with before and after.
- Any other existing test, bench, bin or fuzz target that fails: stop and report its name and
  failure before editing it.

## Tests (each must be shown to fail under its mutation)
- **N1, the pins:** the two former `known_failing_f2*` tests pass. On unmodified `main` they
  panic with `AUDIT-F2:` (record that run).
- **N2, LazyFS torn script:** `scripts/lazyfs-torn.sh run`, 10 of 10 against the edited
  manifest. If LazyFS does not build for you, say so; CI runs it.
- **N3, report:** fabricated states, each with a reopen that reports `Clean`. Pin the
  configuration so the bounded-window mutants cannot pass: `segment_size ≥ 4 × 64 KiB`,
  `max_record_size ≤ 1024`, and the stale bytes of (a) in a later 64 KiB chunk at an offset
  that is not chunk-aligned (with 256 KiB / 1024 the critic's bounded-zero, first-chunk-zero
  and bounded-verify mutants all failed):
  (a) clean end at `X`, one CRC-valid stale record far beyond the forward-scan bound ⇒
  `StaleBytesCleared { offset: X, first_stale }` with the exact `first_stale`, and the image is
  zero over `[X, segment_size)`;
  (b) a single non-zero byte in the last byte of the segment ⇒ reported, cleared;
  (c) an all-zero tail ⇒ `Clean`;
  (d) an empty active segment (adopted, no record) with stale bytes ⇒ reported, cleared,
  `durable_lsn = base − 1`;
  (e) a torn tail with stale bytes beyond ⇒ `TruncatedAt`, image zero from the truncation point;
  (f) a sealed segment that holds **non-zero** bytes beyond its clean end ⇒ the sealed file's
  bytes are unchanged (compare the whole file before and after `open`). With an all-zero tail
  this case cannot fail;
  (g) a clean end after a `u64::MAX` record with stale bytes beyond ⇒ state the expected result
  from §8.2 step 7 and pin it;
  (h) restore shape: a copy of a log whose active segment has a zero hole at a record boundary
  followed by valid records ⇒ `StaleBytesCleared`, `durable_lsn` = last record before the hole.
- **N4, the zeroing is unconditional (strace):** in `open-sync-presence.sh`, a reopen of a log
  whose tail is already zero issues `pwrite64` calls on the active segment covering
  `[X, segment_size)` (assert the first offset and that the last write ends at `segment_size`),
  followed by exactly one `fdatasync` on it, before `open` returns. No `pwrite64` on any sealed segment.
  The cold-start case issues none beyond what it issues today.
- **N5, durability of the zeroing on the clean-end path (LazyFS):** a new case in
  `tests/lazyfs_torn.rs` + manifest (`PASS`): build the F2 state, `open` (reports
  `StaleBytesCleared`), drop the handle, `clear-cache`, read the image from the backing
  directory: zero over `[X, segment_size)`. Then reopen ⇒ `Clean`.
- **N6, end to end:** in the F2 state, `open`, then commit one record at a time until the
  segment rolls; the reader yields exactly the committed records; reopen ⇒ `durable_lsn` is the
  last committed LSN. (The pins already do most of this; add only what they lack.)
- **N7, model and property suites unchanged:** `tests/model_oracle.rs`, the proptests, the
  SIGKILL matrices and `tests/sealed_immutability.rs` pass without edits.
- **Not covered, say so in the PR:** the page-cache / disk divergence that motivates "always"
  (no tool here models pages marked clean after a failed sync). N4 is a presence guard for it,
  not a behavioural test.

**Mutation table (apply, observe, revert; patches in `docs/mutation-rows/seed/m_n.py` in the
style of `m_l.py`, plus the README index row):**

| Mutation | Must fail |
|---|---|
| zero only when the verify read found a non-zero byte | N4 only (expected to pass N1–N3, N5, N6: report) |
| no zeroing on the clean-end path (today's code) | N1, N2, N3 |
| zero a bounded window (`X .. X + scan_bound`) instead of to EOF | N1, N3 (a) and (b) |
| §8.1 step 5 does not sync the active segment | N5, N4, kickoff K's K1a / K1b, §14.4g durability of zeroing |
| verify read covers only a bounded window | N3 (a) or (b) (report missing) |
| verify read starts at `X + 20` and zeroing starts at `X + 20` | none (accepted equivalent) |
| report raised for an all-zero tail | N3 (c), and existing tests asserting `Clean` |
| report never raised | N3 (a), (b), (d) |
| clean-end zeroing also applied to sealed segments | N3 (f), N4 (`tests/sealed_immutability.rs` does not catch it: zeros over zeros) |
| zeroing skipped when the active segment holds no record | N3 (d) |
| `first_stale` reports the chunk start, not the byte | N3 (a) |
| zeroing starts before `X` (for example at `X − 8`) | any round-trip test: name the first |
| cold start also zeroes | N4 cold-start case |

## Cost (measure before and after, report in the PR)
- `Wal::open` on a one-segment log with the tail nearly the whole segment, at `segment_size`
  = 128 MiB and = 1 GiB (the owner asked for 1 GiB). Add these as bench cases or a one-off
  measured script; say which. Report cold and warm cache if you can drop caches.
- The existing `recovery` bench, wall time of `cargo test`, `cargo test -p open-wal-replica`,
  `-p open-wal-replica-harness`, and the fuzz smoke for `recovery`, `structure` and `model` at
  the CI run counts. Tests and fuzz targets reopen constantly; if a suite slows by more than
  about a quarter, report which tests and their segment sizes. Do not change an existing test's
  configuration to hide it.
- Critic's prototype, this sandbox (ext4, virtual disk): `Wal::open` at 128 MiB 0.13–0.26 ms ⇒
  154–246 ms; at 1 GiB 0.15–0.7 ms ⇒ 1.27–1.65 s; `tests/single_segment.rs` (1 MiB segments)
  6.2 ⇒ 10–11.7 s; `tests/book_examples.rs` (default config) 0.01 ⇒ 1.17 s; replica suites and
  fuzz smoke within about 20 %.
- State in the spec and the book: every restart rewrites up to one segment. Unwritten extents
  become written, and snapshot, thin-provisioned or copy-on-write storage takes up to a
  full-segment delta per restart.

## Docs
- Spec: §4 D10 ("enforced by zeroing to EOF at every recovering `open`"), §6 (`TailState`),
  §8.1 (syscall sequence at `open`), §8.2 step 1 and §8.2.1 (the rule, the reason for
  "always", the sealed-segment limit), §12 (errors from `open`), §14.4b / §14.4g / §14.12
  (rows now covered by the pins and the manifest; F2 no longer listed as a violation), §17 (a
  decision record: the three variants, the measured costs, the owner's choice), §18 (etcd,
  with issue #22709), changelog.
- Book: the recovery chapter (what `StaleBytesCleared` means for an operator: the storage lost
  or reordered writes, or a previous recovery was interrupted; the log is intact).
- Root `CLAUDE.md`: the torn-tail bullet and D10 line, and a status entry.
- `docs/research/crash_consistency_audit.md`: mark F2 fixed, with the PR number.

## Gates before you open the PR
`cargo test` (and `--features fuzzing`), `cargo clippy --all-targets -- -D warnings` (both),
`cargo fmt --check`, MSRV 1.85 check, `cargo bench --no-run`, the three strace presence
scripts, `scripts/m8/fsync-fault.sh`, `scripts/lazyfs-gate.sh all` and `scripts/lazyfs-torn.sh
run` if LazyFS builds for you (say so if it does not), `cargo test -p open-wal-replica`,
`-p open-wal-replica-harness`, the fuzz smoke ×4, `shellcheck` on edited scripts.
**Fuzz clock (designer decision):** F1 `recovery` resets to this PR's merge commit (the
commonest recovery path gains a read loop and a write); F2 `decode`, F3 `structure` and F4
`model` carry over (no classifier or decoder change). Update `fuzz-gate.yml`'s baseline for
F1 only if it is per-target; if it is one value for all targets, stop and report.

## PR
One PR against `main`. In the description: the rule, the diff summary, the list of edited
existing tests with before and after, the mutation table with the observed failure message per
row, the cost numbers, what was not run, and "not claimed". Reference D10, D6, D12. Then stop:
the designer reviews, the owner merges.

## Guardrails
- Never weaken a test to make it pass. The authorized edits either remove a pin of the defect
  or replace an assertion with the new exact rule.
- F3 (`UNDECIDED(F3:TornMidLog)`) is not part of this change. Its pin and manifest entry must
  be unchanged and still pass.
- F5 (the reader's `durable_lsn` bound) is a separate change. Do not touch the reader.
- If the spec is wrong or unclear, flag it in the PR; do not silently diverge.
- No model identifiers in commits, code or the PR.
