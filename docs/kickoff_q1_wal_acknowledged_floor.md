**STATUS: DRAFT (2026-12-25). Written and critiqued once by an independent agent (design critique: `docs/research/f3_recovery_mode_design.md` section 11; 3 blockers and 7 majors in the design, all folded in). NOT dispatched: waits on kickoff P's merge and on the designer's answers to "Decisions to confirm" at the end.**

# Kickoff Q1: `open-wal`: `OpenOptions::acknowledged_floor` (audit F3, Part A)

You are adding one open-time option to the root crate `open-wal`. Copy this file into your branch
(it is on `claude/epic-hopper-2jb32q`, not on `main`).

**Base on `main` after kickoff P (`docs/kickoff_p_wal_f1_cache_drop_at_open.md`, the
`posix_fadvise(DONTNEED)` at the start of a recovering `open`) has merged.** If P is not on
`main` when you start, stop and report. Branch: `claude/wal-acknowledged-floor`. One PR. Do not
merge it. The designer merges it.

This PR changes no on-disk byte. Kickoff Q2 (batch index and salvage) is a separate PR stacked
on this one; build nothing of it here.

Read first: `CLAUDE.md` (root), spec `docs/wal_design_v7.md` §4, §6, §8.1, §8.2, §8.2.1, §8.4,
§8.4.1, §10, §12, and `docs/research/f3_recovery_mode_design.md` sections 2.3, 5.4, 7.1 and 11.
Where the design file and this file differ, this file wins.

## Why

Recovery can end below a record that was acknowledged: a zeroed block inside acknowledged data
longer than the scan bound is truncated as a torn tail, and one that starts on a record
boundary is cleared as stale bytes (design section 2.3, run). The WAL cannot know what was
acknowledged. The caller often does (a replica's durable LSN, a snapshot LSN, a downstream
cursor). Today the caller can compare only after `open` has already zeroed the tail. With a
floor, `open` compares first and writes nothing if the log ends below it.

## Rules for this PR

- Run the whole suite green on the unmodified base before the first edit, and say so in the PR.
- Never weaken a test. Edits to existing test files are allowed only where this file says so.
- No change to classification: for every directory content, an `open` without a floor returns
  the same result and leaves the same bytes as on the base.
- No change to `append`, `commit`, roll, `checkpoint`, `record::decode`, the reader, the sentinel
  rule, the on-disk format, kickoff P's `fadvise` calls and their place, the counts of §8.1
  step 5's syncs, or §8.4.1.
- No version bump, no new dependency, `crates/` untouched.
- **Do not edit the root `CLAUDE.md`** (neither the rules nor the "Project status" ledger). Put
  the text you would add in the PR description; the designer edits that file.
- If anything here contradicts the code or the spec, stop and report; do not pick an
  interpretation.
- Every mutation row below is applied, observed failing on the named test, and reverted. Save
  the patches as `docs/mutation-rows/seed/m_q1.py` (same shape as `m_o.py`) and add the index
  row in `docs/mutation-rows/README.md`. If the issue #58 manifest format is on the base, add
  the rows in that format too.

## API

```rust
impl<O: DurabilityObserver> OpenOptions<O> {
    /// The highest LSN the caller knows was acknowledged: returned by `commit`, reported as
    /// `durable_lsn` by an earlier `open`, or passed to `DurabilityObserver::on_durable`.
    /// `Lsn(0)` (the default) means no floor.
    pub fn acknowledged_floor(self, lsn: Lsn) -> Self;
}

// WalError (already #[non_exhaustive]).
BelowAcknowledgedFloor {
    floor: Lsn,
    /// The `durable_lsn` this `open` would have reported.
    recovered: Lsn,
    /// The tail state this `open` would have reported. Nothing was cleared or truncated.
    tail_state: TailState,
}
```

- The option is kept by `.observer(..)` and `.seed(..)` in any order. Calling it twice keeps
  the last value.
- `Wal::open` and `Wal::open_with` pass no floor and behave as on the base.
- `BelowAcknowledgedFloor` is returned by `open` only. No handle exists, nothing is poisoned,
  the lock is released.
- `Display`: one line naming both LSNs.

## Normative order of checks in `open`

`floor` is the option's value; "floor set" means `floor > Lsn(0)`. `k` is the `durable_lsn`
this `open` would report.

1. Config and seed validation (`InvalidConfig`), as today.
2. **Pre-check.** If the floor is set, `seed - 1 < floor`, and `std::fs::metadata(dir)` fails
   with `NotFound`: return `BelowAcknowledgedFloor { floor, recovered: seed - 1, tail_state:
   Clean }`. Nothing is created. Any other `metadata` result: continue.
3. Directory creation (§8.4.1), `LOCK`, `flock` (`Locked`), as today.
4. **Read phase.** Discovery and sort; the §8.4 examination of the highest file, **decision
   only** (it returns "set this file aside" and drops the base, and does not rename); then, if
   segments remain, for each segment: open, kickoff P's `fadvise`, header, continuity, and the
   record scan with classification, including the §8.2 step 1 verify read of the active
   segment. Every error found here is returned as on the base and takes precedence over the
   floor.
5. **Floor check.** Cold start (no segment remains): `k = seed - 1`. Otherwise `k` is the active
   segment's last valid LSN. If `k < floor`: return `BelowAcknowledgedFloor { floor, recovered:
   k, tail_state }` with the tail state step 4 computed (`Clean` on a cold start).
6. **Write phase**, in the base's order: the §8.4 rename and its directory fsync (if step 4
   decided one); then either the cold start (segment creation, directory fsync) or the zero
   write over `[write_offset, segment_size)` of the active segment followed by §8.1 step 5;
   then §8.4.1's parent fsync.

Consequences to state in the spec:

- A refused `open` has issued no `mkdir`, no rename, no unlink, no `pwrite`, no `fdatasync`,
  no `fsync`. It may have created `LOCK` in an existing directory and called `fadvise`.
- **The F2 zeroing has not happened** when the floor check fails.
- The floor is compared with `durable_lsn` only. A floor below `oldest_lsn` passes.
- An `open` that fails in the read phase no longer renames an incomplete highest file first.
  This is the one behaviour change without a floor; it is visible only when `open` returns an
  error. Pin it (Q1-4).
- `acknowledged_floor(Lsn(u64::MAX))` is a dry run unless the log ends at `u64::MAX`.

## What must move in `src/`

Read against `f190a8a`; re-read against your base.

- `src/recovery.rs`: `clean_end`, `classify` and `at_capacity_invalid` each call
  `segment::zero_to_eof` before they return. In all three the range starts at the returned
  `write_offset`. Split: a read-only function that returns the `SegmentRecovery`, and the
  existing `recover_segment` kept as "that function, then zero if `is_active`", so that its
  unit tests and the `fuzzing` accessor in `src/lib.rs` stay unedited and byte-identical.
- `src/wal.rs`: `discard_incomplete_highest` returns its decision; `recover_all` uses the
  read-only function, checks the floor after its loop, then performs the pending rename and
  directory fsync, then `zero_to_eof` on the active segment, then `sync_recovered_log`. The
  cold-start arm checks the floor, then performs the pending rename, then `cold_start`.
- `src/options.rs`, `src/error.rs`, `src/lib.rs` (docs and re-export only).

The critic prototyped exactly this on `f190a8a` (without kickoff P): the root suite passed
unedited and the three `strace` scripts passed unedited, including the discard case. Do not
copy the prototype; it is described so that you know the split is small.

## Authorized edits to existing files outside `src/` (nothing else)

- `scripts/m8/open-sync-presence.sh`: add `mkdir,mkdirat` to the trace and the new cases of
  Q1-7. No existing case or assertion is removed or loosened.
- `src/bin/power_pull_workload.rs`: one optional environment variable that passes a floor to
  `open` (the script's workload). Default behaviour unchanged.
- `fuzz/fuzz_targets/recovery.rs`: a fuzzer-chosen floor and the two assertions of Q1-9.
- The mechanical addition of a `BelowAcknowledgedFloor { .. }` arm where a `match` on
  `WalError` without a wildcard stops compiling. List each site in the PR.
- `book/`, `README.md`, the spec.

No edit to any file under `tests/` is expected. If one seems needed, stop and report.

## Tests

New file `tests/acknowledged_floor.rs` unless stated. Segment size at least `4 x 64 KiB` wherever
a tail is checked, because `first_nonzero` and `zero_to_eof` work in 64 KiB chunks.

- **Q1-1, the table.** States: clean tail; torn tail (last record damaged, garbage left);
  stale bytes after a clean end with the first stale byte in the last chunk; an empty active
  segment after a roll (`k = base - 1`); three segments; a log that ends at `u64::MAX`; a
  checkpointed log with the floor below `oldest_lsn`. For each, floors `k - 1` (where it
  exists), `k`, `k + 1`. Assert: `Ok` exactly when `floor <= k`; on `Ok` the report and every
  file's bytes equal those of a no-floor `open` on an identical copy; on `Err` the three fields,
  with `tail_state` equal to what the no-floor `open` on a copy reports.
- **Q1-2, a refusal leaves no trace.** For the torn-tail and stale-bytes states: hash every
  file and take the directory listing before and after the refused `open`; they are equal.
  Then a no-floor `open` on the same directory succeeds and reports what the copy reported.
  (These two states have non-zero bytes in the range the zero write covers, so a premature
  zero write changes the hash. A clean tail cannot show it; Q1-7 covers that.)
- **Q1-3, cold start.** Missing directory with a floor: refused, the directory does not exist
  afterwards, and neither does a missing parent. Existing empty directory: refused, the listing
  is exactly `LOCK`. `seed = floor + 1`: `Ok`, cold start. `seed = floor`: refused. A directory
  holding only a size-0 `…0001.wal`: refused, the file keeps its name; the next no-floor `open`
  renames it and cold-starts.
- **Q1-4, the deferred rename.** (a) A log with an incomplete highest file and a floor above
  `k`: refused, listing unchanged. (b) The same with a floor at `k`: `Ok`, the file is renamed
  to `.discarded`. (c) No floor, a sealed segment with a corrupt record, and an incomplete
  highest file: `Corruption`, and the incomplete file keeps its name.
- **Q1-5, precedence.** With `acknowledged_floor(Lsn(u64::MAX))`: a `TornMidLog` state, a
  sealed-segment `Corruption`, a `BadSegmentHeader`, a `ContiguityViolation`, a held lock
  (`Locked`) and an invalid config each return what they return without the floor.
- **Q1-6, dry run.** For each state of Q1-1: `acknowledged_floor(Lsn(u64::MAX))` returns
  `recovered` and `tail_state`; the bytes are unchanged; a no-floor `open` right after reports
  the same two values.
- **Q1-7, system calls** (`scripts/m8/open-sync-presence.sh`, new cases; a missing `strace` is
  a failure). `floor-refused-clean`, `floor-refused-torn`, `floor-refused-discard`: the traced
  `open` issues no `pwrite64`, `fdatasync`, `fsync`, rename, unlink or `mkdir`. 
  `floor-refused-missing-dir`: the same, and no `openat` with `O_CREAT`. `floor-pass`: the same
  counts and the same order of write-class calls as the existing no-floor case of that state.
- **Q1-8, property** (`proptest`, honours `PROPTEST_CASES`). A random log (commits, rolls, an
  optional checkpoint), one random tail damage of the kinds the default accepts (none, a torn
  last record, stale bytes), a random floor in `0..=k + 2`. Assert G-floor: `Ok` implies
  `durable_lsn >= floor` and equality with the no-floor result on a copy; an error implies
  `floor > k` and an unchanged directory. Count the refused cases and fail below a minimum.
- **Q1-9, fuzz** (F1 `recovery`): the target passes a fuzzer-chosen floor (zero in most inputs)
  and asserts: `Ok` implies `durable_lsn >= floor`; `BelowAcknowledgedFloor` implies that the
  hash of the directory's files is unchanged. Regrow and `cmin` the corpus as
  `fuzz/README.md` prescribes, and record it in the regrow log.
- **Q1-10, the lock.** After a refusal an immediate `open` of the same directory in the same
  process succeeds.
- **Q1-11, book mirror** (`tests/book_examples_q1.rs`): the snippet the book shows.
- Unedited and passing: the whole root suite, `tests/zero_alloc*.rs`, the differential test,
  both replica crates, `scripts/m8/fsync-fault.sh`, the LazyFS gate and torn scripts, kickoff
  P's tests and script.

## Mutation rows

| Mutation | Must fail |
|---|---|
| floor check removed on the recovery arm | Q1-1 |
| floor check removed on the cold-start arm | Q1-3 |
| comparison `k <= floor` | Q1-1 (floor `k`) |
| comparison `k + 1 < floor` | Q1-1 (floor `k + 1`) |
| cold start compares `seed` instead of `seed - 1` | Q1-3 (`seed = floor`) |
| pre-check ignores the seed (any floor refuses a missing directory) | Q1-3 (`seed = floor + 1`) |
| pre-check removed | Q1-3 (the directory exists afterwards), Q1-7 `floor-refused-missing-dir` |
| zero write before the floor check (`recover_all` calls the writing `recover_segment`) | Q1-2; Q1-7 `floor-refused-clean` |
| §8.1 step 5 before the floor check | Q1-7 (all refused cases) |
| §8.4 rename before the floor check | Q1-3 (size-0 file), Q1-4 (a), Q1-7 `floor-refused-discard` |
| §8.4 rename before the read phase (the base's place) | Q1-4 (c) |
| pending rename never applied on the recovery arm | Q1-4 (b) and the existing F10 tests in `wal.rs` |
| pending rename never applied on the cold-start arm | Q1-3 (last case) and `wal::tests::v7_crash_after_create_before_fallocate_recovers` |
| zero write dropped from the write phase | `tests/stale_tail.rs`, the script's `pwrite64` counts |
| zero write starts at `write_offset + 8` | the kickoff N row for that mutation, re-run |
| zero write applied to every segment | `tests/stale_tail.rs::n3f_sealed_segment_with_nonzero_bytes_beyond_its_clean_end_is_not_written` |
| `tail_state` in the error is always `Clean` | Q1-1, Q1-6 |
| `recovered` in the error is the floor | Q1-1 |
| floor returned in place of a read-phase error | Q1-5 |
| `.observer(..)` drops the floor | a unit test in `src/options.rs` (add it) |

Also re-run the rows of `m_k.py`, `m_n.py`, `m_o.py` (F10 rows) and kickoff P's rows that touch
`recover_all`, `recover_segment` or `discard_incomplete_highest`. Their patches substitute
literal text and may no longer apply: re-express those, and list each as "re-run, still caught",
"re-expressed, still caught" or "no longer applies, because …".

## Fuzz clock (designer ruling, to confirm at merge)

Classification and the decoder are unchanged. The place of recovery's writes changes for every
`open`, and F1 `recovery` drives `Wal::open`: **F1 resets to this PR's merge commit.** F2
`decode`, F3 `structure` and F4 `model` carry over. Do not edit the baseline defaults in
`.github/workflows/fuzz-gate.yml`; the designer moves `baseline_recovery` after the merge.

## Docs

- Spec `docs/wal_design_v7.md`: a **v7.3 changelog entry** (this PR is its first part; say that
  the batch index and the salvage are a later, separate change); §6 (the option and the
  error); §8.1 (the read phase, the floor check and the write phase as numbered steps, with
  the consequences listed above); §8.2.1 (the zero write is issued by `open` after the floor
  check, still unsynced until step 5); §8.4 (the rename is deferred; a failed `open` leaves the
  file); §10 and §12 (`BelowAcknowledgedFloor`: not a poison condition, no handle); §14.1,
  §14.4, §14.12 (rows for D3 and D5 cite Q1-1 and Q1-2 as a caller-side guard, not as a WAL
  guarantee); §15.6 (a deliberate restore of an older copy needs the floor lowered); §15.7
  (for a primary with replicas the floor should be at least every replica's durable LSN).
- State plainly in §6 and the book: what the floor is not (an LSN from `append` is not
  acknowledged); that the WAL cannot check the floor; that the comparison reads what `read`
  returns.
- Book: "Open-time options" and the recovery chapter. `README.md` API list. `src/lib.rs` docs.
- `docs/research/crash_consistency_audit.md` §4: F3, "floor added (Part A)", with the PR number.

## Gates before the PR

`cargo test` and `--features fuzzing`; clippy `--all-targets -D warnings` (both); fmt; MSRV 1.85
check (both); `cargo bench --no-run`; the `recovery` bench before and after (report the
medians; no change is expected); `cargo +nightly fuzz build` and the four smoke runs at the CI
counts; `-p open-wal-replica` and `-p open-wal-replica-harness`; the three `strace` scripts and
kickoff P's script; `scripts/m8/fsync-fault.sh`; `scripts/lazyfs-gate.sh all` and
`scripts/lazyfs-torn.sh run` (counts against the manifest); `mdbook build` if installed;
`shellcheck`; `actionlint`.

## The PR description must state

- What changed in `src/`, file by file, and that `git diff <base> -- tests benches crates`
  shows only new files.
- The tests added, and the mutation table with the observed failure message of each row.
- The `recovery` bench medians before and after.
- The one behaviour change without a floor (the deferred rename), in its own paragraph.
- The text proposed for the root `CLAUDE.md` (not edited by you).
- Anything in this file that turned out wrong.
- **A plain list headed "Not run"**, with the reason for each item. macOS belongs there unless
  the CI job ran: say which job and what it covers.

## Decisions to confirm (designer)

1. The §8.4 rename is deferred behind the floor check, which changes what a failed `open`
   leaves behind. Alternative: keep the rename where it is and exclude it from "writes
   nothing".
2. A missing directory with an unsatisfiable floor is refused before the directory is created.
3. F1 `recovery` gains a floor input (corpus regrow) in this PR.
4. The fuzz-clock ruling above.

## Designer rulings (2026-12-25)

The critic's open decisions are settled as this contract is written: the §8.4 rename is deferred behind the floor check; the LSN plausibility test stays; the stored-request hazard is documented only; the fuzz-clock rulings stand as proposed; the default classification is unchanged (the embedded-frame `TornMidLog` side finding is recorded separately and is not part of this work); the scan budget of 8 and the 16-bit index stand.
