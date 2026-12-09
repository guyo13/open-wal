# Kickoff O — WAL small findings (audit F5, F8, F10, F11; F7 / F9 docs; test and CI repairs)

**STATUS: DRAFT (2026-12-09). Not dispatched. Waits on one independent critique and the owner's yes to the F10 rule below.**

Base: `main` at `48b6c61` or later. Branch: `claude/wal-small-findings`. One PR. Do not merge it.

Read first: `CLAUDE.md` (root), `docs/research/crash_consistency_audit.md` (§3 "Non-SAFE cells", §4), spec `docs/wal_design_v7.md` §6, §8.1, §8.4, §8.4.1, §10, §12, §15.2.

## Rules for this PR

- Six items, each small. Build and commit them **in the order below, one commit per item**, so each can be reviewed and reverted alone.
- Run the whole suite green on unmodified `main` before the first edit, and say so in the PR.
- Never weaken a test. Edits to existing test files are allowed only where this file says so.
- No change to `append`, `commit`'s write / split / roll logic, `recover_segment`, `classify`, `record::decode`, the sentinel rule or the on-disk format. If an item seems to need one, stop and report.
- No version bump, no new dependency.
- If anything here contradicts the code or the spec, stop and report; do not pick an interpretation.
- Every mutation row below is applied, observed failing on the named test, and reverted. Save the patches as `docs/mutation-rows/seed/m_o.py` (same shape as `m_n.py`) and add the index row in `docs/mutation-rows/README.md`.

---

## Item 1 — F11: `FsyncFailed` carries the OS error

**Owner decision (2026-12-05).** Today every failed data sync becomes the unit variant `WalError::FsyncFailed` and the errno is discarded.

**Change.** `WalError::FsyncFailed(std::io::Error)`.
- Every site that maps a failed `sync_data_fully` (or any other data sync) to `FsyncFailed` passes the error through. Find them all (`grep -n FsyncFailed src/`); do not leave a site that fabricates an error.
- `Display` prints the OS error after the existing text. `Error::source()` returns it.
- Poison behaviour is unchanged: the handle is poisoned exactly where it is today, and later calls still return `Poisoned`.

**Authorized edits to existing tests:** the mechanical pattern change `WalError::FsyncFailed` ⇒ `WalError::FsyncFailed(_)` wherever it is matched (root tests, `crates/`, fuzz targets, book, book example tests). Nothing else in those files.

**Tests.**
- O1a: in `tests/fsync_fault_gate.rs` (runs under `scripts/m8/fsync-fault.sh`), every case that today expects `FsyncFailed` also asserts `raw_os_error() == Some(EIO)`. This is an added assertion, not a replacement.
- O1b: a unit test that `source()` is `Some` and `Display` contains the OS error text.

**Mutation rows.**
| Mutation | Must fail |
|---|---|
| one site builds `io::Error::other("sync")` instead of passing the error | O1a |
| `source()` returns `None` for `FsyncFailed` | O1b |

---

## Item 2 — F5: the reader stops at `durable_lsn`

**Owner decision (2026-12-05).** A `Reader` yields any CRC-valid, dense record it finds. After a failed commit (handle poisoned, `pwrite` done, sync failed, or a split batch whose later part failed) those bytes are on the file and are not durable; a reader on that handle yields them.

**Rule.** A reader never yields a record with `lsn > B`, where `B` is `Wal::durable_lsn()` at the moment the reader is created (`reader_from` and `reader_at` alike). A `Reader` borrows the `Wal`, and `commit` takes `&mut self`, so `B` cannot move during the reader's life.
- On reading a record with `lsn > B`: the stream ends (`None`); the offset is not advanced; `position()` returns `None` from then on (not resumable). This state exists only on a handle whose last commit failed.
- A reader that ends at a clean end of records behaves exactly as today, including `position()`.
- `reader_at`'s four rules and their order are unchanged.
- No allocation is added to `next` (`tests/zero_alloc.rs` and `tests/zero_alloc_position.rs` pass unedited).

**Tests** (new file `tests/reader_durable_bound.rs` for the shim-free one; the shim ones go in `tests/fsync_fault_gate.rs`).
- O2a (under the EIO shim): 3 records committed; 3 more appended; the commit's sync fails ⇒ `FsyncFailed`. On the same handle: `reader_from(Lsn(0))` yields exactly 1–3; `durable_lsn() == 3`. Before the assertion, prove from the file image that records 4–6 are on the file and CRC-valid (otherwise the test is vacuous).
- O2b (under the EIO shim): a split batch whose **second** segment's sync fails: the reader yields exactly up to the first segment's last record, and never opens a record of the second segment. Prove from the images that the second segment holds valid records.
- O2c (no shim): property or table test that on healthy handles `reader_from` yields exactly `from..=durable` across segment boundaries, and that `position()` at the end is `Some` and resumes to an empty stream. This pins "no behaviour change when nothing is above `B`".
- The replica suites (`-p open-wal-replica`, `-p open-wal-replica-harness`) pass unedited.

**Mutation rows.**
| Mutation | Must fail |
|---|---|
| bound check removed | O2a, O2b |
| bound is `B + 1` | O2a |
| bound taken from `last_lsn` (the staged watermark) instead of `durable_lsn` | O2a |
| bound applied in `reader_from` only | a `reader_at` case in O2a (add one: a genuine position taken before the failed commit) |
| stopping at the bound leaves `position()` `Some` | O2a |
| bound `B − 1` | O2c |

---

## Item 3 — F10: the incomplete highest segment is checked whole and set aside, never unlinked

**Owner decision (2026-12-05):** "scan the file; fail loudly if it holds a valid record; otherwise rename it aside instead of unlinking." Issue #71 tracks create-under-a-temporary-name as a later design.

**Today** (`Wal::discard_incomplete_highest`): when the highest-base file has a full-size but invalid header, only the **first record slot** is examined. If it holds no valid record the file is unlinked. A populated segment whose header and first record are both damaged is deleted, and `durable_lsn` silently falls back to the previous segment.

**Proposed rule (designer; differs from the owner's wording, see the note).** For the highest-base file whose 64-byte header does not validate:
1. Size 0 ⇒ incomplete create (unchanged condition).
2. Size 1–63 ⇒ fatal `BadSegmentHeader` (unchanged).
3. Size ≥ 64 ⇒ read `[64, segment_size)` once with `segment::first_nonzero`. **All zero ⇒ incomplete create. Any non-zero byte ⇒ fatal `BadSegmentHeader`.**
4. An incomplete create is **renamed** to `<name>.discarded` in the same directory (replacing an older file of that name), then the directory is fsynced. It is never unlinked. `<20 digits>.wal.discarded` is not matched by segment discovery, is never touched by recovery or `checkpoint`, and is the operator's to delete.

**Note for the owner (deviation).** The decision says "holds a valid record". Finding a valid record anywhere means a decode attempt at every 8-aligned offset; on arbitrary bytes that is up to `segment_size / 8` CRC computations of up to `max_record_size` bytes each, which is not a bounded cost for `open` (D11). "Any non-zero byte after the header" is one sequential read, and it is stricter: a real incomplete create is always all zero there, because `segment::create` writes and syncs the header before any record can be written. What it costs: on a file system that can expose stale blocks in a newly extended file (the F7 configurations, unsupported), a crashed create now fails `open` with `BadSegmentHeader` where today it is discarded. Nothing is deleted in either case.

**Tests** (extend the existing `wal.rs` discard tests; new cases, no existing assertion removed. Where an existing test asserts the file is **gone**, it now asserts the `.wal` name is gone and `.wal.discarded` exists with identical bytes: authorized edit).
- O3a: header invalid, first slot zero, a CRC-valid record at a later offset ⇒ `BadSegmentHeader`; the file is untouched (bytes identical, same name).
- O3b: header invalid, one non-zero byte in the last byte of the file ⇒ `BadSegmentHeader`.
- O3c: header invalid, rest zero ⇒ `open` succeeds on the previous segment; `<name>.wal.discarded` holds the original bytes; a second `open` is clean and does not touch the `.discarded` file.
- O3d: size-0 highest file ⇒ renamed, not unlinked.
- O3e: an older `.discarded` of the same name is replaced.
- O3f: `checkpoint` and a later roll to the same base never touch or collide with the `.discarded` file. (A roll can recreate the same base name; show it works.)
- `scripts/m8/open-sync-presence.sh` discard case: update its expectation from `unlink` to `rename` (authorized), still two directory fsyncs.
- The SIGKILL sweeps (`tests/process_crash.rs`, `tests/seeded_process_crash.rs`) pass unedited: a kill inside `segment::create` still recovers.

**Mutation rows.**
| Mutation | Must fail |
|---|---|
| only the first record slot is examined (today's rule) | O3a, O3b |
| verify read stops before the last chunk | O3b |
| unlink instead of rename | O3c, O3d |
| rename without the directory fsync | the strace discard case |
| non-zero content ⇒ rename aside instead of fatal | O3a, O3b |
| size-0 file ⇒ fatal | O3d and the SIGKILL sweeps |

---

## Item 4 — F8: macOS directory syncs use `F_FULLFSYNC`

`fsync_dir_file` calls plain `fsync`, which on macOS does not flush the drive cache. Under `cfg(target_os = "macos")` it calls `rustix::fs::fcntl_fullfsync`, the same call `sync_data_fully` uses. Linux is byte-for-byte unchanged (show `scripts/m8/*presence*.sh` unedited and passing).

**This cannot be verified in the sandbox.** It is verified by the `H4 Half A (macOS F_FULLFSYNC routing/smoke)` CI job on the PR. A directory descriptor is read-only, and whether `F_FULLFSYNC` accepts it is not established here. **If that job fails with an errno from the directory call, stop and report the errno. Do not add a fallback on your own.**

- O4: in `tests/macos_fullfsync.rs` (macOS only), a test that opens a WAL in a fresh nested directory, commits across a roll, checkpoints, and reopens: every one of those paths goes through `fsync_dir_file`.
- State in the PR that the owner-run `dtruss` proof (H4 Half B) will now show more `F_FULLFSYNC` calls, and that nobody has re-run it.
- The `EINVAL` tolerance of `fsync_parent_of` (§8.4.1) stays as it is on both platforms.

No mutation row can be observed off macOS. Say so.

---

## Item 5 — documentation: F7, F9, and the leftovers

- **F9 (owner: document only).** Spec §6 / §8 and the book: `LOCK` must never be removed, renamed or replaced while a process has the log open; network file systems whose locks are local (NFS without a lock manager) are not supported; nothing detects a replaced `LOCK`.
- **F7.** Spec and book: the zero-fill fallback (no `fallocate`) is safe only on file systems that never expose stale blocks in a newly extended file; ext2-style and `data=writeback` without `fallocate` are not supported. Add that, since item 3, a crashed create on such a file system fails `open` with `BadSegmentHeader`.
- **F10 / F11 / F5:** spec §8.4, §10, §12, §15.2 and the book state the new rules; changelog entry; `CLAUDE.md` hard-rules and status entry.
- `scripts/lazyfs-torn.sh` closing banner and `scripts/lazyfs-torn.manifest` header comment: remove the `VIOLATION(F2)` wording that no longer describes any case (the verdict keyword itself stays supported).
- `docs/research/crash_consistency_audit.md` §4: mark F5, F8, F10, F11 fixed with the PR number, F7 / F9 documented.

---

## Item 6 — test and CI repairs

1. **Issue #70** (`tests/parent_dir_fsync.rs`): the test that spawns a child (`f1_bare_relative_directory_name`) moves, unchanged, to its own file `tests/parent_dir_fsync_child.rs`, so no other test in the binary holds a `LOCK` descriptor across its `fork`. Show the flake first (the `f1_pre_existing_empty_directory…` test in a loop on `main`, with a count), then the same loop after. If you cannot reproduce it on `main`, say so and still make the move.
2. **FIFO command in one `write`:** `tests/lazyfs_gate.rs`, `tests/lazyfs_v7.rs`, `tests/lazyfs_recovered_tail.rs` send `lazyfs::clear-cache` with `writeln!`, which can issue two writes; LazyFS can read between them. Replace with one `write_all(b"lazyfs::clear-cache\n")`, as `tests/lazyfs_torn.rs` already does. Run `scripts/lazyfs-gate.sh` (mount / run / unmount) and report the counts.
3. **Per-target fuzz baseline** (`.github/workflows/fuzz-gate.yml`): replace the single `format_baseline` input with one per target: `recovery` = `48b6c61`, `structure` = `d844d5f`, `decode` = `2b198e7`, `model` = `2b198e7`. The ancestry check runs for each; the evidence JSON records each target's own baseline. Update `fuzz/README.md` and spec §14.13 to match. Run `actionlint`. Nobody can run this workflow from the sandbox; say so.

---

## Gates before the PR

`cargo test` and `--features fuzzing`; clippy `--all-targets -D warnings` (both); fmt; MSRV 1.85 check (both); `cargo bench --no-run`; `cargo +nightly fuzz build` and the four smoke runs at the CI counts; `-p open-wal-replica` and `-p open-wal-replica-harness` tests; the three strace scripts; `scripts/m8/fsync-fault.sh`; `scripts/lazyfs-gate.sh` and `scripts/lazyfs-torn.sh run`; `shellcheck`; `actionlint`. List separately what was not run and why.

**Fuzz clock (designer decision):** item 3 changes which files `open` accepts, a path F1 `recovery` reaches ⇒ F1 resets again to this PR's merge commit (text only; the per-target default is updated after merge). F2, F3, F4 carry over.

## Report back

The PR description states, per item: what changed in `src/`, the tests added, the mutation table with the observed failure messages, and anything in this file that turned out wrong.
