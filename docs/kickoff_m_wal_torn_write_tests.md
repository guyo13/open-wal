# Kickoff M — `open-wal`: torn-write tests (audit F2, F3, F4). Phase 1: tests and evidence only

You are building tests that the spec has cited since M3 and that do not exist, and using them
to find out whether two recovery defects are reachable on a real mount. **Phase 1 changes no
file under `src/` except test-only code.** Copy this file into your branch (it is on
`claude/epic-hopper-2jb32q`, not on `main`). Base your branch on `main` (at or after `8587192`).

## Background (audit `docs/research/crash_consistency_audit.md` on `claude/epic-hopper-2jb32q`; copy it too)
- **F4.** Spec §14.4b and the D2 / D4 traceability rows cite LazyFS `torn-op` and `torn-seq`
  tests. `tests/lazyfs_gate.rs` and `tests/lazyfs_v7.rs` use `clear-cache` only.
- **F2 (D10, D6).** When the scan of the active segment ends on an all-zero header, recovery
  returns `Clean` and does not look at `[offset, EOF)` (`src/recovery.rs`, the `CleanEnd` arm).
  If an unacknowledged batch persisted without its first block, or a crash interrupted
  `zero_to_eof`, valid stale records sit beyond the tail. A later commit whose frames line up
  bridges to them. Reproduced on a **fabricated** file: 1–3 committed; batch 4–13 written,
  record 4's bytes zero, 5–13 intact; `open` ⇒ `durable = 3`, `Clean`; one commit ⇒ `Ok(4)`;
  `reader_from(0)` yields 13 records; a restart reports `durable = 13`.
- **F3 (D9).** An unacknowledged batch that persisted with a **middle** block missing is
  classified `TornMidLog`, and `open` fails. Fabricated: 1 committed; batch 2–11 written; the
  4 KiB block `[4096, 8192)` lost ⇒ `TornMidLog { segment: 1, offset: 3256 }`. The format
  cannot tell this from corruption of acknowledged data.
- The audit's experiments are in `docs/research/audit_experiments.rs` (E1–E3).

**Reachability, pre-run by the critic of this kickoff (2026-12-03, LazyFS `045a0b3`, real `Wal`
through the mount, `main` at `8587192`).** All three states arise from the WAL's own writes.
Setup: 3 committed records, then an unacknowledged batch of 1024-byte frames at offset 3136,
fault armed on the FIFO between the two commits.

| Case | Fault | Result |
|---|---|---|
| F2 | `torn-op` `parts_bytes=1024,9216` `persist=2` (also `960,9280`) | `open` ⇒ `durable=3, Clean`; commit 1 ⇒ `Ok(4)`; live replay 13; reopen `durable=13` |
| F3 | `torn-op` `parts_bytes=960,4096,5184` `persist=1,3` | `open` ⇒ `TornMidLog { segment: 1, offset: 3136 }` |
| F2(b) | segment 262144, 80-record batch; `torn-op` `960,12288,68672` `persist=1,3`; remount; `torn-seq` `persist=1` armed before `open` | LazyFS dies inside `zero_to_eof` after the first 64 KiB of zeros; next `open` ⇒ `durable=3, Clean`; commit 64 ⇒ `Ok(67)`; reopen `durable=83` |

Your job is to turn these into checked-in tests, not to rediscover them. Reproduce each one
yourself; do not copy the numbers on trust (write shapes differ by kernel and libfuse).

## Read first
1. Root `CLAUDE.md`: prime directives, D1–D12.
2. `docs/wal_design_v7.md` §4, §7.3, §8.2, §8.2.1, §14.4b, §14.4g, §14.12.
3. `src/recovery.rs`, `src/segment.rs` (`create` and its zero-fill fallback, `zero_to_eof`),
   `src/wal.rs` (`commit`).
4. `tests/lazyfs_gate.rs`, `tests/lazyfs_recovered_tail.rs`, `scripts/lazyfs-gate.sh`,
   `.github/workflows/lazyfs.yml`.
5. The LazyFS README at the commit the script pins: the `[[injection]]` config section and the
   FIFO fault list.

## LazyFS facts (verified by execution or from `lazyfs/src` at the pinned commit)
**Arming.**
- **On the FIFO, never pass `occurrence`.** It is an unknown attribute there: the command is
  dropped and the log still prints `configured successfully`. FIFO forms that work:
  `lazyfs::torn-op::file=<path>::persist=1,3::parts_bytes=960,4096,5184` and
  `lazyfs::torn-seq::op=write::file=<path>::persist=1`. A FIFO fault always has occurrence 1,
  counted from the moment of arming. `occurrence` exists only in config-file `[[injection]]`.
- Prefer FIFO arming at a sync point (after setup, just before the target `commit` or `open`).
  Then the zero-fill writes of `segment::create` need not be counted.
- `file` is matched by exact string against the path **under LazyFS's root directory**
  (canonical form). A path that does not match arms nothing and reports nothing.
- One torn-op and one torn-seq per file, and effectively one fault per mount: LazyFS kills
  itself after injecting. The torn `pwrite` returns `ECONNABORTED`, later calls `ENOTCONN`; the
  mount stays in the mount table until `fusermount3 -uz`. A mount cycle takes about 0.5 s.
- Proof of injection is a `will persist` / `Going to persist the write` line plus
  `Killing LazyFS pid` in the log. `configured successfully` proves nothing.

**Counting.**
- torn-op counts every write to that file since arming (or since mount, for config arming).
  `fdatasync` does not reset it.
- torn-seq counts **groups**: a run of at least two writes to the file between fsyncs. A single
  write followed by a sync is not a group. It kills at the largest `persist` index; later
  writes of the run never arrive. `persist` must be ascending.
- `parts=N` puts the remainder bytes on the last persisted part. Use `parts_bytes`, and it must
  sum to the request's actual size or LazyFS logs `Could not inject` and the occurrence is spent.
- Unsynced data in other files, and earlier unsynced writes to the same file, are dropped.

**Write shapes are not what the WAL issued.**
- The FUSE request size is 1 MiB on the critic's mount (128 KiB with older libfuse). Do not
  hard-code it.
- The kernel also splits a write at the first page boundary when the first page touched is not
  up to date: a 10240-byte `pwrite` at 3136 from a fresh process arrived as 960 + 9280; the same
  write from the process that had just zero-filled the file arrived as one request.
- Therefore: use a torn-specific config with `log_all_operations=true` (leave the existing
  config untouched). For every case do a fault-free dry run of the same sequence in the same
  process layout, read the `lfs_write(size=,off=)` lines, and derive `parts_bytes` / `persist`
  from them. If the faulted run's write shape differs from the dry run, the case is
  INCONCLUSIVE.
- Part boundaries must fall on absolute 4096-byte file offsets (or 512; say which). Report any
  case that fails only with finer tears.
- LazyFS has no `fallocate`, so every byte of a segment is a previously written, synced block.

## Deliverables

### M1. Harness
A new script `scripts/lazyfs-torn.sh` and **new test files** (the existing `run` executes every
ignored test of the three existing LazyFS files on one long-lived mount; leave it byte-for-byte
alone). Per case: mount, set up, arm on the FIFO, run the faulted step, detect that LazyFS
died, `fusermount3 -uz`, remount on the same root with no fault, verify. Kill your own LazyFS
by pid; do not use `pkill -x lazyfs` (`cmd_unmount` does, and it kills every LazyFS on the
machine). Acknowledgements go to a ledger outside the mount, written after each `commit`
returns.

Each case prints exactly one line:
`TORN-VERDICT <case> PASS|VIOLATION(F2)|UNDECIDED(F3)|INCONCLUSIVE <detail>`.
The script compares all lines against a checked-in manifest (case ⇒ expected verdict) and
fails on any mismatch, any missing line and any INCONCLUSIVE. So a case expected to show F2
turns the job red the day it stops showing it.

Anti-vacuity, for every case, else INCONCLUSIVE:
- the injection proof lines above;
- **the intended on-disk state is asserted from a dump before recovery runs:** which header is
  zero or torn, and where the first CRC-valid stale record sits relative to `write_offset` and
  to `scan_bound`. "Differs from a fault-free run" is not enough: a hole that starts on a
  record boundary is F2's state, one that starts inside a record is F3's, and one longer than
  the scan bound is a correct truncation.

### M2. `torn-op` cases (spec §14.4b, D4 / D10)
One batch arriving as one request (or with the page-boundary split accounted for):
- a prefix persists (plain torn tail): expected PASS;
- everything but the first part persists, the lost part starting on a record boundary
  (**F2**): expected VIOLATION(F2);
- first and last parts persist, the lost part starting inside a record and the next intact
  record within the scan bound (**F3**): expected UNDECIDED(F3);
- the same hole longer than the scan bound: expected PASS (truncation);
- one variant where the torn commit follows a recovery in a new process. On LazyFS this
  differs from the cases above only in write shape; say so.

### M3. `torn-seq` cases (D2 / D4)
- A batch larger than three times the measured request size (so `segment_size` well above
  that), with `persist` giving: a prefix (PASS); all but the first request; first and last only.
  State and assert the intended state for the last two as in M1.
- **F2(b), tearing the zeroing:** a tail holding stale valid records beyond the scan bound
  (needs a prior torn fault and a remount), more than 64 KiB from the tail to EOF, torn-seq
  `persist=1` armed just before `open`: expected VIOLATION(F2).

### M4. What each case asserts
1. `open` succeeds (D9). For F3 cases this is not asserted: see below.
2. `durable_lsn` ≥ the ledger's last `Ok` (D1, D3) and ≤ the last LSN the workload appended.
3. Replay is dense, in order, byte-identical to what was appended under each LSN (D2, D6).
4. **No resurrection (D10).** Precondition, from the dump: a CRC-valid stale record exists
   beyond `write_offset`; if not, the case is INCONCLUSIVE for D10. Then commit new records
   **one at a time** (same framed size, different payload). After each commit, live
   `reader_from(0)` must end at the LSN just committed; then reopen, and `durable_lsn` must
   equal it. Continue until the write offset has passed the end of the old torn batch. (A new
   batch as long as the torn one overwrites every stale record and passes on the buggy build.)
   The expected payload per LSN is: the old payload up to the recovering `open`'s
   `durable_lsn`, the new payload above it.
5. A second reopen reports the same state (D7).

A violation of step 4 is reported as `VIOLATION(F2)` with the LSN at which the reader or
`durable_lsn` ran ahead. Do not adjust an assertion so that a case passes.

**F3 cases are characterization only.** Spec §8.2 step 5 mandates `TornMidLog` for an invalid
record followed by a valid continuation within the bound (D5); the audit says that fails D9
when the batch was never acknowledged. Which one gives is an owner decision. Assert that the
state was reached and that nothing acknowledged was lost on disk, and report the observed
result (`TornMidLog { offset }` today) as `UNDECIDED(F3)`. No pass or fail claim.

### M5. Fabricated-state unit tests (no FUSE; run per PR)
Deterministic tests on fabricated segment files with M4's assertions (the audit's E1–E3 mostly
print; write real assertions, and give E3 a bridging step):
- F2: `#[should_panic(expected = "AUDIT-F2:")]` on a test named `known_failing_f2_…`, with
  the spec's assertion intact and that tag only in its message. It runs per PR, stays green
  while the defect exists, and goes red on a fix or on any other panic. Say this plainly in
  the test's doc comment and in the spec row.
- F2(b): the same, with a segment above 128 KiB and a 64 KiB zeroed prefix (`zero_to_eof`
  writes 64 KiB chunks, so that is what a process crash leaves).
- F3: a test that asserts the state and pins nothing about the verdict beyond "no panic, no
  record surfaced that was not appended"; it prints the observed classification.

### M6. Report (in the PR description and as `docs/research/torn_write_reachability.md`)
Per case: the armed fault, the dry-run and faulted write shapes, the non-zero ranges left, the
verdict line. Then:
- which states need sub-page tears and which arise with 4096-aligned ones;
- what the result does and does not show about `fallocate`d space on ext4/XFS (on LazyFS
  every block is pre-written);
- what LazyFS's torn faults do not model: metadata and directory entries; unwritten extents;
  reordering or tearing across files; more than one fault per mount; a tear that does not
  coincide with the kill (no "all writes returned, sync in flight" state).

### M7. Spec and CI
- Spec §14.4b and the D2 / D4 / D10 traceability rows: which tests now exist and what each
  verdict is. A VIOLATION or UNDECIDED case is not coverage of the invariant; say so in the row.
- `lazyfs.yml`: add the new script and test files to its `paths:` lists and run the torn
  command (job timeout is 20 minutes). The runner's kernel and libfuse differ from yours; the
  dry-run rule is what keeps the cases valid there. Observe the job and say what it showed.

## Out of scope for Phase 1
Any change to `recover_segment`, `classify`, `zero_to_eof`, the reader, or the format. If a
test cannot be written without one, stop and report. Phase 2 (the F2 fix, and a decision on
F3) is a separate kickoff that the designer writes from your report, because the fix has an
open contract question: an all-zero header followed by valid records is either an
unacknowledged batch that lost its first block (zero the rest) or acknowledged data whose
header was destroyed (fatal by D5), and the bytes do not say which.

## Gates
`cargo test` (and `--features fuzzing`), clippy `-D warnings` (both), fmt, MSRV 1.85 check,
`scripts/lazyfs-gate.sh all` (the existing 7 + 4 + 4 must still pass; the script checks only the four K1 names, so read the per-test lines yourself), the new torn
command, `shellcheck`, `actionlint`. If LazyFS cannot be built or mounted where you run, stop
and report; do not mark anything done.

## PR
One PR against `main`: the harness, the tests, the report, the spec lines. Then stop: the
designer reviews (and re-runs the cases on a LazyFS mount), the owner merges.

## Guardrails
- Never weaken a test to make it pass. The manifest verdict (LazyFS cases) and the tagged
  `should_panic` (M5) are the only allowed treatments of a case that shows F2.
- INCONCLUSIVE is not PASS. A fault that was not injected is INCONCLUSIVE.
- Do not edit existing tests. If one fails on unmodified `main`, report it first.
- No model identifiers in commits, code or the PR.
