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

**Not shown by anyone:** that a file system, real or simulated, produces those disk states
from the WAL's own write sequence. That is the first question of this kickoff.

## Read first
1. Root `CLAUDE.md`: prime directives, D1–D12.
2. `docs/wal_design_v7.md` §4, §7.3, §8.2, §8.2.1, §14.4b, §14.4g, §14.12.
3. `src/recovery.rs`, `src/segment.rs` (`create` and its zero-fill fallback, `zero_to_eof`),
   `src/wal.rs` (`commit`).
4. `tests/lazyfs_gate.rs`, `tests/lazyfs_recovered_tail.rs`, `scripts/lazyfs-gate.sh`,
   `.github/workflows/lazyfs.yml`.
5. The LazyFS README at the commit the script pins: the `[[injection]]` config section and the
   FIFO fault list.

## LazyFS facts (from its README at the pinned commit; verify each by execution)
- `torn-op` splits one `write` to a file into parts (`parts=N` or `parts_bytes=[..]`) and
  persists the parts listed in `persist`. `torn-seq` takes a run of consecutive `write`s to one
  file with no `fsync` between them and persists the ones listed in `persist`. `occurrence`
  selects which write (torn-op) or which run (torn-seq).
- Both can be given in the config file as `[[injection]]` entries, or at run time on the FIFO:
  `lazyfs::torn-op::file=...::persist=...::parts=...::occurrence=...` and
  `lazyfs::torn-seq::op=write::file=...::persist=...::occurrence=...` (lists without brackets).
- `file` is the absolute path **under LazyFS's root directory**, not under the mount.
- **LazyFS kills itself after injecting either fault.** The test must then clean up the mount
  (`fusermount -uz`), mount again on the same root with no fault, and run recovery there.
- LazyFS does not implement `fallocate`, so `segment::create` takes the zero-fill fallback:
  those are `write`s to the segment file and they count toward `occurrence`. Count the writes
  your sequence issues (LazyFS's log, or `strace`) before you choose `occurrence`.
- The kernel splits one large `pwrite` into several FUSE `write` requests. Measure the request
  size on your mount. A batch larger than that arrives as a run of writes, which is what
  `torn-seq` tears; a batch smaller than that is one write, which is what `torn-op` tears.

## Deliverables

### M1. Harness
Extend `scripts/lazyfs-gate.sh` (or add `scripts/lazyfs-torn.sh` next to it; keep the existing
`run` behaviour byte-for-byte) so one command does, per test case: mount with the fault armed,
run a workload child that commits and records every `Ok(lsn)` **outside the mount** (a ledger
file in a normal directory, appended and `fsync`ed after each `commit` returns), detect that
LazyFS died, clean up, remount without a fault, run a verifier. The workload must tolerate its
writes failing once the file system is gone; that is expected, not an error.

Anti-vacuity, for every case, or the case is INCONCLUSIVE (never PASS):
- LazyFS's log shows the fault was injected (quote the line in the test output).
- The persisted file in LazyFS's root differs from what a fault-free run of the same sequence
  leaves. Dump the non-zero byte ranges of the segment after the fault.

### M2. `torn-op` cases (spec §14.4b, D4 / D10)
One batch written as a single FUSE write, torn into parts:
- a prefix persists (the plain torn tail);
- a suffix persists, the first part does not (**F2's state**);
- first and last parts persist, a middle part does not (**F3's state**);
- the same three on a segment whose tail was zeroed by an earlier recovery (so the blocks are
  overwrites, not first writes).

### M3. `torn-seq` cases (D2 / D4)
One batch large enough to arrive as at least four FUSE writes, with `persist` chosen to give:
a prefix; everything but the first write; first and last only. And one case tearing the
zeroing itself: recovery's `zero_to_eof` over a tail that holds stale valid records beyond the
forward-scan bound, with only the first write of the zeroing persisted (**F2(b)**).

### M4. What each case asserts
The spec's expectation, written down before you run it:
1. `open` succeeds (D9).
2. `durable_lsn` ≥ the ledger's last `Ok` (D1, D3).
3. Replay is dense, in order, and every record is byte-identical to what the workload appended
   under that LSN (D2, D6).
4. **No resurrection (D10):** after the recovering `open`, commit new records with **different
   payloads of the same framed size**, reopen cleanly, and replay. Every LSN must hold the
   payload this timeline committed under it, and `durable_lsn` must equal the last `Ok` of
   this timeline. This step is what turns F2's state into a visible wrong result; without it
   the case proves nothing about D10.
5. A second reopen reports the same state (D7).

Cases are expected to **fail** on unmodified `main` where F2 or F3 is reachable. That is the
finding. Do not adjust an assertion so that it passes. For each failing case, land it marked
`#[ignore = "audit F2 (or F3): fails on main, see docs/..."]` with the spec's expectation
intact, and list it in the report. The gate script must print these as
`KNOWN-FAILING (F2)` / `KNOWN-FAILING (F3)`, never as passed, and must fail if a case listed as
known-failing passes (so the list cannot rot).

### M5. Fabricated-state unit tests (no FUSE; run per PR)
Port E1, E2 and E3 from `docs/research/audit_experiments.rs` into `tests/` as deterministic
tests on fabricated segment files, with the same assertions as M4 and the same
known-failing treatment. They are the per-PR anchor; the LazyFS cases answer reachability.

### M6. Report (in the PR description and as `docs/research/torn_write_reachability.md`)
Per case: the fault line, the non-zero ranges it left, the observed result, PASS /
KNOWN-FAILING / INCONCLUSIVE. Then answer plainly:
- Does LazyFS produce F2's state from the WAL's own writes? F3's? F2(b)?
- For each, whether the state needs an overwrite of previously written blocks or also arises
  in a freshly created segment (on LazyFS every block is previously written, because of the
  zero-fill; say that this limits what the result shows about `fallocate`d space on ext4/XFS).
- What LazyFS's torn faults do **not** model.

### M7. Spec and CI
- Spec §14.4b and the D2 / D4 / D10 traceability rows: say exactly which tests now exist,
  which are known-failing and why. Do not describe a known-failing case as coverage.
- `lazyfs.yml` runs the new cases. A known-failing case does not turn the job red; an
  unexpected pass or an INCONCLUSIVE does.

## Out of scope for Phase 1
Any change to `recover_segment`, `classify`, `zero_to_eof`, the reader, or the format. If a
test cannot be written without one, stop and report. Phase 2 (the F2 fix, and a decision on
F3) is a separate kickoff that the designer writes from your report, because the fix has an
open contract question: an all-zero header followed by valid records is either an
unacknowledged batch that lost its first block (zero the rest) or acknowledged data whose
header was destroyed (fatal by D5), and the bytes do not say which.

## Gates
`cargo test` (and `--features fuzzing`), clippy `-D warnings` (both), fmt, MSRV 1.85 check,
`scripts/lazyfs-gate.sh all` (the existing 7 + 4 + 4 must still pass, by name), the new torn
command, `shellcheck`, `actionlint`. If LazyFS cannot be built or mounted where you run, stop
and report; do not mark anything done.

## PR
One PR against `main`: the harness, the tests, the report, the spec lines. Then stop: the
designer reviews (and re-runs the cases on a LazyFS mount), the owner merges.

## Guardrails
- Never weaken a test to make it pass. An `#[ignore]` with the stated reason and the gate's
  KNOWN-FAILING line is the only allowed treatment of a failing case.
- INCONCLUSIVE is not PASS. A fault that was not injected is INCONCLUSIVE.
- Do not edit existing tests. If one fails on unmodified `main`, report it first.
- No model identifiers in commits, code or the PR.
