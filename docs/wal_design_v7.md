# Write-Ahead Log (WAL) Component — Design, Implementation & Test Specification

**Status:** **v7.2** — v6.1 plus three additive replication-support changes (Decision 7), the v7.1 LSN-exhaustion fix, and the v7.2 resumable reader position (Decision 8); all decisions resolved
**Target language:** Rust (stable)
**Intended audience:** A coding agent implementing the component, plus a human reviewer.
**Context:** Journal/WAL for an LMAX-style single-writer, event-sourced system with complex incremental business logic. Durability-first (acknowledge only after durable).

---

## Changelog (v7.2 small findings — audit F11, F5, F10, F8 fixed; F7, F9 documented)

One entry per item of `docs/kickoff_o_wal_small_findings.md`. No on-disk-format change; `append`, `commit`'s write / split / roll logic, `recover_segment`, `classify`, `record::decode` and the sentinel rule are untouched. The mutation rows are `docs/mutation-rows/seed/m_o.py`.

- **F11 — `WalError::FsyncFailed` carries the OS error (§10, §12; owner decision 2026-12-05).** The variant was a unit variant and every failed data sync discarded its errno. It is now `FsyncFailed(std::io::Error)`: the three sites that produce it (the per-segment sync of `commit`, and the sealed-segment and active-segment syncs of §8.1 step 5) pass through the error the sync returned; none builds one. `Display` prints the OS error after the fixed text and `Error::source()` returns it. **API change** (a pattern `WalError::FsyncFailed` becomes `WalError::FsyncFailed(_)`; the enum is `#[non_exhaustive]` and the crate is pre-1.0). Poison behaviour is unchanged: the handle is poisoned exactly where it was, and later calls return `Poisoned`. A failed sync inside `segment::create` (cold start, roll) is still `Io`, as before. **Tests:** O1a — every `FsyncFailed` case of `tests/fsync_fault_gate.rs` (the EIO shim, `scripts/m8/fsync-fault.sh`) also asserts `raw_os_error() == Some(EIO)` and that `source()` is that error; O1b — `error::tests::fsync_failed_carries_the_os_error`.

## Changelog (v7.2 durability fix — every recovering `open` clears the active segment's tail; audit F2)

- **On every `open` that recovers an existing log, the active segment is zeroed from the end of records to the end of the segment, whether its tail was torn or clean (§8.2 step 1 and §8.2.1 rewritten; §4 D10, §6, §8.1 step 5, §12, §14.4b, §14.4g, §14.4i, §14.4j (new), §14.12, §15.6, §17 Decision 10, §18).** A fix for **D10** and **D6** (audit finding F2, `docs/research/crash_consistency_audit.md`) with **no on-disk-format change**; one API change: `TailState` gains a third variant, `StaleBytesCleared`. **`TailState` stays an exhaustive enum (owner decision 2026-12-09):** the owner prefers the compiler check, so adding this variant — and any later one — is a breaking change for code that matches on it, released as such (0.3.0 is pre-1.0 and already breaking). The kickoff asked for `#[non_exhaustive]`; that was built and then removed on this decision. Kickoff: `docs/kickoff_n_wal_f2_zero_tail_at_open.md`.
  - **The defect.** Recovery accepted a clean end (an all-zero 20-byte header at offset `X` of the active segment) without looking at `[X + 20, segment_size)`. Valid stale records can sit there: an unacknowledged multi-block batch that persisted without its first block (F2), or an earlier recovery's zeroing that a crash interrupted (F2(b): zeros are written front to back). `open` reported `TailState::Clean`; later commits wrote forward from `X` and could end exactly where a stale record with the expected LSN began; the live reader then yielded stale records and the next recovery reported them durable. Reproduced on fabricated files and, from the WAL's own writes, through LazyFS (`torn-op` / `torn-seq`).
  - **The rule (owner decision 2026-12-05: verify, report, then always zero).** For the **active segment only**, with `X` the offset where recovery ended: **(1)** on a clean end, read `[X, segment_size)` and note the first non-zero byte; **(2)** `pwrite` zeros over `[X, segment_size)` **unconditionally** (clean end and torn tail alike); **(3)** if (1) found a byte, report `TailState::StaleBytesCleared { segment_base, offset: X, first_stale }`. It is a report, not an error: `open` succeeds. A torn tail stays `TruncatedAt`.
  - **Why "always" and not "only if the read found something".** The read is served from the page cache. After a failed sync of an earlier zeroing in the same boot, ext4 and XFS can leave clean zero pages in the cache over stale bytes on disk (§12; Rebello et al., §18). A conditional zeroing would skip; an unconditional one rewrites and is really synced. The read exists only to produce the report.
  - **One sync (designer decision).** Recovery writes the zeros and does **not** sync them itself, on either path (before this change the torn-tail zeroing had its own `fdatasync`). §8.1 step 5 runs after it and issues the **only** `fdatasync` on the active segment, before `durable_lsn` is reported. With two syncs each masked the removal of the other. etcd zeroes beyond the tail at every write-mode open but does not fsync it, and a second crash resurrects the residue (etcd issue #22709, §18); this rule does not repeat that.
  - **Limits, by design.** Sealed segments are never read beyond their clean end and never written (D12): stale bytes there are out of scope, because nothing is appended to a sealed segment and the reader moves to the next segment at the clean end. A cold start is unchanged (a segment `open` just created is not zeroed again). **New ways for `open` to fail:** an active segment that cannot be written (a read-only medium) now fails every recovering `open` with `Io`; a physically short active segment is extended to `segment_size`, which can fail with `ENOSPC` (`Io`).
  - **What the report means.** Non-zero bytes followed the end of records in the active segment and were erased. Nothing at or below the reported `durable_lsn` was removed. Three known causes: the storage lost or reordered writes of an unacknowledged batch; an earlier recovery's zeroing was interrupted; the directory was restored from a copy taken while the writer was running. The same bytes can also come from a zeroed block **inside acknowledged data**: the format cannot tell these apart, the records after the hole are erased, and the report is the only trace. The integrator must compare `durable_lsn` with what it was acknowledged (§15.6).
  - **Cost.** Every restart reads and rewrites up to one segment (the active segment's tail) and syncs it: unwritten extents become written, and snapshot, thin-provisioned or copy-on-write storage takes up to a full-segment delta per restart. Measured numbers are in §17 Decision 10 and the `CLAUDE.md` status entry.
  - **No change** to `append`, `commit`, roll, `checkpoint`, `classify`, the forward scan, the sentinel rule, `record::decode`, the reader or the on-disk format. `fuzzing::recover_segment_classify` maps `StaleBytesCleared` to `SegClass::Clean`, and the §14.9 differential passes unedited.
  - **Supersedes:** "the cost of the zero write … is incurred only on torn-tail recovery" (§8.2.1); "torn-tail zeroing (§8.2.1) already synced a file, it is synced again" (§8.1 step 5, and the K2 torn case's "exactly two" `fdatasync`s on the active segment); "no `pwrite64` touches a `.wal`" on a clean reopen (§14.4i K2); every `VIOLATION(F2)` verdict and both `known_failing_f2_…` pins of the torn-write entry below.
  - **Fuzz clock (§14.13) — designer decision:** F1 `recovery` resets to this change's merge commit (the commonest recovery path gains a read loop and a write); F2 `decode`, F3 `structure` and F4 `model` carry over (no classifier or decoder change).
  - **Tests (§14.4j):** N1 the two former pins in `tests/torn_fabricated.rs` pass unpinned; N2 `scripts/lazyfs-torn.sh run` (the five `VIOLATION(F2)` entries are `PASS`); N3 / N6 `tests/stale_tail.rs`; N4 `scripts/m8/open-sync-presence.sh`; N5 two new LazyFS cases (`op-f2-zeroing-survives-power-loss`, `op-hole-zeroing-survives-power-loss`). The mutation rows are `docs/mutation-rows/seed/m_n.py`. **Not claimed:** a behavioural test of the page-cache / disk divergence that motivates "always" (no tool here models pages marked clean after a failed sync; N4 is a presence guard for it); that ext4 / XFS produce the F2 states (LazyFS injects them).

## Changelog (v7.2 durability fix — a recovering `open` fsyncs the directory's parent)

- **Every successful `open` fsyncs the parent of the WAL directory before it returns (§8.4.1 rules 2–3 rewritten; §8.1 step 5, §12, §14.4d, §14.4i, §14.12, §14.13, §15.6, §18).** A durability fix for **D1** with **no on-disk-format change and no API change**. `open` fsynced `dir`'s parent only on the cold-start branch. Schedule (read from the code, not reproduced): the first `open` of a *pre-existing* empty directory creates the first segment, syncs it and fsyncs `dir`; the process dies before the parent fsync returns, so `dir`'s own entry in its parent is not durable by POSIX; the restart finds a log, takes the recovery branch (which since §8.1 step 5 syncs every segment and fsyncs `dir`) and never fsyncs the parent; `commit` returns `Ok`; a power loss may then remove the whole directory. The same held for a directory restored from a backup by copy (§15.6).
  - **The rule (§8.4.1 rule 3, owner decision 2026-12-03):** on the recovery branch `open` fsyncs `dir`'s parent after §8.1 step 5's data syncs and directory fsync, as its last sync, before it reports `durable_lsn`. The cold-start branch issues the same parent fsync as before.
  - **Tolerated, in the parent fsync of `open` only (§8.4.1 rule 3a–3b):** the parent of a *pre-existing* `dir` cannot be **opened** (`PermissionDenied`; unchanged, and a recovered directory always pre-existed); and — **owner decision 2026-12-04** — the `fsync` of the opened parent returns exactly **`EINVAL`** (the file system has no directory fsync: squashfs, erofs, procfs, sysfs). Without the second, a WAL directory mounted under such a parent would fail every `open`. Every other error is `Io`. The fsync of `dir` itself, the per-level parent fsync of the creation walk, roll, checkpoint and discard stay strict.
  - **Supersedes:** §8.4.1 rule 3 as written by the parent-directory entry below ("reopening an existing log issues no parent fsync"), the same phrase in that entry and in the recovered-log entry below, and §15.6's "the restored directory's own entry in its parent is the restore procedure's responsibility".
  - **No change** to `append`, `commit`, roll, `checkpoint`, `recover_segment` / `classify`, `record::decode`, the reader, the sentinel rule or the on-disk format. An `Io` from the parent fsync can follow a torn-tail truncation that recovery already made durable; that is harmless (D7: the next `open` finds a clean tail).
  - **Cost:** one more directory `fsync` per `open` of an existing log. Measured numbers are in the `CLAUDE.md` status entry.
  - **Fuzz clock (§14.13) — designer decision:** unchanged (no classifier or decoder change).
  - **Tests:** L1 `scripts/m8/open-sync-presence.sh` (every reopen case: exactly one parent fsync, and it is the last sync) and `scripts/m8/parent-dirfsync-presence.sh` (reopen: exactly one, after the first `.wal` sync and after the fsync of `dir`; two `EINVAL` cases through `/proc/self/fd/<n>`); L2 `tests/parent_dir_fsync_recovery.rs::l2_log_copied_under_an_unopenable_parent_opens` (non-root only); L3 `l3a_…` / `l3b_…` in the same file (Linux only). Every mutation row of the kickoff (`docs/kickoff_l_wal_recovery_parent_fsync.md`) was applied and its outcome recorded; the patches are `docs/mutation-rows/seed/m_l.py`. **Not claimed:** a behavioural power-loss test (very likely masked on ext4/xfs/btrfs, as §14.4d's was); a parent `fsync` failing with an errno other than `EINVAL`; a parent **open** failing with an error other than `PermissionDenied`.

## Changelog (v7.2 test addition — LazyFS torn writes; two open findings)

- **The `torn-op` and `torn-seq` tests that §14.4b and the D2 / D4 traceability rows have cited since M3 now exist (§14.4b, §14.11, §14.12, §14.12.1).** Tests and evidence only: **no change to `src/`, the on-disk format, or any contract text** (kickoff `docs/kickoff_m_wal_torn_write_tests.md`; audit `docs/research/crash_consistency_audit.md`, findings F2 / F3 / F4; report `docs/research/torn_write_reachability.md`). New: `tests/lazyfs_torn.rs` + `scripts/lazyfs-torn.sh` + `scripts/lazyfs-torn.manifest` (ten LazyFS cases, each with a checked-in expected verdict) and `tests/torn_fabricated.rs` (five per-PR tests on fabricated segment files). **What they show, and it is not all green:** (1) the torn-tail path holds — a persisted prefix, and a hole longer than the scan bound, are truncated and durably zeroed, and nothing is resurrected (four LazyFS cases and two fabricated tests pass); (2) **audit F2 is reachable on a real mount from the WAL's own writes, with tears on 4096-byte file offsets: D10 and D6 do not hold when recovery's scan ends on an all-zero header that has valid stale records after it** (§8.2 step 1 returns a clean end without looking at the rest of the active segment) — five LazyFS cases report `VIOLATION(F2)` and two fabricated tests are pinned `known_failing_f2_…`; (3) **audit F3 is reachable the same way: a never-acknowledged batch that lost a middle block makes `open` return `TornMidLog`**, which §8.2 step 5 mandates (D5) and D9 forbids — one LazyFS case reports `UNDECIDED(F3:TornMidLog)` and one fabricated test pins that observation. Neither is fixed here; the fix and the F3 decision are a separate change. The rows below say which tests are coverage and which are pinned findings.

## Changelog (v7.2 durability fix — `open` syncs the recovered log)

- **`open` makes a recovered log durable before it reports `durable_lsn` (§8.1 step 5, new; §7.3, §8.2 step 5, §8.2.1, §8.4, §8.4.1 rule 3, §10, §12, §14.4i, §14.11, §14.12, §14.13, §15.6).** A durability fix for **D1** and **D3** with **no on-disk-format change and no API change**. Recovery reported the last record it could *read* as `durable_lsn`, and synced nothing unless it zeroed a torn tail — so bytes that were only in the page cache were reported durable. Reproduced on LazyFS (4096-byte segments, 224-byte framed records, 18 per segment): two batches of six are committed (`durable = 12`); a third batch (13–18) is written and the process dies before its `fdatasync` returns; the restart reports `durable = 18`, tail `Clean`; one more batch (19–23) finds the segment full, rolls with an **empty prefix** — which seals segment 1 without a sync (§7.3) — syncs the new segment and returns `Ok(23)`; a power loss then leaves segment 1 at 1–12 and segment 2 starting at 19, and `open` fails with `ContiguityViolation`. That is D1, D2, D3 and D9 broken after a returned `Ok`. Three more cases had the same cause: a **restored backup** (§15.6 — a copy leaves every segment in the page cache), a **segment adopted without a durable name** (a crash in `roll` or in a cold start after the segment was created and before the directory fsync: nothing ever fsynced the directory for it), and an **adopted empty segment** whose header was never synced.
  - **The rule (§8.1 step 5):** `open` never reports a `durable_lsn` that covers anything it has not made durable. When it recovers an existing log it calls the durable data sync on **every retained segment**, sealed and active (including an active segment that holds no record), and then fsyncs the WAL directory once, before it returns `Ok`. Unconditional; a cold start is unchanged.
  - **No change** to `append`, `commit`, roll, `checkpoint`, `recover_segment` / `classify`, `record::decode`, the reader, the sentinel rule or the on-disk format. A sync changes no byte, so **D7** (idempotent recovery) and **D12** (sealed-segment immutability) are unaffected. No new invariant ID.
  - **Supersedes two earlier statements:** "the steady-state `open` gains no syscall" (the entry below, and §8.4.1 rule 3 — it issues no **parent** fsync, but it now issues one data sync per segment and one directory fsync; *the "no parent fsync" half was itself reversed later — see the "a recovering `open` fsyncs the directory's parent" entry at the top*), and "sealed segments are fully synced before the next segment exists" (§7.3, §8.2 step 5 — an empty-prefix roll seals without a sync; the claim holds only together with this rule).
  - **Errors (§12):** a data-sync failure at `open` is `FsyncFailed`, a directory-fsync failure is `Io`. No handle exists, so nothing is poisoned and the directory lock is released. After such a failure the durability of what `open` tried to sync is undetermined.
  - **Cost:** one `fdatasync` (macOS: `F_FULLFSYNC`) per retained segment plus one directory fsync on every `open` of an existing log. On a clean, already-durable log these have nothing to write. Measured numbers are in the `CLAUDE.md` status entry.
  - **Fuzz clock (§14.13) — designer decision:** unchanged (no classifier or decoder change; the sync is in `wal.rs`, outside `recover_segment`).
  - **Tests (§14.4i):** K1 `tests/lazyfs_recovered_tail.rs` (four LazyFS power-loss cases, in the blocking LazyFS gate); K2 `scripts/m8/open-sync-presence.sh` (per-PR `strace`: one data sync per segment, one directory fsync, no write); K3 `tests/fsync_fault_gate.rs::open_sync_failure_fails_open_and_releases_the_lock` (EIO shim, via `scripts/m8/fsync-fault.sh` only). Every mutation row of the kickoff (`docs/kickoff_k_wal_recovered_tail_sync.md`) was applied, observed failing its named test, and reverted. **Not claimed:** a behavioural test of the directory fsync (LazyFS does not model metadata loss), and a failing directory fsync at `open` (a raw syscall the shim cannot intercept).

## Changelog (v7.2 durability fix — parent-directory fsync at `open`)

- **`open` makes a WAL directory it creates, or cold-starts in, durable (new §8.4.1; §7.4, §14.4d, §14.11, §14.12, §14.13).** A durability fix with **no on-disk-format change and no API change**. `open` used to call `create_dir_all(dir)` and never fsynced the parent of anything it created. The cold start then fsynced `dir` itself, which makes the first segment's name durable *inside* `dir`, but `dir`'s own entry in its parent was not durable: by POSIX a power loss after the first `commit() → Ok` could remove the whole directory — a **D1** violation. Now (§8.4.1): every level `open` creates has its parent fsynced before the next level is created; every cold start fsyncs `dir`'s parent once more after the first segment exists and `dir` is fsynced; reopening an existing log issues no parent fsync *(reversed later: every successful `open` fsyncs the parent — see the "a recovering `open` fsyncs the directory's parent" entry at the top)*. One failure is tolerated: a *pre-existing* `dir` whose parent cannot be opened (`PermissionDenied`).
  - **No change** to `append`, `commit`, roll, `checkpoint`, recovery (`recover_segment` / `classify`), `record::decode`, the reader, the sentinel rule or the on-disk format. The steady-state `open` gains no syscall *(superseded by the two durability-fix entries above: the recovered-log sync and the recovery-branch parent fsync)*.
  - **Guard is syscall presence, not power loss (§14.4d note).** `scripts/m8/parent-dirfsync-presence.sh` (per-PR, `strace -y`) asserts the order and target of every parent fsync. A behavioural power-loss test is **not claimed and not built**: on ext4/xfs/btrfs it would very likely be a negative result, as §14.4d's was — the fix is a portability safeguard of the same kind as the roll-time `fsync_dir`.
  - **Fuzz clock (§14.13) — designer decision:** unchanged (no recovery, classifier or decoder change).
  - **Tests:** `tests/parent_dir_fsync.rs` (F1 functional: missing nested path, pre-existing empty directory, bare relative name; F3 the tolerated failure and its limit, non-root only); `scripts/m8/parent-dirfsync-presence.sh` (F2); `src/parent_dir_tests.rs` (path rule units). Every mutation row of the kickoff (`docs/kickoff_f_wal_parent_dir_fsync.md`) was applied, observed failing its named test, and reverted.

## Changelog (v7.1 → v7.2)

- **Resumable reader position (§6, §8.5, new §8.7, §10, §12, §15.2, §15.7, §17 Decision 8).** Additive and **read-only**: `Reader::position() -> Option<ReaderPos>` reports where a reader is as an opaque, `Copy` value that borrows nothing, and `Wal::reader_at(pos)` starts a later reader exactly there **without scanning the segment prefix** (one segment-file open + one record read). New **non-poisoning** `WalError::InvalidPosition`. Motivation: `reader_from(from)` reads and CRC-checks every record of the containing segment below `from`, and a `Reader` borrows `&Wal`, so a consumer that reads in bounded steps on the writer thread (the replica's catch-up) re-paid that prefix scan on **every** step — a writer stall of O(records in the segment) per chunk (measured, hot cache, one 32 MiB segment: 19.6 ms at 4 KiB payloads, 284 ms at 100 B, 1.34 s at 0 B). With a carried `ReaderPos` it is paid once per catch-up session (the first `reader_from`), not once per chunk.
  - **No change** to `append`, `commit`, roll, `checkpoint`, recovery (`recover_segment` / `classify`), `record::decode`, the sentinel rule, the on-disk format, or any fsync. No invariant D1–D12 is touched. `Reader::next` returns exactly what it did; the only internal change is bookkeeping for `position()` (the reader records whether its final scan outcome was `CleanEnd` and keeps that segment's index and offset).
  - **Fuzz clock (§14.13) — designer decision:** v7.2 changes no recovery classification and no decoder, so the F1–F4 clocks **do not reset**. The new surface (arbitrary `ReaderPos` values) is covered by §14.2 P10, which is `PROPTEST_CASES`-overridable.
  - **Tests:** `src/position_tests.rs` `v72_*` (§14.1); `tests/reader_position_property.rs` (§14.2 P9 + P10, the latter under `--features fuzzing`); `tests/reader_at_no_prefix_scan.rs` (the `/proc/thread-self/io` no-prefix-scan proof with its positive control); `tests/zero_alloc_position.rs`; `tests/book_examples_v7_2.rs`. Every mutation row of the v7.2 delta (`docs/wal_design_v7_2_delta.md`) was applied, observed failing its named test, and reverted.

## Changelog (v7 → v7.1)

- **LSN space is finite; exhaustion is loud (§4 D2, §7.1, §8.1, §8.2, §10, §12).** `append` returns the new **non-poisoning** `LsnExhausted` when `last_lsn == u64::MAX` instead of reusing the LSN; recovery treats any non-sentinel bytes after a `u64::MAX` record as fatal corruption and a segment after a `u64::MAX`-max segment as a contiguity violation. Closes a D2/D6 duplicate-LSN hole made reachable by `OpenOptions::seed` (v7): `Lsn::next()` saturates, so `seed(Lsn(u64::MAX))` + two appends assigned `u64::MAX` twice and recovery accepted both. `Lsn::next()` is unchanged (public; still saturating, documented as **not** for sequencing); a new `Lsn::checked_next()` is used at all three sequencing sites. `seed(Lsn(u64::MAX))` stays legal: exactly one append succeeds.
  - **Edge resolved during implementation (§8.2 step 7):** a file that physically ends fewer than 20 bytes after the `u64::MAX` record, with **all** remaining bytes zero, is the zero region cut short (§14.4f physical truncation / a partial §15.6 backup copy of the active segment), not "data after the last LSN": it is classified exactly as truncation is at any other LSN — active ⇒ torn tail at that offset (durably zero-extended), sealed ⇒ `Corruption`. Any non-zero byte there stays fatal `Corruption`. (Found by the F3 `DuplicateMaxLsn` control; without it a partial backup of an at-capacity log would be unrestorable.)
  - **Tests:** `lsn::checked_next_detects_exhaustion`; `wal::tests::v71_*` (non-poisoning `LsnExhausted`, seed at/near `u64::MAX`, cross-segment `ContiguityViolation`, end-to-end `[MAX][MAX]` open failure); `recovery::tests::v71_*` (`[MAX][sentinel]` clean, **`[MAX][MAX]` ⇒ `Corruption`** — the regression test, wrapped LSN, garbage, a torn `MAX` record itself, physically truncated zero / non-zero tails); `tests/lsn_exhaustion_property.rs` (§14.2, seeds in `[u64::MAX−8, u64::MAX]`); F3 `Mutation::DuplicateMaxLsn`; §14.9 differential scenario cases (incl. short files) with the reference parser updated from this text. Falsifiability shown: reverting the recovery site to `next()` fails the `[MAX][MAX]` tests, the differential and F3; reverting the `append` site makes the seed tests assign a duplicate LSN.

## Changelog (v6.1 → v7)

Three small, **additive** changes required by the `open-wal-replica` companion crate, plus two honesty reconciliations in §15. No invariant D1–D12 is weakened, no on-disk format change, no new destructive operation; `WalConfig`, `open` and `open_with` are unchanged, so every existing caller (and the entire pre-v7 test suite, with zero source edits) is unaffected. Source: `docs/wal_design_v7_delta.md` (incl. its post-kickoff correction: the seed is a builder option, not a `WalConfig` field).

- **§6 / §11 — `Wal::options()` builder (`OpenOptions`) with `.seed(initial_lsn)` and `.observer(o)`.** `WalConfig` is **unchanged**; `open`/`open_with` are untouched conveniences (`open(d,c)` ≡ `options().open(d,c)`; `open_with(d,c,o)` ≡ `options().observer(o).open(d,c)`). The seed is honored **only** when `.open` cold-starts an empty directory: the first segment is created with `base_lsn = seed`, so `oldest_lsn = seed`, `durable_lsn = seed − 1`. If the directory already holds a log the seed is **ignored** and normal recovery runs (the on-disk log is authoritative). `.open` validates `seed ≥ Lsn(1)` (`Lsn(0)` is reserved) → `InvalidConfig`. This lets a replica mirror the primary's LSN space after being seeded from a snapshot, and lets that replica also carry an observer (to host downstream consumers). The on-disk format already supports `base_lsn > 1` (post-checkpoint recovery relies on it), so no recovery logic changes — `cold_start` simply takes the seed where it previously hard-coded `1`. *Why a builder, not a `WalConfig` field:* a new `pub` field is source-breaking for every exhaustive `WalConfig { .. }` struct literal (the published 0.2 crate's users and ~20 in-tree sites), and a one-shot seed that is ignored on any existing log is not a steady-state config property.
- **§6 — `Wal::oldest_lsn()` live getter.** Exposes the current retention floor `P` (already tracked internally; advances on `checkpoint`). Previously readable only via `RecoveryReport`.
- **§8.5 / §6 — `reader_from` seeks to the containing segment.** Implementation change to match the existing §8.5 text: locate the greatest `base_lsn ≤ from` via the sorted segment list (binary search) and open *that* segment, rather than opening the oldest segment and skipping forward. Makes a replay from `from` `O(one segment scan)` instead of `O(retained log)`. Semantics unchanged (same records, same order); D6/D7 unaffected. (Reason: catch-up reads in the replication crate call `reader_from` with a mid-log `from`; scanning from the oldest segment each time was the v6 behavior and is unacceptable for large retained logs.)
- **§15.3 / §17 Decision 6 — reconciled.** v6 claimed two v1 built-in observers (`NullObserver` and an in-process observer forwarding to a caller sink). Only `NullObserver` shipped. Corrected: the `DurabilityObserver` **trait** is the extension point; the in-process forwarding observer is provided by consumers (e.g. the replication crate implements it) and is **not** a WAL built-in.
- **§15.7 — replication is now a companion crate.** The WAL's responsibility boundary is restated precisely: it provides `append`/`commit`/`durable_lsn`/`last_lsn`/`oldest_lsn`/`reader_from`/`checkpoint`/`OpenOptions::seed` and the observer trait. Transport, shipping, catch-up, re-seed, checkpoint policy, and promotion are the crate's (`open-wal-replica`).
- **§17 — Decision 7 added.** Explicitly NOT added: a checkpoint observer, writer-side reader gating (still deferred per §15.4), a suffix-truncate operation (deferred to a leader-election era), or a standalone read-only `WalReader` (v2).
- **§14 — v7 tests (all passing).** §14.1: `src/wal.rs` `v7_*` unit tests (seed validation, cold start at `N` incl. large `N`, seed-ignored-on-existing-log, seed+observer, `open`/`open_with` ≡ their `options()` forms, `oldest_lsn()` vs report + checkpoint, containing-segment index math). §14.2: `tests/seeded_property.rs` (seeded op-script property — D2/D6/D7 across reopens with a *different* seed; **P-reader**, instrumented under `--features fuzzing` via `fuzzing::reader_open_segment` to assert the containing segment is opened). §14.4a: `tests/seeded_process_crash.rs` (SIGKILL sweep incl. kills inside the seeded cold start). §14.4c: the `wal::tests::v7_crash_*` deterministic cold-start-at-`N` crash states + `tests/lazyfs_v7.rs` (power loss on a seeded cold start / split / unsynced-header create / checkpoint — run green under LazyFS). Falsifiability (§14.0.3) shown: reverting `reader_from` to open `segments[0]` fails both the unit seek test and the P-reader property.

## Changelog (v6 → v6.1)

Normative corrections surfaced while implementing M3 (intra-segment recovery) and M4 (multi-segment), plus M6/M7 testing-status annotations; no contract section changes.

- **§14.10 / §14.11 — soak / endurance test IMPLEMENTED (`tests/soak.rs`, `scripts/m9/soak.sh`, `soak.yml`).** A single long-lived `Wal` driven through a sustained weighted append/commit/`checkpoint(durable)`/crash-recover workload over a small (4 KiB-segment/256 B-record) config, re-checking the §14.3 durability envelope (D1/D2/D3/D6/D8) against an independent oracle after every recover, with bounded-growth gates on fd count / segment-dir disk / RSS / commit-latency p999. Deterministic (seeded LCG), env-driven duration. Nightly/dispatch CI lane (informational/contingent — a multi-hour run on a dedicated runner is the actual §14.13 gate; a hosted slice is a smoke). No `src/` change (public API only). (Added during M9.)
- **§14.6 — removed the `loom`-harness item as not applicable in v1.** A loom harness models concurrent shared-memory access, but the writer is `!Sync` (§6.2, enforced by the compile-fail test), so the single-writer property is proven *statically* (stronger than a model check) and there is **no intra-WAL shared-memory concurrency to model**. The only Release/Acquire publish barrier is the **integrator's** journal cursor, which is out of scope (§1, §15.7); the WAL's observer-ordering obligation is covered by the §15.8 `DurabilityObserver` contract tests. The item becomes applicable only if the writer is ever made `Sync`. (A v1 attempt — PR #30, closed unmerged — confirmed the point: the harness could only be written by re-implementing the integrator's cursor inside the test, with no `open_wal` linkage. Same discipline as the §14.4d negative result: the characterized "why not" is the deliverable, not a silent deletion. Found during M9.)
- **§8.2 step 1 / §5.3 / §5.4 / §4 D5 — the end-of-records sentinel is now recognized by an ALL-ZERO header, not `rec_type == 0` alone (closes a D3/D5 silent-truncation hole).** `record::decode` returned `Sentinel` on `rec_type == 0` *before* the CRC check, so a single-bit corruption of an **interior** record's `rec_type` byte (`1`→`0`) was mistaken for the sentinel and **silently dropped every acked record after it** (`durable_lsn` rewound) — violating **D3** (no loss ≤ a returned `durable_lsn`) and **D5** (mid-log corruption must be fatal). The fix recognizes a sentinel only on a full all-zero 20-byte header; a `rec_type == 0` record with a non-zero CRC now fails the CRC check and is classified as mid-log corruption (fatal `TornMidLog`) or, at the tail, a torn tail (D4). A genuine sentinel (pre-allocated zero region / §8.2.1 post-truncation zeroing) is always all-zero, so nothing legitimate is lost. **Found by the M9 F3 structure-aware fuzzer** (issue #26); regression-tested at interior (D5) and tail (D4/D10) positions. (Found and fixed during M9.)
- **§6.2 — added an integrator note on transient `Locked` after a writer crash (additive clarification, no contract change).** A dead writer's `flock` is released during process teardown, which can lag the process's exit, so a crash-recovery reopen may briefly see a spurious `Locked`. The note tells integrators to tolerate a bounded transient `Locked` on the recovery reopen (short retry) and treat only a persistent `Locked` as a real concurrent-writer error — observable POSIX semantics, exercised by the §14.4a process-crash tests' bounded-retry reopen. (Surfaced while fixing an M7 CI flake; integrator guidance, not a behavior change.)

- **§14.7 (performance & regression) — IMPLEMENTED in M7; the regression-gate CI *enforcement* is OPEN-pending-controlled-runner.** Added the M7 status block to §14.7, the per-PR/nightly split to §14.11, and the M7 note to the §14.13 zero-alloc DoD row. `benches/wal.rs` implements the four criterion groups (throughput / commit-latency / recovery / split-batch) over the public API against a real `fdatasync`; since criterion reports no arbitrary percentiles, the commit-latency tail (p50/p99/p999) comes from an `hdrhistogram` persisted to `target/perf/`. `tests/zero_alloc.rs` is hardened (proves no-roll in the measured window via segment-file count + `durable_lsn` advance; adds a `max_record_size` variant). `scripts/perf-gate.sh` implements the >10% throughput/median-time and >20% p999 thresholds (median, not the outlier-sensitive mean, from criterion `estimates.json`; p999 from the histogram JSON) and was shown to flag an injected regression. Per the line's own "pin CPU governor", enforcement is real on a controlled runner; on hosted CI the gate runs **informational** (`bench.yml`, `continue-on-error`) like the LazyFS gate — a stopgap, not a downgrade. No `src/` change; testing-status annotations only. (Added during M7 implementation.)

- **§14.8 (hardware/platform durability) + §14.4d — IMPLEMENTED in M8 as honest-tiered harnesses + an owner runbook; the physical gates are OPEN-pending-owner-run, never self-certified.** Added `docs/m8-runbook.md` and `scripts/m8/{storage-check,fsync-fault,dm-flakey,power-pull}.sh`, the test-only bins `src/bin/power_pull_{workload,verify}.rs`, the LD_PRELOAD shim `tests/fault/eio_preload.c` + gate `tests/fsync_fault_gate.rs`, and `tests/macos_fullfsync.rs`. **What runs green in CI/sandbox:** (a) **H2** the deny-by-default storage durability guard (rejects tmpfs/overlay/unrecognized FS — the vacuous-pass guard H1 depends on); (b) the **H3 §12 poison *state machine*** — an LD_PRELOAD shim returns EIO from the commit's libc `fdatasync`, and the gate asserts `FsyncFailed`, no `durable_lsn` advance past the synced segment (incl. the split-batch partial-advance rest-at-seg1-max), and handle poison, with an anti-vacuous guard that the injection actually fired (running without the shim fails loudly). Interception was empirically confirmed (`strace`: 6 `fdatasync` all intercepted, 3 `fsync` — the rustix raw-syscall dir-fsync — none), bounding the shim to the data-sync poison path. **What is OPEN-pending-owner-run** (this sandbox's kernel has no `CONFIG_BLK_DEV_DM`, no cuttable target, and is Linux not macOS): **H3 physical** (dm-flakey `error_writes` → poison at the block layer), **§14.4d** (dir-fsync omission negative control via dm-flakey `drop_writes` — timing-/FS-sensitive, certified on ext4; the `inject_no_dir_fsync` build drives it), **H1** power-pull (≥50 cycles, zero acked loss; network side channel durable off-box, send-strictly-after-`commit() Ok`, contiguous-watermark verify, H2-gated), and **H4** macOS `F_FULLFSYNC` (`dtruss` trace). All OPEN gates print loud "NOT EXERCISED" banners rather than fake green, exactly as the LazyFS gate was handled. No `src/` contract change — harnesses + tests + docs only. (Added during M8 implementation.)
- **§14.8/§14.11 — M8 test AUTOMATION added (Tier 1 dm-flakey CI + Tier 3 macOS CI); no contract change.** The two metadata/physical gates the build sandbox could not run are now CI: `.github/workflows/m8-dmflakey.yml` (**push-to-main paths-filtered + nightly + manual, not per-PR**) runs **H3-physical (#16)** and **§14.4d (#17)** via `dm-flakey` on hosted `ubuntu-latest` VMs (which, unlike the build sandbox, reach the target) — ext4 is the hard gate (FAIL reds the build), xfs/btrfs informational, **best-effort + loud skip** if a runner lacks dm-flakey (**a green run carrying that skip-warning is NOT a passed gate**); and `.github/workflows/m8-macos.yml` (**per-PR paths-filtered + push-to-main + manual**) runs **H4 Half A (#19)** (`cargo test --test macos_fullfsync`, routing/smoke) on `macos-latest` — per-PR because a macOS-only `F_FULLFSYNC`-routing regression is invisible to the Linux PR CI (Half B `dtruss` stays owner-run). The amended anti-vacuous acceptance criteria are enforced **inside** `scripts/m8/dm-flakey.sh`: #16 PASS **ANDs** the WAL poison with a **source-confirmed block-layer EIO** scraped from `dmesg` in the injection window (poison without an observed EIO = INCONCLUSIVE, never PASS; bounded retry), #17 runs a **`drop_writes` positive control** first (an un-synced marker must vanish across the cut — if drop_writes is inert the negative control is non-functional ⇒ exit 4 HARNESS, louder than INCONCLUSIVE) then grants a bounded retry budget for the timing-sensitive asymmetry (exhausted = INCONCLUSIVE, never PASS; a correct-build loss = FAIL). Every gate emits a §5 evidence-ledger JSON (`scripts/m8/evidence.sh`, incl. `block_layer_eio_observed` / `drop_positive_control`) uploaded as a CI artifact each run and posted to the tracking issue **only on a manual `workflow_dispatch`** (the human sign-off; the automatic runs stay loud as a red build, quiet on the issue). H1 power-pull (#18) remains owner-run. No `src/` change. (Added during M8 test-automation; hardened per PR #14 review.)
- **§8.2 step 5 (active-segment forward scan) — condition corrected `lsn == expected_next_lsn` → `lsn >= expected_next_lsn`.** The equality form is wrong and would silently truncate acknowledged data (a **D5** violation): when the invalid record at offset X is itself a *corrupted acked record*, the next genuine record carries `expected_next_lsn + 1`, never `expected_next_lsn`, so the equality test never matches and recovery misclassifies mid-log corruption as a torn tail — discarding the valid records after X. It was also internally inconsistent with §14.4e ("finds the **next** valid record"). The corrected `>=` form matches every genuine continuation; soundness against a coincidental stale match still rests on the §8.2.1 durable zeroing of `[X, EOF)` keeping the post-tail region clear within the scan bound. (Found and fixed during M3 implementation.)
- **§14.3 (stateful model/oracle test) — IMPLEMENTED in M6 as an in-tree proptest harness; §14.5 F4 (the cargo-fuzz variant) DEFERRED to M9.** Added the M6 status note to §14.3, the F4 deferral to §14.5 and §14.13, and `§14.3` to the D7/D8 rows of the §14.12 matrix. The harness (`tests/model_oracle.rs` + the proptest-free executor `tests/model/mod.rs`) checks the §14.3 envelope as a refinement relation against an independent in-memory oracle after every state-machine crash/recover, and was shown to catch a seeded recovery-loss bug (D1/D3) and a seeded checkpoint over-delete (D8) per §14.0.3. No contract change — these are testing-status annotations only. (Added during M6 implementation.)
- **§14.4d (dir-fsync omission negative control) — re-assigned from LazyFS to the §14.8/M8 metadata-fault tooling.** The original wording ("a build that skips the directory fsync on roll MUST fail recovery under LazyFS `clear-cache`") assigned the wrong instrument. LazyFS's fault model is **data-only** (`clear-cache` = lost/un-fsynced *data*, plus `torn-op`/`torn-seq`); it intercepts metadata ops (`create`/`rename`/…) only to maintain its page cache and tracing, not as a *losable* directory entry. As a passthrough it persists a `create` to the backing filesystem immediately, so a freshly-rolled segment's directory entry is never dropped by `clear-cache` — and because the segment's *data* is independently `fdatasync`'d, omitting the parent-directory fsync produces **no observable loss** under LazyFS. The negative control therefore structurally cannot run there. It is a directory-entry/namespace-durability scenario, which is the same capability §14.8 H3 needs: **dm-flakey** (drop the metadata-journal write at the block layer) or a real **power-pull**. Resolution: **M4/LazyFS covers the *positive* split+roll power-loss case (a real D9 check); the §14.4d *negative control* moves to M8 under §14.8's metadata-fault tooling** and is tracked as an open release-gate item (§14.12, §14.13). The `inject_no_dir_fsync` build toggle and the scaffold test are retained for M8 to drive. The dir-fsync itself remains **required** on every roll (§7.4 step 5) — only the *test* tool changed, not the contract. (Found during M4 implementation.)

## Changelog (v5 → v6)

Resolves all remaining §17 open decisions (1–5); the spec is now closed for implementation.

- **§17.1 (record sizes) — resolved.** No spanning; `segment_size`/`max_record_size` user-configurable; payloads bounded ~1 MiB. Added an enforced precondition: **`open()` validates `max_record_size ≤ segment_size − 91` and returns `InvalidConfig`** (§5.3, §11); added `InvalidConfig` to the error enum (§10).
- **§17.2 (input vs output journal) — resolved, no spec change.** Integrator journals both by **instantiating the component twice** (independent LSN spaces); **serialization is out of WAL scope**; immutable+versioned logic makes input replay safe.
- **§17.3 (checkpoint) — resolved + corrected.** §9 now states the binding rule explicitly: `checkpoint(up_to)` requires **`up_to ≤ latest durable *snapshot* LSN`**, not `durable_lsn` (checkpointing to `durable_lsn` would delete log needed to replay onto the snapshot). Added the reader/backup retention-margin note.
- **§17.4 (`Reader`) — resolved.** Streaming `Reader::next` only; consumers copy the borrowed slice when they must retain it; no adapter, no mmap-iterator in v1.
- **§17.5 (Windows) — resolved: out of scope.** Platform tiering pinned in §8.3 and §14.11: Linux = production + §14.8 gate; macOS = dev/correctness; Windows = future.

## Changelog (v4 → v5)

Resolves §17 open decision 6 (external-reader support):

- **§15.3 — watermark publication is now a pluggable `DurabilityObserver` trait.** Built-ins: `NullObserver` (default, don't ship) and an in-process observer forwarding `durable_lsn` to a caller sink. Generic with `NullObserver` default ⇒ zero-cost when unused; fires cheaply/non-blocking on the writer thread after each durability advance; strictly downstream of durability so it cannot affect D1–D12; future channels (mmap'd cursor, network) are additive impls. `Wal` is now `Wal<O: DurabilityObserver = NullObserver>`.
- **§15.4 — retention floor resolved to gap-is-fatal.** No writer-side gating in v1; readers fatally error when `oldest_available_lsn > next_expected_lsn` (never silent skip). A future registered-min-LSN gating strategy is purely additive.
- **§6 API** `open` takes the observer; **§17 decision 6** marked resolved; tests for the observer contract and gap detection added to §15.8.

## Changelog (v3 → v4)

Adds first-class support for external (non-writer) access, so backup and primary/secondary are not left as footguns:

- **§15 added — External readers, backup, and replication (NORMATIVE).** Defines safe read-only tailing (shared/no lock; **tail-CRC-failure means "retry," not "truncate"**); the **durability-visibility gap** (a CRC-valid record is *not* necessarily durable — un-synced page-cache data is readable); a **durable-watermark channel** (same-machine mmap'd cursor / cross-machine in the shipping protocol) that divergence-sensitive readers MUST NOT cross; a **retention floor** so checkpoint cannot silently delete segments out from under a lagging reader; **backup** via sealed-segment copy + active-segment-via-recovery; and **replication** via an in-process shipping consumer (async vs sync, the latter gating client-ack on the replica's durable-ack).
- **§4 D12 added — Sealed-segment immutability.** A sealed segment's bytes never change until checkpoint deletes it; this underpins all of §15.
- **§1 Non-Goals refined:** the WAL provides the replication *substrate* (immutable format + watermark) but not the transport/ack/failover.
- Sections renumbered: Dependencies §16, Open decisions §17, References §18.

## Changelog (v2 → v3)

This revision folds in a second adversarial review targeting the v1→v2 seams. Changes that affect correctness:

- **§4.1 added — explicit non-guarantees.** `commit` is **not atomic**: the WAL guarantees per-record durability plus a monotonic dense prefix, not all-or-nothing batch durability. The apparent atomicity of a single-segment commit is incidental (one shared fsync) and MUST NOT be relied on.
- **§7.3 tightened:** the commit-time split operates on **whole records**, never raw bytes (a record must not span segments); an **empty "prefix that fits" is explicitly valid** (seal current segment, roll, continue); a **termination guarantee** is stated (the §5.3 `max_record_size` bound ensures any record fits in a fresh segment, so the split loop always makes progress).
- **§8.1 clarified:** an **empty active segment** (e.g. crash immediately after a roll) is valid and does **not** participate as `prev_segment` in cross-segment continuity; its `durable_lsn = base_lsn − 1`.
- **§8.2 truncation path made normative and portable:** torn-tail invalidation MUST be done by **explicitly `pwrite`-ing zeros from the truncation offset to segment EOF, then `fdatasync`** (a pure *data* write over already-allocated blocks — no alignment constraints, `fdatasync` is sufficient). `fallocate(PUNCH_HOLE)` is an **optional optimization** that, if used, MUST be followed by a **full `fsync`** (it mutates the extent tree — metadata) and validated per filesystem. *(Rationale: a naive `PUNCH_HOLE` is not the alignment hazard a reviewer suggested — the man page specifies partial blocks are zeroed — but its crash-durability is filesystem-dependent, so the data-write path is the safe default.)*
- **§14.4g strengthened:** the resurrection test now also asserts the zeroed post-truncation region **survives a power-loss cycle** (LazyFS clear-cache), which is what catches a `PUNCH_HOLE`-without-`fsync` regression.

## Changelog (v1 → v2)

This revision folds in an external design review. Changes that affect correctness:

- **§4 D2 reweakened** to "contiguous from the oldest *surviving* segment." Prefix deletion via checkpoint is legitimate; authorizing it is the integrator/snapshot's responsibility, **not** the WAL's. *No checkpoint watermark file* — it would add a crash-consistency surface that can be deleted alongside the segments it guards, giving false assurance. (Review 1.2)
- **§7 `append` is now segment-agnostic and pure-memory.** Segment boundaries are resolved at **commit** time, which may split a batch across two segments. The v1 "roll before encoding" rule is **removed** (it could write buffered records into the wrong segment). (Review 1.1)
- **§8.2 recovery hardened:** on torn-tail truncation the implementation **MUST zero/punch-hole from the truncation offset to segment EOF and fdatasync**; the tail-vs-corruption forward scan is now **bounded** by `max_record_size + framing`; recovery **MUST NOT materialize payloads in memory** (sparse per-segment index only). (Review 1.4, 2.1, 3.2)
- **§5.3 record-size formula corrected** (the 20-byte record header was omitted). CRC coverage **extended to include alignment padding**. (Review 2.2, 4.1)
- **§6 API:** `iter_from` no longer returns a `std::iter::Iterator` of borrowed slices (impossible for a buffered reader); replaced by a streaming `Reader` with an inherent `next`. **`FlushOnCommit` / `SyncPolicy` removed** — it reintroduced the async-durability window this system exists to avoid. (Review 3.1, 3.3)
- **§12 fsync-failure policy collapsed to a single behavior: poison on failure.** Staging-buffer/`last_lsn` state on failure is now defined, including the cross-segment partial-sync case. (Review 1.3)
- **§8.4 cold-start bootstrap** made explicit. (Review 4.2)

---

## How to use this document

This is a build contract. Implement in vertical slices, each with its own tests and acceptance criteria (§13). The agent should:

1. Implement strictly to the **Durability Contract (§4)** and **On-Disk Format (§5)**. These are normative; nothing else may weaken them.
2. Treat **§14 Testing Suite** as a co-equal deliverable. A milestone is "done" only when its mapped tests pass.
3. Surface ambiguity as an explicit question (see §17) rather than guessing.

Normative keywords **MUST / MUST NOT / SHOULD / MAY** per RFC 2119.

---

## 1. Goals and Non-Goals

### Goals
- A focused, embeddable, single-writer append-only durable log.
- Durability-first: a committed record survives process crash and power loss on honest hardware.
- Crash recovery that is correct, deterministic, and bounded by log size since the last checkpoint.
- Group-commit batching: one `fdatasync` amortized across many appended records (the LMAX throughput lever).
- Bounded, well-defined behavior on corrupted/torn on-disk data — never panic, never silently lose acknowledged data.
- Minimal dependencies; no background threads; no hidden I/O.

### Non-Goals
- **Not** a database (no keys/queries/indexes beyond LSN locating).
- **Not** multi-writer (exactly one writer, enforced at the type level).
- **Not** a replication system, and **not** the network transport for one. The WAL provides the *substrate* for external readers, backup, and replication — an immutable sealed-segment format plus a durable-watermark channel (§15) — but the shipping protocol, replica ack handshake, and failover logic are the integrator's.
- **Not** responsible for the daisy-chain cursor protocol that gates publication on durability — that is the integrator's. This component provides the durable substrate and the `durable_lsn()` watermark.
- **Not** the authority on whether a missing segment *prefix* is legitimate. Checkpoint deletes whole oldest segments; the snapshot that authorized the checkpoint lives in the integrator. The WAL trusts its surviving contiguous suffix and detects only *internal* gaps. (See §4 D2 and §9.)
- **No** transactions / multi-record atomicity in v1.

---

## 2. Grounding in proven systems

| Source system | What we borrow |
|---|---|
| **PostgreSQL WAL** | Per-record CRC; fixed-size pre-allocated segments; the *fsyncgate* lesson — a failed `fsync` may mean data is already lost, so the only safe response is to treat it as non-durable and fail loudly (PG PANICs). |
| **RocksDB WAL** | Record framing with per-record checksum + record type; reuse of pre-allocated files; explicit recovery *modes* — our torn-tail-vs-fatal policy mirrors `kTolerateCorruptedTailRecords` vs `kAbsoluteConsistency`. |
| **Apache Kafka log** | Segmented log with base-offset-encoded filenames; append-only; retention by whole-segment deletion (and, like Kafka, no manifest preventing external deletion — see §4 D2). |
| **ARIES** | Write-ahead principle; monotonic LSNs; idempotent, repeatable recovery. We are redo-only / event-sourced (no undo). |
| **LazyFS & crash-consistency literature** | Fault model and test methodology (lost writes, torn writes, POSIX persistence ordering/atomicity). See §14.4 and §18. |

Guiding insight: **the framing format is the well-understood part; the costly-to-get-wrong parts are fsync discipline, recovery edge cases, and replay determinism.** The test suite is weighted accordingly.

---

## 3. Architectural context (informative)

```
   (LMAX integrator — OUT OF SCOPE)
   ... business logic → output ring → Journal consumer (owns the Wal):
        for each available event: wal.append(ev)     // buffer + sequence, pure memory
        wal.commit()                                 // write + fdatasync (may span 2 segments)
        journal_cursor.store(durable_lsn, Release)    // gates the publish consumer
```

The component is the `Wal`, owned by exactly one thread. After `commit()` returns `Ok(w)`, records `≤ w` are durable — which is what makes the integrator's `Release` store of the cursor sound. The cursor itself is not part of this component.

---

## 4. Durability Contract (NORMATIVE)

Each invariant maps to tests in §14. All MUST hold on honest hardware (§8.3, §14.8).

- **D1 — Durability on commit.** After `commit()` returns `Ok(w)`, every record with `lsn ≤ w` is durable: it survives an immediate process crash *and* power loss.
- **D2 — Dense, gap-free surviving suffix.** At all times the durable content is a contiguous run of LSNs `P..=k`, where `P` is the `base_lsn` of the *oldest surviving segment* (`P = 1` until the first checkpoint). Recovery MUST never produce an *internal* gap (a missing LSN between `P` and `k`). The LSN space is `[1, u64::MAX]` (v7.1): a log with `last_lsn == u64::MAX` is **at capacity** — no further record can be appended (`LsnExhausted`, §7.1) and none may follow it on disk (§8.1, §8.2). Recovery does **not**, and by design **cannot**, distinguish an authorized prefix deletion (`P > 1` via checkpoint) from an unauthorized one; preventing unauthorized deletion is the integrator's responsibility, anchored by its durable snapshot.
- **D3 — At-most-tail loss on crash.** A crash MAY lose only records appended but not yet covered by a returned `commit()`. It MUST NOT lose any record `≤` the last returned `durable_lsn`.
- **D4 — Torn-tail truncation.** A partial/torn write at the physical tail MUST be detected (length bounds + CRC) and cleanly truncated; the truncated region MUST be invalidated per §8.2. A torn record MUST NOT be surfaced as valid.
- **D5 — Mid-log corruption is fatal, not silent.** A corrupt record that is *not* the tail (a structurally valid record with the correct next LSN exists after it, within the bounded scan window) MUST cause recovery to halt with a distinct, loud error. It MUST NOT be silently truncated (that would discard acknowledged data). This is why the end-of-records sentinel is recognized only by an **all-zero header**, not `rec_type == 0` alone (§8.2 step 1): the CRC covers `rec_type`, so a corruption that zeroes an interior record's `rec_type` byte must fail the CRC and be classified as mid-log corruption, not mistaken for the sentinel.
- **D6 — Read-back fidelity.** Replay MUST return exactly the records appended, in LSN order, byte-identical payloads.
- **D7 — Idempotent recovery.** open→use→close→open→… converges; recovery is deterministic and repeated cycles do not change recovered content or tail state.
- **D8 — Checkpoint safety.** `checkpoint(up_to)` MUST NOT remove any record with `lsn > up_to`, MUST NOT make any retained record unreadable, and MUST preserve D2 over the retained suffix.
- **D9 — Crash-anywhere recoverability.** A crash at any point inside `append`, `commit` (including between the two segment syncs of a split batch), segment roll, or `checkpoint` MUST leave the directory recoverable to a valid dense suffix on next `open`.
- **D10 — No buried garbage / no resurrection.** After a torn tail is truncated and new records are written, a subsequent recovery MUST NOT mistake leftover bytes — including a *stale but CRC-valid* record whose LSN happens to equal the current expected LSN — for a live record. The same holds when the tail was **not** torn: bytes that follow a clean end of records in the active segment (a batch that lost its first block, an interrupted earlier zeroing, a hot copy) MUST NOT be reachable by later commits. (Enforced by zeroing the active segment from the end of records to EOF at **every** recovering `open` — clean end and torn tail alike — §8.2 step 1, §8.2.1.)
- **D11 — Bounded recovery parsing.** Recovery MUST terminate and MUST NOT panic, read out of bounds, allocate unboundedly, or scan unboundedly for *any* input bytes, including adversarially corrupted ones.
- **D12 — Sealed-segment immutability.** Once a segment is *sealed* (a higher-`base_lsn` segment exists), the writer MUST NEVER modify its bytes; it may only be deleted *whole* by checkpoint. Torn-tail invalidation (§8.2.1) touches only the **active** segment, and only during recovery. This is the property external readers and backups rely on (§15) — a sealed segment copied at any instant is byte-identical to the same segment read later, until it is deleted.

### 4.1 Non-guarantees (read carefully)

- **`commit` is NOT atomic.** The WAL provides *per-record* durability and a *monotonic dense prefix* — not all-or-nothing durability of a `commit()` batch. A `commit` batch is a performance grouping (amortize one `fdatasync` over whatever was appended since the last commit), not a transactional unit. If a batch spans two segments (§7.3) and the first segment's `fdatasync` succeeds while the second's fails, the records in the first segment are durable, the rest are lost, and `durable_lsn` reflects exactly the synced prefix (§7.2, §12). This is contract-compliant: the result is still a dense prefix.
- **Single-segment commits only *appear* atomic.** When a whole batch fits in one segment it is covered by one shared `fdatasync`, so a failure loses the whole batch — but this all-or-nothing behavior is *incidental*, not guaranteed. No implementation logic or test MUST assume a `commit` batch is indivisible.
- **The atomicity primitive that IS provided is per-record.** A single record is all-or-nothing via its CRC and (since records never span segments, §5.3) is written within one segment under one `fdatasync`. If a caller needs several events to be atomic together, it MUST model them as a *single* record with a compound payload; it MUST NOT rely on commit-batch grouping for atomicity.
- **The WAL does not authorize prefix deletion.** See D2: a missing segment *prefix* is accepted as an assumed-authorized checkpoint; preventing unauthorized deletion is the integrator's responsibility.

---

## 5. On-Disk Format (NORMATIVE)

All multi-byte integers are **little-endian**. All CRCs are **CRC-32C (Castagnoli)** — hardware-accelerated, strong short-burst detection (same choice as ext4/RocksDB/iSCSI). **Use the `crc32c` crate (Castagnoli), not `crc32fast` (zlib/ISO-HDLC polynomial).**

### 5.1 Directory layout

```
<wal_dir>/
   00000000000000000001.wal      # segment whose first record LSN is 1
   00000000000000100001.wal      # base_lsn = 100001
   00000000000000200001.wal      # active segment (highest base_lsn)
   LOCK                          # advisory exclusive-writer lock file
```

- Filename = `{base_lsn:020}.wal` (20 decimal digits = `u64::MAX` width).
- **No manifest/CURRENT file.** State is derived by listing the directory, sorting segment files by `base_lsn`, and scanning. Rationale: a manifest is one more thing that can desync with reality.
- **Active segment** = greatest `base_lsn`. All others are **sealed**.
- Retained segments MUST form a contiguous suffix; recovery verifies cross-segment LSN continuity (§8.1).

### 5.2 Segment header (fixed 64 bytes at offset 0)

| Offset | Size | Field | Notes |
|---|---|---|---|
| 0 | 8 | `magic` | ASCII `WAL\0SEG1` |
| 8 | 2 | `format_version` | `u16` = 1 |
| 10 | 2 | `flags` | reserved, MUST be 0 |
| 12 | 8 | `base_lsn` | first LSN this segment may contain |
| 20 | 8 | `created_unix_nanos` | informational only; MUST NOT affect recovery (determinism) |
| 28 | 32 | `reserved` | MUST be zero |
| 60 | 4 | `header_crc` | CRC-32C over bytes `[0, 60)` |

A segment with invalid `magic`/`header_crc` is a fatal error (the header is written and synced at creation, before any record — it is never a torn tail).

### 5.3 Record framing

Records follow the segment header, contiguously.

| Offset | Size | Field | Notes |
|---|---|---|---|
| 0 | 4 | `crc` | CRC-32C over bytes `[4, 4 + 16 + length + pad)` — i.e. the rest of the header, the payload, **and** the alignment padding |
| 4 | 4 | `length` | `u32`, payload length |
| 8 | 8 | `lsn` | `u64` |
| 16 | 1 | `rec_type` | `1 = Full`; `0` = zero (never a real record; the end-of-records sentinel is an **all-zero header**, not `rec_type == 0` alone — §8.2 step 1, §5.4); `2..` reserved for future fragmentation |
| 17 | 1 | `rflags` | reserved, MUST be 0 |
| 18 | 2 | `reserved` | MUST be 0 |
| 20 | `length` | `payload` | opaque caller bytes |
| 20+length | `pad` | `padding` | zero bytes to the next 8-byte boundary; `pad = (8 − ((20 + length) mod 8)) mod 8` |

- `crc` is at the front so the reader validates the whole record once `length` is known. `length` and `padding` are inside CRC coverage, so a corrupted length or tampered padding is detected (closes the "hide bytes in padding" gap).
- A record MUST NOT span segments in v1. Therefore (accounting for the 64-byte segment header, the 20-byte record header, and up to 7 padding bytes):

  ```
  max_record_size  ≤  segment_size − 64 − 20 − 7      (i.e. segment_size − 91)
  ```

  **`open()` MUST validate this relation and reject a violating config with `InvalidConfig`** (it is a precondition, not a runtime surprise). Records exceeding `max_record_size` are rejected at `append` with `RecordTooLarge` (no silent truncation, no fragmentation in v1).
- Each segment is independently parseable; recovery of a segment never depends on another segment's *contents*, only on the cross-segment LSN-continuity check (§8.1).

### 5.4 Pre-allocation and the zero region

- On creation a segment is pre-allocated to `segment_size` (`fallocate` / `F_PREALLOCATE`), so the unwritten remainder is zero-filled.
- An **all-zero 20-byte record header** during scan is the **end-of-records sentinel** for a partially-filled or cleanly-rolled segment. It is recognized by the *whole* header being zero, **not** by `rec_type == 0` alone (a `rec_type == 0` header with a non-zero CRC is a corrupt record, classified per §8.2 step 5 — see §8.2 step 1).

---

## 6. Public API (NORMATIVE shape; names may be refined)

```rust
/// Log Sequence Number. Newtype to prevent mixing with byte offsets/counts.
/// Lsn(0) is reserved as "none"; real records are dense starting at 1.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Hash)]
pub struct Lsn(pub u64);

pub struct WalConfig {
    pub segment_size: u64,     // bytes; pre-allocated per segment
    pub max_record_size: u32,  // hard upper bound on a single payload (see §5.3)
}

pub struct RecoveryReport {
    pub oldest_lsn: Lsn,        // P: base of oldest surviving segment (1 if never checkpointed)
    pub durable_lsn: Lsn,      // k: highest recovered durable LSN (== oldest_lsn-1 if empty suffix)
    pub tail_state: TailState,
    pub segments_scanned: usize,
}

// Exhaustive on purpose (owner decision 2026-12-09): adding a variant is a breaking change.
pub enum TailState {
    /// Clean end of records, and nothing non-zero followed it.
    Clean,
    /// A torn tail was detected, truncated, and zeroed at this offset of the active segment.
    TruncatedAt { segment_base: Lsn, offset: u64 },
    /// The records ended cleanly, but non-zero bytes were found after the end of
    /// records in the active segment and were durably zeroed (§8.2.1). Not an error.
    /// `offset` = end of records (where zeroing started); `first_stale` = offset of
    /// the first non-zero byte found. See §8.2.1 for what it does and does not mean.
    StaleBytesCleared { segment_base: Lsn, offset: u64, first_stale: u64 },
}

impl Wal<NullObserver> {
    /// Start an open-time builder from the defaults: seed = Lsn(1), observer = NullObserver.
    /// (v7) `Wal::open(d, c)` ≡ `Wal::options().open(d, c)`.
    pub fn options() -> OpenOptions<NullObserver>;
}

/// (v7) Open-time options that are not steady-state configuration. `WalConfig` is
/// unchanged; future open-time options go here, never as new positional openers.
pub struct OpenOptions<O: DurabilityObserver = NullObserver> { seed: Lsn, observer: O }

impl<O: DurabilityObserver> OpenOptions<O> {
    /// Cold-start seed: the first LSN of a FRESH log (must be ≥ Lsn(1)). Used by replicas
    /// seeded from a snapshot at LSN N (pass N+1). Ignored if `dir` already holds a log.
    pub fn seed(self, initial_lsn: Lsn) -> Self;
    /// Attach a durability observer (changes the `O` type parameter).
    pub fn observer<P: DurabilityObserver>(self, o: P) -> OpenOptions<P>;
    /// Open or create the WAL, running full recovery. Validates the config and the seed.
    pub fn open(self, dir: &Path, config: WalConfig)
        -> Result<(Wal<O>, RecoveryReport), WalError>;
}

impl<O: DurabilityObserver> Wal<O> {
    /// Open or create a WAL in `dir`, running full recovery. Acquires an exclusive
    /// advisory lock on the directory; fails with `Locked` if already held.
    /// `observer` is notified of each durability advance (§15.3); use `NullObserver`
    /// (the default type parameter) to not ship. open() with no observer arg uses Null.
    pub fn open(dir: &Path, config: WalConfig, observer: O)
        -> Result<(Wal<O>, RecoveryReport), WalError>;

    /// Sequence + buffer a record. Pure memory: no syscall, no allocation in steady state.
    /// The record is NOT durable until a later commit() returns Ok covering it.
    /// Errors only on RecordTooLarge or if the handle is poisoned (see §12).
    pub fn append(&mut self, payload: &[u8]) -> Result<Lsn, WalError>;

    /// Make all buffered records durable: write(2) + fdatasync, rolling segments as
    /// needed (a batch MAY span two segments, §7.3). Advances durable_lsn to the highest
    /// LSN whose segment has been successfully synced. Returns that durable watermark.
    /// On sync failure, poisons the handle (§12) after recording any partial progress.
    pub fn commit(&mut self) -> Result<Lsn, WalError>;

    pub fn durable_lsn(&self) -> Lsn;  // highest durable LSN
    pub fn last_lsn(&self) -> Lsn;     // highest assigned LSN (durable or buffered)

    /// (v7) Current retention floor `P`: base LSN of the oldest surviving segment.
    /// Advances on `checkpoint`. Equals `RecoveryReport::oldest_lsn` at open.
    pub fn oldest_lsn(&self) -> Lsn;

    /// Streaming reader for replay. NOT a std::iter::Iterator: the yielded &[u8] borrows
    /// the reader's internal buffer and is valid only until the next call. Zero-copy,
    /// zero per-record allocation. (See §6.1 on why std Iterator cannot express this.)
    /// (v7) Locates the segment containing `from` (§8.5): the cost of positioning is one
    /// segment scan from that segment's start to `from`, not a whole-log scan.
    pub fn reader_from(&self, from: Lsn) -> Result<Reader<'_>, WalError>;

    /// (v7.2) A reader that starts exactly at `pos`, without scanning the segment
    /// prefix (§8.7). `InvalidPosition` (non-poisoning) if `pos` is not a record
    /// boundary of this log; `ContiguityViolation` below `oldest_lsn` (§15.4).
    pub fn reader_at(&self, pos: ReaderPos) -> Result<Reader<'_>, WalError>;

    /// Delete whole segments fully superseded by `up_to` (oldest-first, dir-fsync'd).
    /// MUST preserve D8.
    pub fn checkpoint(&mut self, up_to: Lsn) -> Result<(), WalError>;
}

pub struct Reader<'w> { /* holds open segment + reusable buffer */ }
impl<'w> Reader<'w> {
    /// Lending-style next: the borrow is tied to &mut self, so each item is valid only
    /// until the following call. Returns None at end of log.
    pub fn next(&mut self) -> Option<Result<(Lsn, &[u8]), WalError>>;

    /// (v7.2) Where this reader is (§8.7). `None` when it cannot be resumed.
    /// Pure: no I/O, no allocation.
    pub fn position(&self) -> Option<ReaderPos>;
}

/// (v7.2) An opaque, `Copy` position in the log: "the next record this reader would
/// attempt". It borrows nothing, so it outlives the `Reader` and any `&mut Wal` call.
/// No public constructor: a position only ever comes from `Reader::position`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReaderPos { /* segment_base: Lsn, offset: u64, next_lsn: Lsn — private */ }

impl ReaderPos {
    /// The LSN of the record at this position (the next one a resumed reader yields).
    pub fn next_lsn(&self) -> Lsn;
}
```

**(v7) Why a builder for the seed, not a `WalConfig` field or more `open_*` functions.** A new `pub` field breaks every exhaustive `WalConfig { .. }` literal (source-breaking for the published crate), and a one-shot seed that is ignored on any existing log is not a steady-state config property. Seed and observer are independent optional dimensions (four combinations already, more plausible later — e.g. a read-only mode), and the seed+observer case is a real need: a replica seeded from a snapshot may also host downstream consumers off its observer (replica spec §7.1). A builder keeps that a two-method chain instead of a function cross-product.

### 6.1 Why `reader_from` is not a `std::iter::Iterator`

The standard `Iterator::next(&mut self) -> Option<Self::Item>` requires `Item` to be independent of the per-call borrow of `self`, so it **cannot** yield a `&[u8]` borrowed from the iterator's own reused I/O buffer (the lending/streaming-iterator problem). The inherent `Reader::next` above ties the borrow to `&mut self` per call, which compiles and stays zero-copy. *Alternatives the agent MAY choose instead, with trade-offs:* (a) yield owned `Vec<u8>`/`bytes::Bytes` and implement real `Iterator` (allocates per record — acceptable only if replay throughput is not critical); (b) an mmap-backed reader yielding `&'w [u8]` borrowed from a mapping with the `Wal`'s lifetime, which *can* implement `Iterator` (at the cost of the mmap complexity this design otherwise avoids). The streaming `Reader` is the default.

### 6.2 Single-writer enforcement
The write handle MUST be `Send` but **not `Sync`**; write methods take `&mut self`. Concurrent writers are a compile error. `open` MUST take an OS advisory exclusive lock (`flock` on `LOCK`) so a second *process* cannot open the same WAL for writing; failure is `Locked`.

> **Integrator note — transient `Locked` after a writer crash.** When a writer process dies (crash or kill), the OS releases its `flock` as part of process teardown, which can complete *slightly after* the process is otherwise gone. A crash-recovery path that immediately reopens the same directory may therefore observe a brief, spurious `Locked` even though no live writer holds it. Integrators SHOULD tolerate a **bounded transient `Locked` on the crash-recovery reopen** (retry with a short backoff, e.g. up to ~1 s) rather than treat the first `Locked` as fatal; a `Locked` that persists past that window is a genuine concurrent-writer error. (This is observable POSIX `flock` semantics, not a WAL defect — the §14.4a process-crash tests reopen via exactly such a bounded retry.)

---

## 7. Write path (NORMATIVE)

### 7.1 `append` (segment-agnostic, pure memory)

1. Reject if `payload.len() > max_record_size` (`RecordTooLarge`).
2. Reject if the handle is poisoned (`§12`).
3. **(v7.1)** Reject if `last_lsn == u64::MAX` (`LsnExhausted`): the LSN space is exhausted. This is **not** a poison condition (§12) — nothing is modified (`last_lsn`, the staging buffer and the poison flag are untouched), a `commit` of already-appended records still succeeds, reads still work, and every further `append` returns `LsnExhausted` again. The integrator's recovery path is to rotate to a new log.
3a. Assign `lsn = last_lsn + 1` (checked, never saturating — `Lsn::checked_next`).
4. Encode the framed record into a reused in-memory staging buffer (no allocation in steady state). Update `last_lsn`.
5. Return `lsn`.

`append` performs **no I/O and no segment logic.** It does not know or care about segment boundaries. This preserves the pure-memory, allocation-free property the LMAX latency model depends on.

### 7.2 `commit`

1. If the staging buffer is empty, return `durable_lsn` unchanged.
2. Map the buffered bytes onto segments and write them, splitting at segment boundaries (§7.3). For each segment touched, in order: `write_all` the bytes destined for that segment (single `write(2)` per segment at the tracked offset), then `fdatasync` that segment (on macOS, `F_FULLFSYNC` — §8.3). After each segment's successful sync, advance `durable_lsn` to the highest LSN written to that segment.
3. On full success, clear the staging buffer and return `durable_lsn` (= `last_lsn`).
4. On any `write`/`fdatasync` error, **poison** the handle (§12). `durable_lsn` retains whatever was achieved by already-synced segments (it advances monotonically and never regresses). Return the error.

`append` is pure memory; `commit` is the only place that touches segments, fsyncs, or rolls. The group-commit batch is "everything appended since the last commit."

### 7.3 Commit-time segment boundary split

When the buffered records do not all fit in the active segment's remaining space, `commit` writes them across segments. The split MUST be performed on **whole-record boundaries** — never by slicing the staging buffer at a raw byte offset, which could split a single record across two segments and violate §5.3.

Loop until the staging buffer is fully written:

1. Determine the **prefix of whole records** that fits in the active segment's remaining space (sum of framed record sizes ≤ remaining space). This prefix MAY be empty (see below).
2. If the prefix is **non-empty**: `write_all` those whole records into the active segment, `fdatasync`, and advance `durable_lsn` to that prefix's last LSN. If records remain in the buffer, the active segment is now **sealed**.
3. If records remain in the buffer (the prefix did not cover everything): **roll** (§7.4) to a new segment whose `base_lsn` = the LSN of the first not-yet-written record. Continue the loop.

**Empty prefix is valid and MUST be handled (no deadlock).** If not even the first buffered record fits in the active segment's remaining space, the prefix is empty: write nothing, seal the active segment as-is (its remaining bytes are pre-allocated zeros, which serve as the §8.2 end-of-records sentinel — no write needed), roll (§7.4), and continue. A naive `while !buffer.is_empty()` that assumes progress on every iteration would otherwise spin forever on this case; the implementation MUST treat "seal + roll" as progress.

**Termination guarantee.** The §5.3 bound `max_record_size ≤ segment_size − 64 − 20 − 7` ensures *any* single record fits in a *fresh* segment. So an empty prefix can occur at most once per record before a roll, and after that roll the first record always fits — the loop strictly progresses and cannot spin.

A single batch MAY span more than two segments if it is large relative to `segment_size`; the implementation MUST handle the general N-segment case, not just two. Each segment touched gets its own `fdatasync` and its own monotonic `durable_lsn` advance — recall (§4.1) this means a `commit` is **not** atomic across the split.

Because a roll only happens here (during `commit`), every record of a sealed segment is durable before anything is committed into a later segment — sealed segments therefore never contain a torn tail (relied on in §8.2). **This needs §8.1 step 5.** A roll after a non-empty prefix has just synced the segment it seals. An **empty-prefix** roll seals without a sync of its own; the bytes it seals were either synced by an earlier `commit` of this handle or were found on disk by `open`, which syncs every recovered segment before it returns (§8.1 step 5). Without that step the second case would seal bytes that are only in the page cache.

### 7.4 Segment roll

To create a new segment with `new_base`:

1. Create `{new_base:020}.wal` (`O_CREAT|O_EXCL`).
2. `fallocate` to `segment_size`.
3. Write the 64-byte header (with `header_crc`).
4. `fdatasync` the new file (header durable).
5. **`fsync` the directory** so the new filename is durable. *(Skipping this is the classic gotcha; see §14.4d.)*
6. Switch the active segment; reset write offset to 64.

A crash between any of these steps MUST be recoverable (§8.4).

Step 5 makes a segment's name durable *inside* the WAL directory. The WAL directory's **own** name is made durable by `open`, not by roll: see §8.4.1.

### 7.5 Allocation discipline
Steady-state `append` + `commit` (no roll) MUST perform **zero heap allocations** (reused staging and I/O buffers). Tested in §14.7.

---

## 8. Recovery path (NORMATIVE)

Runs in `open`, single-threaded, before any append.

### 8.1 Segment discovery and contiguity

1. List `<wal_dir>`, collect `*.wal`, parse `base_lsn` from each filename, **sort ascending** (never rely on directory iteration order — determinism).
2. Validate each segment header (§5.2). A bad header on any **sealed** segment is fatal.
3. Recover each segment's record range (§8.2). Verify **cross-segment continuity**: for each adjacent pair, `prev_segment_max_lsn + 1 == next_segment.base_lsn`; **(v7.1)** if `prev_segment_max_lsn == u64::MAX` the log is at capacity and **no segment may follow** — a following segment (populated or empty) is `ContiguityViolation`. An internal gap here is fatal (`ContiguityViolation`, violates D2). **An empty segment has no `max_lsn` and MUST NOT participate as `prev_segment` in this check.** An empty segment is only valid as the **active** (highest-base) segment — e.g. after a crash immediately following a roll (§8.4) — in which case there is no subsequent segment to validate against. An empty *sealed* (non-highest-base) segment is a `ContiguityViolation` (fatal): a sealed segment must contain at least one record, since a roll only occurs to write records that did not fit.
4. `oldest_lsn (P)` = base of the lowest segment. `durable_lsn (k)` = max LSN of the active segment after its tail handling; for an **empty active segment**, `k = base_lsn − 1` (e.g. base 101 ⇒ `durable_lsn = 100`, matching the prior segment's max). A missing *prefix* (`P > 1`) is accepted silently (authorized-checkpoint assumption; see §4 D2).
5. **Make the recovered log durable (NORMATIVE; D1, D3).** **`open` never reports a `durable_lsn` that covers anything it has not made durable.** When `open` recovers an existing log, then after recovery has accepted the segments (steps 1–4 and §8.2, including the zeroing of the active segment's tail, §8.2.1) and before `open` returns `Ok`:
   1. it calls the durable data sync (§8.3: `fdatasync`; macOS `F_FULLFSYNC`) on **every retained segment**, sealed and active, including an active segment that holds no record;
   2. it fsyncs the WAL directory once.

   - **Why.** Recovery accepts what it can *read*, and a read is served from the page cache whether or not the bytes ever reached stable storage. Without this step `open` reports as durable: records written by a process that died before its `fdatasync` returned; every segment of a log copied in by a restore (§15.6); a segment that a crashed roll or cold start created but never fsynced the directory for (§8.4); and an adopted empty segment whose header was never synced. A later commit does not repair this: an empty-prefix roll (§7.3) seals the active segment **without** a sync, so the unsynced bytes become a sealed segment and the next power loss leaves an internal gap after a returned `Ok` (D1, D2, D3, D9).
   - **Unconditional, and the only sync of the zeroing.** There is no branch that avoids a sync. The data sync of the **active** segment is also the one sync that makes the §8.2.1 zeros durable: recovery writes them and does not sync them itself, so this step MUST run after §8.2 has finished with the active segment. (One sync, not two: with a second sync inside the zeroing, removing either one went unnoticed by every test.)
   - **Syscall sequence of a recovering `open` (what §14.4i K2 / §14.4j N4 pin):** read every segment; on the active segment, `pwrite` zeros over `[X, segment_size)` (after a read of that range when the end was clean); no `pwrite` on any sealed segment; one data sync per segment, the active segment's after its last `pwrite`; one `fsync` of the directory; one `fsync` of its parent, last.
   - **Then the directory's parent.** After sub-steps 1 and 2, `open` fsyncs the **parent** of the WAL directory (§8.4.1 rule 3), as its last sync before it returns `Ok`. Sub-steps 1–2 make the log's contents and the segments' names durable; the parent fsync makes the directory's own entry durable. Its tolerated failures are §8.4.1's, not this step's: sub-steps 1 and 2 tolerate nothing.
   - **A cold start is unchanged:** segment creation syncs the new segment and the cold start fsyncs the directory (§7.4, §8.4), and §8.4.1 covers the directory's own entry.
   - **This step changes no byte,** so D7 (idempotent recovery) and D12 (sealed-segment immutability) are unaffected by it. (The §8.2.1 zeroing that precedes it writes the active segment only; a second `open` finds an all-zero tail and reports `Clean`.)
   - **Errors.** A data-sync failure is returned as `FsyncFailed`, a directory-fsync failure as `Io`. A sealed segment that cannot be reopened for its sync (the implementation closes each sealed segment after reading it and reopens it here), or a directory that cannot be opened, is also `Io`. No `Wal` handle exists yet, so nothing is poisoned and the directory lock is released; see §12 for what such a failure leaves undetermined.
   - **Cost.** One data sync per retained segment, one directory fsync and one fsync of the directory's parent (§8.4.1) per `open` of an existing log. `open` is not latency-critical, and on an already-durable log the sealed segments' syncs have nothing to write; the active segment's sync writes its tail, which §8.2.1 has just zeroed (up to one segment). A clean-shutdown marker that would skip the step is deferred (§17 Decision 9).
   - **Prior art (§18).** PostgreSQL fixed the same bug the same way (fsync the data directory at startup after a crash); KAFKA-10101 is the same class of bug; Rebello et al. (ATC '20) and RocksDB's lost-buffered-write work are the general statement that recovery must rely on on-disk state, not the page cache.

### 8.2 Intra-segment scan, tail handling, and corruption detection

Scan each segment from offset 64, tracking `expected_next_lsn`.

For each record:
1. If `< 20` bytes remain ⇒ **end of this segment's records.** Otherwise the end-of-records **sentinel** is an **all-zero 20-byte header** (`rec_type == 0` **and** the remaining header bytes — CRC, `length`, `lsn`, reserved — all zero); a header that matches the sentinel ⇒ **end of this segment's records.** A record with `rec_type == 0` but a **non-zero CRC** is **not** a sentinel: it is an `Invalid` record subject to the step-5 tail-vs-corruption classification. (Rationale: the CRC covers `rec_type`, so a corruption of an interior record's `rec_type` to `0` MUST surface as fatal mid-log corruption — D5; recognizing the sentinel by `rec_type == 0` alone bypasses the CRC and is a D3/D5 silent-truncation hole. A genuine sentinel only ever arises from the pre-allocated zero region or the §8.2.1 post-truncation zeroing, both all-zero.) **(kickoff N) What a clean end at offset X means for the bytes after it:** in a **sealed** segment, nothing — recovery does not read `[X + 20, segment_size)` and never writes it (D12; nothing is appended there and the reader moves to the next segment at X). In the **active** segment an all-zero header proves nothing about what follows it (a batch can lose its first block; an earlier zeroing can be interrupted), so recovery **reads `[X, segment_size)`**, notes the offset of the first non-zero byte if there is one, and then **zeroes `[X, segment_size)` unconditionally** (§8.2.1). The tail state is `StaleBytesCleared { offset: X, first_stale }` if a non-zero byte was found and `Clean` otherwise; `durable_lsn` is the last valid LSN before X in both cases. The read uses one bounded buffer (D11, §8.5); bytes past the physical end of a short file count as zero.
2. Bound `length`: if `length > max_record_size` **or** `20 + length + pad > remaining_segment_bytes` ⇒ record invalid at this offset (candidate boundary; step 5).
3. Read payload + padding. Short read ⇒ invalid (step 5).
4. Compute CRC-32C over `[4, 4+16+length+pad)`; compare to `crc`. Check `lsn == expected_next_lsn`. Either mismatch ⇒ invalid (step 5).
5. **Classification of an invalid record at offset X:**
   - **Sealed segment:** every record of a sealed segment is durable before anything is committed into a later segment (§7.3; true only given §8.1 step 5, because an empty-prefix roll seals without a sync), so sealed segments contain **no torn tail.** Any invalid record before the zero sentinel is **fatal corruption** (`Corruption`). No forward scan.
   - **Active segment:** perform a **bounded forward scan** — from `X+8`, step forward (8-byte aligned) at most `max_record_size + 28` bytes (record header + max padding), attempting to parse a structurally valid record whose `lsn >= expected_next_lsn`. (Every genuine continuation has `lsn >= expected_next_lsn`; soundness against a coincidental stale match rests on the §8.2.1 zeroing keeping the post-tail region clear within the bound. See the v6 → v6.1 changelog for why this is `>=` and not `==`.)
     - **Found ⇒ mid-log corruption ⇒ FATAL** (`TornMidLog`). The found record proves data after X was genuine and acknowledged; truncating would silently drop it (D5). *(This inference is sound because every prior truncation zeroed the post-tail region — §8.2.1 — so no stale-but-valid record can appear here; a valid record after a gap is therefore real corruption, not resurrection.)*
     - **Not found within the bound ⇒ torn tail.** Truncate logically at X, then **physically invalidate** the region from X to segment EOF, and record `TailState::TruncatedAt`; `durable_lsn` = last valid LSN before X. The invalidation MUST be durable before `open` returns (see §8.2.1). No read of `[X, segment_size)` is needed here: non-zero bytes after a torn record are expected.
6. On a valid record: record `(lsn → offset)` into the **sparse index** (see §8.5), set `expected_next_lsn = lsn + 1`, advance by the padded record size.
7. **(v7.1) At capacity.** If the valid record's `lsn == u64::MAX` there is no `expected_next_lsn`: the only legal continuation is the end of records (step 1 — the all-zero sentinel or `< 20` logical bytes). Any further bytes that are not the sentinel — whether they decode as a valid record (e.g. a duplicate `u64::MAX`) or as an invalid one — are fatal **`Corruption`** at that offset (no writer can produce them; §8.2.1 zeroing guarantees a genuine tail is zero), in active and sealed segments alike. The step-5 forward scan / torn-tail path does **not** apply. **Single exception:** if the file *physically* ends fewer than 20 bytes past that offset and every remaining byte is zero, that is the zero region cut short (§14.4f truncation / a partial §15.6 backup copy), classified exactly as truncation at any other LSN: active ⇒ torn tail at that offset (`TruncatedAt`, durably zero-extended per §8.2.1), sealed ⇒ `Corruption`. Recovery still terminates, reads at most 19 extra bytes, and never panics (D11). **(kickoff N)** The all-zero sentinel right after a `u64::MAX` record **is** the legal end of records, so this step's `Corruption` does not apply to bytes that lie **beyond** that sentinel in the active segment: they are handled by step 1 like at any other LSN (`StaleBytesCleared`, zeroed, `durable_lsn = u64::MAX`; pinned by `tests/stale_tail.rs` N3 (g)).

#### 8.2.1 Physical invalidation of the active segment's tail (NORMATIVE)

**At every `open` that recovers an existing log**, with X the offset where recovery of the **active** segment ended — the truncation point of a torn tail (§8.2 step 5) **or a clean end (§8.2 step 1)** — the bytes from X to segment EOF MUST be made to read as zero **and that zeroing MUST be durable before `open` returns**, so that (a) no stale, possibly-CRC-valid record can be resurrected on a later recovery or reached by later commits (D10, D6), and (b) the zero region serves as the end-of-records sentinel (§5.4). The region MUST extend to **segment EOF**, not a bounded window: a previous generation may have written a longer record past X, and a shorter overwrite would otherwise leave a stale valid record exposed beyond any fixed bound.

- **Unconditional (owner decision 2026-12-05).** The zero write is issued whether the tail was torn or clean, and on a clean end whether or not the verify read of §8.2 step 1 found a non-zero byte. That read is served from the page cache, and after a failed sync of an earlier zeroing in the same boot the cache can hold clean zero pages over stale bytes on disk (§12); "zero only if the read found something" would skip exactly then. The read exists only to produce the `StaleBytesCleared` report.
- **Active segment only.** A sealed segment is never written (D12) and is not read beyond its clean end. Stale bytes beyond a clean end in a sealed segment are out of scope: nothing is appended there and the reader moves on at the clean end. After a §8.4 discard, the segment that becomes the active one is zeroed like any active segment. A cold start is unchanged: a segment `open` has just created is not zeroed again.
- **One sync.** Recovery does not sync the zeros itself. §8.1 step 5 follows and issues the one data sync of the active segment; that sync is what makes them durable, and `open` reports `durable_lsn` only after it. (An unsynced zeroing is etcd issue #22709, §18: a second crash brings the residue back.)
- **What `StaleBytesCleared` means.** Non-zero bytes followed the end of records in the active segment and were erased. Nothing at or below the reported `durable_lsn` was removed. Three known causes: the storage lost or reordered writes of an unacknowledged batch; an earlier recovery's zeroing was interrupted; the directory was restored from a copy taken while the writer was running. The same bytes can also come from a zeroed block **inside acknowledged data**: the format cannot tell these apart, the records after the hole are erased, and the report is the only trace. The integrator must compare `durable_lsn` with what it was acknowledged.
- **Determinism (D7).** A second `open` right after the first finds an all-zero tail and reports `Clean`.
- **Cost.** Every recovering `open` reads (clean end) and rewrites up to one segment and syncs it. Unwritten extents become written, and snapshot, thin-provisioned or copy-on-write storage takes up to a full-segment delta per restart. Measured: §17 Decision 10.

- **Normative path — explicit zero write.** `pwrite` zero bytes over `[X, segment_size)` (the segment is fully pre-allocated, so these blocks already exist), then `fdatasync`. This is a pure *data* write over allocated blocks: there are **no alignment constraints**, and `fdatasync` is **sufficient and correct** (no metadata change). It is filesystem-independent. The `fdatasync` is §8.1 step 5's, issued once after the write. The cost of the zero **write** — up to `segment_size` of zeros — is incurred at every recovering `open` (startup-only; §17 Decision 10 has measurements) — acceptable, since recovery is not latency-critical. A physically short active segment is extended back to `segment_size` by this write, which can fail with `ENOSPC`.
- **Optional optimization — hole punch.** `fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)` over `[X, segment_size)` is cheaper (it deallocates blocks; partial blocks at the edges are zeroed, so there is *no* alignment hazard). **However**, it mutates the extent tree (metadata), and its crash-durability is filesystem-dependent — so if used it MUST be followed by a **full `fsync`** (not `fdatasync`; on macOS, `F_FULLFSYNC`), and it MUST be validated on each target filesystem by §14.4g's power-loss assertion. It is **not** the default; choose it only with that validation in place.

The bounded scan makes recovery `O(segment) `with a small constant and immune to the garbage-CRC DoS (D11). Zeroing the active tail at every recovering `open` guarantees no stale record survives to be resurrected (D10) and keeps the active-segment corruption inference sound (D5).

### 8.3 Durability semantics by platform
**Platform tiering (v1):** **Linux** is the production target and the only platform on which the hardware-durability gate (§14.8) runs. **macOS** is a dev/correctness target — unit/property/fuzz tests run and `F_FULLFSYNC` is honored, but it carries **no production durability claim** and is **not** subject to §14.8. **Windows is out of scope for v1** (the `FlushFileBuffers` path below is a future addition, untested in v1).

- **Linux:** `fdatasync` (via `File::sync_data` / `rustix`) suffices for record data (segment pre-allocated ⇒ no metadata change on append). Segment *creation* requires file `fsync` **and directory `fsync`**.
- **macOS/APFS:** plain `fsync` does **not** flush the drive cache. Durability REQUIRES `fcntl(fd, F_FULLFSYNC)` everywhere this spec says "durable." (Frequent, severe portability bug.)
- **Windows (future, out of scope v1):** `FlushFileBuffers`; directory-durability semantics differ — document and test before claiming support.

### 8.4 Crash-during-roll / crash-during-checkpoint / cold start
- **Cold start (empty directory):** `open` creates `{seed:020}.wal` with `base_lsn = seed`, where `seed` is the `OpenOptions` seed (`1` by default and for `open`/`open_with` — i.e. `00000000000000000001.wal`); `oldest_lsn = seed`, `durable_lsn = seed − 1`, `tail_state = Clean`. The first `append` yields `Lsn(seed)`. (v7: a cold start at `N` is byte-identical in structure to the post-checkpoint state `P = N` that recovery already handles — §8.1 / §4 D2.)
- **Empty active segment** (valid header, rest zero): adopted as active with no records; `durable_lsn = base_lsn − 1` (§8.1). Such a segment may be the residue of a crash after its creation and before the directory fsync, so neither its header nor its name is known to be durable; §8.1 step 5 syncs it and fsyncs the directory before `open` returns, so nothing is later committed into a file whose name could vanish.
- **Highest-base file with absent/incomplete header** (crash after create/fallocate, before/after partial header write, before dir fsync): recovery MUST discard it (unlink) and treat the prior segment as active. If that empties the directory (a crashed cold start), recovery cold-starts — **at the seed** of the current `open` (v7). No durable record is lost either way: the header is synced before any record.
- **Split-batch crash** (crash after the first segment's `fdatasync`, before the second's): the first segment's records are durable and recovered; the second segment may be empty/torn and is handled by §8.2. Recovery yields a valid suffix (D9).
- **Interrupted checkpoint** (oldest-first deletion): survivors remain a contiguous suffix; recovery proceeds from the lowest survivor.

#### 8.4.1 Durability of the WAL directory itself (NORMATIVE)

Fsyncing `dir` (§7.4 step 5) makes a segment's name durable inside `dir`; it does nothing for `dir`'s own entry in **its** parent. Without the rule below, a power loss after a `commit() → Ok` may by POSIX remove the whole directory (D1).

1. **Levels this call creates.** `open` does not use `create_dir_all`. It walks explicitly: for each missing ancestor of `dir` and for `dir` itself, top-down, `mkdir` it and then fsync its parent directory, before going on.
2. **Every cold start.** Whenever `open` cold-starts (recovery found no log, including the discard-to-empty case above), it fsyncs the parent of `dir` once more after the first segment is created and `dir` is fsynced, before `open` returns. This covers a directory that an earlier `open` created and then crashed (process crash) before its parent fsync.
3. **Every recovery.** Whenever `open` recovers an existing log, it fsyncs the parent of `dir` after §8.1 step 5 has synced every retained segment and fsynced `dir`, as the last sync before `open` returns `Ok` and reports `durable_lsn`. So **every successful `open` fsyncs `dir`'s parent before it returns**. The recovery case covers a directory whose own entry was never made durable although it holds a log: a pre-existing directory that an earlier `open` cold-started before dying short of rule 2's fsync, and a log copied into place by a restore (§15.6). Two failures of the parent fsync of rules 2 and 3 are tolerated, and nowhere else:
   - **3a. The parent of a pre-existing `dir` cannot be opened.** If `dir` already existed when this call started and **opening** its parent fails with `PermissionDenied`, the fsync is skipped. A pre-provisioned directory under a parent the process cannot read is the deployment's responsibility. A recovered directory always pre-existed. Any other error from opening the parent is returned as `WalError::Io`.
   - **3b. The parent's file system has no directory fsync (`EINVAL`).** If the `fsync` of the opened parent returns exactly `EINVAL`, it is treated as success: nothing more can be done. Linux returns `EINVAL` for a directory fsync on squashfs, erofs, procfs and sysfs (observed on kernel 6.18; tmpfs, ext4 read-write and read-only, and overlayfs return success). This applies on both branches and whether or not `dir` pre-existed. Without it, a WAL directory that is a volume mounted under such a parent would fail every `open`. Every other errno from that `fsync` is returned as `WalError::Io`.
   - **Strict everywhere else.** The fsync of `dir` itself (§7.4, §8.1 step 5, §8.4, §9), and rule 1's per-level parent fsync for a level this call created, tolerate nothing: any failure is `WalError::Io`.
   - **After a failure.** An `Io` from this fsync on the recovery branch can follow a torn-tail truncation that recovery already made durable (§8.2.1). That is harmless: the next `open` finds a clean tail and recovers the same log (D7).
   - **Prior art for 3b (§18).** PostgreSQL and Redis ignore `EBADF` / `EINVAL` on a directory fsync, Pebble ignores `EINVAL` (on AIX), SQLite and Lucene ignore every directory-fsync error; etcd, RocksDB, LevelDB, WiredTiger, TigerBeetle and raft-engine tolerate none. Every tolerant system applies its tolerance to all directory fsyncs; this rule is narrower (the parent only, `EINVAL` only).
4. **Path details.** The parent of a bare relative path is `.`; the filesystem root has no parent (skipped). The parent is taken lexically from the path given to `open`. The fsync is the same call as every other directory fsync (§7.4 step 5, §8.3).
5. **Errors.** No `Wal` handle exists yet when these run, so a failure is an ordinary `Err` from `open`; nothing is poisoned (§12).

**Invariant:** `open` never returns `Ok` unless the parent of `dir`, and the parent of every level it created, has been fsynced (subject to the two tolerated failures of rule 3, which apply to the parent of `dir` only).

**Limits (follow from the rule; accepted as built):**

- **A symlinked `dir`.** The parent is lexical (rule 4), so when `dir` is a symlink to a directory the fsynced parent is the directory holding the **symlink**, not the parent of the symlink's target. The durability of the target directory's own entry is the deployment's responsibility.
- **A directory left behind by a failed creating `open`.** If `open` creates `dir` and then fails at the parent fsync, it returns the error but does not remove `dir`. A later `open` finds `dir` already there and treats it as pre-existing: it cold-starts and applies rule 2, so under a parent that cannot be opened (`PermissionDenied`) that later `open` **succeeds** by the tolerated-failure rule (3a), with the entry's durability left to the deployment.
- **A skipped parent fsync is silent.** When rule 3a or 3b applies, `open` returns `Ok` and reports nothing: no error, no field in `RecoveryReport`. The durability of `dir`'s own entry is then the deployment's responsibility.
- **`EINVAL` on other file systems is untested.** Rule 3b was observed on the file systems named there. It has not been tested on NFS, CIFS, 9p, virtiofs or FUSE; a FUSE server can return any errno from a directory fsync, so there `EINVAL` need not mean "no directory fsync".
- **A restored directory needs no parent fsync of its own** (§15.6): the first `open` issues it (rule 3), subject to the same two tolerated failures and to the symlink limit above.

### 8.5 Memory discipline during recovery
Recovery MUST NOT materialize payloads in memory. It retains at most a **sparse index**: per segment, `(base_lsn, path, max_lsn)`, and optionally a coarse `(lsn → offset)` map for seeking. `reader_from(from)` locates the containing segment and scans within it from the start, skipping to `from`. Memory is `O(num_segments)`, not `O(num_records)` and never `O(total_bytes)`.

**(v7 conformance note)** `reader_from(from)` MUST locate the containing segment (greatest `base_lsn ≤ from`, via the sorted per-segment index) and scan **that** segment from its start, skipping to `from`. It MUST NOT open the oldest segment of the log. Memory discipline unchanged. (v6's implementation opened the oldest segment and skipped forward through the whole retained log — correct records, wrong cost; fixed in v7.)

**(v7.2 note)** `reader_at` (§8.7) starts at a recorded position and does not scan the prefix; `reader_from` is unchanged.

### 8.6 Determinism
Recovery MUST be a pure function of on-disk bytes — no wall clock, no environment, no filesystem iteration order. `created_unix_nanos` is informational and MUST NOT influence any decision.

### 8.7 Resumable reader position (v7.2, NORMATIVE)

`reader_from(from)` positions by scanning the containing segment from its base (§8.5), and a `Reader` borrows `&Wal`, so it cannot be kept across calls that need `&mut Wal`. A consumer that reads in bounded steps therefore carries a **`ReaderPos`** between steps: `Reader::position()` reports where a reader is, and `Wal::reader_at(pos)` starts a later reader there.

#### `Reader::position`
- It returns the position of the next record the reader would attempt: the base LSN of the segment it is in, the byte offset in that segment, and the LSN that record must carry.
- It is pure: no I/O, no allocation.
- Immediately after `reader_from(from)`, before any `next`, the position is the **start of the containing segment** (offset 64), not `from`, and `position().next_lsn()` is that segment's base LSN. The reader has not skipped yet; the skip happens inside the first `next`, and records below `from` are never yielded.
- **A position does not carry `from`.** If a reader ends before it reaches `from` (for example `reader_from(Lsn(100))` on a log that ends at 10), its end position has `next_lsn = 11`, and a reader resumed there later yields from 11, not from 100.
- After `next` yields record `n`, `position().next_lsn() == n + 1`.
- At a **clean end of log**, `position` is still `Some`: the end position. A clean end means `next` returned `None` because the scan of the **last** segment reported `ScanOutcome::CleanEnd`, i.e. the sentinel, or fewer than 20 bytes left in a segment filled to the brim. A reader resumed there later yields whatever was committed since. The implementation therefore records that the final outcome was `CleanEnd` and keeps that segment's index and offset.
- It returns `None` when the reader cannot be resumed:
  - after it yielded LSN `u64::MAX` (nothing can follow, v7.1);
  - after `next` returned `Some(Err(_))`;
  - after the stream ended on an invalid record or an LSN-continuity break, i.e. any end other than `CleanEnd` in the last segment.

#### `Wal::reader_at`
`reader_at(pos)` MUST NOT scan the segment prefix. What it guarantees depends on where `pos` came from:

- **A genuine position:** one returned by `Reader::position()` on this log, with no torn-tail truncation below it since (see "Reopen" below). `reader_at(pos)` MUST succeed, or fail with `ContiguityViolation` exactly when `reader_from(pos.next_lsn())` would. On success it yields **exactly** what `reader_from(pos.next_lsn())` yields.
- **Any other value** (forged, or from a different log; `ReaderPos` has no public constructor): no panic, bounded I/O, and either an error or a dense run of CRC-valid records starting at `next_lsn`.
  - Exact equivalence cannot be promised here without a prefix scan. Payloads are opaque, so a payload may itself contain bytes that form a CRC-valid record at an 8-aligned offset, and no local check can tell that from a real record boundary.

Checks, **in this order**:

1. `pos.next_lsn < oldest_lsn` ⇒ `ContiguityViolation`. This is the same fatal gap as `reader_from` (§15.4).
2. **Segment-base rule.** If `next_lsn` equals the base of a live segment `j`, the reader starts at the beginning of segment `j` (offset 64), whatever `segment_base` and `offset` say. No further check applies.
   - This is exactly `reader_from(base_j)`, which scans no prefix.
   - It is what keeps a sealed-segment-end position valid after `checkpoint` deletes that segment: the reader finishes a segment, the position still names it, and its `next_lsn` is the next segment's base.
3. Structural checks; any failure ⇒ `InvalidPosition`:
   - `segment_base` is the base of a live segment, at index `i`;
   - `64 ≤ offset ≤ segment_size`, and `offset` is a multiple of 8;
   - `segment_base < next_lsn`; and if segment `i + 1` exists, `next_lsn <` its base. (The equal cases were taken by rule 2.)
4. One read at `offset` (the same bounded `read_record_at` the reader uses):
   - a valid record with `lsn == next_lsn` ⇒ `Ok`;
   - a valid record with any other LSN, or an invalid record ⇒ `InvalidPosition`;
   - `CleanEnd` ⇒ `Ok` only if segment `i` is the active one and `next_lsn > durable_lsn` (a genuine end of log). Otherwise ⇒ `InvalidPosition`. On a non-poisoned handle the file holds exactly the records `≤ durable_lsn`, because staged records are not in the file, so this test is both necessary and sufficient.

Consequences:
- A position stays valid across `append`, `commit` and roll on the same handle. Sealed segments are immutable (D12), and the active segment only grows.
  - An end position in the active segment becomes "a record with `lsn == next_lsn`" after the next commit.
  - It falls under the segment-base rule if the segment is sealed without another record (the empty-prefix roll, §7.3).
- **Reopen.** A position survives closing and reopening the same directory if its `next_lsn ≤ durable_lsn + 1` as recovered. A position above that pointed into a tail that recovery truncated and zeroed.
  - Right after the reopen, `reader_at` on such a position reads zeros with `next_lsn > durable_lsn`, so it returns `Ok` and yields nothing.
  - After later commits it is no longer a genuine position. **The caller MUST discard, at reopen, every position with `next_lsn > durable_lsn + 1`.** `reader_at` cannot detect this later.
- Every record any reader yields is still CRC-checked and LSN-checked by `Reader::next`, exactly as before.
- The equivalence is stated for a **non-poisoned** handle. On a poisoned handle the file may hold written-but-unsynced records above `durable_lsn`. `reader_from` already exposes them; `reader_at` adds nothing new. Neither has a contract there.

**Cost.** `reader_at` costs one segment-file open plus one record read. `Reader::next` is unchanged; its zero-allocation guarantee (§14.7) is unchanged. The first `reader_from` of a multi-step read still pays one prefix skip, inside a single `Reader::next` call that cannot be chunked — once per session, not once per step.

*Defence in depth (implementation note):* the rule-3 alignment/bounds checks have no stream-level falsifier — with them removed, rule 4's single read still rejects every misplaced offset, or accepts only a clean end that yields nothing (which is also what `reader_from(next_lsn)` yields there). They are kept regardless: they are cheap, they keep the read inside the segment by construction, and the unit rule table (`v72_reader_at_rejects_forged_positions`) pins the `offset > segment_size` case.

---

## 9. Checkpoint / retention (NORMATIVE)

- A segment covering `[b, b')` (where `b'` is the next segment's base) is deletable iff `b' − 1 ≤ up_to`.
- The **active segment is never deleted.**
- Deletion proceeds **oldest-first**, then the directory is `fsync`'d. At any crash point survivors remain a contiguous suffix (D8/D9).
- Checkpoint only unlinks whole files; it never rewrites or compacts contents.
- Checkpoint advances `oldest_lsn (P)`.
- **The safe bound is the durable *snapshot* LSN, not the durable *record* LSN (NORMATIVE caller rule).** Recovery rebuilds state as *latest durable snapshot + replay of the log after it*, so the caller MUST only call `checkpoint(up_to)` with `up_to ≤ the LSN covered by its latest durable snapshot`. Since a snapshot's LSN is always `≤ durable_lsn`, that snapshot LSN — **not** `durable_lsn` — is the binding limit. Checkpointing up to `durable_lsn` would delete the log between the snapshot and `durable_lsn` that recovery needs to replay, silently capping recovery at the stale snapshot. The WAL trusts the caller and cannot verify this (the inverse of D8: D8 promises the WAL won't delete what you kept; this rule is your obligation not to ask it to delete what you can't rebuild).
- **Retention margin for readers/backup.** Because external readers and backups fail on a checkpointed-away gap (gap-is-fatal, §15.4), the checkpoint cadence SHOULD retain a margin (keep N segments, or hold a lag window) sized to the slowest expected reader/backup — or accept that a lagging consumer re-seeds from a fresh snapshot. This is an integrator policy, not a WAL guarantee.

---

## 10. Error handling (NORMATIVE)
`WalError` is a non-panicking enum with at least: `Io`, `Corruption { segment, offset, detail }`, `TornMidLog { segment, offset }`, `RecordTooLarge`, `InvalidConfig`, `BadSegmentHeader`, `Locked`, `FsyncFailed(io::Error)`, `ContiguityViolation`, `Poisoned`, **(v7.1)** `LsnExhausted` (an `append` at `last_lsn == u64::MAX`; non-poisoning — §7.1, §12), and **(v7.2)** `InvalidPosition` (a `reader_at` position that is not a record boundary of this log; non-poisoning — §8.7, §12). `FsyncFailed` is returned by `commit` (where it poisons the handle, §12) and by `open` (a failed sync of the recovered log, §8.1 step 5, or of the torn-tail zeroing, §8.2.1 — no handle exists, nothing is poisoned). It **carries the OS error of the failed sync** (audit F11): the error the sync call returned is passed through unchanged, `Display` prints it and `Error::source()` returns it; no site may fabricate one. The recovery parser MUST return errors, never panic, for all inputs (D11).

---

## 11. Configuration & concurrency
- **`segment_size`**: default 128 MiB. Larger ⇒ fewer rolls; smaller ⇒ finer retention; tests use tiny sizes to force rolls and splits.
- **`max_record_size`**: must satisfy `max_record_size ≤ segment_size − 91` (§5.3); `open()` validates this and returns `InvalidConfig` otherwise. Typical: ≤ 1 MiB payloads with a 64–128 MiB `segment_size` leaves large headroom.
- **`OpenOptions::seed(initial_lsn)`** (v7): `.open` rejects `Lsn(0)` with `InvalidConfig`. Cold-start-only; has no effect on an existing directory (do not use it as an assertion — a seeded replica that later checkpoints will legitimately have `oldest_lsn > initial_lsn`). `WalConfig` has no new fields.
- **Concurrency:** single-writer (`&mut self`, `!Sync`, dir lock). No threads, no background I/O. Cross-thread cursor coordination (the publish barrier) is the integrator's and out of scope (§1, §15.7); because the writer is `!Sync` there is no intra-WAL shared state to model with `loom` (§14.6 — the single-writer property is proven statically instead).

---

## 12. fsync-failure policy (NORMATIVE — single behavior: poison)

A failed `fdatasync`/`F_FULLFSYNC` is dangerous: on Linux a failed `fsync` may already have discarded the dirty pages (the PostgreSQL *fsyncgate*), so a naive retry can "succeed" against data that is gone. For a dense-LSN log there is **no safe way to resume**, because the API has no operation to rewrite a lost LSN slot, and continuing past it would create a permanent internal gap (violating D2). Therefore there is exactly one policy:

- A failed `write`/`fdatasync` (or directory fsync during roll) **poisons** the handle.
- The failing call returns `Err` (`FsyncFailed`/`Io`). All subsequent `append`/`commit` return `Poisoned`. `FsyncFailed` holds the OS error of the failed sync (§10); it is there for diagnosis and logging, and no errno makes the handle usable again.
- **State on failure is defined:** `durable_lsn` reflects only segments whose `fdatasync` succeeded (monotonic, never regresses — important for the split-batch case in §7.3, where the first segment may be durable while the second failed). The staging buffer and `last_lsn` are left as-is but are unusable (handle poisoned). The only recovery path is to drop the handle, `open` afresh (which truncates any torn tail), and have the integrator rebuild forward state from its snapshot + the recovered durable suffix.
- A retry-forever policy is **forbidden** — indistinguishable from a deadlock to the publish side and may silently lie about durability.

*(The v1 `PropagateError`/"remain usable" option is removed: it was incompatible with a dense-LSN log.)*

**A failure inside a recovering `open` (the §8.2 step 1 verify read, the §8.2.1 zero write, §8.1 step 5).** A failed verify read or zero write of the active segment's tail is `Io`. That includes two cases that did not fail `open` before the tail was zeroed at every recovery: an active segment that **cannot be written** (a read-only medium or mount) and a physically short active segment whose re-extension to `segment_size` hits **`ENOSPC`**. For the syncs: `open` returns `Err` — `FsyncFailed` for a segment's data sync, `Io` for the directory fsync and for the fsync of the directory's parent (§8.4.1; its two tolerated failures are not errors) — and **no handle exists**, so there is nothing to poison; the directory lock is released and `open` may be called again. `open` never returns `Ok`, so no `durable_lsn` was reported and D1/D3 are not engaged. **Limit:** after such a failure the durability of what `open` tried to sync is **undetermined**. The kernel may have dropped the dirty pages and cleared the error (the *fsyncgate* behaviour above), so a later `open` in the same boot can read those pages' old or new contents, sync successfully, and report them durable without that proving they reached stable storage. The WAL cannot detect this (Rebello et al., §18). An integrator that sees `FsyncFailed` or `Io` from `open` should treat the storage as suspect (as for a poisoned handle) rather than retry until it succeeds.

**(v7.1) `LsnExhausted` is NOT a poison condition.** It means the log is *full*, not *broken*: no durability was lost and no LSN slot is in doubt. It MUST NOT set the poison flag and MUST NOT touch `last_lsn` or the staging buffer; `commit` of already-appended records, reads, and `checkpoint` keep working, and every further `append` returns `LsnExhausted` again. Poison remains reserved for durability failures.

**(v7.2) `InvalidPosition` is NOT a poison condition** either. It is a read-side argument error from `reader_at` (§8.7) that touches no state: it MUST NOT set the poison flag, and `append`, `commit`, reads and `checkpoint` keep working after it.

---

## 13. Implementation milestones

Each milestone is independently testable; do not advance until mapped tests (§14) pass.

- **M0 — Foundations.** Crate skeleton, `Lsn`, `WalConfig`, `WalError`. CRC-32C wired to `crc32c`, verified against published vectors. *Tests: §14.1.*
- **M1 — Record codec.** Encode/decode per §5.3 (CRC includes padding), with bounds checks. *Tests: §14.1, §14.2 round-trip, §14.5 decoder fuzz.*
- **M2 — Single-segment write/read.** Segment-agnostic `append`; `commit` (single segment); pre-allocation; `fdatasync`/`F_FULLFSYNC`; streaming `Reader`; zero-alloc hot path. *Tests: §14.1, §14.2, §14.7.*
- **M3 — Intra-segment recovery.** Tail detection; **durable invalidation of `[X, EOF)` via `pwrite`-zeros + `fdatasync` (§8.2.1)**; **bounded** forward scan; sealed-vs-active classification; sparse index (no payload materialization); bad-header handling. *Tests: §14.4a, §14.4b, §14.4e, §14.4f, §14.4g (incl. durability-of-zeroing).*
- **M4 — Multi-segment + commit-time split.** Roll, dir fsync, filenames, cross-segment continuity (incl. empty active segment), **whole-record split across ≥2 segments**, empty-prefix seal/roll, partial-sync `durable_lsn` advance. *Tests: §14.2 (tiny segments), §14.2 P7 (empty-prefix), §14.4c (incl. split-batch crash), §14.4d.*
- **M5 — Checkpoint.** Oldest-first deletion, contiguous-suffix invariant, dir fsync, `oldest_lsn` advance. *Tests: §14.1 math, §14.2 P5, §14.4c.*
- **M6 — Stateful model test.** The generative oracle harness (§14.3).
- **M7 — Performance.** Criterion benchmarks + regression gates + zero-alloc assertion (§14.7).
- **M8 — Hardware/platform durability.** Power-pull; `dm-flakey` fsync-failure; macOS `F_FULLFSYNC`; OS/FS matrix (§14.8).
- **M9 — Hardening.** Continuous fuzzing, Miri, soak, CI matrix (§14.5, §14.6, §14.10, §14.11).

---

## 14. TESTING SUITE (the critical deliverable)

> A WAL is "conceptually simple but costly to get wrong." Bugs live in crashes, torn writes, lost caches, corruption, and platform fsync quirks. This suite is exhaustive about failure, and **every invariant D1–D11 is covered by at least one mechanically-runnable test** (traceability in §14.12).

### 14.0 Philosophy
1. **Invariants over examples** — prefer property/model tests asserting D1–D11; reserve example tests for known-tricky cases.
2. **Test the failure, not the success** — most effort in §14.4 (fault injection) and §14.5 (fuzzing).
3. **Make the suite falsifiable** — include deliberately-buggy builds and assert the suite *catches* them (§14.4d).
4. **Two crash models, never conflated:** **process crash** (SIGKILL — page cache survives; tests the state machine; cheap, run often) vs **power loss** (un-fsynced data lost; LazyFS or real power-pull; the model that actually validates D1/D3; expensive, run nightly/pre-release).

### 14.1 Unit tests (fast, every commit)
- **CRC-32C** vs published Castagnoli vectors; assert it is Castagnoli, not ISO-HDLC.
- **Record round-trip** for payload sizes 0, 1, 7, 8, 9 (alignment edges), `max_record_size`, and a spread; assert **padding is inside CRC coverage** (flip a padding byte ⇒ CRC fails).
- **Length bounds:** decoder rejects `length > max_record_size` and overrun without reading OOB.
- **Alignment/padding:** encoded size always 8-aligned; `pad` formula correct; padding bytes zero.
- **`max_record_size` formula (§5.3):** a max-sized record fits exactly in `segment_size`; `max_record_size + 1` payload is rejected; a max record never triggers an infinite roll.
- **Filename ↔ base_lsn** incl. `1` and `u64::MAX`.
- **Segment header** encode/decode + header CRC; corrupted header rejected.
- **Checkpoint eligibility math:** exhaustive small-case boundary check of `b' − 1 ≤ up_to` (off-by-one), incl. `up_to` exactly at, one below, one above a boundary.
- **LSN assignment:** monotone, dense, starts at 1 (or at the v7 seed), `Lsn(0)` never assigned.
- **(v7) Seed + `oldest_lsn()`:** `options().seed(..)` validation (`Lsn(0)` ⇒ `InvalidConfig`; `Lsn(1)`; a large `N`); cold start at `N` ⇒ `oldest_lsn == N`, `durable_lsn == N−1`, first append ⇒ `N`; `options().seed(N).observer(o).open(..)` yields `Wal<O>` whose observer fires with the seeded LSNs; `open`/`open_with` still cold-start at `1` and equal their `options()` forms; `oldest_lsn()` equals `RecoveryReport::oldest_lsn` at open and advances after `checkpoint`. *Implemented: `src/wal.rs` `v7_*` tests.*
- **(v7.2) Reader position (§8.7)** — `src/position_tests.rs`, every oracle independent of the code under test (the records the test appended; offsets from the test's own §5.3 arithmetic): a position taken after each record of a multi-segment log resumes to the identical remainder; a sealed segment's end position resumes into the next segment; the end-of-log position is `Some`, yields nothing immediately and the new records after a further commit (incl. a commit that rolls without writing to that segment — empty prefix and filled-to-the-brim); `None` after `u64::MAX` was yielded; below `oldest_lsn` after a checkpoint ⇒ exactly `ContiguityViolation`; a sealed-end position survives the checkpoint that deletes its segment (segment-base rule); before any `next` it is the containing segment's start; `None` after `Some(Err(_))` and after an end on an invalid record; a reader that ended below its `from` resumes from its end; reopen after a fabricated torn tail (a position above `durable_lsn + 1` yields nothing); the embedded-frame limit of the forged-position guarantee; the forged-position rule table; `InvalidPosition` leaves the handle usable. `position()` allocates nothing (`tests/zero_alloc_position.rs`).

### 14.2 Property-based tests (`proptest` / `bolero`)
For arbitrary `Vec<Vec<u8>>` (sizes incl. 0 and `max_record_size`; `segment_size` small to force rolls **and** commit-time splits):
- **P1 Fidelity (D6).** append all → commit → reopen → replay yields identical sequence byte-for-byte, in order.
- **P2 Density (D2).** Arbitrary append/commit interleavings ⇒ recovered LSNs are exactly `P..=k` dense (here `P=1`, no checkpoint).
- **P3 Commit-boundary invariance (D1).** "commit after every append" vs "commit once" ⇒ identical durable content.
- **P4 Cross-segment + split integrity (D2,D6).** Tiny segments forcing many rolls **and** batches that span ≥2 segments ⇒ full sequence reconstructed; `durable_lsn` advances monotonically across the split.
- **P5 Checkpoint preservation (D8).** Arbitrary `up_to` ⇒ no record `> up_to` lost or unreadable; recovered suffix is dense from the new `oldest_lsn`.
- **P6 Idempotent recovery (D7).** open→close repeated N times ⇒ stable `durable_lsn`, `oldest_lsn`, `tail_state`, content.
- **P7 Whole-record split + empty-prefix (§7.3).** With `segment_size` chosen so records frequently land near the boundary — including cases where the next record does **not** fit in the remaining space (forcing an empty prefix → seal + roll) and where a record fills the segment to within a few bytes — assert: no record is ever split across segments (every record decodes whole on replay, D6); each sealed segment contains ≥1 record; the split loop terminates (no spin) for all generated batches; and recovery reconstructs the dense sequence (D2). Include a degenerate case where the active segment's remaining space is smaller than the smallest record header (e.g. 4 bytes left).

- **(v7) P8 Seeded log (D2/D6/D7).** A log cold-started at arbitrary `N`, driven through appends/commits/rolls/checkpoints/reopens, is always dense from its `oldest_lsn` and byte-identical on replay; `options().seed(..)` on a non-empty dir with a *different* seed is ignored (recovery authoritative).
- **(v7) P-reader (D6, §8.5).** `reader_from(from)` for arbitrary `from` yields exactly the records `≥ from` in order, and — instrumented under `cfg(feature = "fuzzing")` (`fuzzing::reader_open_segment`) or the in-crate test hook — opens the containing segment, not `segments[0]`.

*v7 P8/P-reader implemented in `tests/seeded_property.rs` (the containment assertion is active under `--features fuzzing`; the `src/wal.rs` `v7_reader_from_*` unit tests assert it in every build).*

- **(v7.2) P9 Resume equivalence (§8.7).** A seeded random op-script (append / commit / roll-forcing sizes / checkpoint / reopen / crash / fabricated torn tail) on tiny segments. At random points a position is taken from a reader and checked **at capture time** against the test's own model (`next_lsn` is the last yielded LSN + 1, or the containing segment's base before any `next`, or `durable_lsn + 1` at the end of log). Later, after more ops, `reader_at(pos)` is compared with the model's records from `pos.next_lsn()` **and** with `reader_from(pos.next_lsn())`: all three agree, or both readers fail with `ContiguityViolation`. After a reopen the test discards positions as the §8.7 Reopen rule requires. (Comparing only the two readers is not enough: a `position()` that is wrong but self-consistent would pass.)
- **(v7.2) P10 Arbitrary positions never lie (§8.7).** Under `--features fuzzing` (`fuzzing::reader_pos(..)` is the only constructor), `ReaderPos` values built from arbitrary fields, biased near real ones (offset ± 1 / ± 8 / ± one record, `next_lsn ± 1`, the base swapped for another live base or a non-base). With random-byte payloads (which never contain a CRC-valid record) on a non-poisoned handle, `reader_at` must return an error or yield exactly what `reader_from(next_lsn)` — and the test's model — yields; never a panic.

*v7.2 P9/P10 implemented in `tests/reader_position_property.rs`; both honor `PROPTEST_CASES`.*

Shrinking enabled.

### 14.3 Model-based / stateful oracle test (centerpiece)
Maintain an oracle: the **committed** set `(lsn, payload)` (a returned `commit`) and the **appended-but-uncommitted** set. Drive a randomized program — `Append`, `Commit`, `SimulatedCrashAndRecover`, `Checkpoint(up_to)`, `Reopen` — against both the real `Wal` and the oracle. After every `SimulatedCrashAndRecover`, assert:
- Recovered durable set ⊇ oracle committed set (D1/D3).
- Recovered set is dense `P..=k`, `k ≥` committed watermark (D2).
- Records `≤ k` match oracle content byte-for-byte (D6).
- Any record beyond the committed watermark is allowed only if it preserves density (never a hole).

Run with high iteration count in CI and as a fuzz target (seed/op-script from `cargo-fuzz`, §14.5 F4).

> **M6 status — IMPLEMENTED as an in-tree proptest harness; F4 fuzz-target variant DEFERRED to M9** (like F1–F3). `tests/model_oracle.rs` generates randomized op-scripts (`Op::{Append, Commit, Checkpoint, CrashAndRecover, Reopen}`) and drives them through the proptest-free executor in `tests/model/mod.rs` against an independent in-memory oracle (`BTreeMap` committed set + staged `Vec` + `oldest_lsn`/`durable_lsn`/`max_ckpt_up_to` watermarks). After every recovery it asserts the envelope above as a **refinement relation** (⊇, dense, byte-identical, density-preserving tail) plus `durable_lsn`/`oldest_lsn` monotonicity and D7 idempotence across no-mutation reopens; a terminal reopen anchors the D8 "checkpoint didn't over-delete" check with an authoritative `RecoveryReport.oldest_lsn`. This harness models the **state machine** crash (drop the handle without committing ⇒ reopen), per §14.0 — it does **not** validate power-loss durability or torn tails (that is §14.4b/c, already passing). Case count is `PROPTEST_CASES`-overridable (§14.11). The executor is factored so the deferred F4 cargo-fuzz target (and a later optional LazyFS-backed crash variant) drives the *identical* `run(cfg, ops)` with zero duplication. Falsifiability (§14.0.3) was demonstrated: a seeded recovery loss bug trips the D1/D3 check and a seeded checkpoint over-delete trips the D8 check, each shrinking to a minimal op-script.

### 14.4 Crash-consistency & fault injection (core)

#### 14.4a Process-crash matrix (SIGKILL)
Child runs a scripted workload; parent SIGKILLs at scripted points — **before and after each `write`, each `fdatasync`, each segment-create step, each checkpoint unlink, and between the two segment syncs of a split batch.** Parent reopens and asserts D2/D3/D6/D9. (Page cache survives SIGKILL ⇒ validates the state machine, not power-loss durability.)

**(v7)** The same matrix runs on a log cold-started at a seed `N` (`tests/seeded_process_crash.rs`), including a dense kill-delay sweep across process start-up that lands kills inside the seeded cold start (create / pre-allocate / header / dir-fsync — best-effort timing; the deterministic versions are the §14.4c v7 crash states below). Recovery must yield a run based at `N`, dense and byte-identical, and a reopen with a different seed must not change it (D7/D9).

#### 14.4b LazyFS — lost & torn writes (power-loss model) — **gold standard**
Mount the WAL dir on **LazyFS** (FUSE filesystem simulating POSIX persistence; injects *lost* and *torn* writes; the academically-validated tool used to find data-loss bugs in PostgreSQL, etcd, Zookeeper, Redis, LevelDB). Inject:
- **`clear-cache` (lost writes / fsyncgate):** clear un-fsynced data at a point, optionally crash after. Place the injection both *before* and *after* a `commit`'s `fdatasync`. Assert: every **committed** record survives; uncommitted may vanish but recovery yields a clean dense suffix, no holes, no corruption (**D1, D3, D4**).
- **`torn-op` (torn record):** split a `write` into parts, persist some. Assert torn-tail detection + truncation + **zeroing of the post-tail region**, and that no torn record is surfaced as valid (**D4, D10**).
- **`torn-seq` (partial multi-write persistence):** assert recovery selects a valid dense suffix (**D2, D4**).

> **Status of the two torn faults (2026-12-03; verdicts updated 2026-12-05 by kickoff N): implemented in `tests/lazyfs_torn.rs`, run by `scripts/lazyfs-torn.sh run`; until then no test used them.** Every torn fault kills LazyFS, so each case owns its mounts (it is not part of `scripts/lazyfs-gate.sh run`). Each fault is derived from a fault-free dry run of the same steps (the FUSE requests LazyFS sees are not the `pwrite`s the WAL issued), and a case is `INCONCLUSIVE` — which fails the run — unless LazyFS logged the injection and died, the segment image equals "image at arming + exactly the intended bytes", and an independent parser classifies that image as the state the case is about. Every case but the F3 one then asserts: `open` succeeds; `acked ≤ durable_lsn ≤ appended`; replay dense and byte-identical; **from the image, `[write_offset, EOF)` is all zero after the recovering `open`**; **no resurrection** — new records committed one at a time until the write offset has passed the old batch, the live reader ending at each LSN just committed, in two passes from the same crashed state (one reopens after every commit and requires the reopen to report exactly that LSN; one never reopens until the end, because each reopen gives recovery another look at the tail); a second reopen agrees. **Not every case exercises all of it:** in `op-prefix` and `seq-prefix` no stale record follows the torn one, so the no-resurrection steps run with nothing to resurrect (their lines say `d10=not-exercised`); `op-f3-middle-block-lost` asserts only that the state was reached and that nothing acknowledged was lost on disk, and reports what `open` did (if `open` succeeds there, the full list applies). Verdicts are compared with `scripts/lazyfs-torn.manifest`:
>
> | Case | Fault | State left on disk | Verdict |
> |---|---|---|---|
> | `op-prefix` | `torn-op`, a prefix of the batch persists | torn record, nothing after it | PASS |
> | `op-hole-beyond-scan-bound` | `torn-op`, a middle block lost | torn record; next valid record beyond the scan bound | PASS (truncated, zeroed) |
> | `seq-prefix` | `torn-seq`, first of four requests persists | torn record, nothing after it | PASS |
> | `seq-first-and-last` | `torn-seq`, first and last request persist | torn record; next valid record beyond the scan bound | PASS (truncated, zeroed) |
> | `op-f2-first-block-lost`, `op-f2-after-recovery-new-process` | `torn-op`, the batch's first block lost | **all-zero header, valid stale records after it** (audit F2) | PASS since kickoff N (`StaleBytesCleared`; tail zeroed; nothing resurrected). Was `VIOLATION(F2)` |
> | `seq-all-but-first` | `torn-seq`, all but the first request persist | the same | PASS since kickoff N. Was `VIOLATION(F2)` |
> | `seq-f2b-torn-zeroing`, `op-f2b-torn-zeroing-first-block` | a second fault tears recovery's own `zero_to_eof` | the same | PASS since kickoff N (the next `open` finishes the zeroing). Was `VIOLATION(F2)` |
> | `op-f2-zeroing-survives-power-loss` (kickoff N5) | `torn-op`, the first block of an 80-record batch lost | all-zero header, stale records across two 64 KiB zeroing chunks | PASS: `open` reports `StaleBytesCleared`; the handle is dropped; `clear-cache`; the image in LazyFS's **root** is zero over `[X, segment_size)`; a reopen reports `Clean` |
> | `op-hole-zeroing-survives-power-loss` | `torn-op`, a middle block lost, next valid record beyond the scan bound | torn record, stale records after it | PASS: the same sequence on the torn-tail path (`TruncatedAt`) |
> | `op-f3-middle-block-lost` | `torn-op`, a middle block lost | torn record; a valid record of the same unacknowledged batch **within** the scan bound | **UNDECIDED(F3:TornMidLog)** — the class of `open`'s result is part of the compared verdict, as an observation |
>
> **`UNDECIDED(F3:<class>)` is not a pass and is not coverage.** It is an expected verdict so that the job turns red the day `open` returns anything but `TornMidLog` in that state; the F3 case shows `open` failing with nothing acknowledged lost, where this section expects "a valid dense suffix". **Audit F2 is fixed (kickoff N, §8.2 step 1 / §8.2.1):** the five cases that reported `VIOLATION(F2)` report `PASS`, and the verdict word stays in the harness so that a regression is named: `VIOLATION(F2)` is reported only for stale bytes left beyond the write offset by a recovery that reported a clean tail, for a reader that surfaces the old timeline's record above the last commit, or for a reopen whose `durable_lsn` exceeds it; any other failure is `FAIL`. The same states on fabricated files, with no FUSE, run per PR in `tests/torn_fabricated.rs` (its two F2 tests were `known_failing_f2_…` / `should_panic` pins until kickoff N; they now pass unpinned). Limits of what LazyFS shows (pre-written blocks only, data only, one fault per mount): `docs/research/torn_write_reachability.md`.

#### 14.4c Enumerated crash points inside operations (under LazyFS)
Crash + cache-clear immediately before and after each durability boundary; recover and assert the contract:
- **Commit (single segment):** after `write`, before `datasync` (record non-durable); after `datasync` (durable — recovery may surface a record the caller never acked; that is a valid suffix, D3).
- **Commit (split batch):** **after the first segment's `fdatasync`, before the roll; after the roll, before the second segment's write; after the second `fdatasync`.** Assert `durable_lsn` reflects exactly the synced segments and the recovered suffix is dense (**D9**, partial-sync advance).
- **Segment roll:** after create/before fallocate; after fallocate/before header; after header/before file fsync; after file fsync/before dir fsync (segment may vanish — recovery discards it); after dir fsync/before first record. Each recovers to a valid suffix (**D9**).
- **Checkpoint:** after unlinking segment k, before k+1; before the dir fsync. Contiguous suffix, no holes (**D8, D9**).
- **(v7) Cold start at a seed `N`:** after create / after fallocate, before header / torn or unsynced header / after header, before dir fsync — the same §8.4 paths as the roll case, now with `base = N`. Each recovers to the empty log at `N` (or, if the dirent was lost, a cold start at the current seed) with no record lost (**D9**). Deterministic states: `src/wal.rs` `v7_crash_*`; power loss: `tests/lazyfs_v7.rs` (seeded cold start, seeded split batch, unsynced-header create, seeded checkpoint).

#### 14.4d Negative control — dir-fsync omission detector
A deliberately-buggy build that **skips the directory fsync** on roll MUST be **detectable**: the correct build issues the roll-time directory fsync, the `inject_no_dir_fsync` build does not, and the harness catches the difference. *(Proves the harness can catch the classic gotcha.)*

> **Tooling (corrected v6.2 — see changelog): the behavioral power-loss form is FS-dependent and is NOT reproducible on ext4/xfs/btrfs.** Empirically (PR #20, run on hosted dm-flakey + owner Fedora 43), a buggy build that omits the roll's directory fsync **does not** lose data on any mainstream Linux journaling filesystem, because `fsync`ing the newly-created segment file (which the WAL does at segment creation and every commit) forces a journal/log commit whose running transaction **already contains the directory entry that created the file** — so the dirent reaches disk transitively even though POSIX never promised it (*All File Systems Are Not Created Equal*, OSDI '14 — §18). This is FS behavior, not a WAL property: the explicit `fsync_dir` is a **portable-durability safeguard** (ext2, ext4 `data=writeback`, and non-Linux/networked FSes do **not** provide the transitive guarantee) and is **retained unconditionally**. The control is therefore split into three tiers:
>
> 1. **Primary (deterministic, FS-independent, per-PR) — syscall-presence.** `scripts/m8/dirfsync-presence.sh` (wired into `ci.yml`) straces the roll path and asserts the correct build issues `fsync` on the directory fd once per roll while the inject build does not (cold-start fsync only). This is the dir-fsync analogue of the H4 `F_FULLFSYNC` presence check: prove the syscall is **issued**, which is the actual regression to catch — deterministic and FS-independent, so it gates every PR.
> 2. **Secondary (behavioral power-loss) — a synchronized mid-run cut; CLOSED as a documented negative result.** `scripts/m8/dm-flakey.sh dirfsync-negative <fs>` with `src/bin/dirfsync_cut_workload.rs`: roll once, ack a record into the new segment, then **block** with the dirent dirty so the harness activates `drop_writes` and cuts *inside* the un-synced window (not a sub-ms race). Empirically (PR #21, owner Fedora 43) the inject build **recovers fully on every config tested** — ext4/xfs/btrfs, journal-less ext4 (incl. plain `ext2`-format, which modern kernels service via the **ext4 driver** since the standalone ext2 driver was removed in Linux 6.9 — dmesg: "mounting ext2 file system using the ext4 subsystem"), and the ext4 driver's weakest ordering, a journaled ext4 mounted `data=writeback`. In all of them the new segment's directory entry reaches disk transitively via the file's **own `fdatasync`** (the journal on journaling configs; the ext4 driver's metadata/writeback on journal-less). **The earlier "ext2 block-adjacency" mechanism is retracted** (no real ext2 driver was ever exercised), and the exact mechanism was **not isolated**. There is no readily-available Linux filesystem on which the omission is behaviorally observable, so the behavioral form is a **documented negative result** — not a gap: Tier-1 carries the gate, and `fsync_dir` remains a correct POSIX-portability safeguard.
> 3. **Documented INCONCLUSIVE-by-design — ext4/xfs/btrfs (and journal-less "ext2").** Run for evidence and to catch a genuine correct-build regression, but a non-failing inject build there is **expected** (the dirent reaches disk via the file's own fsync), never read as "dir-fsync omission is harmless."
>
> *(Superseded the earlier "dm-flakey makes the buggy build fail on ext4" expectation, which was backwards. The `inject_no_dir_fsync` toggle drives both Tier-1 and Tier-2. §14.12/§14.13 track the DoD — satisfied by Tier-1.)*

> **Tooling (§8.4.1, the WAL directory's own entry): the guard is syscall presence.** The parent-directory fsyncs that `open` issues are guarded the same way as Tier 1 above, by `scripts/m8/parent-dirfsync-presence.sh` (per-PR, in `ci.yml`, `strace -y`; a run without `strace` fails, it does not skip). It asserts five cases: **(a) missing nested path** — each `mkdir` is followed by an `fsync` of that level's **parent** before the next `mkdir`, all of them precede the first `.wal` file's creation, and one more `fsync` of `dir`'s parent follows the cold start's fsync of `dir`; **(b) pre-existing empty directory** — exactly one `fsync` of `dir`'s parent, after the fsync of `dir`; **(c) reopening the existing log** — exactly one `fsync` of `dir`'s parent, after the first `.wal` data sync and after the fsync of `dir` (the strict "last sync of `open`" order is asserted by `scripts/m8/open-sync-presence.sh`, §14.4i, whose reopen cases append nothing); **(d), (e) `EINVAL` from the parent fsync (Linux)** — a cold start and a reopen with `dir` addressed as `/proc/self/fd/<n>`: the fsync of the lexical parent is issued, returns `-1 EINVAL`, and the run still exits 0. This proves the calls are issued, on the right directory, in the right order; it does not prove durability. **A behavioural power-loss test is not claimed:** a lost directory entry is the same metadata fault as the roll-time one, and on ext4/xfs/btrfs it would very likely be masked exactly as Tier 2 was (the journal commit forced by the segment's own sync carries the new directory entries). None was built. The tolerated failures of §8.4.1 rule 3 are covered by `tests/parent_dir_fsync.rs` and `tests/parent_dir_fsync_recovery.rs`: 3a by `f3_*` and `l2_log_copied_under_an_unopenable_parent_opens` (the restore shape: a log copied in, never cold-started there), which need a non-root process and print a loud "NOT EXERCISED" under root; 3b by `l3a_*` (cold start) and `l3b_*` (reopen), Linux only, which first assert that the test's own fsync of `/proc/self/fd` returns `EINVAL` and fail loudly otherwise. **Not covered:** a parent `fsync` failing with an errno other than `EINVAL` (a raw syscall; no reachable directory produces one), and a parent open failing with an error other than `PermissionDenied`.

> **Historical note (v6.1): this negative control belongs to M8, not LazyFS.** A missing parent-directory fsync risks only the *directory entry*, which is a metadata/namespace-durability fault. **LazyFS cannot model it** — its faults are data-only (`clear-cache`/`torn-op`/`torn-seq`) and, as a passthrough, it persists a `create` to the backing fs immediately; with the segment's data independently `fdatasync`'d, omitting the dir-fsync yields no observable loss under `clear-cache`. The detector therefore runs under the **§14.8 metadata-fault tooling** (dm-flakey) — refined in v6.2 above into the three-tier form.

> **Tooling (corrected v6.1 — see changelog): this negative control belongs to M8, not LazyFS.** A missing parent-directory fsync risks only the *directory entry*, which is a metadata/namespace-durability fault. **LazyFS cannot model it** — its faults are data-only (`clear-cache`/`torn-op`/`torn-seq`) and, as a passthrough, it persists a `create` to the backing fs immediately; with the segment's data independently `fdatasync`'d, omitting the dir-fsync yields no observable loss under `clear-cache`. The detector therefore runs under the **§14.8 metadata-fault tooling** (dm-flakey: drop the directory's metadata-journal write at the block layer; or a real power-pull). **M4 status:** the dir-fsync is implemented and required on every roll (§7.4), and the LazyFS gate covers the *positive* split+roll power-loss case (D9); the `inject_no_dir_fsync` build toggle + scaffold test exist and compile, but the negative control is **OPEN pending M8** (§14.12, §14.13). It must not be reported as satisfied until dm-flakey/power-pull actually makes the buggy build fail.

#### 14.4e Corruption / bit-flip injection
Flip bits in a **sealed** segment and in the **active** segment at: (i) payload of the **last** record, (ii) payload of a **middle** record, (iii) the `length` field, (iv) the `crc` field, (v) the segment header, (vi) a **padding** byte. Assert:
- Last-record (active) corruption ⇒ torn-tail truncation + zeroing, recoverable (**D4**).
- **Middle-record corruption of an acked record (active segment) ⇒ the bounded forward scan finds the next valid record ⇒ FATAL `TornMidLog`, never silent truncation (D5).** *(This is the case a naive "first-invalid-is-the-tail" recovery would silently lose; it must be a fatal error.)*
- Any corruption in a **sealed** segment ⇒ FATAL (**D5**).
- Padding-bit flip ⇒ CRC failure ⇒ classified as above (proves padding is covered).
- Segment-header corruption ⇒ segment rejected, FATAL.

#### 14.4f Truncation / short-file injection
Truncate a segment at arbitrary offsets — mid-header, mid-record, between records, mid-padding. Recovery yields a valid suffix and never panics (**D4, D11**).

#### 14.4g Buried-garbage / resurrection test (D10) — **must include the stale-valid-record case AND the durability of zeroing**
Construct the specific resurrection hazard: write records, induce a torn tail such that a **stale but CRC-valid record whose LSN equals the post-truncation `expected_next_lsn`** sits physically beyond the truncation point; recover (which MUST zero `[X, EOF)` per §8.2.1); write new, *shorter* records over the start of that region; crash again; recover. Assert the second recovery does **not** resurrect the stale record (it was zeroed) and yields the correct dense suffix. Also assert the simpler case: torn tail → recover → shorter new records → crash → recover yields no spurious records.

**Durability-of-zeroing assertion (catches `PUNCH_HOLE`-without-`fsync` and any non-durable invalidation).** After recovery truncates and invalidates `[X, EOF)`, inject a **power-loss cycle** (LazyFS `clear-cache` + crash) *before* writing any new records, then reopen: the region `[X, EOF)` MUST still read as zeros. A build that punches a hole without the full `fsync` (§8.2.1) — or otherwise relies on non-durable invalidation — MUST fail this assertion (the stale blocks reappear). Run this on each target filesystem in the §14.11 matrix.

*(This test is the enforcement check for the §8.2.1 requirement; with zeroing disabled, or with a hole-punch that is not durably synced, it MUST fail.)*

> **Status (2026-12-05, kickoff N).** Until kickoff N, `tests/lazyfs_gate.rs::zeroed_tail_survives_power_loss` could not fail: it read the tail only after a second `open`, and that `open` truncates and zeroes the torn tail again (observed on `main` with every sync of the zeroing removed: `ok`). It now also reads the segment image after `clear-cache` and **before** the second `open` (from `LAZYFS_ROOT` when that is set, otherwise through the mount whose cache was just cleared) and asserts `[X, EOF)` is zero there. Two LazyFS cases in `tests/lazyfs_torn.rs` make the same assertion from LazyFS's root on states the WAL's own torn writes produce: `op-hole-zeroing-survives-power-loss` (torn tail) and `op-f2-zeroing-survives-power-loss` (clean end). All three fail when §8.1 step 5 does not sync the active segment.

#### 14.4i Recovered-log durability at `open` (§8.1 step 5; D1, D3)
`open` must make everything it recovers durable before it reports `durable_lsn`. Three tests, each with a different reach:

- **K1 — power loss, on LazyFS (the gate).** `tests/lazyfs_recovered_tail.rs`, run by `scripts/lazyfs-gate.sh` in the blocking LazyFS job; the script fails unless all four test names appear as `ok` in the output (a run that compiled them out is a failure). Each test places bytes on the mount that are in the page cache only, lets `open` recover them, drops the cache (`clear-cache`), and reopens. The unsynced records are fabricated with the public API only: the full record set is written by a real `Wal` in a scratch directory off LazyFS and the extra records' bytes are copied to the same offsets through a plain handle, with no sync.
  - **K1a** one segment: 12 committed, 13–18 unsynced; `open` reports 18; power loss; `open` reports 18 and replays 1–18 byte for byte.
  - **K1b** the reproduced sequence (changelog): after the reopen, one commit of five records rolls with an empty prefix and returns `Ok(23)`; power loss; `open` succeeds and replays a dense 1–23. Without the rule it fails with `ContiguityViolation`.
  - **K1c** two segments at reopen, the unsynced records in the second (active) one.
  - **K1d** a restore: a whole two-segment log copied onto the mount with plain writes and no sync, so the **sealed** segment is unsynced too. Without the rule the reopen fails with `BadSegmentHeader`.
- **K2 — syscall presence (per-PR, `strace -y`).** `scripts/m8/open-sync-presence.sh` (in `ci.yml`; a run without `strace` fails, it does not skip) traces an `open` that recovers and then does nothing: **(a)** a three-segment log — no `.wal` is created, no `pwrite64` touches a **sealed** `.wal` (the active one is zeroed from the end of records, §14.4j N4), exactly one `fdatasync` on **each** `.wal` in the directory, exactly one `fsync` of the directory, exactly one of its parent and that one is the **last** sync of the run (after every `.wal` data sync and after the last fsync of the directory — §8.4.1 rule 3; asserted the same way in (b), (d) and (e)), every sync returns 0 and precedes exit; **(b)** a log whose active segment holds no record — the same, so the empty active segment is synced too; **(c)** a cold-start control — its syncs are exactly what they were before the rule (two `fdatasync`s of the one segment for create + one commit, one fsync of the directory, one of its parent); **(d)** a torn-tail open (the three-segment log with its last record corrupted) — the sync is unconditional: one `fdatasync` on each sealed segment, exactly **one** on the active one (step 5's, after the zeroing's last `pwrite64`; the zeroing has no sync of its own since kickoff N), one directory fsync, `pwrite64` on the active segment only; **(e)** the §8.4 discard path (a zero-length highest `.wal`, so a sealed segment becomes the active one) — one `fdatasync` on each remaining segment, no write, two directory fsyncs (the discard's and step 5's). **The directory fsync has no behavioural test:** LazyFS does not model metadata loss, so K2 is its only guard — presence, not a power-loss proof, and none is claimed (as for §8.4.1 and §14.4d).
- **K3 — a failing sync at `open`.** `tests/fsync_fault_gate.rs::open_sync_failure_fails_open_and_releases_the_lock` (`#[ignore]`; runs **only** through `scripts/m8/fsync-fault.sh`, the `LD_PRELOAD` EIO shim — in CI that is the paths-filtered `m8.yml` job). For each segment of a three-segment log in turn, the shim fails that segment's sync: the injection fired exactly once, `open` returned `FsyncFailed`, and a following un-armed `open` is not `Locked`. **Not covered:** a failing directory fsync at `open` — it is a raw syscall the shim cannot intercept.

Each of these is falsifiable (§14.0.3): the mutation table — no sync at all, active segment only, first segment only, empty active segment skipped, no directory fsync, sync error swallowed — is in the PR and the `CLAUDE.md` status entry, with the test each one fails; review added a seventh, sync skipped when a torn tail was truncated, which only K2 case (d) catches.

#### 14.4j The active segment's tail is cleared at every recovering `open` (§8.2 step 1, §8.2.1; D10, D6, D12)
Kickoff N (audit F2). Each test was shown to fail under its mutation (`docs/mutation-rows/seed/m_n.py`; the table is in the PR and the `CLAUDE.md` status entry).

- **N1 — the former pins (per PR).** `tests/torn_fabricated.rs::f2_first_block_lost_resurrects_stale_records` and `…::f2b_crash_inside_zeroing_resurrects_stale_records` assert the contract from a fabricated F2 / F2(b) state: nothing non-zero beyond the write offset after the recovering `open`; after each `commit → Ok(n)` the live reader ends at `n`; a reopen reports `n`; in two passes (reopen after every commit / never reopen). They were `should_panic(expected = "AUDIT-F2:")` until the fix.
- **N2 — LazyFS torn writes.** `scripts/lazyfs-torn.sh run` against `scripts/lazyfs-torn.manifest` (§14.4b): twelve cases; the five F2 cases are `PASS`.
- **N3 — the report and the image (per PR).** `tests/stale_tail.rs`, 256 KiB segments and `max_record_size = 1024` so that a bounded-window verify or zeroing cannot pass: (a) a CRC-valid stale record in a later 64 KiB chunk at a non-chunk-aligned offset ⇒ `StaleBytesCleared` with the exact `first_stale`, image zero over `[X, segment_size)`; (b) one non-zero byte in the last byte of the segment; (c) an all-zero tail ⇒ `Clean`, file bytes unchanged; (d) an empty active segment with stale bytes ⇒ reported, cleared, `durable_lsn = base − 1`; (e) a torn tail with stale bytes beyond ⇒ `TruncatedAt`, image zero from the truncation point; (f) a **sealed** segment with non-zero bytes beyond its clean end ⇒ the whole file is byte-identical before and after `open` (D12); (g) a clean end after a `u64::MAX` record with stale bytes beyond ⇒ `StaleBytesCleared`, `durable_lsn = u64::MAX` (§8.2 step 7); (h) the restore shape — a copy whose active segment has a zero hole at a record boundary followed by valid records ⇒ `StaleBytesCleared`, `durable_lsn` = the last record before the hole. Every reporting case also asserts that a second `open` reports `Clean` (D7).
- **N4 — the zeroing is unconditional (per-PR strace).** `scripts/m8/open-sync-presence.sh`: in every reopen case, including a log whose tail is already zero, the `pwrite64` calls on the active segment start at the end of records X, are contiguous and end at `segment_size`; exactly one `fdatasync` on the active segment follows the last of them; no `pwrite64` on any sealed segment, including a case whose sealed segments end 32 bytes before `segment_size` (in the other cases they are exactly full, where a sealed zeroing would be empty); the cold-start case's `pwrite64` calls are exactly the header and the commit. **Presence only:** this is the guard for "always"; no tool here models the page-cache / disk divergence that motivates it.
- **N5 — durability of the zeroing (LazyFS).** `op-f2-zeroing-survives-power-loss` and `op-hole-zeroing-survives-power-loss` (§14.4b, §14.4g).
- **N6 — end to end (per PR).** `tests/stale_tail.rs::n6_…`: from the F2 state, `open`, then one record per commit with no reopen until the segment has rolled; the live reader yields exactly the committed records; the reopen reports the last committed LSN.
- **N7.** The model / property suites, the SIGKILL matrices and `tests/sealed_immutability.rs` pass unedited.

### 14.5 Fuzzing (`cargo-fuzz` / libFuzzer + `arbitrary`)
- **F1 Recovery-parser fuzz (highest priority).** Arbitrary bytes as a segment file / directory of segments. Parser MUST never panic, never read OOB (verify under ASan/Miri), never infinite-loop, never allocate unboundedly, and the **forward scan MUST stay within its bound** (assert via an instrumented counter). Always terminates with `Ok(suffix)` or clean `Err` (**D11**). *(**M9 — IMPLEMENTED** as `fuzz/fuzz_targets/recovery.rs` (cargo-fuzz + libFuzzer + `arbitrary`, ASan). Its **primary** surface is the real public `Wal::open` driven over an adversarial directory of segment files — fuzzer-controlled filenames + `base_lsn`s (out-of-order/duplicate/gapped/`0`/malformed-name), valid-header dense bodies and pure garbage — so discovery → sort → header validation → the §8.4 incomplete-highest discard → cross-segment continuity → `recover_segment` are all under test; a secondary single-file `recover_segment` probe asserts the bound directly. The **bounded-scan counter** is instrumented on the **real** `forward_scan_finds_valid` loop (feature `fuzzing`, compiled out of release) and asserted against `recovery::scan_bound(max_record_size)` — the **same** symbol that bounds the loop, so the two cannot drift; falsifiability shown by widening the loop past `scan_bound` and watching the in-loop `assert!` trip (`distance 4128 > 4124`), then reverting. Built + smoke-green here (60 000 runs, exit 0, no crash); the **N-CPU-hour release gate stays OPEN** (`fuzz.yml` nightly/dispatch + a blocking per-PR smoke in `ci.yml`). **Framing (do not over-read):** the bounded-scan counter holds **structurally** — the loop is `while p <= end` with `end = start + scan_bound(..)`, so `distance ≤ scan_bound` for *every* input; the `assert!` can only ever trip on a future change that **decouples the loop window from `scan_bound`**. So it is a **drift/regression guard**, not the headline D11 finding. The substantive D11 proof in F1 is the **no-panic / no-OOB / no-unbounded-alloc / termination** surface over adversarial inputs — the crash-free fuzzing (60 000 runs now, the N-CPU-hour gate later).)*
- **F2 Decoder fuzz** — single-record decoder in isolation. *(**M9 — IMPLEMENTED** as `fuzz/fuzz_targets/decode.rs`. The raw fuzzer bytes are the decode buffer (no `arbitrary` envelope ⇒ the corpus is just record bytes), decoded against a boundary-biased set of `max_record_size` thresholds `{0,1,7,8,64,4096,1<<20,u32::MAX}` so the length bound is exercised from both sides for any record the buffer encodes — including `max < payload`, which is what keeps the payload-bound assertion non-vacuous. Asserts bounds-soundness on any returned record: `payload_len ≤ max`, `framed_len ≤ buf.len()`, `framed_len ≥ 20`, 8-aligned, `20 + payload_len ≤ framed_len` (D11, record level). Because a blind byte fuzzer essentially never synthesizes a CRC-valid frame, the corpus is **seeded with genuine CRC-valid records** (built from the canonical `crc32c` vector) so the Record path is actually reached; falsifiability shown by disabling the decoder's length bound ⇒ `payload_len 5 exceeds max_record_size 0` on a valid seed, then reverted. Built + smoke-green (300 000 runs, exit 0, no crash); the N-CPU-hour gate stays OPEN. Per-PR smoke in `ci.yml`, time-boxed nightly in `fuzz.yml`.)*
- **F3 Structure-aware fuzz** — `arbitrary`-generated mostly-valid segments with localized mutations (flip CRC, extend length, zero a region, tamper padding), driving the tail-vs-corruption classifier. *(**M9 — IMPLEMENTED** as `fuzz/fuzz_targets/structure.rs`. Builds a valid dense single segment (the harness owns the correct CRCs, so the deep classifier states a blind fuzzer can't reach are hit every run), applies ONE localized mutation at a fuzzer-chosen record (flip CRC / flip a CRC-covered body byte / zero `rec_type`→sentinel / extend `length` / tamper padding / reserved `rec_type`+re-CRC), then drives the real public `Wal::open`. **Sharp classifier oracle:** an invalid **interior** record (a valid record still follows) MUST be **fatal** (`TornMidLog`/`Corruption`) — **D5**, never silent truncation; an invalid **last** record MUST truncate at its offset — **D4**; a `rec_type`→0 mutation is a sentinel ⇒ clean end. Plus: the surviving suffix is a dense, **byte-identical** prefix of the built records (**D6/D10** — nothing past the cut, no mutated/garbage bytes), an **idempotent reopen** presents a clean tail (**D7**, durable zeroing), and the forward scan stays within `scan_bound` (**D11**). Falsifiability shown: forcing the forward scan to always report "no continuation" (the classic D5 bug — mid-log corruption silently truncated) trips `D5: interior corruption returned Ok`, then reverted. Built + smoke-green (150 000 runs, exit 0, no crash); the N-CPU-hour gate stays OPEN; per-PR smoke in `ci.yml`, nightly in `fuzz.yml`.)*
- **F4 Operation-script fuzz** — drive the §14.3 oracle harness from fuzzer-provided op scripts. *(**M9 — IMPLEMENTED** as `fuzz/fuzz_targets/model.rs`. Decodes fuzzer bytes (via `arbitrary::Unstructured`) into a boundary-biased small `WalConfig` + a weighted `Vec<Op>` (`Append`/`Commit`/`Checkpoint`/`CrashAndRecover`/`Reopen`; payloads clamped to `max_record_size`), then calls the **same** proptest-free executor the M6 harness uses — `tests/model/mod.rs::run`, included verbatim via `#[path]`, **zero duplication, no change to `tests/model/`**. `run` drives the real `Wal` against an independent in-memory oracle and panics on any breach of D1/D2/D3/D6/D7/D8. **Crash model (do not over-read):** `CrashAndRecover` is the **process-crash state machine** (page cache survives — drop the handle without committing, reopen), **not** power loss or torn writes — only the H1 power-pull and the LazyFS suite prove those. Falsifiability shown: a seeded recovery loss (`last_lsn = max_lsn − 1`) trips `D1/D3: recovered durable_lsn < oracle committed watermark`, then reverted. Built + smoke-green (40 000 runs, exit 0, zero crashes, cov 798); the N-CPU-hour gate stays OPEN. Per-PR smoke in `ci.yml` (small — F4 does a real `fdatasync` per `Commit`), time-boxed nightly in `fuzz.yml`.)*
- Maintain a corpus; run continuously; release gate: N CPU-hours, zero new crashes.

### 14.6 Concurrency & memory-model
- **Miri** on unit + property suites — UB, uninitialized reads, **alignment** (essential if any `unsafe`/zero-copy header casting is used). *(**M9 — IMPLEMENTED** as a per-PR `Miri (codec subset)` job in `ci.yml` over the **FS-free in-memory subset** (`record::`/`crc::`/`lsn::`/`config::`), `-Zmiri-strict-provenance`, ~6 s. **Honest scope:** the crate has **zero `unsafe`** and no zero-copy pointer casts, so Miri is a **regression guard against future UB**, not a current bug hunt — its guarantee lives in the pure in-memory codec (`decode`/`encode`, CRC, padding/alignment math), the byte-level parser. The file-backed `recovery`/`segment`/`wal` paths call foreign syscalls (`fallocate`/`fsync`/`flock`) Miri cannot execute, so they are **out of Miri scope** — their bounded-parsing/D11 surface is the ASan **fuzz** targets' job (§14.5), not Miri's. `proptest` is `#[cfg(not(miri))]`-gated (impractical under the interpreter; the deterministic unit tests cover the same paths) and the 1 MiB round-trip case is skipped under `cfg!(miri)`. We deliberately do **not** enable `-Zmiri-symbolic-alignment-check`: the `crc32c` dependency's word-at-a-time software path trips its worst-case-alignment assumption while being alignment-correct at runtime (the default checker passes), and this crate has no pointer alignment of its own to verify. **Revisit this scope if `unsafe` is ever introduced** into the crate: Miri then becomes a genuine bug hunt — widen the suite beyond the codec subset, enable `-Zmiri-symbolic-alignment-check` (fixing or justifying any zero-copy alignment it flags), and drop the "regression guard, not a bug hunt" framing here and in §14.13.)*
- **`!Sync` compile-fail test** (`trybuild`): sharing a write handle across threads fails to compile; two concurrent `&mut` borrows rejected. *(**M9 — IMPLEMENTED:** `tests/ui/wal_not_sync.rs` (+ pinned `.stderr`) asserts `Wal<NullObserver>: Sync` does **not** compile — the `PhantomData<Cell<()>>` marker (§6.2) makes it `!Sync`, so concurrent writers are a compile error (`Cell<()>` cannot be shared between threads safely). The `Send` half (movable across threads) is asserted positively by `wal::tests::handle_is_send`. The `.stderr` is toolchain-sensitive (regenerate with `TRYBUILD=overwrite cargo test --test ui` on a rustc bump); it runs only in the per-PR `test` job on stable — the MSRV job is `cargo check`, which does not execute it.)*
- **Directory-lock test:** a second `open` of the same dir (same process; and a second process where feasible) fails with `Locked`. *(**M9 — already covered** by `wal::tests::second_open_is_locked`: a second in-process `Wal::open` of the same dir, with the first handle held, returns `WalError::Locked` via the exclusive `flock` on `dir/LOCK` — a second open-file-description's `LOCK_EX|LOCK_NB` gets `EWOULDBLOCK`.)*
- **loom (integration barrier) — not applicable while the writer is `!Sync`.** A loom harness models concurrent shared-memory access; the WAL writer is `!Sync` (§6.2, enforced by the compile-fail test above), so there is no intra-WAL shared state for loom to explore — the single-writer property is proven *statically*, which is stronger than a model check. The only Release/Acquire publish barrier is the **integrator's** journal cursor, which is out of scope (§1, §15.7). The WAL's sole obligation at that boundary — `DurabilityObserver::on_durable` fires strictly after durability, monotonically, on the writer thread — is covered by the §15.8 observer-contract tests. *(Were the writer ever made `Sync` — e.g. a future multi-writer or interior-mutability redesign — a loom harness would become applicable and should be added then. A v1 attempt confirmed the point: the only way to write the test was to re-implement the integrator's cursor inside the test, since the WAL exposes no shared surface to model — PR #30, closed unmerged.)*

### 14.7 Performance & regression (`criterion`)
- **Throughput:** records/s and MB/s for 64 B / 256 B / 4 KiB / 64 KiB payloads.
- **Commit latency** p50/p99/p999 vs batch size (1, 8, 64, 512, 4096) — validates the group-commit self-regulation curve.
- **Recovery time** vs log size and segment count.
- **Split-batch overhead:** commit latency when a batch spans a segment boundary vs when it does not (quantify the extra fsync).
- **Zero-allocation assertion:** an allocation counter (`dhat` / custom allocator) proves steady-state `append`+`commit` (no roll) and `Reader::next` perform **zero** heap allocations after warm-up.
- **(v7.2) No-prefix-scan proof (Linux)** — `tests/reader_at_no_prefix_scan.rs`. In one multi-MiB segment of small records, the reading thread's `/proc/thread-self/io` `rchar` around `reader_at(pos)` + one `next` must be at most two framed records plus slack (the slack covers the test's own two reads of that file), while `reader_from(next_lsn)` + one `next` in the same test reads at least the prefix (the positive control). The LSN and payload read are asserted against the test's model. Where the file or its `rchar` field is absent (no `CONFIG_TASK_IO_ACCOUNTING`) the test skips with a loud message on stderr — it neither fails nor passes silently. `Reader::position` is also allocation-free (`tests/zero_alloc_position.rs`); `tests/zero_alloc.rs` passes unchanged.
- **Regression gates:** stored baselines; CI fails if throughput regresses > 10% or p999 > 20% (tune to runner variance; pin CPU governor).

> **M7 status (IMPLEMENTED, with one enforcement caveat tracked honestly).** `benches/wal.rs`
> implements all four criterion groups (throughput, commit-latency, recovery, split-batch) over
> the public API against a real `fdatasync`, with fixtures built outside the measured closure.
> Because criterion reports only point estimates (mean/median), **not** arbitrary percentiles, the
> commit-latency group records per-iteration timings into an `hdrhistogram` and emits p50/p99/p999
> itself — persisted to `target/perf/commit_latency_<batch>.json`. The **zero-allocation
> assertion** (`tests/zero_alloc.rs`) is hardened: it now proves the measured window did **not**
> roll (segment-file count + `durable_lsn` advance, both checked outside the counted region) and
> adds a `max_record_size`-payload variant. The **regression gate** (`scripts/perf-gate.sh`)
> implements the thresholds — throughput/**median-time** (median, not the outlier-sensitive mean)
> from criterion's `estimates.json`, **p999** from the histogram JSON (criterion has no percentile
> to read) — with subcommands `baseline`/`compare`/`check` and a falsifiability demo (it flags an
> injected regression). **The "CI fails …" enforcement is honored on a controlled, pinned-CPU-
> governor runner — exactly what this line's own "pin CPU governor" assumes.** On hosted runners
> the gate runs **informational** (`continue-on-error`, `bench.yml`), like the LazyFS gate, because
> shared CPUs / variable fsync make a hard gate flap; the thresholds stay a real gate on a
> controlled runner and enforcement is **OPEN-pending-controlled-runner**, never dropped. Absolute
> numbers on hosted/tmpfs hardware are unrepresentative (curve shape, not headline throughput — the
> real numbers are the §14.8 H1/H2 hardware gate). *(Added in M7.)*

### 14.8 Hardware durability validation (the real guarantee)
- **H1 Power-pull (only true durability test).** On target storage, sustained committed writes record the highest acked LSN to a side channel; hard-cut power (PDU/VM force-stop, not graceful); on reboot, `open` and assert every acked LSN ≤ side-channel value is present (**D1**). ≥ M cycles (e.g. 50) with zero loss to pass. Pre-release and on hardware change.
- **H2 Cache-mode / lying-device check.** Verify/​document VM/cloud block-device cache mode (`cache=none`/`writethrough`). Label devices that pass only with PLP cache; flag consumer devices that lose acked data.
- **H3 fsync-failure injection (`dm-flakey`/`dm-dust`).** Make the device return `EIO` on writes/flushes. Assert: failed `fdatasync` does **not** advance `durable_lsn` past the failed segment, surfaces `FsyncFailed`, and **poisons** the handle (§12); subsequent ops return `Poisoned`. Include the split-batch case (first segment synced, second fails ⇒ `durable_lsn` at the first segment's max, then poisoned).
- **H4 macOS `F_FULLFSYNC` check.** Assert the durable path issues `F_FULLFSYNC` on macOS (syscall trace / `dtruss` in a test, or build-time assertion).

### 14.9 Differential / reference testing (optional, high value)
A deliberately slow, obviously-correct **reference parser** (separate code path, possibly another language) run alongside the production parser on the fuzz corpus and model-harness outputs. Any divergence in classification (valid / torn-tail / fatal-corruption / truncation offset) is a bug.

*(**M9 — IMPLEMENTED** as `tests/differential.rs` (needs `--features fuzzing`; per-PR `differential (§14.9)` job in `ci.yml`). An **independent** reference segment parser — re-deriving the §5.2/§5.3/§8.2 constants and re-implementing the length-bound check, the all-zero-header sentinel rule (post issue #26), the CRC-validation ordering, the bounded tail-vs-corruption forward scan, and the sealed-vs-active distinction from raw bytes, calling **no** production parse code (only the shared `crc32c` primitive) — is run against the production classifier via the `#[cfg(feature="fuzzing")]` `recover_segment_classify` accessor, with an **exact-match** oracle on the `SegClass` variant *and* its offsets/`max_lsn`. Inputs: a deterministic **scenario matrix** (184 cases) enumerating every arm — clean runs, torn tails, interior corruption incl. the `rec_type→0` vector, reserved types, LSN gaps, physical truncation, within/beyond-scan-bound continuations, `len>max`, non-1 bases — for both active and sealed segments; **plus** the committed Task-1 regrown corpora (`fuzz/corpus/{recovery,structure,decode,model}`, 1666 inputs) as raw segment bodies. This catches a classifier error **by construction** (two implementations disagreeing), the class of bug the issue-#26 sentinel hole was. **Falsifiability shown:** injecting the pre-#26 naive `rec_type==0 ⇒ sentinel` rule into the reference makes the differential fire (`production=Truncated … reference=Clean`) on both the `torn-last-zero_rectype` scenario and real corpus entries — i.e. it *would* have caught the sentinel bug — then reverted. **Scope note:** the corpus is consumed as raw segment bodies rather than by re-decoding each fuzz target's `arbitrary` envelope (which would duplicate the generators); the envelope-specific deep states are covered by the scenario matrix, and the corpus pass adds real-adversarial-bytes breadth. A thin `#[cfg(feature="fuzzing")]` accessor is the only `src/` addition — no public API widening, no second production parser.)*

### 14.10 Soak / endurance
Multi-hour randomized workload with periodic injected crashes+recoveries and checkpoints. Monitor: invariant violations, fd leaks, **disk-space leaks** (unreclaimed segments), memory growth, latency drift.

*(**M9 — IMPLEMENTED** as `tests/soak.rs` (`#[ignore]`, env-driven `WAL_SOAK_SECONDS`/`WAL_SOAK_SEED`), driven by `scripts/m9/soak.sh` and run nightly/dispatch in `soak.yml`. It drives a **single long-lived `Wal`** through a weighted randomized loop — append (boundary-biased sizes 0/1/8/`max_record_size`/random), commit (timed into an `hdrhistogram`), `checkpoint(durable)`, and process-crash-recover (drop + reopen) — over a 4 KiB-segment/256 B-record config so rolls/splits/checkpoints fire constantly. After **every** recover it re-checks the §14.3 refinement envelope (D1/D3 durable ≥ committed watermark, D8 oldest ≤ authorized `up_to`+1 and monotone, D2/D6 dense byte-identical replay `oldest..=durable`) against an independent in-memory oracle, so a *correctness* regression under sustained load reds the run too — not just a leak. The four monitors are sampled every 128 ops with bounded-growth gates: **fd** (`/proc/self/fd`, `peak ≤ baseline+32`), **disk** (a deterministic **per-checkpoint floor** — because the soak always checkpoints to exactly `durable_lsn`, every sealed segment is fully superseded, so right after `checkpoint(durable)` exactly the active segment must remain (§9); a checkpoint that reclaims N−1 of N sealed segments reds on the **first** bad cycle, not after 16 accumulate — backstopped by a `peak ≤ 16×segment_size` ceiling for gross runaway between checkpoints), **RSS** (`/proc/self/statm`, `≤ baseline+64 MiB`; recovery materializes no payloads, §8.5), and **commit-latency** (p999 ≤ 2 s ceiling). Deterministic (seeded LCG, no RNG dep) so a failure reproduces from `WAL_SOAK_SEED`. **Honest framing (same stopgap as LazyFS/dm-flakey/bench):** a SHORT run (the per-dispatch default 300 s, and the in-session smoke) proves the driver/monitors/oracle work but is **NOT** the gate — the §14.13 soak gate is a **multi-hour** run with zero regression/violation; a short green run is CONTINGENT, a failure is a real bug. Falsifiability shown (honest form): injecting a per-cycle leak (`deletable_prefix_len` reclaims N−1 of N) reds the **floor** assertion on cycle 1 (`found 2 *.wal files`) — the real leak class, not a sub-working-set threshold; the oracle's refinement checks are the same ones the M6 harness demonstrated falsifiable. No `src/` change — the driver uses only the public API.)*

### 14.11 CI matrix
- **Per-PR (fast, blocking).** The always-on `ci.yml` jobs (`push:main` + `pull_request` + dispatch): **`rustfmt + clippy`** (`-D warnings`, all targets); **`build + test`** = §14.1 codec/CRC vectors, §14.2 (reduced proptest) round-trip/property suites, §14.7 **zero-alloc assertion** (enforced) + `cargo bench --no-run` (benches must compile, can't bitrot), and the §14.6 **`!Sync` compile-fail** (`tests/ui.rs` trybuild, stable-only) + **directory-lock / `Send`** runtime tests — all under `cargo test`; **`MSRV (1.85)`** `cargo check --all-targets --locked`; **`Miri (codec subset)`** (§14.6, `record`/`crc`/`lsn`/`config` under `-Zmiri-strict-provenance` — the whole Miri-executable surface, since the file-backed paths use foreign syscalls Miri can't run); **`fuzz smoke (F1/F2/F3/F4)`** (§14.5, short bounded `cargo fuzz run` per target — **BLOCKING: a reproducible crash is a real D1–D11 bug and reds the PR**, distinct from the nightly time-boxed lane and never gating an H1 dispatch); **`differential (§14.9)`** (`cargo test --features fuzzing --test differential` — an independent reference parser vs the production classifier over a 184-case scenario matrix + the committed corpora; **BLOCKING: a classification divergence is a real recovery-classifier bug**, ~6 s, never gates an H1 dispatch); **`§14.4d dir-fsync presence (strace)`** (M8 Tier-1, FS-independent syscall-presence guard); **`§8.1 open-sync presence (strace)`** (§14.4i K2 — a recovering `open` syncs every segment once and the directory once; the LazyFS gate carries K1). Plus the **paths-filtered** per-PR durability gates that only fire when their sources change: **§14.8 H4 Half A** *(`m8-macos.yml` on `macos-latest` — a macOS-only `F_FULLFSYNC`-routing regression is invisible to Linux PR CI because the `cfg(macos)` path does not compile there; `dtruss` Half B stays owner-run per #19)*, the **§14.4b LazyFS** gate *(`lazyfs.yml`, blocking since 2026-11-27; since 2026-12-03 the same job also runs the torn-write cases, `scripts/lazyfs-torn.sh run`, and fails on any verdict that differs from `scripts/lazyfs-torn.manifest` or is `INCONCLUSIVE`; the fabricated torn-write tests `tests/torn_fabricated.rs` run in `build + test`)*, and the **§12 fsync-fault poison** gate *(`m8.yml`)*.
- **Nightly (scheduled, staggered off the `:00` rush + `workflow_dispatch`).** **§14.7 benchmarks + gates** *(`bench.yml`, 03:17 UTC; **informational** on hosted runners until a controlled/pinned-governor runner makes the §14.7 thresholds enforceable — same stopgap as the LazyFS gate)*; **§14.5 fuzz (time-boxed F1–F4)** *(`fuzz.yml`, 04:17 UTC; CONTINGENT, NOT the N-CPU-hour §14.13 gate — a crash still reds it)*; **§14.8 H3-physical + §14.4d** *(`m8-dmflakey.yml`, 04:23 UTC + push-to-main; hosted ubuntu VMs reach `dm-flakey`, so these are real gates there — ext4 hard with a source-confirmed block-layer EIO (#16) and a `drop_writes` positive control (#17), xfs/btrfs informational, **best-effort + loud skip** if a runner lacks dm-flakey)*; **§14.10 soak** *(`soak.yml`, 05:17 UTC; a short hosted slice is a CONTINGENT smoke, not the multi-hour gate)*. *(The §14.9 differential runs **per-PR** (`differential (§14.9)` job, ~6 s) rather than nightly. Still to be wired as nightly, not yet automated: full-iteration §14.2/§14.3 — currently the reduced per-PR proptest + the M6 `model_oracle` suite cover these at PR granularity.)*
- **Pre-release / manual:** §14.8 H1 power-pull on target hardware, §14.10 soak *(M9: `soak.yml`, schedule + manual, **contingent** until a multi-hour run on a dedicated runner — a hosted nightly slice is a smoke, not the gate; same stopgap as the LazyFS/bench informational lanes; each run uploads its §5 soak-evidence artifact)*. *(The nightly §14.8 dm-flakey/macOS gates above also accept `workflow_dispatch`; a manual run posts its §5 evidence to the tracking issue as the human sign-off, while the nightly cron stays artifact-only and surfaces regressions as a red build.)*
- **OS matrix:** Linux (primary — sole platform for the §14.8 hardware-durability gate), macOS (dev/correctness — exercises `F_FULLFSYNC`; unit/property/fuzz only, not §14.8). Windows is out of scope for v1 (§8.3).
- **FS matrix (Linux):** ext4, xfs, btrfs (CoW), tmpfs (logic only — never durability claims). **Scope, honestly:** the FS matrix is meaningful *only* for the durability/metadata-fault gates whose outcome depends on filesystem journaling and cache semantics — §14.4b LazyFS, §14.8 H3-physical, and the §14.4d negative control (which reproduces behaviorally only on a journal-less FS — see §14.4d). The **byte-level logic** — the record codec, CRC, the recovery classifier/bounded scan, and everything the §14.5 fuzz targets and the §14.6 Miri subset exercise — is **filesystem-independent** (pure in-memory parsing over arbitrary bytes, or plain `pwrite`/`fdatasync` with no FS-specific assumption), so those lanes run once on the runner's default FS and are **not** multiplied across the matrix. Over-claiming an "all-FS fuzz matrix" would be dishonest; the fuzz/codec guarantees hold by construction regardless of FS.

### 14.12 Traceability matrix (invariant → tests)

| Invariant | Covered by |
|---|---|
| D1 Durability on commit | §14.3, §14.4b clear-cache, §14.4c, §14.8 H1 |
| D2 Dense gap-free suffix | §14.2 P2/P4/P8 (v7 seeded), §14.3, §14.4b torn-seq (`tests/lazyfs_torn.rs`: `seq-prefix`, `seq-first-and-last`, and — since kickoff N — `seq-all-but-first` pass), §14.1 (contiguity), §14.8 |
| D3 At-most-tail loss | §14.3, §14.4a, §14.4b, §14.4c, §14.8 H1 |
| D4 Torn-tail truncation | §14.4b torn-op (`tests/lazyfs_torn.rs`: `op-prefix`, `op-hole-beyond-scan-bound` pass; per PR, fabricated: `torn_fabricated::torn_tail_prefix_persisted_holds_m4`, `…::hole_longer_than_scan_bound_is_truncated_and_holds_m4`), §14.4e (i), §14.4f, §14.4g, §14.9 differential (truncation offset). A batch that lost its first block leaves a zero header, which is a clean end and not a torn tail: nothing is truncated, and the bytes after it are cleared by §8.2.1 (D10 row) |
| D5 Mid-log corruption fatal | §14.4e (ii)(iii)(v), sealed-segment cases, `recovery::rec_type_zeroed_interior_is_fatal_tornmidlog` (issue #26), §14.9 differential (interior-corruption classification) |
| D6 Read-back fidelity | §14.2 P1/P8/P-reader (v7), §14.3; (v7.2) §14.2 P9/P10 + §14.1 reader-position units (`reader_at` yields exactly the `reader_from` stream); (kickoff N) §14.4j N1 / N6 and the §14.4b F2 cases (the live reader never yields an old timeline's record after a recovery) |
| D7 Idempotent recovery | §14.2 P6/P8 (v7: a different seed on reopen is ignored), §14.3 (no-mutation reopen) |
| D8 Checkpoint safety | §14.1 math, §14.2 P5, §14.3 (terminal reopen), §14.4c |
| D9 Crash-anywhere recoverable | §14.4a, §14.4c (incl. split-batch & roll; v7: cold start at a seed). **Not covered — open question (audit F3):** a power loss that drops a middle block of a never-acknowledged batch makes `open` fail with `TornMidLog` (`tests/lazyfs_torn.rs` `op-f3-middle-block-lost`: `UNDECIDED(F3:TornMidLog)`; `torn_fabricated::f3_middle_block_of_unacked_batch_lost_characterization` pins the observed class `TornMidLog` as an observation, not as the right answer). §8.2 step 5 mandates that result for D5; which invariant gives is undecided |
| D10 No buried garbage / resurrection | **Torn-tail path:** §14.4g (incl. stale-valid-record case), §14.9 differential (beyond-bound continuation ⇒ torn tail, not resurrected), §14.4b `op-hole-beyond-scan-bound` and `seq-first-and-last` (stale valid records present before recovery, none resurrected after it). **Clean-end path (audit F2, fixed by kickoff N):** §14.4j — N1 `torn_fabricated::f2_first_block_lost_resurrects_stale_records`, `…::f2b_crash_inside_zeroing_resurrects_stale_records` (per PR); N3 / N6 `tests/stale_tail.rs` (per PR); N2 the five LazyFS F2 cases (`op-f2-first-block-lost`, `op-f2-after-recovery-new-process`, `seq-all-but-first`, `seq-f2b-torn-zeroing`, `op-f2b-torn-zeroing-first-block`); N4 strace (the zeroing is issued even when the tail is already zero). **Durability of the zeroing:** N5 `op-f2-zeroing-survives-power-loss`, `op-hole-zeroing-survives-power-loss` (LazyFS). **Not covered:** stale bytes beyond a clean end in a **sealed** segment (out of scope by rule, §8.2.1); the page-cache / disk divergence after a failed sync (presence guard only, N4) |
| D11 Bounded recovery parsing | §14.5 F1/F2/F3/F4, §14.4f, §14.6 Miri, §14.9 differential, bounded-scan counter (structural drift guard) |
| D12 Sealed-segment immutability | §14.4h sealed-segment-immutability, concurrent-tailer, backup round-trip; (kickoff N) `stale_tail::n3f_…` (a sealed segment with non-zero bytes beyond its clean end is byte-identical after `open`) and §14.4j N4 (no `pwrite64` on a sealed segment) |
| §8.4.1 WAL-directory durability at `open` (D1: the directory's own entry) | `scripts/m8/parent-dirfsync-presence.sh` (per-PR strace: order and target of every parent fsync; exactly one on reopen; `EINVAL` tolerated), `scripts/m8/open-sync-presence.sh` (the reopen's parent fsync is the last sync of `open`), `tests/parent_dir_fsync.rs` (`f1_*` functional, `f3_*` unopenable parent — non-root only), `tests/parent_dir_fsync_recovery.rs` (`l2_*` unopenable parent on the recovery branch — non-root only, `l3a_*` / `l3b_*` `EINVAL` — Linux only), `src/parent_dir_tests.rs` (path rule). Syscall presence only; no behavioural power-loss test (§14.4d note) |
| §8.1 step 5 recovered-log durability at `open` (D1, D3: nothing `open` reports durable is page-cache-only) | §14.4i — K1 `tests/lazyfs_recovered_tail.rs` (LazyFS power loss: unsynced tail, empty-prefix roll after it, second-segment tail, restored log), K2 `scripts/m8/open-sync-presence.sh` (per-PR strace: one data sync per segment, one directory fsync, then one parent fsync as the last sync, no write, cold start unchanged), K3 `fsync_fault_gate.rs::open_sync_failure_fails_open_and_releases_the_lock` (shim only). The directory fsync is presence-only; a failing directory fsync is not covered |
| §8.7 Resumable reader position (v7.2; read-only — touches no D-invariant) | §14.1 `position_tests::v72_*`, §14.2 P9/P10 (`tests/reader_position_property.rs`), §14.7 no-prefix-scan proof + `position()` zero-alloc |

#### 14.12.1 Reconciliation audit (M9 close-out, 2026-07-02)

A truthfulness pass over the matrix against the actual tree at M9 close-out — each covering test **grep-verified to exist**, each row marked *passing* or *contingent on a named unmet gate*. Every invariant has ≥1 currently-passing software test; the physical-durability layer is the only *contingent* part, and every contingent gate names its condition.

| Inv | Currently-passing test (grep-verified symbol/file) | Contingent physical-layer gate (unmet condition) |
|---|---|---|
| D1 | `tests/model/mod.rs::run` (§14.3 refinement), `process_crash::sigkill_at_varied_points_recovers_dense_suffix` | §14.4b/c LazyFS `#[ignore]` (needs FUSE), §14.8 **H1** (owner hardware) |
| D2 | `single_segment::p2_density`, `multi_segment_property::split_and_roll_roundtrip_is_dense`, `tests/model/mod.rs::run` | — |
| D3 | `tests/model/mod.rs::run`, `process_crash::sigkill_*` | §14.4b/c LazyFS, **H1** |
| D4 | `recovery::corrupt_last_record_is_a_torn_tail_and_is_zeroed`, `…::rec_type_zeroed_at_tail_is_torn_tail_and_zeroed`, `…::unknown_rec_type_at_tail_is_treated_as_torn_tail`, **§14.9 `differential_scenario_matrix`** | — |
| D5 | `recovery::corrupt_middle_acked_record_is_fatal_tornmidlog`, **`…::rec_type_zeroed_interior_is_fatal_tornmidlog`** (issue #26), `…::sealed_segment_invalid_record_is_fatal_corruption`, **§14.9 differential** | — |
| D6 | `single_segment::p1_fidelity`, `tests/model/mod.rs::run` | — |
| D7 | `single_segment::p6_idempotent_recovery`, `recovery::recovery_is_idempotent_after_torn_tail` | — |
| D8 | `wal::deletable_prefix_len_boundary_math` (+ checkpoint unit tests), `checkpoint_property::checkpoint_preserves_records_above_up_to`, `tests/model/mod.rs::run` | §14.4c LazyFS checkpoint cases (`#[ignore]`) |
| D9 | `process_crash::sigkill_during_checkpoint_recovers_contiguous_suffix` | §14.4c LazyFS (split-batch/roll), **H1** |
| D10 | `recovery::zeroing_prevents_resurrection_of_stale_valid_record`, **§14.9 differential** (beyond-bound continuation ⇒ torn tail), `torn_fabricated::hole_longer_than_scan_bound_is_truncated_and_holds_m4` (torn-record path); clean-end path (audit F2, fixed 2026-12-05 by kickoff N): `torn_fabricated::f2_*`, `tests/stale_tail.rs` | §14.4g durability-of-zeroing under power loss (LazyFS `#[ignore]`); §14.4b torn cases (`scripts/lazyfs-torn.sh`, FUSE) |
| D11 | `recovery::truncated_file_below_segment_size_recovers_without_panic`, `…::arbitrary_bytes_never_panic_and_terminate`, §14.6 Miri subset, **§14.9 differential**, F1–F4 smoke | Fuzz **≥24 CPU-h/target since the last classification change** — `d844d5f` for F1/F3, `2b198e7` for F2/F4 (dedicated runner) |
| D12 | `sealed_immutability::sealed_segments_are_immutable_across_activity_and_recovery` | — |

**Rows changed this milestone — reconciled:**
- **D5** traces to the sentinel-fix tests (`rec_type_zeroed_interior_is_fatal_tornmidlog` + the tail companion `rec_type_zeroed_at_tail_is_torn_tail_and_zeroed`) **and** the §14.9 differential — not to anything stale.
- **D4 / D10 / D11** cite the §14.9 differential; those edits **landed on `main`** (PR #35) and name real `differential_*` tests, grep-confirmed above.
- **loom** is **absent** from the matrix and the DoD — removed as not-applicable (§14.6 note), not marked done; `grep -i loom` over `src/ tests/ .github/ Cargo.toml` finds **nothing** (only the docs "why not" note).
- **§14.9 differential** is present and marked implemented (per-PR job).

**Contingent gates, each with its named unmet condition:** fuzz — *≥24 CPU-h/target since the last classification change* (`d844d5f` for F1/F3; F2/F4 carry over from `2b198e7`) on a dedicated runner; soak — *a multi-hour run* (`soak.yml`); §14.8 **H1** — *owner power-pull hardware*; §14.4b/c/g LazyFS — *a FUSE runner* (`#[ignore]` by default, green when run); §14.4d behavioral — *closed as a documented negative result* (Tier-1 strace carries the DoD).

**Structural-vs-substantive caveat (flagged, not implied):** the D11 "bounded-scan counter never exceeded" clause is satisfied **structurally** — the production loop's window *is* `scan_bound(max_record_size)`, so the counter is a **drift/regression guard**, not an input-bug finder. The substantive D11 proof is the crash-free / no-OOB / termination surface of F1–F4 over adversarial inputs plus the §14.9 differential's exact-match classification — not the counter.

### 14.13 Definition of Done (release gate)
- Every row of §14.12 has ≥ 1 passing test. *(**Reconciled at M9 close-out — see §14.12.1.** Every D1–D12 row has a currently-passing, grep-verified software test; the physical-durability layer (LazyFS/H1) is the only *contingent* part, and each contingent gate names its unmet condition there.)*
- Every enumerated crash point in §14.4c (including split-batch and roll sub-cases) has a test.
- §14.4d negative control catches the injected bug **and** the correct build passes. *(M8 — **satisfied by Tier-1.** **Tier-1 (primary) PASSES, deterministic + per-PR:** `scripts/m8/dirfsync-presence.sh` (in `ci.yml`) straces the roll path and asserts the correct build issues the roll-time directory `fsync` while `--features inject_no_dir_fsync` does not — verified green (`correct=5` dir-fsyncs vs `inject=1`). FS-independent syscall-presence regression guard; the row's satisfier. **Tier-2 (behavioral power-loss) — CLOSED as a documented negative result (PR #21, owner Fedora 43):** the synchronized mid-run cut (`dirfsync_cut_workload`, `dirfsync-negative <fs>`) blocks the workload with the new segment's dirent un-synced and cuts inside the window, yet the inject build recovers fully on **every** config tested — ext4/xfs/btrfs, journal-less ext4 (incl. `ext2`-format, serviced by the ext4 driver on modern kernels — standalone ext2 driver removed in Linux 6.9), and journaled ext4 `data=writeback` (the driver's weakest ordering). The dirent reaches disk via the file's own `fdatasync` everywhere; the earlier "ext2 block-adjacency" claim is **retracted** and the mechanism was not isolated. No readily-available Linux FS exposes it behaviorally ⇒ honest negative result, not a gap. **Tier-3 — ext4/xfs/btrfs (+ journal-less "ext2") INCONCLUSIVE-by-design**, never red on a masked miss. `fsync_dir` retained unconditionally as a POSIX-portability safeguard. Earlier "certified on ext4" was wrong; the harness loud-skips where dm-flakey is absent rather than fake green; the positive split+roll power-loss case passes under LazyFS in M4.)*
- §8.4.1 parent-directory fsync at `open`: `scripts/m8/parent-dirfsync-presence.sh` passes its five cases (nested / pre-existing-empty / reopen / `EINVAL` cold / `EINVAL` reopen) and each mutation row of kickoffs F and L that names a test fails it (kickoff L lists two rows expected to survive; see its PR). *(**DONE** — per-PR `§8.4.1 parent dir-fsync presence (strace)` job; the mutation table is in the PR and the `CLAUDE.md` status entry. Syscall presence, not a power-loss proof — see the §14.4d note.)*
- §8.1 step 5 recovered-log sync at `open` (§14.4i): K1 passes on LazyFS with its four test names shown in the gate output, K2 passes its five cases, K3 passes under the shim, and each of the seven mutation rows fails its named test. *(**DONE** — K1 in the blocking LazyFS job, K2 in the per-PR `§8.1 open-sync presence (strace)` job, K3 via `scripts/m8/fsync-fault.sh` (the paths-filtered `H2 guard + H3 §12 poison gate` job in `m8.yml`); the mutation table is in the PR and the `CLAUDE.md` status entry. The directory fsync is guarded by presence only.)*
- §14.4g resurrection test passes **and** is demonstrated to fail both (a) if zeroing-on-truncate is disabled and (b) if the invalidation is not durably synced (the power-loss-of-zeroing assertion).
- Fuzzers F1–F4: **≥ 24 CPU-hours per target accumulated since that target's last classification change, zero outstanding crashes, bounded-scan counter never exceeded.** *(v7.1: the clock reset to **`d844d5f`** — the new at-`u64::MAX` recovery arm — for **F1 `recovery`** and **F3 `structure`**, the two targets that can reach it; **F2 `decode`** (byte-identical decoder) and **F4 `model`** (no seed ⇒ cannot build a `u64::MAX` log) **carry over** from `2b198e7`, where the gate was met for all four. See `fuzz/README.md` regrow log.)* The "since the last format change" clause is load-bearing: a format change **resets this clock** and requires a corpus **regrow + `cargo fuzz cmin`** on the new format (the stale coverage map no longer reflects the classification the parser performs) — see `fuzz/README.md`. N is pinned at **24 CPU-hours/target** (96 total) — sized to the format's small, bounded surface; raise it if the format grows materially. *(**M9 in progress. F1 (recovery-parser) IMPLEMENTED** — `fuzz/fuzz_targets/recovery.rs`, primary surface the real `Wal::open` over an adversarial multi-segment directory, bounded-scan counter instrumented on the real scan loop and asserted against the shared `scan_bound` symbol (falsifiability demonstrated). Built + smoke-green (60 000 runs, zero crashes); CI is `fuzz.yml` (nightly/dispatch, time-boxed, contingent) + a blocking per-PR smoke in `ci.yml`. The **N-CPU-hour gate itself stays OPEN** — a hosted short slice does not meet it; carry until a dedicated runner accrues the hours. **Framing:** the "bounded-scan counter never exceeds the bound" clause is satisfied **structurally** (the loop window *is* `scan_bound`), so it is a drift/regression guard, not the headline — the substantive D11 proof is the crash-free / no-OOB / termination surface over adversarial inputs (the running fuzz). **F2 (single-record decoder) IMPLEMENTED** — `fuzz/fuzz_targets/decode.rs`, raw bytes × a boundary-biased `max_record_size` set, CRC-valid-seeded so the Record path is reached, bounds-soundness asserts, falsifiability shown (300 000 runs, zero crashes); same CI lanes. **F3 (structure-aware classifier) IMPLEMENTED** — `fuzz/fuzz_targets/structure.rs`, valid dense segment + one localized mutation driving `Wal::open`, with a sharp D4/D5 oracle (interior corruption fatal, last corruption truncates) + D6/D10 byte-identity + D7 idempotent reopen; falsifiability shown (forced "no continuation" ⇒ `D5: interior corruption returned Ok`); built + smoke-green (150 000 runs, zero crashes); same CI lanes. **F4 (op-script oracle) IMPLEMENTED** — `fuzz/fuzz_targets/model.rs` decodes fuzzer bytes into a `WalConfig` + weighted `Vec<Op>` and drives the M6 executor `tests/model/mod.rs::run` verbatim (`#[path]`, zero duplication), panicking on any D1/D2/D3/D6/D7/D8 breach; process-crash model only; falsifiability shown (seeded recovery loss ⇒ `D1/D3` panic); smoke-green (40 000 runs, zero crashes). **All four targets F1–F4 now exist**; what remains for the §14.13 fuzz row is the **24-CPU-hour/target observation** on a dedicated runner (the gate stays OPEN until then — a hosted short slice does not meet it). **Corpus regrown + `cargo fuzz cmin`'d on the post-`2b198e7` format** (the sentinel fix changed how `rec_type==0` is classified, staling the pre-fix coverage maps): recovery 174→316, structure 130→129, decode 17→40, model 321→348 minimized entries; per-target coverage rose (recovery 780→892, structure 561→592, model 798→839), zero crashes found during the regrow. So the clock legitimately starts at `2b198e7`; this makes the *contingent* statement non-vacuous but does **not** discharge the 24-hour gate. **Coverage trust model (documented, not assumed):** the committed corpus is consumed **as-is** — no CI job re-derives `cargo fuzz coverage`, so the regrow coverage numbers are **provenance-only**, not a self-correcting metric. The **durable** proof of the recovery-classifier contract (in particular the interior `rec_type→0 ⇒ TornMidLog` path) is the two **deterministic** tests — the §14.9 differential scenario matrix and `recovery::rec_type_zeroed_interior_is_fatal_tornmidlog` (+ tail companion) — which are churn-proof; the `structure` corpus additionally *starts* the fuzzer from that shape (verified present, and a distinct coverage arm `cmin` preserves). See `fuzz/README.md` §"Coverage & regression trust model".)* **(kickoff N, designer decision 2026-12-05)** The F1 `recovery` clock resets to the merge commit of the audit-F2 fix (every recovering `open` zeroes the active tail, §8.2.1: the commonest recovery path gains a read loop and a write); F2 `decode`, F3 `structure` and F4 `model` carry over from their current baselines. `fuzz-gate.yml` has a single `format_baseline` for all targets; a per-target baseline is a follow-up after the merge.
- Differential reference parser (§14.9): **DONE.** `tests/differential.rs` runs an independent, spec-derived reference classifier against the production `recover_segment` classifier with an **exact-match** oracle (variant + offset + `max_lsn`) over a 184-case scenario matrix and the committed Task-1 corpora (1666 inputs); per-PR `differential (§14.9)` job, ~6 s, a divergence reds the build. Falsifiability shown (the pre-#26 naive sentinel rule injected into the reference makes it fire). Corroborates the D4/D5/D10/D11 classification rows of §14.12. Only `src/` addition is the `#[cfg(feature="fuzzing")]` `recover_segment_classify` accessor (no public API widening, no second production parser).
- §14.8 H1: ≥ M power-pull cycles on target hardware, zero acked-record loss. *(M8: the **harness + runbook are built** — `src/bin/power_pull_{workload,verify}.rs` + `scripts/m8/power-pull.sh`, with the off-box network side channel, send-strictly-after-`commit() Ok` ack-ordering, contiguous-watermark conservative verify, and the H2 vacuous-pass gate as a precondition; the mechanical chain was dry-run green on loopback. **OPEN-pending-owner-run** for the actual ≥50-cycle power-pull on real/cache-configured hardware (no cuttable target in the sandbox). H3 fsync-failure poison: the **§12 state machine RUNS green** via the LD_PRELOAD shim (`scripts/m8/fsync-fault.sh`); the **physical** dm-flakey half now runs **nightly + manual on hosted CI** (`m8-dmflakey.yml`, best-effort + loud skip) instead of owner-only. H4 macOS `F_FULLFSYNC` **Half A** (routing/smoke) now runs on **macOS CI** (`m8-macos.yml`); Half B (`dtruss` trace) stays owner-run (root + SIP). See `docs/m8-runbook.md`.)*
- Zero-allocation assertion (§14.7) passes for append/commit and `Reader::next`. *(M7: PASSES — hardened to also prove no-roll in the measured window and to cover a `max_record_size` payload. The §14.7 benches + regression gate exist; **gate enforcement is OPEN-pending-controlled-runner** — informational on hosted CI per §14.11, a real gate on a pinned-governor runner.)*
- Miri clean on covered suites. *(**M9 — DONE for the covered (FS-free) suites.** Per-PR `Miri (codec subset)` job (`ci.yml`) runs `record::`/`crc::`/`lsn::`/`config::` under `-Zmiri-strict-provenance`, green (25 tests, ~6 s). Scope is honest: zero `unsafe` ⇒ a regression guard, not a bug hunt; the file-backed paths use foreign syscalls Miri can't run (covered by the ASan fuzz targets). Not enabling `-Zmiri-symbolic-alignment-check` (the `crc32c` SW path trips it while alignment-correct at runtime).)*
- Single-writer enforced at compile time + at runtime (§6.2). *(**M9 — DONE.** `!Sync` compile-fail proof `tests/ui/wal_not_sync.rs` (trybuild, pinned `.stderr`) — asserting `Wal: Sync` does not compile; the `Send` half asserted by `wal::tests::handle_is_send`; the runtime exclusive **directory lock** by `wal::tests::second_open_is_locked` (second `open` ⇒ `WalError::Locked`). The trybuild `.stderr` is toolchain-sensitive — per-PR `test` job only (stable), regenerate with `TRYBUILD=overwrite` on a rustc bump.)*

---

## 15. External readers, backup, and replication (NORMATIVE where marked)

The WAL is single-writer, but its on-disk format is deliberately *tailable*: a separate process can read and follow the log during live operation, and segments can be copied for backup. This section defines the contracts that make external access **safe**, so that nobody builds a diverging secondary or a torn backup by accident. The core writer contract (single-writer, durability-first) is unchanged; everything here is additive and read-only with respect to the WAL.

### 15.0 What the writer guarantees to external consumers
- **Tailable format.** Records are self-describing, LSN-stamped, and CRC-protected; segments are discoverable by sorted `base_lsn` filename. A reader uses the §8.2 record-scan logic.
- **Sealed-segment immutability (D12).** A sealed segment is byte-identical from the instant it is sealed until checkpoint deletes it. This is what makes backup trivial and tailing coherent.
- **A durable watermark (§15.3).** The writer publishes `durable_lsn` out-of-band so readers can tell which records are durable. The writer does **not** push notifications, manage reader cursors, or perform any network I/O.

### 15.1 The durability-visibility gap (NORMATIVE — the central hazard)
The writer's `write(2)` makes bytes visible in the shared page cache **before** `fdatasync`. Therefore a cross-process reader can read records that are complete and **CRC-valid but not yet durable**. On power loss those records vanish from the primary.

- **A CRC-valid record is NOT necessarily durable.** CRC proves *completeness and integrity*, not *synced-ness*. A reader MUST NOT treat CRC validity as a durability signal.
- A reader that must not diverge from the primary's durable state (any replication consumer; a backup that must exactly match a recovery point) MUST NOT consume records beyond the **published durable watermark** (§15.3), regardless of how many CRC-valid records are visible past it.
- A pure backup-and-restore consumer MAY ignore the watermark (see §15.6): capturing a few un-synced records is harmless because restore re-runs recovery and the result is still an internally consistent dense prefix.

### 15.2 Read-only attach and tailing semantics (NORMATIVE for a correct reader)
- **Attach:** a read-only opener (e.g. `WalReader::open`) MUST take a *shared* lock or none — never the writer's exclusive `LOCK` (§6.2). It has no write capability and MUST NOT modify, truncate, or zero any file.
- **Scan:** use the §8.2 record logic (length-bound → CRC → LSN-continuity).
- **Tail CRC-failure is "retry," not "truncate."** This is the key difference from recovery. A short read, a `rec_type==0` sentinel, or a CRC failure at the current tail means *"the writer has not finished writing here yet"* — the reader waits and re-reads, and MUST NOT conclude corruption or truncation. (Recovery, which holds the exclusive lock and knows writing has stopped, treats the same condition as a torn tail; a live reader cannot, because the writer may be mid-`write`.) A reader never truncates anything regardless.
- **Segment-roll following:** when a higher-`base_lsn` segment file appears, the current segment is sealed; finish it (to its zero sentinel) and advance. Until a successor appears, the current segment is still active — keep polling.
- **Growth detection:** `inotify`/`FSEvents` or interval polling. Implementation choice; not normative.
- **Consume boundary:** the highest record the reader may *act on* is `min(highest contiguously-valid record, published durable watermark)` for divergence-sensitive consumers; `highest contiguously-valid record` for pure backup.
- **(v7.2) Bounded-step reading:** a consumer that reads in bounded steps on the writer thread (the replica's catch-up) should carry a `ReaderPos` between steps (`Reader::position` → `Wal::reader_at`, §8.7) rather than re-`reader_from` each step, which re-scans the segment prefix every time.

### 15.3 Durable-watermark publication — `DurabilityObserver` (NORMATIVE; resolved)

The writer publishes `durable_lsn` through a **pluggable observer** so v1 stays scoped while leaving room for future channels. The observer publishes only the *watermark* (an LSN); shipping actual record bytes is a downstream consumer's job (§15.7), not the observer's.

```rust
/// Fires after each successful durability advance, on the writer thread.
pub trait DurabilityObserver {
    /// `durable_lsn` is the new (monotonic) durable watermark.
    /// MUST be cheap and non-blocking: an atomic release-store or a queue push.
    /// MUST NOT perform I/O, block, or panic. Runs synchronously inside commit().
    fn on_durable(&mut self, durable_lsn: Lsn);
}

/// Default. Zero-cost: inlines to nothing.
pub struct NullObserver;
impl DurabilityObserver for NullObserver { fn on_durable(&mut self, _: Lsn) {} }
```

- **Static dispatch, null default:** the `Wal` is generic over the observer with `NullObserver` as the default — `Wal<O: DurabilityObserver = NullObserver>` — so the don't-ship case compiles away to nothing (no vtable call on the commit path). Use `dyn` only if runtime strategy selection is ever needed.
- **When it fires:** at the end of `commit`/`sync`, after `durable_lsn` has advanced, including on the split-batch partial-failure path (it is notified of the *achieved* watermark before `commit` returns `Err` and the handle poisons, so the watermark always reflects true durable state). `durable_lsn` is monotonic.
- **Downstream of durability — cannot affect correctness.** Because it fires only after durability is achieved, an observer can never compromise D1–D12. Its contract is "cheap, non-blocking, must not panic"; it has no path to fail durability.
- **v1 built-in:** `NullObserver` (default, don't ship). The in-process forwarding observer is **not** a WAL built-in: `DurabilityObserver` is a public trait, and any consumer (e.g. `open-wal-replica`) implements it — typically an atomic release-store of `durable_lsn` plus a cheap wake, per the contract (cheap, non-blocking, no I/O, must not panic). *(v7 reconciliation: v6 listed an in-process forwarding observer as a second built-in; it was never shipped.)* **Future** strategies (a same-machine mmap'd cursor for cross-process readers; a network watermark) are additive new impls requiring no core change.

A cross-process reader that has no in-process channel obtains the watermark from whatever a future strategy publishes (e.g. the mmap'd cursor); until such a strategy ships, cross-process *replication* readers are out of scope (backup, §15.6, needs no watermark). The watermark is **advisory for integrity** (the reader still CRC-validates every record) but **authoritative for durability** (a divergence-sensitive reader MUST NOT cross it).

### 15.4 Retention floor — gap is fatal (NORMATIVE; resolved)
`checkpoint` (§9) deletes whole sealed segments; a lagging reader/backup may still need them. This is an *availability* concern, orthogonal to durability. **v1 policy: an unexpected gap is fatal on the reader side; the writer gains no new machinery.**

- The writer keeps doing plain `checkpoint(up_to)` (delete oldest-first, dir-fsync). It does **not** track reader positions or gate deletion on readers in v1.
- An already-open fd to a segment survives `unlink` (Linux), so a reader **mid-segment** is unaffected by a concurrent delete and finishes that segment normally.
- **Gap detection (NORMATIVE reader rule):** if the **oldest available LSN is greater than the reader's next-expected LSN**, the records the reader still needs were checkpointed away — the reader MUST fail with a distinct fatal error. It MUST NOT silently skip to the oldest available record. (A reader jumping from LSN 100 to 100 000 unnoticed is the footgun this rule forbids.) Recovery from a fatal gap is operational: re-seed the reader from a fresh snapshot/backup and resume.
- **Not a contradiction with D2.** A missing *prefix* is fine for the *writer's* recovery (its snapshot authorized the checkpoint) but fatal for a *reader* that still needed those records — same bytes, different consumer, both correct.
- **Forward-compatible.** A future registered-min-LSN gating strategy (writer respects the slowest reader) is purely additive: it prevents the gap from ever arising, and readers that handled the fatal case simply stop hitting it. The on-disk format is unaffected.

### 15.5 Sealed-segment immutability in practice
Per D12, sealed segments never change. Backups and readers MAY therefore cache, copy, or checksum a sealed segment once and trust it indefinitely (until deletion). Only the **active** segment is mutable, and only by append (and, at recovery, tail zeroing). A reader distinguishes the active segment as the highest-`base_lsn` file present.

### 15.6 Backup (cross-process file copy)
The recommended, low-coordination pattern — the `pg_basebackup` + WAL-archiving / Kafka closed-segment-copy tradition:
- **Sealed segments:** copy freely and concurrently; they are immutable (D12).
- **Active segment:** copy as-is. On restore, run normal recovery (§8), which truncates any torn/partial tail — so a copied-mid-append active segment is always restorable.
- **Restore: `open` is what makes the copy durable.** Copying files into a directory leaves them in the page cache; the copy tool need not sync anything. The first `open` of the restored directory syncs every segment and fsyncs the directory before it reports `durable_lsn` (§8.1 step 5), so what it reports survives a power loss. That `open` also fsyncs the restored directory's parent (§8.4.1 rule 3), so the directory's **own** entry is durable too: the restore procedure needs no parent fsync of its own. What remains the restorer's job: the copy must be **complete before** `open` is called (`open` syncs the files it finds — their data is made durable by `open`, not by the copy — and cannot know a file is missing or short); and where §8.4.1's limits apply (the parent cannot be opened, its file system has no directory fsync, or the path given to `open` is a symlink) the directory's own entry is the deployment's responsibility.
- **A copy taken while the writer is running can report `StaleBytesCleared` (§8.2.1).** A hot copy of the active segment can hold a zero block followed by later records (the copy read a block before the writer filled it, and later blocks after). The restoring `open` ends the log at the zero header, erases what follows and reports `TailState::StaleBytesCleared`. Nothing tells a block the copy missed inside **acknowledged** data from an unacknowledged tail: the restorer MUST compare the reported `durable_lsn` with the LSN the backup was meant to contain, and treat a lower value as an incomplete backup. Every recovering `open` also rewrites the active segment's tail (up to one segment), which matters on snapshot or thin-provisioned restore targets.
- **Watermark not required.** A backup that captures un-synced records is still a consistent dense prefix; the restoring `open` makes it durable. (Only adopt the watermark if the backup must match an exact durability point.)
- **Coordinate with the retention floor (§15.4)** so a long-running copy is not undercut by a concurrent checkpoint.

### 15.7 Replication (primary/secondary) — prefer an in-process shipping consumer
For a secondary, prefer a **log-shipping consumer in the writer's process** (a sibling to the publish consumer on the daisy-chain) over cross-process file tailing. It learns the durable watermark either from the integrator's existing journal cursor or from the in-process `DurabilityObserver` (§15.3), reads the newly-durable record range via the `Reader`, and ships it. It works across machines (file tailing does not) and exposes the sync/async choice directly. The secondary writes its **own** WAL from the shipped stream and is itself a durability-first consumer.

- **The replica MUST NOT be allowed ahead of the primary's durable state** — ship only records `≤ durable_lsn`. This is the divergence guard; it is the §15.1 hazard applied to replication.
- **Async replication:** ship after local durability; the client was already acked on local durability; the replica is durable *eventually*; a failover may lose the un-shipped durable tail (bounded by replication lag).
- **Synchronous replication:** the client ack is gated on local durability **and** the replica's durable-ack. This is an *additional* barrier on the ack path, not the same one as shipping — it is the recursion of the daisy chain: "publish" is redefined to mean "durable here *and* durable on the replica." This is what actually *guarantees durability on the replica before acknowledging*.
- The WAL component's responsibility ends at *providing committed records in order plus the watermark*; the transport, ack handshake, and failover are the integrator's (§1 Non-Goals).

> **(v7) Realized by `open-wal-replica`** (async master/slave, static primary, v1; `docs/replica_design_v1.md`). The WAL's responsibility ends at: dense durable records via `reader_from`, the durable watermark (commit's return value / the observer), `oldest_lsn()` for catch-up decisions, and `OpenOptions::seed` so a seeded replica mirrors the primary's LSN space (and may carry an observer to host downstream consumers — replica spec §7.1). Shipping, transport, catch-up, re-seed, checkpoint policy, and promotion are the crate's. Two WAL properties the crate relies on and MUST NOT be weakened: (a) records `≤ durable_lsn` are durable and never change (D1, D12); (b) a replica that only ever appends records `≤` the primary's `durable_lsn`, in order, is always a **dense prefix** of the primary and never needs a destructive operation to reconcile — which is why async master/slave requires no suffix-truncate.

> **(v7.2)** A shipper that serves catch-up in bounded chunks on the writer thread should carry a `ReaderPos` between chunks (§8.7): the prefix skip is then paid once per catch-up session (the first `reader_from`), not once per chunk.

### 15.8 Tests for this section (added to §14)
- **§14.4h Concurrent tailer (property + fault).** A reader (thread/process) tails while the writer appends/commits/rolls/checkpoints. Assert the reader: observes a monotonic dense prefix; never surfaces a partial/torn record as valid (treats tail-CRC-failure as retry); follows segment rolls without gap; and **never acts on a record beyond the published watermark** — verified by delaying the writer's `fdatasync` and asserting the watermarked reader does not surface the buffered records until the sync completes.
- **Watermark-divergence (under LazyFS).** Writer `write`s a batch, the watermark has *not* advanced, inject power-loss + crash; assert a watermarked reader had **not** consumed the lost records (no divergence), while an un-watermarked reader *would* have (demonstrating why the watermark is mandatory for replication). This is the headline replication-safety test.
- **Sealed-segment immutability (D12).** Hash each sealed segment at seal time; after arbitrary further writer activity (appends, rolls, a full recovery cycle), assert the hash is unchanged until checkpoint deletes the segment.
- **Checkpoint-under-reader.** A reader holds an open fd to a segment; the writer checkpoints/deletes it; assert the open fd still reads the segment fully (open-fd-survives-unlink), and that a reader which had *not* yet opened a since-deleted segment detects the gap as a **fatal error**, never a silent skip — specifically, that `oldest_available_lsn > next_expected_lsn` triggers the fatal-gap path (§15.4).
- **`DurabilityObserver` contract.** `NullObserver` is a verified no-op (compiles away — assert zero added allocations/branches on the commit path via §14.7). The in-process observer receives a **monotonic** `durable_lsn` exactly after each commit's durability advance, including the achieved watermark on a split-batch partial failure *before* the poison. Assert the observer is **never** notified of an LSN before its `fdatasync` completed (pair with the watermark-divergence test). Assert an observer that panics is a contract violation surfaced in tests, and that observer behavior can never change recovered state (it is downstream of durability).
- **Backup round-trip.** Copy sealed segments + the active segment mid-write; restore via recovery; assert the restored WAL is a valid dense prefix equal to the source up to some `k`.

Add **D12** to the §14.12 traceability matrix (covered by the immutability and concurrent-tailer tests).

---

## 16. Suggested dependencies
- `crc32c` — Castagnoli CRC, hardware-accelerated. *(Not `crc32fast` — wrong polynomial.)*
- `rustix` (or `libc`) — `fallocate` for segment pre-allocation (required); `fdatasync`/`fsync`, directory `fsync`, macOS `F_FULLFSYNC` via `fcntl`, `flock`. (`FALLOC_FL_PUNCH_HOLE` only if the optional truncation optimization in §8.2.1 is adopted — the normative path needs just `pwrite`.)
- `proptest` or `bolero` — property testing (`bolero` unifies fuzz + property).
- `arbitrary` — structured fuzz inputs.
- `cargo-fuzz` (libFuzzer) and/or `afl`.
- `criterion` — benchmarks.
- `trybuild` — compile-fail tests for `!Sync`/single-writer.
- Miri — `rustup component add miri`.
- **External (not crates):** LazyFS (build from source; FUSE), `dm-flakey`/`dm-dust` (device-mapper), a power-cuttable target/VM for H1.

Keep the runtime dependency set minimal.

---

## 17. Decisions (all resolved for v1)
1. **Record-spanning segments — RESOLVED.** v1 forbids spanning. `segment_size` and `max_record_size` are user-configurable; payloads are bounded under ~1 MiB (no out-of-band-blob pattern needed at that size), with the `max_record_size ≤ segment_size − 91` bound enforced at `open()` (§5.3). Fragmentation (`rec_type` 2..) remains a reserved v2 feature.
2. **Input vs output journal — RESOLVED (no effect on this spec).** The integrator journals **both** input and output by **instantiating this component twice** (two directories, two locks, two `durable_lsn`s, two recoveries). The two logs have **independent LSN spaces** — correlate them in payloads if needed, not via the WAL. **Serialization format is an application concern, explicitly out of WAL scope** (the WAL stores opaque bytes; the only constraint is `max_record_size`). Immutable + versioned business logic makes input-journal replay deterministic and safe. The component contract is unchanged either way.
3. **Checkpoint trigger ownership — RESOLVED.** Integrator-owned (its snapshot consumer). The binding rule (§9) is `up_to ≤ latest durable **snapshot** LSN` (not `durable_lsn`); retain a margin for readers/backup given gap-is-fatal (§15.4). The WAL trusts the caller.
4. **`Reader` shape — RESOLVED.** Streaming `Reader::next` (lending, zero-copy) is the only v1 shape. Consumers that must retain a record (e.g. async replication shipping) `.to_vec()`/`Bytes`-copy the borrowed slice themselves — a copy paid at the network boundary anyway. No owned/`Bytes` adapter and no mmap-backed `Iterator` in v1.
5. **Windows — RESOLVED: out of scope for v1.** Platform tiering: Linux = production + hardware-durability gate (§14.8); macOS = dev/correctness (`F_FULLFSYNC`, no production claim, not in §14.8); Windows = future (`FlushFileBuffers`), untested in v1 (§8.3, §14.11).
6. **External-reader support (§15) — RESOLVED for v1.** (a) Watermark publication is a pluggable **`DurabilityObserver`** (§15.3) with two built-ins: `NullObserver` (default, don't ship) and an in-process observer forwarding `durable_lsn` to a caller sink *(v7 correction: only `NullObserver` shipped; the forwarding observer is consumer-implemented — see §15.3)*; static dispatch with `NullObserver` default keeps it zero-cost; future channels (mmap'd cursor, network) are additive impls. (b) Retention floor is **gap-is-fatal** (§15.4): no writer-side gating in v1; readers fatally error when `oldest_available_lsn > next_expected_lsn`; a future min-LSN gating strategy is additive. Sealed-segment immutability (D12) is implemented regardless, so backup works in v1 even though cross-process *replication* readers await a future watermark strategy.

7. **Replication support — RESOLVED (v7).** The WAL gains exactly: an `OpenOptions` builder (`Wal::options().seed(n).observer(o).open(dir, cfg)` — the cold-start seed is a builder option, not a `WalConfig` field, because a new `pub` field is source-breaking for exhaustive literals in the published crate and a one-shot seed is not steady-state config; a builder rather than more `open_*` functions because seed and observer compose — a replica may host downstream consumers), `Wal::oldest_lsn()` (live retention floor), and a `reader_from` that seeks to the containing segment. All truly additive (zero existing-source edits; `open`/`open_with` unchanged); no invariant weakened. **Explicitly NOT added:** (a) a "checkpoint observer" — checkpoint coordination is the integrator's existing `checkpoint(up_to)` policy consulting the crate's `min_replica_acked_lsn()`; (b) writer-side reader gating (§15.4 stays gap-is-fatal); (c) a suffix-truncate (`truncate_after`) — not needed while replicas are always prefixes of the primary; it becomes necessary only with leader election (a replica ahead of a new leader must truncate) or to let a former primary rejoin without re-seeding. Both are deferred; a former primary MUST be re-seeded in v1. (d) a standalone read-only `WalReader` (§15.2 pattern) — deferred to v2; it would move all shipping I/O off the writer thread and enable cross-process readers, and is a drop-in shipper swap for the crate (wire protocol and replica side unchanged).

8. **Resumable reader position — RESOLVED (v7.2).** The WAL gains `Reader::position() -> Option<ReaderPos>`, `Wal::reader_at(pos)` and the non-poisoning `InvalidPosition` (§8.7): an opaque, `Copy`, borrow-free position so a consumer reading in bounded steps does not re-scan a segment prefix per step. Read-only and additive; no D-invariant is touched. *Rejected:* **`Wal::segment_bases()` with segment-aligned chunks** — it exposes the segment layout and still rescans a partial segment; **an owned or `'static` reader** — it would outlive `&mut Wal` calls and need interior synchronization, against §6.2.

9. **Clean-shutdown marker to skip the open-time sync — DEFERRED (not adopted).** §8.1 step 5 syncs every retained segment and the directory on **every** `open` of an existing log, because the WAL has no record of whether the previous writer shut down cleanly. Prior art avoids the cost that way: PostgreSQL syncs its data directory at startup only after a crash, and Kafka skips log recovery when its clean-shutdown file is present (§18). A marker here would be an optimisation that adds crash states of its own (the marker must be removed durably before the first write of the next session and written durably only after the last sync; a stale marker would silently reintroduce the D1/D3 hole this rule closes). It is to be considered only if the measured cost of the sync matters. Measured when the rule landed (one sandbox, ext4 on a virtual disk, a log that was already durable; median `Wal::open`): 1 segment 1.33 / 1.12 ms before → 1.32 ms after; 72 segments 7.54 / 7.34 ms → 12.5 ms; 572 segments 56.3 / 59.3 ms → 88.7 ms — about 50–70 µs per segment.

10. **Stale bytes after a clean end in the active segment (audit F2) — RESOLVED (owner, 2026-12-05): verify, report, then always zero.** Recovery used to accept an all-zero header as the end of records without looking further; valid stale records beyond it were later bridged to by new commits (D10, D6). Three variants were considered. **(a) Zero only on a torn tail and treat non-zero bytes after a clean end as an error** — rejected: an ordinary power loss (a batch that lost its first block) would make `open` fail with nothing acknowledged lost (D9), the F3 problem again. **(b) Verify, and zero only when the read found something** — rejected: the read is served from the page cache, which after a failed sync of an earlier zeroing can show clean zero pages over stale bytes on disk; the conditional zeroing would skip exactly when it is needed. **(c) Verify (for the report only), then zero `[X, segment_size)` unconditionally at every recovering `open`, synced once by §8.1 step 5** — **adopted** (§8.2 step 1, §8.2.1). The report is `TailState::StaleBytesCleared`; it is not an error. Sealed segments are out of scope (D12). **Cost accepted by the owner.** Designer's estimate before the change (a script doing the same I/O, ext4 on a virtual disk, tail = the whole segment): zero + `fdatasync` 110–135 ms at 128 MiB and 0.8–1.5 s at 1 GiB; a cold read 32–52 ms and 0.42–0.48 s. Measured with the implementation (same kind of storage; `Wal::open` of a one-segment log holding three records, before ⇒ after): 128 MiB: 0.16 ms ⇒ 213 ms warm cache, 1.25 ms ⇒ 235 ms after `drop_caches`; 1 GiB: 0.27 ms ⇒ 1.61 s warm, 1.01 ms ⇒ 1.81 s cold. The existing `recovery` bench's one-8-MiB-segment case went from 1.8 ms to 20 ms; its many-small-segments cases did not move (the cost follows the active segment's tail, not the segment count). Every restart rewrites up to one segment: unwritten extents become written, and snapshot, thin-provisioned or copy-on-write storage takes up to a full-segment delta per restart. A clean-shutdown marker would avoid both this and §8.1 step 5's syncs; it stays deferred (Decision 9). Prior art: etcd zeroes beyond the tail at every write-mode open and does not fsync it (issue #22709: a second crash resurrects the residue); this rule syncs before `durable_lsn` is reported (§18).

---

## 18. References
- LazyFS — *When Amnesia Strikes: Understanding and Reproducing Data Loss Bugs with Fault Injection* (VLDB); repo `dsrhaslab/lazyfs`. Simulates POSIX persistence; injects lost/torn writes; used to study PostgreSQL, etcd, Zookeeper, Redis, LevelDB, PebblesDB.
- Jepsen — filesystem fault work (`jepsen.io/filesystem`).
- *All File Systems Are Not Created Equal* (OSDI '14); *Finding Crash-Consistency Bugs with Bounded Black-Box Crash Testing* (ALICE/CrashMonkey, UTSASLab).
- PostgreSQL WAL internals and the *fsyncgate* discussion (2018).
- RocksDB WAL format and recovery modes (`kTolerateCorruptedTailRecords`, `kAbsoluteConsistency`, `kPointInTimeRecovery`).
- Apache Kafka log/segment design.
- ARIES (Mohan et al.).
- **Prior art for §8.1 step 5 (sync what recovery read before reporting it durable).** *(These pages could not be fetched from the environment the rule was written in, so they are listed without quotation; the one-line summaries are the designer's.)*
  - PostgreSQL, "Recursively fsync PGDATA at startup after a crash" (patch by Abhijit Menon-Sen, 2014; committed 2015 as `2ce439f3`): <https://postgresql.org/message-id/attachment/90948/0001-Recursively-fsync-PGDATA-at-startup-after-a-crash.patch>. The same bug and the same fix: older unflushed writes must not be lost by a power failure that follows crash recovery.
  - PostgreSQL, the cost of that fix and the `recovery_init_sync_method = syncfs` option (v14): <https://www.postgresql.org/message-id/CA%2BhUKGJyjpuqYq60%3DzhoMWL5cCJKR_V9FaJtoZUv6nJCdtkPVA%40mail.gmail.com> and <https://www.postgresql.org/docs/15/runtime-config-error-handling.html>. See §17 Decision 9.
  - Apache Kafka, KAFKA-10101 (recovery point set to the log end without flushing recovered segments): <https://issues.apache.org/jira/browse/KAFKA-10101>. The same class of bug.
  - Rebello et al., *Can Applications Recover from fsync Failures?*, USENIX ATC 2020: <https://www.usenix.org/conference/atc20/presentation/rebello>. Recovery must rely on on-disk state, not the page cache, and a failed `fsync` can leave pages marked clean — the §12 limit on a sync failure inside `open`.
  - RocksDB, "Verifying crash-recovery with lost buffered writes" (2022): <https://rocksdb.org/blog/2022/10/05/lost-buffered-write-recovery.html>.
- **Prior art for §8.4.1 rule 3b (tolerating `EINVAL` from a directory fsync).** *(Read from source by the designer, 2026-12-04; listed without quotation except where marked.)*
  - PostgreSQL, `src/backend/storage/file/fd.c`, `fsync_fname_ext`: ignores `EBADF` and `EINVAL` when the target is a directory ("Some OSes don't allow us to fsync directories at all").
  - Redis, `src/util.c`, `fsyncFileDir`: the same two errnos.
  - Pebble, `vfs/default_aix.go`: swallows `EINVAL` only, on AIX.
  - SQLite and Lucene ignore every directory-fsync error.
  - etcd, RocksDB, LevelDB, WiredTiger, TigerBeetle and raft-engine tolerate none.
- **Prior art for §8.2.1 (zeroing beyond the end of records at every recovering `open`).** *(From the designer's research notes `docs/research/prior_art_f1_f2_f3.md` and `docs/research/prior_art_f9_f10_sector.md`; not re-read by the implementer.)*
  - etcd, `server/storage/wal`: on every open for writing, the WAL file is zeroed from the end of the last valid record (`zeroToEnd`). The same rule as §8.2.1's "always".
  - etcd issue #22709: that zeroing is not fsynced, so a second crash can bring the old bytes back. §8.2.1 requires the zeros to be durable before `open` returns (§8.1 step 5's sync follows the write).
  - Rebello et al. (above): after a failed `fsync`, ext4 and XFS can leave the page marked clean with the new contents in memory only — the reason the zeroing is unconditional and not conditioned on a read.
- Reference Rust implementations to read (not depend on): `walogs`, `qdrant/wal`, `zowens/commitlog`; and "Building Segmented Logs in Rust" by arindas.
