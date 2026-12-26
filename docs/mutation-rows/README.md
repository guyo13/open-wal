# Mutation rows — seed material for the mutation-testing harness (issue #58)

A mutation row is a deliberate bug plus the test that must fail under it.

**The harness of issue #58 is built.** The rows CI runs are in
[`mutants/manifest.toml`](../../mutants/manifest.toml); the runner is
`scripts/mutants/run.py`; how to add or repair a row is in
[`mutants/README.md`](../../mutants/README.md). New rows go into the manifest, in the same
PR as the test they prove.

This directory is the **historical record** the manifest was seeded from: the reviewers' and
implementing agents' scripts as they ran. Each holds `(file, old text, new text)`
substitutions that had to match exactly once, written against the head named below. They
carry scratch-directory paths and some no longer apply to today's code; they are not run by
anything. The manifest's `origin` field and descriptions name the script a row came from.

| File | PR / milestone | Written against | Rows |
|---|---|---|---|
| `seed/m56.py` | #56, WAL v7.2 (`reader_at`) | `a0c47bb^` | 9: `reader_at` rules, `position()` |
| `seed/m59.py` | #59, replica RM3 (catch-up) | `fb67914` | 22: join steps, ceiling, slot handshake, ring ordering, reader position |
| `seed/m63.py` | #63, replica RM4 (re-seed) | `4a05ead` | 17: `open_seeded` keep / set-aside, fsync order, hold, `needs_reseed` |
| `seed/m65.py` | #65, replica RM6, round 1 | `8f0bd39` | 6: release on capture, R6 both ways, kept stale log, hold and ack ignored by the bound |
| `seed/m65b.py` | #65, round 2 | `6e09496` | 7: `acked + 1`, margin ignored, hold `s + 1`, `needs_reseed` never set, `run` ignores `RESEED_REQUIRED`, hold never released, bound capped at `durable` |
| `seed/m_rm7a.py` | RM7a, multi-process harness (implementing agent's rows) | the RM7a PR head | controls N1–N5 (a flag, a feature, a configuration, hand-made files, a cell: recorded as commands) and source rows run against the harness: `capture` also releases, the decoder skips the `RECORD` CRC, `pinned` not exempt from `max_lag`; review round 1: receiver `idle_timeout` off, shipper ACK timeout × 1000, heartbeat answered with `last_lsn`, both receiver `Contiguity` checks removed, `checkpoint_bound` ignores `acked`, shipper `acked + 1` (survives most runs; not claimed), and one harness row (SIGSTOP a no-op ⇒ INCONCLUSIVE) |
| `seed/m_rm7b.py` | RM7b, kickoff J (implementing agent's rows) | the RM7b PR head | controls N6–N11 (flags, a feature, hand-made files, a configuration: recorded as commands) and 5 source rows run against the harness: hold released on any Serve (E4a, rule 6), `open_seeded` keeps a stale log (E1, rule 6), the receiver sends no `ERR(Poisoned)` (D, rule 7), the receiver re-joins on `RESEED_REQUIRED` (E1, rule 6 by the triage), kickoff K reverted (A4 on LazyFS, rules 1 and 2) |
| `seed/rm6_independent_review*.py` | #65, independent reviewer | `8f0bd39` | 26 across `shipper.rs`, `receiver.rs`, `wire.rs` (the `_strict` copy also carries the harness assert that was then adopted) |
| `seed/rm7a_independent_review.py` | #66, replica RM7a, independent reviewer | `7dc20e8` | 13 against the multi-process harness; survivors at that head: heartbeat carries `last_lsn`, receiver contiguity removed, `acked + 1`, receiver `idle_timeout` off, shipper ACK timeout × 1000 |
| `seed/m66b.py` | #66, round 2, designer | `73603dc` | 8 against the harness, all caught: no SIGSTOP (driver), receiver `idle_timeout` off, shipper ACK timeout × 1000, heartbeat `last_lsn`, receiver contiguity removed, bound ignores `acked`, release on capture, `pinned` ignored |
| `seed/m67.py` | #67, round 1, designer | `417b2ee` | 15 against K1 (LazyFS) / K2 / K3. Caught: no sync, active only, first only, skip when active empty (two shapes), no directory fsync, parent instead of directory, sync twice, errors swallowed (three shapes), wrong error, sync only after truncation. **Survive:** directory fsynced before the data syncs (accepted: no order is specified); sync skipped after a torn-tail truncation (survived at `417b2ee`; caught by K2 `reopen-torn` from `4b93e87`) |
| `seed/m68.py` | #68, round 1, designer | `ad00611` | 5 production mutations against `tests/torn_fabricated.rs` and the ten LazyFS torn cases. Caught: the F2 fix applied (both `should_panic` pins and five manifest entries go red), torn tail not zeroed, zeroing bounded to 64 KiB (one LazyFS case only), scan bound too large. **Survives:** mid-log damage never fatal (the F3 case prints `UNDECIDED(F3)` whatever `open` returns) |
| `seed/pr68_independent_review.py` | #68, round 1, independent reviewer | `ad00611` | 12 against `tests/torn_fabricated.rs` (usage: `<root> <row>`). **Survive at `ad00611`:** `f2_fix_bounded_window` reads as a fix (per-commit reopen masks it); `zero_to_eof_first_chunk_only` (whole default suite); `never_torn_mid_log` (new tests only; the existing suite catches it); `f2_fix` + `reader_err_past_end` / `reader_ghost_record` keep the `AUDIT-F2:` pins green |
| `seed/m_k.py` | kickoff K, WAL §8.1 step 5 (`open` syncs the recovered log) — implementing agent's rows | the kickoff-K PR head | 6 against `src/wal.rs`: no sync and no directory fsync at open (K1a–K1d, K2), active segment only (K1d, K2), first segment only (K1c, K2), empty active segment skipped (K2 case 3), no directory fsync (K2), sync error swallowed (K3). The row → test map is in the file header |
| `seed/m69.py` | #69, designer | `889df31` | 10 mutations of the parent fsync of `open` against `tests/parent_dir_fsync*.rs` (root and uid 65534) and the two strace scripts. Caught: none on the recovery branch, two per open, issued before recovery's syncs, `dir` fsynced instead of the parent, `EINVAL` not tolerated, `PermissionDenied` never tolerated. **Survive:** every errno tolerated, `EBADF` tolerated too (no other errno is reachable), `PermissionDenied` tolerated for a created directory (equivalent), every parent-open failure tolerated (predates the PR) |
| `seed/m72.py` | #72, designer | `10893fa` | 14 mutations of the clean-end verify / zero / report rule against `tests/stale_tail.rs`, the lib tests, the differential, `open-sync-presence.sh` and the LazyFS gate and torn cases. Caught: never zero, zero only when found (strace only), zeroing bounded to 64 KiB, verify one byte short, verify skipping a partial chunk, report fields swapped, wrong base, sealed segments zeroed, torn path not zeroed, active segment not synced (strace and LazyFS only), accessor maps the report to `Truncated`, stale bytes fatal, zeroing from X + 8 (strace only). **Survives:** a verify-read error swallowed (no test injects a read error) |
| `seed/m73.py` | #73 (kickoff O: F11, F5, F10, F8) | 18 reviewer rows at `c2bfd9b`; 18 caught (two by the strace script only) |
| `seed/m_l.py` | kickoff L, WAL §8.4.1 rule 3 (a recovering `open` fsyncs the directory's parent; `EINVAL` tolerated) — implementing agent's rows | the kickoff-L PR head | 9 against `src/wal.rs`: no parent fsync on the recovery branch (L1 both scripts), parent fsync before `recover_all` (L1 order check), recovery branch without the unopenable-parent tolerance (L2, non-root), `EINVAL` not tolerated on the recovery branch (L3 b) / on the cold-start branch (L3 a), cold start without the parent fsync (L1 cold cases), recovery branch fsyncs `dir` again instead of its parent (L1); two rows with no failing test, as the kickoff expected: `EINVAL` also tolerated for the fsync of `dir` itself, and the recovery-branch parent fsync result discarded. The row → test map is in the file header |
| `seed/m_n.py` | kickoff N, WAL §8.2 step 1 / §8.2.1 (every recovering `open` clears the active segment's tail; audit F2) — implementing agent's rows | the kickoff-N PR head | 14 against `src/recovery.rs`, `src/segment.rs`, `src/wal.rs`: zero only if the verify read found a byte (N4 only), no zeroing on a clean end (N1, N2, N3, N4, N5, N6), bounded-window zeroing (N1, N3, N4), first chunk only (N1, N3), §8.1 step 5 does not sync the active segment (N5, the torn-tail LazyFS case, N4, K1a–K1d, and §14.4g `lazyfs_gate::zeroed_tail_survives_power_loss`, whose assertion this PR fixed: it could not fail before), bounded-window verify (N3), report always / never (N3), sealed segments zeroed too (N3 f, N4 sealed-slack case), empty active segment skipped (N3 d, N4), `first_stale` = chunk start (N3), zeroing from `X − 8` (round-trip units), cold start also zeroes (N4 cold); one row with no behavioural failure, as the kickoff expected: verify and zero from `X + 20` (only N4's first-offset assertion sees it). The row → test map is in the file header |
| `seed/m_o.py` | kickoff O, WAL small findings (audit F11, F5, F10; F8 has no row) — implementing agent's rows | the kickoff-O PR head | against `src/error.rs`, `src/wal.rs`, `src/reader.rs`: F11 — one site fabricates the error (three rows, one per site: O1a), `source()` returns `None` (O1b); F5 — bound removed, `B + 1`, taken from `last_lsn`, `reader_from` only, missing on `reader_at`'s rule-2 path, `position()` stays `Some` at the bound, `B − 1` (O2a, O2b, O2c); F10 — first record slot only, verify read stops before the last chunk / covers the first chunk only, unlink instead of rename, no directory fsync after the rename, non-zero content set aside instead of fatal, size-0 file fatal (O3a–O3d, the strace discard case). The row → test map is in the file header |
| `seed/m_p.py` | kickoff P, WAL §8.1 step 1a (every recovering `open` drops the segment files' cached pages before it reads them; audit F1) — implementing agent's rows | the kickoff-P PR head | 22 against `src/segment.rs`, `src/wal.rs`, `Cargo.toml`: the call removed (P1a, P1b, P1c, P3 rule 1); the call at one site only, sealed segments skipped, the highest file advised at neither site, the active segment skipped in `recover_all` (P1b / P1c / P1a as the header says, P3 rule 1; the last one P3 only); the call after the header read at either site, or after `recover_segment` (P1b / P1c, P3 rule 1); bounded length, offset 64, `NORMAL`, `WILLNEED` (P3 rule 2, P1); every errno tolerated, tolerated at one site only (P3 rule 8, the every-call run or the `when=2` run), `ENOSYS` fatal (P3 rule 7); a sync before the drop (P3 rule 5, K2); the call on a cold start (P3 rule 6) and in `sync_recovered_log` (P3 rule 4); the negative-control feature on by default (P1, P3); the error does not name `posix_fadvise` (P3 rule 8). P1 rows need root, a loop device and a tmpfs. The row → test map is in the file header |
| `seed/m_t1.py` | replica T1 timeouts (the test's receiver `idle_timeout` follows its proxy-pause budget) — implementing agent's re-run of T1's rows | `1e197db` | 4 against `shipper.rs`, all failing T1: chunk-end `attach` at `next − 1` / `next + 1`, the chunk copy skips a record, catch-up writes do not publish `sent`; a fifth is the `inject_ack_before_commit` feature. The row → message map is in the file header |

**`seed/m_k.py` and `seed/m_n.py` apply to their own commits only.** Both substitute the literal text `.map_err(|_| WalError::FsyncFailed)?`, which kickoff O (F11) changed to `.map_err(WalError::FsyncFailed)?`; they were left as they ran.

## Rows whose patches were not kept (the tables are the record)
- **#62, WAL §8.4.1 parent-directory fsync:** 7 rows; table in root `CLAUDE.md` (kickoff F entry) and the PR.
- **#64, replica RM5 (`checkpoint_bound`):** 12 round-1 rows and 5 round-2 rows; described in root `CLAUDE.md` and the PR reviews.
- **#53, replica RM0–RM2 (ring, loom):** the §15.7.5 rows L1–L6b and four ordering rows; spec §15.7 and the PR.
- **Implementing agents' own rows:** in each PR description (#56, #59, #62, #63, #64, #65) and `crates/open-wal-replica/CLAUDE.md`.

## Mutations known to survive the RM6 model harness (not claimed there)
Recorded so the harness does not report them as regressions, and so later milestones can pick
them up:

| Mutation | Why it survives | Where it is or should be caught |
|---|---|---|
| catch-up ceiling = `wal.last_lsn()` | not observable in a process-crash model | RM3 T8b (EIO shim); RM7 |
| receiver ACKs `w − 1`, or never sends ACK | heartbeats carry the true watermark | a wire-level ACK lower bound (not built) |
| hold released on any Serve | the model never re-seeds with the old incarnation connected | RM4 `e6_hold_release` |
| `acked` not lowered on a lower HELLO | the model never wipes a replica | RM2 `acked_drops_when_a_wiped_replica_says_hello` |
| primary heartbeat carries a wrong watermark | the receiver ignores the field | not built |
| frame decoder skips the record CRC | the proxy uses the crate's own decoder; nothing corrupts the wire | **RM7a run C** (`seed/m_rm7a.py` `decoder_skips_record_crc`: validator rule 2); RM8 decoder fuzz |
| receiver silently ignores a duplicate LSN | equivalent unless the primary also misbehaves | RM2 P2 (fake primary) |
| reader position used without the cursor check | equivalent (falls back to `reader_from`) | RM3 T18 |

## Rule for new work
A review adds its rows to `mutants/manifest.toml` (see `mutants/README.md`), in the PR under review or in the commit of the ledger entry. Nothing new is added to `seed/`.
