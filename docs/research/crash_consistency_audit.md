> **Status of this document.** An audit by an independent research agent, 2026-12-02, of
> `origin/main` at `999ec5a`, read-only. The designer re-ran experiments E1–E3 (they reproduce)
> and confirmed by reading the code: the clean-end path (F2), the missing LazyFS `torn-op` /
> `torn-seq` tests (F4) and the parent-fsync branch (F6). **Not verified by anyone:** that the
> disk states of F2 / F3 are reachable on real ext4 / XFS, and F1 (reasoned from the code and
> the literature). The agent could not open several primary sources; checklist items it marks
> "recalled" must be checked before being quoted. Nothing here is fixed yet.

# open-wal crash-consistency audit (2026-12-02)

Scope: `open-wal` at `origin/main` (`810e3d3`): `src/wal.rs`, `src/segment.rs`, `src/recovery.rs`, `src/reader.rs`, and `crates/open-wal-replica/src/receiver.rs` (`open_seeded` / `set_aside`). Read-only on the repository. Experiments ran in a scratch copy (`.../scratchpad/audit/scratch`, test file `tests/audit_exp.rs`), on fabricated on-disk states, not on a real power cut.

Status words used below:
- **verified**: executed here (on a fabricated file state where a power cut would be needed).
- **reasoned**: derived from the code and the cited literature, not executed.
- **recalled**: from the literature as I remember it; the primary PDF could not be opened in this session (see §5).

Known and excluded: `open` reports an unsynced recovered tail as durable (kickoff K); the missing parent fsync on directory creation (§8.4.1, fixed).

---

## 1. Checklist (34 patterns)

Sources:
- [ALICE] Pillai et al., OSDI 2014 — https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai ; PDF mirror https://cs.uwaterloo.ca/~alkiswan/papers/alice-osdi14.pdf ; Queue summary https://queue.acm.org/detail.cfm?id=2801719
- [REB] Rebello et al., USENIX ATC 2020 — https://www.usenix.org/conference/atc20/presentation/rebello ; TOS version https://par.nsf.gov/servlets/purl/10299723
- [PGW] PostgreSQL wiki "Fsync Errors" — https://wiki.postgresql.org/wiki/Fsync_Errors ; thread archive https://danluu.com/fsyncgate/ ; LWN https://lwn.net/Articles/752063/
- [ZHE] Zheng et al., OSDI 2014 — https://www.usenix.org/biblio/torturing-databases-fun-and-profit ; PDF https://www.ece.iastate.edu/~mai/docs/papers/2014_OSDI_DB.pdf
- [LFS] Ramos et al., "When Amnesia Strikes", PVLDB 17(11) 2024 — https://www.vldb.org/pvldb/vol17/p3017-ramos.pdf
- [MAN-FSYNC] fsync(2)/fdatasync(2) — https://www.man7.org/linux/man-pages/man2/fsync.2.html
- [MAN-FLOCK] flock(2) — https://man7.org/linux/man-pages/man2/flock.2.html
- [LWN-DISK] "Ensuring data reaches disk" — https://lwn.net/Articles/457671/ (comments https://lwn.net/Articles/459175/)
- [APPLE] fsync(2) / fcntl F_FULLFSYNC — https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fsync.2.html

| # | Pattern (what the application wrongly assumes) | Source |
|---|---|---|
| 1 | A single-sector overwrite may be assumed atomic; anything larger may not. | ALICE (recalled) |
| 2 | A multi-block overwrite is not atomic: any subset of its blocks may persist. | ALICE (recalled), ZHE |
| 3 | The blocks of one multi-block write do not persist in file-offset order (no prefix guarantee for overwrites). | ALICE (recalled), ZHE, LFS (torn-seq) |
| 4 | An append may persist the size before the data: the new region can hold zeros or stale garbage. | ALICE, Queue article |
| 5 | A multi-block append is not atomic and, on some configurations, not a prefix. | ALICE (recalled) |
| 6 | Two writes to the same file are not persisted in call order without an fsync between them. | ALICE (recalled) |
| 7 | Writes to different files are not persisted in call order (file A's data before file B's). | ALICE |
| 8 | A data write is not ordered before a later directory operation (create/rename/unlink) on another file. | ALICE |
| 9 | Directory operations are not persisted in call order on every file system. | ALICE (recalled: btrfs, ext2) |
| 10 | A directory operation (rename, unlink, create) is not atomic on every file system. | ALICE (recalled: ext2) |
| 11 | fsync of a new file does not make its directory entry durable; the directory needs its own fsync. | MAN-FSYNC, LWN-DISK, ALICE |
| 12 | A new directory's entry in its parent needs an fsync of the parent, at every created level. | MAN-FSYNC, LWN-DISK |
| 13 | A rename is durable only after an fsync of the directory (both directories if they differ). | LWN-DISK, ALICE |
| 14 | An unlink is durable only after an fsync of the directory; a deleted file can reappear. | ALICE, LWN-DISK |
| 15 | A file's data must be durable before a rename/create makes it reachable under its final name. | ALICE, LWN-DISK |
| 16 | fdatasync skips metadata not needed to read the data back; a size change is needed and is flushed. | MAN-FSYNC |
| 17 | fallocate'd (unwritten) extents: a write is visible after a crash only if the extent conversion was committed; fdatasync must cover it. | MAN-FSYNC (by the rule in 16); kernel behaviour reasoned |
| 18 | A write that needs allocation (no preallocation, CoW, compression) can fail with ENOSPC/EIO only at writeback, reported at fsync. | REB, PGW |
| 19 | After a failed fsync the kernel marks the dirty pages clean; a retried fsync returns success without writing. | REB, PGW |
| 20 | After a failed fsync on ext4/XFS the page cache still shows the new content, the disk the old; Btrfs reverts to the old state. | REB |
| 21 | A writeback error is reported once per open file description; a descriptor opened later may see no error. | PGW, LWN 752063 |
| 22 | Recovery that reads through the page cache after an fsync failure rebuilds state from data that is not on disk. | REB (recommendation: recover from on-disk state only) |
| 23 | Recovery that reads its own unsynced writes after a process crash treats them as durable. | REB, LFS; the known kickoff-K bug |
| 24 | An error from write/fsync/close is ignored or swallowed and the application continues. | REB, PGW |
| 25 | A partial write (short write, error after some bytes) leaves a prefix that later reads accept. | ALICE (append atomicity), LFS (torn-op) |
| 26 | A torn record whose remainder is old data: the old data can be a valid older record (resurrection). | ZHE, LFS |
| 27 | Garbage or zeros in a log are read as end-of-log, silently dropping valid records after them. | ALICE (LevelDB, HSQLDB findings, recalled), ZHE |
| 28 | Garbage in a log is read as fatal corruption, so an ordinary crash makes the store unopenable. | ALICE (recalled: 25 of 60 vulnerabilities were unavailability) |
| 29 | Recovery's own writes (truncate, zero, delete) are not crash-safe or not idempotent. | ALICE, ZHE |
| 30 | A device with a volatile cache acknowledges a flush it has not done; on macOS fsync does not flush the drive cache at all. | APPLE, ZHE |
| 31 | An advisory lock is not held across NFS configurations, forks, or replacement of the lock file. | MAN-FLOCK |
| 32 | A directory listing is used after the directory has changed (time of check / time of use). | general; ALICE dir-op findings |
| 33 | A destructive recovery decision (delete, truncate) is taken on state that a second fault can contradict. | ALICE, REB |
| 34 | Tests exercise only whole-prefix loss (clear cache), not torn or reordered multi-block writes. | LFS (fault classes), ZHE |

---

## 2. Sequence inventory

Call routing: `OpenOptions::open`, `create_dir`, `remove_file`, `rename`, `read_dir`, `read_at`, `write_all_at`, `File::sync_data`, `File::sync_all`, `metadata` go through **libc** (std). `fallocate`, `flock`, the directory `fsync` and macOS `fcntl_fullfsync` go through **rustix 1.1.4** (`Cargo.toml:77`, features `["fs"]`, default backend = raw syscalls on Linux; the M8 strace run recorded in `CLAUDE.md` agrees: the LD_PRELOAD shim sees `fdatasync` but not the directory `fsync`).

**S1 Cold start** (`wal.rs:162`, `197-204`, `241-253`)
1. `create_dir_durable(dir)` `wal.rs:815-844`: `mkdir` (libc) per missing level, then `fsync(parent)` (rustix, `wal.rs:787`) before the next level.
2. `open(dir/LOCK, O_CREAT)` `wal.rs:165-170`; `flock(LOCK_EX|LOCK_NB)` (rustix) `wal.rs:171`.
3. `read_dir` `wal.rs:182-190`.
4. `segment::create` `segment.rs:140-162`: `open(O_CREAT|O_EXCL)` :142; `fallocate(0, segment_size)` (rustix) :148, or on `EOPNOTSUPP`/`ENOSYS` `pwrite` zeros in 64 KiB chunks :153, :332-342; `pwrite` header :159; `fdatasync` :160.
5. `fsync(dir)` `wal.rs:243`.
6. `fsync(parent of dir)` `wal.rs:203`, `851-861` (skipped only for a pre-existing `dir` whose parent gives `PermissionDenied` on open).

**S2 Reopen / recovery** (`wal.rs:162-207`, `338-420`)
1. `create_dir_durable` (returns "existed"), LOCK, `read_dir`, sort.
2. Per segment: `open(O_RDWR)` :354; `pread` header :367; `recover_segment` `recovery.rs:68-135` (`pread` per record, `segment.rs:210-221`, `229-308`).
3. No sync of any kind on a clean tail (the known bug). No directory or parent fsync.

**S3 §8.4 discard of an incomplete highest segment** (`wal.rs:271-332`)
1. `open(O_RDWR)` :281; `pread` 64 bytes :284.
2. Header valid and base matches: keep. Header full but invalid: `read_record_at(64)` :299; a `Record` there is fatal `BadSegmentHeader`, anything else is "incomplete create".
3. Size 0: incomplete create. Size 1..63: fatal.
4. `unlink` :328; `fsync(dir)` :329; then cold start if nothing is left.

**S4 Torn-tail zeroing** (`recovery.rs:190-229`, `segment.rs:322-342`)
1. Bounded forward scan `recovery.rs:248-292` (`pread`s only).
2. `pwrite` zeros `[X, segment_size)` in 64 KiB chunks, ascending; one `fdatasync` at the end `segment.rs:324`.
3. Runs only when the scan ends in `Invalid`. A `CleanEnd` (all-zero 20-byte header, or < 20 bytes left) returns with no write and no check of the remainder `recovery.rs:112-119`.

**S5 Commit inside one segment** (`wal.rs:485-501`)
1. One `pwrite` of the whole prefix at `write_offset` :486-488.
2. `fdatasync` :493.
3. Only then `write_offset`, `durable_lsn`, observer :497-499.

**S6 Commit that splits, and roll** (`wal.rs:468-511`, `522-545`)
1. S5 for the prefix that fits (may be empty: no write and no sync of the old segment).
2. `segment::create(new_base)` (S1 step 4) :523.
3. `fsync(dir)` :537.
4. Swap `active`, loop to S5 in the new segment.

**S7 Checkpoint** (`wal.rs:706-745`)
1. `unlink` oldest first :720-729 (`NotFound` tolerated).
2. One `fsync(dir)` :732.
3. Only then `segments`/`oldest_lsn` advance :739-743.

**S8 LOCK file** (`wal.rs:165-178`): `open(O_RDWR|O_CREAT)` without `O_EXCL`, `flock(LOCK_EX|LOCK_NB)`; held for the handle's life; never unlinked; never fsynced except by the cold-start directory fsync.

**S9 Error paths**

| Failing call | Location | Result |
|---|---|---|
| commit `pwrite` | `wal.rs:486-492` | poison, `Io(e)`; `durable_lsn` not advanced; a prefix of the batch may be in the file |
| commit `fdatasync` | `wal.rs:493-496` | poison, `FsyncFailed` (errno dropped by `is_err()`); `durable_lsn` not advanced |
| roll: create / fallocate / header write / `fdatasync` | `wal.rs:523-529` | poison; the half-made file stays on disk |
| roll: `fsync(dir)` | `wal.rs:537-540` | poison |
| checkpoint `unlink` (not `NotFound`) | `wal.rs:724-727` | poison; earlier unlinks stand; in-memory list unchanged |
| checkpoint `fsync(dir)` | `wal.rs:732-735` | poison; files already unlinked; in-memory list unchanged |
| recovery `zero_to_eof` write or sync | `segment.rs:323-327` | `open` fails; zeroing may be partly applied |
| discard `unlink` / `fsync(dir)` | `wal.rs:328-329` | `open` fails |
| any `pread` error | `segment.rs:217` | propagated (`Io`) |
| cold-start parent open `PermissionDenied`, pre-existing dir | `wal.rs:857` | swallowed by design (§8.4.1) |

Nothing is retried except `EINTR` inside std (`read_at` loop `segment.rs:216`; std's own retry in `write_all_at` and, as recalled, `sync_data`). The rustix directory `fsync` and `fcntl_fullfsync` do not retry `EINTR`; they fail and poison. No `let _ =` or `.ok()` on a file operation exists in the root crate's non-test code. In the replica the `let _ =` sites are socket sends and shutdowns only (`receiver.rs:336-351`, `432`, `484`).

Reads are **not** refused on a poisoned handle: `reader_from` / `reader_at` (`wal.rs:578`, `618`) have no poison check, and `Reader::next` (`reader.rs:246-321`) has no `durable_lsn` bound.

**S10 Reader** (`wal.rs:578-688`, `reader.rs:222-321`): `open(O_RDONLY)` by path per segment, `pread`s; reads end at the first non-record; no bound by `durable_lsn`.

**S11 Replica set-aside and seeded cold start** (`receiver.rs:209-248`, `543-579`)
1. `Wal::options().seed(s+1).open(dir)` :225 (S1 or S2).
2. If `durable_lsn >= s`: keep. Else `drop(wal)` :234 (lock released).
3. `symlink_metadata(dir)` :546; `open(parent)` :562; `symlink_metadata` on each `<dir>.stale.<k>` until one is absent :568; `rename(dir, stale)` :575; `sync_all(parent)` :577 (libc `fsync`; `F_FULLFSYNC` on macOS).
4. `Wal::options().seed(s+1).open(dir)` :238 (S1: `mkdir`, `fsync(parent)`, create, `fsync(dir)`, `fsync(parent)`).

---

## 3. Cross table

Cell values: `S` safe, `V` vulnerable, `D` depends on the file system, `K` the known kickoff-K bug, `·` does not apply. Columns are the sequences of §2.

| # | S1 cold | S2 recov | S3 discard | S4 zeroing | S5 commit | S6 split/roll | S7 ckpt | S8 lock | S9 errors | S10 reader | S11 set-aside |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 sector atomic | S | · | · | · | S | S | · | · | · | · | · |
| 2 multi-block not atomic | S | **D (F3)** | · | **D (F2)** | **D (F2,F3)** | D (same) | · | · | · | · | · |
| 3 no prefix order | S | **D (F2,F3)** | · | **D (F2)** | **D (F2,F3)** | D (same) | · | · | · | · | · |
| 4 size before data | D (F7) | S | D (F7) | S | S | D (F7) | · | · | · | · | · |
| 5 multi-block append | D (F7) | · | D (F7) | · | · | D (F7) | · | · | · | · | · |
| 6 same-file order | S | · | · | S | S | S | · | · | · | · | · |
| 7 cross-file order | · | · | · | · | · | S | · | · | · | · | · |
| 8 data before dir op | S | · | · | · | · | S | S | · | · | · | · |
| 9 dir-op order | S | · | S | · | · | S | D (loud) | · | · | · | S |
| 10 dir-op atomic | S | · | S | · | · | S | S | · | · | · | S |
| 11 new file's entry | S | K | · | · | · | S | · | S | · | · | S |
| 12 new dir's entry | S | **D (F6)** | · | · | · | · | · | · | · | · | S |
| 13 rename durable | · | · | · | · | · | · | · | · | · | · | S |
| 14 unlink durable | · | S | S | · | · | · | S | · | · | · | · |
| 15 data before name | S | · | · | · | · | S | · | · | · | · | S |
| 16 fdatasync and size | S | · | · | S | S | S | · | · | · | · | · |
| 17 unwritten extents | S | · | · | · | S | S | · | · | · | · | · |
| 18 late ENOSPC/EIO | S | · | · | S | S | S | · | · | **V (F1)** | · | · |
| 19 pages marked clean | · | **V (F1)** | · | · | S (no retry) | S | · | · | **V (F1)** | · | · |
| 20 cache ≠ disk | · | **V (F1)** | · | · | · | · | · | · | **V (F1)** | V (F5) | · |
| 21 error reported once | · | **V (F1)** | · | · | · | · | · | · | **V (F1)** | · | · |
| 22 recover from cache after failure | · | **V (F1)** | · | · | · | · | · | · | **V (F1)** | · | · |
| 23 recover own unsynced writes | · | K | S | · | · | K (empty-prefix roll) | · | · | · | V (F5) | K |
| 24 swallowed error | S | S | S | S | S | S | S | S | S (F11 note) | S | S |
| 25 partial write | S | S | · | S | S | S | · | · | S | · | · |
| 26 resurrection | · | **D (F2)** | · | **D (F2)** | · | · | · | · | · | D (F2) | · |
| 27 zeros read as end of log | · | **D (F2)** | · | · | · | · | · | · | · | · | · |
| 28 crash read as fatal | · | **D (F3)** | D (F7) | · | · | · | D (#9) | · | · | · | · |
| 29 recovery writes crash-safe | S | · | S | **D (F2)** | · | · | S | · | · | · | S |
| 30 volatile cache / macOS | D (F8) | · | D (F8) | S | S | D (F8) | D (F8) | · | · | · | S |
| 31 lock holes | · | · | · | · | · | · | · | D (F9) | · | · | D (documented) |
| 32 listing TOCTOU | · | S | S | · | · | · | · | · | · | S | D (F12) |
| 33 destructive decision | · | · | S (F10 note) | S | · | · | S | · | · | · | S |
| 34 test coverage | · | **gap (F4)** | · | **gap (F4)** | **gap (F4)** | gap | · | · | gap (F1) | · | · |

One line per SAFE group that needs a reason:
- #1: the 64-byte segment header sits in one sector; a torn record is caught by CRC-32C over header, payload and padding (`record.rs`, §5.3).
- #6/#7/#8/#15: every ordering the write path needs is forced by a sync, not assumed: prefix `fdatasync` (`wal.rs:493`) before `segment::create` (`:523`); new file `fdatasync` (`segment.rs:160`) and `fsync(dir)` (`wal.rs:537`) before any record goes into it. Exception: the empty-prefix roll after an unsynced recovered tail, which is kickoff K.
- #11/#12/#13/#14: S1 fsyncs `dir` and its parent; S6 fsyncs `dir` per roll; S7 and S3 fsync `dir` after unlinking; S11 fsyncs the parent after the rename and S1 fsyncs it again after the `mkdir`.
- #16/#17: `fdatasync` must flush a size change and whatever else is needed to read the data back (MAN-FSYNC), so it covers the `fallocate` size, the zero-fill fallback's size growth, `zero_to_eof` re-extending a short file, and the unwritten-to-written conversion of a preallocated block. The last point is reasoned from that rule and from ext4/XFS behaviour as I know it, not tested.
- #25: `write_all_at` leaves at worst a prefix of the batch; whole records in it are unacknowledged and may be accepted (contract-compliant once kickoff K syncs them); the cut record fails CRC and is zeroed.
- #14/S7: checkpoint advances `oldest_lsn` only after the directory fsync. A crash before it can only bring a prefix back, which gives a larger valid log. `oldest_lsn` can regress after a process crash followed by power loss (unlinks were only in the page cache when the restarted process read the directory), but only toward "more log is available". The replica's `RESEED_REQUIRED` / below-oldest decisions err toward an unnecessary re-seed. Kickoff K's directory fsync at open closes this.
- #32/S2: the listing is taken under the exclusive lock; a file that vanishes between listing and open is an `Io` error from `open`, not a silent skip.
- #33/S3: the discard reads through the page cache, but the cache is never older than the disk on a clean kernel, and a discarded file by construction never held an acknowledged record (header synced before any record).
- S11: the keep / set-aside rule is stateless. Rename not durable ⇒ the old log is back and is set aside again. Rename durable and cold start incomplete ⇒ S3 discards and S1 restarts at the seed. `mkdir` of the new `dir` is followed by a parent fsync, which also persists the rename on any file system that orders directory operations within one directory.

### Non-SAFE cells

**F1 — reopen after a failed sync trusts pages the kernel marked clean (#18–#22 × S2, S9).** Reasoned here; since **reproduced and mitigated (best effort), PR #76** — see the note after step 7.
1. `commit` writes records 13–18 (`wal.rs:486`); `fdatasync` returns `EIO` because writeback failed (`wal.rs:493`). The handle is poisoned. Correct so far.
2. On ext4 and XFS the failed pages are now clean and still hold the new bytes (REB). The error has been reported to this descriptor (PGW).
3. Spec §12 says the only recovery path is "drop the handle, `open` afresh". The application (or the replica's supervisor) does that in the same boot.
4. `open` scans through the page cache (`segment.rs:210-221`), finds 13–18 CRC-valid and reports `durable_lsn = 18`. With kickoff K in place it first calls `fdatasync` on a new descriptor: no page is dirty and the error was already consumed, so it returns 0.
5. The application commits 19–23: new pages, `fdatasync` succeeds, `Ok(23)`.
6. Power loss, or just memory pressure evicting the clean pages. On disk, the blocks of 13–18 hold their old content (zeros in a preallocated segment).
7. Next `open`: an all-zero header at the offset of record 13 is a `CleanEnd` (`recovery.rs:112`), so `durable_lsn = 12` and tail `Clean`. Records 19–23 were acknowledged and are gone: **D1, D3**. They are still in the file past the hole, so F2 applies as well. If the failed sync was the one inside `segment::create` (`segment.rs:160`), the adopted segment's header is what is missing, and the result is a fatal `BadSegmentHeader` with acknowledged records behind it.

- **Reproduced (kickoff P, 2026-12-25; kernel 6.18; ext4, XFS and Btrfs on a loop device whose backing file is on a full tmpfs, so writes to never-written blocks fail with `ENOSPC`).** On the unmodified code: batch A `Ok(253)`; batch B `FsyncFailed(ENOSPC)`, `durable_lsn() = 253`; same-boot reopen `durable_lsn = 259`; one more commit `Ok(260)`; after `drop_caches`, `durable_lsn = 253`. The roll variant (the failed sync is the one inside `segment::create`): reopen 61 with the cached header accepted, two commits up to `Ok(63)`, after eviction the new file is all zero on the device and `durable_lsn = 61`. A sealed segment copied in under the fault: `open` fails with `FsyncFailed`, the next `open` reports 67, a commit returns `Ok(68)`, and after eviction `open` fails with `BadSegmentHeader`. 50 runs of 50 for each.
- **Mitigated, best effort (PR #76; spec §8.1 step 1a, §12, §17 Decision 11).** Every recovering `open` calls `posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED)` on each descriptor it reads a segment through, before the first read. The same three runs then give 253 / `Ok(254)` / 254; 61 (file set aside) / `Ok(63)` / 63; and `BadSegmentHeader` at the reopen. It is a request to the kernel, not a proof: with the segment mapped by another process the result is the unmitigated one (259, `Ok(260)`, then 253). The limits are listed in spec §12. Tests: `scripts/m8/f1-reopen.sh` (behavioural, per PR), `scripts/m8/cache-drop-presence.sh` (strace, per PR), `scripts/m8/dm-flakey.sh f1` (nightly, informational, not yet run).
- Kickoff K's draft states a narrower limit ("after `open` fails with `FsyncFailed` … a later successful `open` in the same boot does not prove it"). It does not state the commit-failure case, which is the path §12 prescribes.
- Existing tests: `tests/fsync_fault_gate.rs` asserts the poison state machine only; none reopens after the failure. The LD_PRELOAD shim cannot show this: it fails the libc call while the kernel's pages stay dirty and are written later.
- A test needs a fault below the page cache: dm-error/dm-flakey `error_writes` (not available in the sandbox), or a FUSE layer that models clean-after-failure (CuttleFS from REB). LazyFS does not model it.

**F2 — a clean end is accepted without checking that the rest of the active segment is zero (#2, #3, #26, #27, #29 × S2, S4, S5).** **FIXED 2026-12-05 (kickoff N, PR #72):** every recovering `open` now reads `[X, segment_size)` of the active segment, zeroes it unconditionally, syncs it once (§8.1 step 5) and reports `TailState::StaleBytesCleared` if a non-zero byte was there (spec §8.2 step 1, §8.2.1). The text below describes the code before that fix. Mechanism verified on a fabricated state; reachability depends on the file system.

D10 is "enforced by zeroing-to-EOF on truncation". Truncation happens only when the scan ends in `Invalid`. When it ends in an all-zero header the code returns `Clean` and leaves `[offset, EOF)` untouched (`recovery.rs:112-119`). Two ways to reach "zeros at X, valid stale records after X":
- (a) One unacknowledged multi-block commit whose first block is lost and whose later blocks persist (#3).
- (b) A crash in the middle of `zero_to_eof`: the zeros are written in ascending 64 KiB chunks with one sync at the end (`segment.rs:332-342`), so the likely partial state is exactly "X zeroed, the far tail not". The next `open` sees `CleanEnd` at X and never finishes the zeroing. For a process crash this needs no reordering at all; it does need stale valid records beyond the scan bound to begin with, which again come from (a) or from F1.

Verified schedule (experiment E1, 64 KiB segment, 1000-byte payloads):
1. 1–3 committed. A batch 4–13 is written and the machine loses power before `fdatasync` returns. Fabricated result: record 4's bytes are zero, 5–13 are intact.
2. `open`: `durable = 3`, tail `Clean`; 9072 non-zero bytes remain past `write_offset`.
3. The application commits one new record of the same framed size: `Ok(4)`.
4. On the same handle `reader_from(0)` already yields 13 records (the reader has no `durable_lsn` bound).
5. A clean restart reports `durable = 13`. Records 5–13 were never committed in this timeline: **D10, D6**, and `durable_lsn` exceeds anything `commit` returned.

Experiment E3 confirms (b): after a 16 KiB prefix of the zeroing, `open` reports `Clean` with 24192 non-zero bytes left behind.

- Step 3 needs the new records' frame boundaries and LSNs to line up with the stale ones. An event-sourced system that replays the same inputs after a crash produces exactly that.
- A stale record that does not line up is still harmful later: a genuine torn tail within `max_record_size + 28` bytes before it makes the forward scan find `lsn >= expected` and fail with `TornMidLog`.
- File-system dependence: the blocks of one `pwrite` have no persistence order for overwrites of already-written blocks on ext4, XFS and Btrfs in default modes (ALICE, recalled). The active segment's remainder is in that state after any torn-tail recovery (the zeroing writes it) and always on the zero-fill fallback path. In a freshly `fallocate`d region the question is whether unwritten-extent conversions of two I/O completions can commit out of order; I did not determine that.
- Existing tests: none. `tests/recovery_resurrection.rs` and the `recovery.rs` D10 unit test cover only the `Invalid` path. The fuzz targets check classification, and the reference parser in `tests/differential.rs` implements the same sentinel rule.
- A test: fabricated-state unit tests like E1 and E3 (no FUSE needed); LazyFS `torn-seq` for reachability.

**F3 — an ordinary power loss during a multi-block commit can make `open` fail with `TornMidLog` (#2, #3, #28 × S2, S5).** Verified on a fabricated state; reachability depends on the file system as in F2.

The forward scan treats any CRC-valid record with `lsn >= expected` within `max_record_size + 28` bytes as proof that acknowledged data follows the damage (`recovery.rs:209-216`, `282-288`). A later record of the *same unacknowledged batch* satisfies it. Experiment E2: 1 committed; a batch 2–11 written; the 4 KiB block `[4096, 8192)` lost; `open` returns `TornMidLog { segment: 1, offset: 3256 }`. Nothing acknowledged was lost, yet recovery refuses: **D9**. Spec §14.4b expects the opposite for this fault ("torn-seq: assert recovery selects a valid dense suffix").

The two cases (acknowledged record corrupted mid-log; unacknowledged batch persisted with a hole) cannot be told apart from the bytes in the current format. Existing tests: none; §14.4e tests only the acknowledged case.

**Status (kickoff Q1, PR #80): floor added (Part A).** `OpenOptions::acknowledged_floor(lsn)` lets the caller state the highest LSN it knows was acknowledged; an `open` that would report less returns `BelowAcknowledgedFloor` before it writes anything (spec §6, §8.1.1). This does not decide F3: a `TornMidLog` log still fails `open` with `TornMidLog`, with or without a floor. It guards the neighbouring loss the F3 design found (`docs/research/f3_recovery_mode_design.md` section 2.3): damage in acknowledged data that the default classifies as a torn tail or as stale bytes. The batch index and the salvage (Parts B and C) are a separate, later change.

**Status (kickoff Q2, PR #TBD): batch index and opt-in salvage built (Parts B and C); the format extension awaits the owner's confirmation and the change is not merged before it.** The default is unchanged: the state of experiment E2 still fails a plain `open` with `TornMidLog`. Every record now carries its position in its commit batch (`batch_index`, the two formerly reserved header bytes; spec §5.3). An `open` that carries a `Salvage` request naming that `TornMidLog` reads the rest of the active segment; if every intact record after the damage belongs to the batch that contains the damaged record, and the result is not below the request's floor, it copies the tail to an evidence file, makes it durable, cuts at the damage and reports `TailState::Salvaged` (spec §8.2 step 5a, §8.1.1, §8.4, §17 Decision 12). An intact record of a later batch after the damage refuses the request (`SalvageRefused`), which is the acknowledged-record-corrupted case. **What this does not decide:** damage confined to the last batch written looks the same whether or not that batch had been acknowledged, and so does a log in which every later batch was destroyed completely. The salvage accepts both unless the caller's floor refuses. Logs written before the index existed, batches of more than 65,534 records and tails with more than about 8 damaged stretches are refused. Tests: spec §14.4m. Reachability of the state on real ext4 / XFS is still not shown.

**F4 — the LazyFS torn-write faults named in the spec are not implemented (#34).** Verified by search. §14.4b lists `clear-cache`, `torn-op` and `torn-seq`; `tests/lazyfs_gate.rs` and `tests/lazyfs_v7.rs` use `clear-cache` only (the strings `torn-op` / `torn-seq` occur only in comments). The traceability rows for D2 and D4 cite "§14.4b torn-seq" and "§14.4b torn-op" as covering tests. F2 and F3 are what those faults would have exercised.

**F5 — the reader is not bounded by `durable_lsn` and works on a poisoned handle (#20, #23 × S10).** Read from the code; the non-poisoned variant is visible in E1 step 4. After a failed `fdatasync` (`wal.rs:493`) the batch is in the file; `reader_from` (`wal.rs:578`, no poison check) yields those records although `durable_lsn` did not advance. The replica's shipper is not affected (it stops at `released`, `shipper.rs:377-382`). Any other in-process consumer that reads to the end of the stream is. No test.

**F6 — after a crash during the first start, the WAL directory's own entry is never fsynced (#12 × S2).** Reasoned.
1. An operator or an earlier crashed `open` leaves `dir` existing with its entry not yet durable.
2. `open` cold-starts: segment created, `fsync(dir)` (`wal.rs:243`); the process dies before `fsync_parent_of` (`wal.rs:203`).
3. Every later `open` takes the recovery branch (`wal.rs:205-207`), which by §8.4.1 rule 3 issues no parent fsync. Kickoff K adds a directory fsync there, not a parent fsync.
4. `commit` returns `Ok`; power loss; by POSIX the entry `dir` may be absent: **D1**.

A second form: `create_dir_durable` (`wal.rs:819-843`) fsyncs the parent of each level *it creates*; an ancestor left behind by a crashed earlier attempt (created, parent not yet fsynced) counts as existing and is never fsynced into its parent. On ext4, XFS and Btrfs this is very likely masked: the journal commit forced by the later fsyncs carries the earlier `mkdir` (the same masking the project measured for §14.4d). Test: strace presence only (`scripts/m8/parent-dirfsync-presence.sh` asserts the opposite today: zero parent fsyncs on reopen).

**F7 — zero-fill fallback on a file system that can expose stale blocks (#4, #5 × S1, S3, S6).** Reasoned. Without `fallocate` the segment grows by appends (`segment.rs:153`). On ext2, or ext3/ext4 in `data=writeback` without extents, a crash before `segment.rs:160` can persist the size with stale block contents (#4). If the stale blocks are an old deleted segment's, offset 0 holds a foreign valid header and offset 64 a valid record, and S3 returns fatal `BadSegmentHeader` (`wal.rs:306-308`) instead of discarding. Availability only. Not reachable on ext4/XFS/Btrfs defaults (`fallocate` is supported; ordered mode and delayed allocation do not expose stale data).

**F8 — macOS directory syncs are plain `fsync` (#30).** Read from the code. `fsync_dir_file` (`wal.rs:787`) calls `rustix::fs::fsync` on every platform, while root `CLAUDE.md` requires `F_FULLFSYNC` "everywhere durability is required" and the replica's `set_aside` uses `sync_all` (`F_FULLFSYNC`). For a roll the following record sync is an `F_FULLFSYNC`, which flushes the whole device cache, so the directory blocks are very likely covered before `commit` returns (reasoned). Checkpoint, the §8.4 discard and the cold-start parent fsync have no such follow-up. macOS is the dev tier; the H4 dtruss proof observed `F_FULLFSYNC` on the data path only.

**F9 — LOCK file (#31 × S8).** Read from the code and MAN-FLOCK.
- The lock is on the inode of `dir/LOCK`, opened with `O_CREAT` and no check that the path still names the locked inode. If `LOCK` is unlinked or replaced while held (a cleanup script, a restore that copies over the directory), a second process creates a new inode and gets the lock: two writers.
- Process crash: the kernel drops the lock with the last descriptor, so no stale lock. A `fork`ed child inherits the open file description and keeps the lock after the parent dies (`Locked`, availability only); `exec`'d children do not (std opens with `O_CLOEXEC`).
- NFS: `flock` is emulated with a whole-file `fcntl` lock since Linux 2.6.12; with `local_lock=flock` or `nolock` mounts it excludes nobody on another host. Not determined: behaviour on NFSv4 lease expiry.

**#9 × S7 — checkpoint and directory-operation order.** Reasoned. Unlinks are oldest-first with one fsync at the end. A file system that persists the second unlink without the first leaves `{1, 3, 4}`, and recovery fails with `ContiguityViolation` (`wal.rs:384`): loud, never a wrong log. ext4 and XFS order directory operations through the journal; for Btrfs I recall ALICE reporting directory-operation reordering but could not re-read the table. No test can show this in the sandbox (LazyFS does not model metadata).

**F10 — note on #33 × S3.** Not a crash schedule. The discard looks only at the first record slot (`wal.rs:298-308`). A highest segment with a corrupt header *and* a damaged first record is unlinked silently, with whatever valid records it holds after the first. Two independent corruptions are needed.

**F11 — note on #24 × S9.** The errno of a failed sync is discarded (`wal.rs:493`, `segment.rs:324`), so `EIO`, `ENOSPC` and `EINTR` look the same to the caller. `EINTR` from the rustix calls poisons rather than retries (conservative).

**F12 — #32 × S11.** `set_aside` checks that `<dir>.stale.<k>` is absent (`receiver.rs:568`) and then renames (`:575`). `rename(2)` replaces an existing *empty* directory, so a concurrent creator of that name is overwritten. The doc comment requires a single creator.

---

## 4. Ranked findings

| Rank | Finding | Severity | Likelihood on ext4 / XFS defaults | Smallest fix |
|---|---|---|---|---|
| 1 | **F1** reopen after a failed sync — **reproduced; MITIGATED (best effort), PR #76** (every recovering `open` drops the segment files' cached pages before it reads them; limits in spec §12) | Data loss after `Ok` (D1, D3) | Needs a transient writeback error that the file system survives (thin-provisioning ENOSPC, path flap, NFS). Rare, but it is the fsyncgate case, and §12 tells the caller to do exactly this | Minimum: state in §12 and in kickoff K that after `FsyncFailed`/`Io` from `commit` or `roll`, a reopen in the same boot cannot be trusted for the highest segment. Code: at recovery, re-write the recovered run of the active segment (read, `pwrite` the same bytes) before the `fdatasync`, so the sync has dirty pages and fails or really writes; or read recovery through `O_DIRECT` (REB's recommendation). Owner decision |
| 2 | **F2** clean end without zero check — **FIXED, PR #72** | Wrong data (D10, D6); `durable_lsn` overstated | Needs non-prefix persistence of one commit's blocks, or a crash during recovery's zeroing after such a state. Plausible for multi-block batches on previously written tail blocks; not determined for fresh preallocation | On `CleanEnd` in the **active** segment, read `[offset, EOF)`; if any byte is non-zero, run `zero_to_eof(offset)` and report `TruncatedAt`. Cost: one sequential read of the active segment's remainder per open. Touches `recover_segment`, so the fuzz clock question arises |
| 3 | **F3** `TornMidLog` on an unacknowledged batch | Availability (D9): `open` fails after a plain power loss | Same precondition as F2, case (a), with the hole not at the batch start | No sound fix in the current format. Options: an operator-invoked truncate-at-offset; or a format change that lets recovery tell batches apart (for example a per-record "first LSN of this commit" field: a valid record ahead whose batch starts above `expected` proves the earlier batch was synced). Owner decision; at least document it. **Floor added (Part A), PR #80:** `OpenOptions::acknowledged_floor`. **Batch index and opt-in salvage (Parts B and C), PR #TBD:** built; the format extension awaits the owner's confirmation; the default still fails with `TornMidLog`, and the salvage cannot tell an unacknowledged last batch from an acknowledged one damaged later (only the caller's floor does) |
| 4 | **F4** torn-op / torn-seq not tested | Test gap; D2/D4 traceability rows cite tests that do not exist | n/a | Implement the two LazyFS faults in `tests/lazyfs_gate.rs`, or correct §14.4b / §14.12. Fabricated-state unit tests for F2/F3 need no FUSE |
| 5 | **F5** reader not bounded by `durable_lsn` — **FIXED, PR #73** (the reader stops at the `durable_lsn` of its creation) | Wrong data exposed in-process (not durable, or stale) | Only after a poison or with F2 | Stop `Reader` at `durable_lsn` (it is known when the reader is made), or refuse readers on a poisoned handle |
| 6 | **F6** parent fsync skipped on the recovery branch | Data loss by POSIX (D1) | Very likely masked on ext4/XFS/Btrfs; needs a process crash in a narrow window of the first start | Fsync `dir`'s parent on every `open` (same `PermissionDenied` tolerance), i.e. drop §8.4.1 rule 3, in the same change as kickoff K |
| 7 | **F9** LOCK replaceable — **DOCUMENTED, PR #73** (spec §6.2, book; owner decision: document only) | Two writers ⇒ corruption | Needs an operator or tool to remove `LOCK`, or an NFS mount with local locks | `flock` the directory itself instead of a file in it; document NFS |
| 8 | **F8** macOS directory fsync — **FIXED, PR #73** (`F_FULLFSYNC`; not verified off macOS: the macOS CI job and the owner's run are the evidence) | Lost checkpoint/discard/parent durability | macOS only (dev tier) | Use `F_FULLFSYNC` in `fsync_dir_file` under `cfg(target_os = "macos")` |
| 9 | **F7** stale blocks in zero-fill fallback — **DOCUMENTED, PR #73** (spec §5.4, book: unsupported configurations) | Availability | None on defaults; ext2 / writeback without `fallocate` | Document the unsupported configurations; or sync the zero-fill before writing the header |
| 10 | **#9 × S7** unlink order | Availability (`ContiguityViolation`) | None on ext4/XFS; Btrfs not determined | None needed; document |
| 11 | **F10, F11, F12** — **F10 and F11 FIXED, PR #73** (F10: any non-zero byte after the header of an invalid-header highest file is fatal, an all-zero body is renamed to `<name>.wal.discarded`, nothing is unlinked; F11: `FsyncFailed(io::Error)`). F12 open | Hardening notes | n/a | F10: treat "any valid record anywhere in the file" as fatal before unlinking. F11: keep the errno. F12: `renameat2(RENAME_NOREPLACE)` |

Holes that the planned kickoff-K fix leaves next to it: **F1** (its open-time sync succeeds vacuously after an earlier failed sync), **F6** (it fsyncs the directory, not the parent), and **F2(b)** (it will make a half-zeroed tail durable without completing the zeroing).

---

## 5. Not determined

- **Primary sources were not readable in this session.** `usenix.org`, `research.cs.wisc.edu`, `wiki.postgresql.org`, `danluu.com` and `man7.org` do not resolve from this environment (they would have to be allowed in the session's network settings). The checklist rests on search-result summaries of those pages plus recall. Items marked "recalled" (ALICE Table 1 cells per file system, the per-application findings, the 60-vulnerability breakdown, Btrfs directory-operation ordering) should be checked against the PDFs before they are quoted in the spec.
- **Reachability of the F2/F3 on-disk states on real ext4/XFS**, in particular whether writes into fresh `fallocate`d extents can persist a later block without an earlier one. This needs a block-level fault tool (dm-flakey / dm-log-writes replay) or LazyFS `torn-seq`; neither was run. E1–E3 fabricate the file state and prove only what recovery does with it.
- **F1 was not reproduced** *(in this audit; it was reproduced later, kickoff P, with a loop device over a full tmpfs — see F1 above)*. It needs a fault below the page cache. The claim that pages are clean with new content on ext4/XFS is from REB; the claim that a descriptor opened after the error sees no error is from the PostgreSQL wiki summary of `errseq_t` and was not tested on this kernel (6.18).
- **LazyFS was not built or run** (earlier sessions record that its source download is blocked in some sandboxes; I did not try).
- **std's `EINTR` retry in `File::sync_data`** is recalled from the std source, not checked.
- **macOS**: whether `F_FULLFSYNC` on a directory descriptor works on APFS (the replica crate already relies on it via `sync_all`); whether a later `F_FULLFSYNC` on a file covers earlier directory blocks.
- **NFS / FUSE lock semantics** beyond the man page; NFSv4 lease expiry.
- **Btrfs**: fsync log-tree replay and unlink ordering (#9 × S7); ENOSPC on overwrite of preallocated extents after a snapshot or reflink.
- Not examined: the replica's shipper and harness (only `receiver.rs`), `src/bin/*`, the cross-process reader and backup procedures of §15, and the model of a dishonest device (lost flushes), which the contract excludes.
