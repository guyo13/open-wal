**STATUS: READY (independent critique 2026-12-25). Self-critiqued twice by its author (3 blockers and 11 majors, folded in), then critiqued independently with the defect and the prototype re-run from scratch ("Critique pass 3" at the end: no blocker, 6 majors, all folded in). NOT dispatched: the designer still has to answer "Decisions to confirm" (items 11 to 13 are new).**

# Kickoff P: `open-wal`: every recovering `open` drops the segment files' cached pages before it reads them (D1 / D3, audit F1)

You are mitigating audit finding F1 in the root crate `open-wal`. Copy this file into your branch
(it is on `claude/epic-hopper-2jb32q`, not on `main`). Base your branch on `main` at `f190a8a` or
later. Branch: `claude/wal-f1-cache-drop-at-open`. One PR. Do not merge it.

Owner decision (2026-12-05): "F1: document, and prototype the cache-drop at open."

## The defect (reproduced on `main` at `f190a8a`, kernel 6.18, ext4, XFS and Btrfs)

1. `commit` writes a batch with `pwrite` and its `fdatasync` fails (`FsyncFailed`, handle
   poisoned). Correct so far.
2. The kernel has marked the failed pages **clean** and they still hold the new bytes. The
   error was reported once, to that descriptor.
3. Spec §12 says: drop the handle and `open` again. The application does that in the same boot.
4. Recovery reads through the page cache, finds the batch CRC-valid, and §8.1 step 5's
   `fdatasync` on a new descriptor returns 0 (no page is dirty, the error is consumed). `open`
   reports the batch as `durable_lsn`.
5. Later commits return `Ok`. When the kernel evicts those clean pages, or at power loss, the
   device has none of it.

Measured by the drafting agent (sandbox, ext4 on a loop device whose backing file is on a full
tmpfs, so writes to never-written blocks fail; 1 MiB segments; scripts and the prototype diff are
listed under "Evidence"):

| Step | `main` | prototype of this kickoff |
|---|---|---|
| batch A (253 records) | `Ok(253)` | `Ok(253)` |
| batch B (6 records) under the fault | `FsyncFailed(ENOSPC)`, `durable_lsn() = 253` | same |
| fault removed, same-boot reopen | **`durable = 259`, tail `Clean`** | `durable = 253`, tail `Clean` |
| two more records, one `commit` each (a reopen between them) | **`Ok(260)`, `Ok(261)`** | `Ok(254)`, `Ok(255)` |
| `echo 3 > /proc/sys/vm/drop_caches`, reopen | **`durable = 253`** (260 and 261 were acknowledged: D1, D3) | `durable = 255` |

10 of 10 runs each way. The same result on XFS and on Btrfs (kernel 6.18; Rebello et al. reported
that Btrfs reverts the page, which is not what this kernel did for a write into a preallocated
range).

Two more states with the same cause, both reproduced on ext4:

- **Roll.** The failed sync is the one inside `segment::create` during a roll (`Io(ENOSPC)`). On
  `main` the reopen reads the new segment's header from the cache, adopts it as the active
  segment, and two commits return `Ok(62)`, `Ok(63)`. After eviction the file is all zero on the
  device, `open` renames it to `.discarded` and reports `durable = 61`.
- **Sealed segment, failed `open`.** A log is restored by copy while the device rejects writes;
  `open` fails with `FsyncFailed` (step 5). The fault clears. On `main` the next `open` reports
  `durable = 67` and a commit returns `Ok(68)`; after eviction `open` fails with
  `BadSegmentHeader`. This is the limit spec §12 states today for a failed `open`.

A second-order effect measured on ext4 6.18, which is why "rewrite in place" (option B of
`docs/research/prior_art_f1_f2_f3.md`) is not a fix there: after a failed write into a
preallocated (unwritten) extent, a later **successful** `pwrite` + `fdatasync` to the same cached
page, on a healthy device, returns 0 and the data is still not readable from the device (the
extent stays `unwritten`; an `O_DIRECT` read returns zeros). With
`posix_fadvise(POSIX_FADV_DONTNEED)` between the failure and the rewrite, the rewrite persists.

## The rule

On every `open` that finds at least one segment file (the recovery branch, and the §8.4 check of
the highest file that precedes it), for **every** segment file, sealed and active:

> Immediately after `open` opens a segment file for reading, and before it issues any read or
> write on that file, it calls `posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED)` on that descriptor.

- "Every descriptor that `open` reads a segment through." There are two open sites today:
  `Wal::discard_incomplete_highest` (the highest file) and the loop in `Wal::recover_all` (every
  retained segment). Both get the call, right after the `OpenOptions::open` and before the header
  read. The highest file is therefore advised twice; that is intended (pinned by P3).
- `sync_recovered_log` reopens sealed segments only to sync them. It reads nothing and gets **no**
  call.
- **Cold start: no call.** A segment `open` has just created is not advised.
- **No sync before the drop** (reasons under "Order").
- The F2 rule is unchanged: the active segment's tail is still verified and **always** zeroed
  (§8.2.1). The drop is advisory, so "always" keeps its reason.
- §8.1 step 5 is unchanged: exactly one `fdatasync` per retained segment, the active one after
  its zeroing, then the directory, then the parent.
- No API change, no on-disk-format change, no new error variant, no new dependency (rustix's
  `fs` feature is already enabled; `rustix::fs::fadvise(fd, 0, None, Advice::DontNeed)`; on
  x86_64 and aarch64 it is the raw `fadvise64` syscall, so an `LD_PRELOAD` shim does not see it).

### Order inside `open`, per segment file

```
openat(segment, O_RDWR)
fadvise64(fd, 0, 0, POSIX_FADV_DONTNEED)      <- new
pread64 header, pread64 records ...           (recovery, §8.2)
[active only] pread64 tail (verify), pwrite64 zeros over [X, segment_size)   (§8.2.1)
... after all segments ...
fdatasync each retained segment (sealed: a new descriptor), fsync dir, fsync parent   (§8.1 step 5, §8.4.1)
```

Why no `fdatasync` before the drop:

1. `DONTNEED` does not drop a dirty page. A page that is dirty at `open` (a writer killed between
   `pwrite` and `fdatasync`, a restored copy) is read from the cache, and step 5 then writes it.
   If that write fails, step 5's `fdatasync` returns the error and `open` fails with
   `FsyncFailed`: for the active segment on the descriptor opened before the write-back, and for
   a sealed segment on a new descriptor, to which the kernel reports an error nobody has seen yet
   (`errseq_sample`, `lib/errseq.c`). No `durable_lsn` is reported. The next `open` drops those
   pages, now clean. Case P1c below is this sequence, and it was run.
   Re-run independently (pass 3), with the pages of a failed batch left dirty by the EIO shim and
   the fault still present at the reopen: `open` returned `FsyncFailed(ENOSPC)` on `main` and on
   the prototype, twice in a row; after the fault was lifted the prototype reported 253 and
   `main` reported 259.
   The report to a description opened after the error needs Linux 4.17 or later (`errseq_sample`
   returns 0 for an error nobody has seen). On 4.13 to 4.16 a sealed segment's sync at step 5
   does not see it.
   A consequence to document: when write-back failed in the background before `open` (nobody
   called `fdatasync`), the first `open` drops the pages, reads the device, and then **fails
   with `FsyncFailed` on that old error** at step 5 although nothing it wrote failed. The next
   `open` succeeds. Observed on the prototype (pass 3, write-back started with
   `sync_file_range(SYNC_FILE_RANGE_WRITE)` under the fault). That is safe and is not to be
   "fixed".
2. A second `fdatasync` per segment would break K2 / N4 ("exactly one `fdatasync` on each
   `.wal`") and the two syncs would mask each other's mutation rows (kickoff N's reason for one
   sync).
3. What a preceding sync would add is that recovery reads device content for the pages that were
   dirty at `open` too. Point 1 makes that unnecessary for F1.

### Errors from the call

- `Ok` ⇒ continue. `Ok` does **not** mean a page was dropped.
- `ENOSYS` or `EOPNOTSUPP` ⇒ ignored (a kernel built without the call, or a sandbox that answers
  "unsupported"). This is the pair `segment::create` already tolerates from `fallocate`.
- Any other errno ⇒ `open` returns `Io`. No handle, nothing poisoned, the lock is released, and
  nothing has been written to that file (the call precedes every write). A §8.4 rename of the
  highest file may already have happened when a later file's call fails; that is harmless (D7).
- `EINTR` is not documented for this call; do not add a retry loop.
- Pass 3 ran the prototype with the WAL directory on tmpfs, ramfs, overlayfs (upper layer on
  ext4, upper layer on tmpfs, and a log that starts in the lower layer), ext2, ext3, ext4, XFS,
  Btrfs and a FUSE mount (LazyFS): every call returned 0. In Linux 6.18 only XFS, F2FS, Ceph and
  overlayfs have their own handler, and each ends in the generic one, whose only errors are
  `ESPIPE` (a FIFO) and `EINVAL` (no mapping, negative length, unknown advice).
- **The one known way this rule fails an `open` that worked before:** a seccomp filter or an
  emulation layer that answers `fadvise64` with `EPERM` (or anything other than the two
  tolerated values). `open` then returns `Io(EPERM)` with no hint of which call failed. Not
  observed anywhere; Docker's default profile allows the call. State it in spec §8.1 and in the
  book as a known cause of `Io` from `open`. Decision 12.

### Platforms

- **Linux, Android:** the call above.
- **Every other target, macOS included:** a no-op function with the same signature, behind
  `cfg`. rustix has no `fadvise` on Apple targets. macOS has no equivalent that evicts cached
  pages of a file (`F_NOCACHE` affects later I/O only). The PostgreSQL wiki lists Darwin as
  invalidating the buffers after a failed write, so the F1 state as observed on Linux is not
  expected there; that was not tested. macOS is the dev tier and makes no durability claim.
  State this in spec §8.3.

### The negative-control feature

Add an off-by-default Cargo feature `inject_no_cache_drop` (same pattern as
`inject_no_dir_fsync`): with it, the helper is a no-op on every target. It exists so P1, P2 and
P3 can observe the defect on the same commit. It must never be in `default`, and no CI job that
gates correctness may enable it except the three named here. Recovery must not read the
environment (determinism rule), so an environment variable is not an acceptable switch.

## What `POSIX_FADV_DONTNEED` does and does not guarantee

Write these into spec §8.1 / §12 as limits. Sources are listed with what was read.

| Fact | Source |
|---|---|
| "attempts to free cached pages"; "Requests to discard partial pages are ignored"; "The implementation may attempt to write back dirty pages in the specified region, but this is not guaranteed"; to be sure dirty pages are released "call fsync(2) or fdatasync(2) first". Errors: `EBADF`, `EINVAL` (bad advice), `ESPIPE`. | `posix_fadvise(2)`, man7.org, fetched 2026-12-25 |
| With `len = 0` the range runs to the end of the file, so the last partial page is included; a non-zero `offset` or `len` that is not page-aligned leaves the partial pages cached. Hence `(0, 0)` exactly. | `mm/fadvise.c` (`generic_fadvise`), Linux master, fetched from raw.githubusercontent.com |
| The call first starts asynchronous write-back of dirty pages in the range, then invalidates; if some pages failed (sitting in another CPU's LRU batch) it drains all CPUs and tries once more. | same |
| Only "clean, unused folios" are dropped: not dirty, not under write-back, not locked, not mapped into a process, no extra reference (a concurrent reader or direct I/O pins the page). | `mm/truncate.c` (`mapping_evict_folio`, `invalidate_mapping_pages`), fetched |
| On a file system without a backing device (tmpfs, ramfs) and on DAX the advice is ignored and the call returns 0. Correct for tmpfs: there the pages are the storage. Observed: returns 0 on `/dev/shm`, `/proc`, `/sys`. | `mm/fadvise.c`; local run, kernel 6.18 |
| A file system may supply its own handler (`f_op->fadvise`); otherwise the generic one runs. FUSE uses the generic one: `scripts/lazyfs-torn.sh run` passes 12 of 12 on the prototype. | `mm/fadvise.c` (`vfs_fadvise`); local run |
| After a failed write-back ext4 sets the mapping error and a write-error flag on the buffer and ends write-back; it does not clear the page's up-to-date state, and it does not convert the unwritten extent ("Do not convert the unwritten extents if data writeback fails, or stale data may be exposed"). | `fs/ext4/page-io.c`, Linux master, fetched |
| A write-back error is reported once per open file description; a description opened after an error that somebody already saw does not see it; an error nobody has seen is reported to the next checker. | `lib/errseq.c`, fetched; PostgreSQL wiki "Fsync Errors", fetched; LWN 752063, fetched |
| "Applications should read the on-disk content of files when performing recovery." | Rebello et al., USENIX ATC '20, as read on 2026-12-04 (`docs/research/prior_art_f1_f2_f3.md`); the PDF was downloaded again on 2026-12-25 but not re-read (binary) |

Not reachable from the drafting session: `docs.kernel.org` (the dm-flakey text was read from the
kernel tree on GitHub instead). The kernel sources quoted are `master`, not the 6.18 tag.

## Read first

1. Root `CLAUDE.md`: prime directives, D1 to D12, the fsync discipline bullets.
2. `docs/wal_design_v7.md` §4 (D1, D3), §8.1 (step 5), §8.2.1, §8.3, §8.4, §12, §14.4, §14.11,
   §14.12, §17, §18.
3. `docs/research/crash_consistency_audit.md` (F1), `docs/research/prior_art_f1_f2_f3.md` (F1
   options A to E).
4. `src/wal.rs` (`open_seeded`, `discard_incomplete_highest`, `recover_all`,
   `sync_recovered_log`), `src/segment.rs` (`create`, `sync_data_fully`, `first_nonzero`),
   `src/recovery.rs`.
5. `scripts/m8/open-sync-presence.sh` (the style for P3), `scripts/m8/dm-flakey.sh` and
   `.github/workflows/m8-dmflakey.yml` (for P2), `tests/fsync_fault_gate.rs` +
   `scripts/m8/fsync-fault.sh` (an `#[ignore]` test driven by a script).

## Scope

**`src/`:** `src/segment.rs` (one helper, `drop_cached_pages(&File) -> io::Result<()>`, with its
`cfg` twins and the feature gate), `src/wal.rs` (the two call sites), `Cargo.toml` (the feature),
doc comments. Nothing else.

**Must not change:** `append`, `commit` (write, split, roll), `roll`, `checkpoint`,
`recovery::recover_segment`, `classify`, the forward scan, the sentinel rule, `record::decode`,
the reader, `sync_recovered_log`, `fsync_dir`, `fsync_parent_of`, `segment::create`, the on-disk
format, `TailState`, `WalError`, the version, the dependency list, `crates/`. If the change seems
to need one of these, stop and report.

**Run the whole suite on unmodified `main` first and record the result.**

**Existing tests, scripts and workflows:** none needs an edit. On the prototype, with no edit:
`cargo test` passed (0 failed), `cargo test -p open-wal-replica` passed (168), the three strace
presence scripts passed, `scripts/m8/fsync-fault.sh` passed (7), `scripts/lazyfs-torn.sh run`
matched 12 of 12. If any existing test, bench, bin, script or fuzz target fails for you, stop and
report its name and failure before editing it. Additions only:
`.github/workflows/ci.yml` (two jobs: P1, P3), `.github/workflows/m8-dmflakey.yml` (one step:
P2), `scripts/m8/dm-flakey.sh` (one new subcommand; no existing line changed).

**Root `CLAUDE.md`:** you may add one bullet under "fsync discipline" stating the rule and its
guards. **Do not edit the "Project status" section.** The designer maintains it.

## Tests

### P1: behavioural, per PR (root, a loop device and a tmpfs; no device-mapper)

New `tests/f1_reopen_after_failed_sync.rs` (`#[ignore]`, driven by environment) and
`scripts/m8/f1-reopen.sh`, plus a per-PR CI job `F1 reopen after a failed sync (loop on tmpfs)`.
Build as the normal user; run the test binary as root from the script (as `dm-flakey.sh` does).

**The fault.** The file system under test sits on a loop device whose backing file is a sparse
file on a dedicated tmpfs. Filling the tmpfs makes every write to a never-written block of the
backing file fail; the loop driver reports it and the file system sees a write error
(`FsyncFailed(ENOSPC)` here; this is the thin-provisioning shape the audit names). Deleting the
ballast ends the fault. Blocks written earlier stay writable throughout.

Geometry that must hold, each found by a run that went wrong without it:

- A **new file system for every case** (the allocator reuses blocks a previous case wrote, and
  then the fault does not fire).
- ext4: `mkfs.ext4 -E lazy_itable_init=0,lazy_journal_init=0`, so journal and inode tables are
  already allocated in the backing file and metadata writes do not fail.
- Before the case, `fallocate` a 16 MiB pad file and `sync` (without it XFS placed the segment on
  blocks `mkfs` had written and the commit under the fault returned `Ok`).
- **The tmpfs is mounted for this test with an explicit `size=`** (pass 3 used a 600 MiB sparse
  image on `size=700M`; about 26 MiB was used before the fill). An unsized tmpfs is half of RAM:
  the fill would then take gigabytes of memory on a hosted runner.
- **`sync` once more immediately before the fault is switched on** (after batch A, or after the
  copy of the highest segment in P1c), and **switch the fault off as soon as the failing call
  has returned**. The fault fails every write to a never-written block, metadata included. Pass 3
  held it for 45 s: ext4 remounted read-only (`open` ⇒ `Io(EROFS)`) and after eviction the
  directory block was unreadable (`Io(EBADMSG)`). With the `sync`, no metadata write is pending
  when the fault starts. The test runs the fill and the delete itself (as P2 does), so the
  window is the fill plus one call.
- An `open` that fails with `EROFS`, `EUCLEAN` / `EBADMSG` or `EIO` on a read after the fault
  is `INCONCLUSIVE(fs-damaged)`, not `FAIL`.
- The script removes its mounts and loop device on every exit path (a `trap`), and refuses to
  start if its mount points are already mounted.
- The writing handle of cases a and b comes from a **cold start**. A recovering `open` zeroes the
  tail, which writes every block of the segment, and the fault could never fire.
- The failing batch starts on a **4096-byte boundary** in a block never written. The loop driver
  completes a short write as success: when the batch started inside an already-written block,
  `commit` returned `Ok(18)` and after eviction `durable` was 15. That is a device that lies, and
  it is outside the contract; the harness must not read it as a result (V1).
- Fill with 1 MiB writes until `ENOSPC`, then 4 KiB writes until `ENOSPC`.
- Eviction: drop the handle, then write `3` to `/proc/sys/vm/drop_caches`.
- Between the failed call and the reopen the test must issue **no** `fadvise`, no
  `drop_caches` and no unmount: each can do the fix's work. A buffered read or an `O_DIRECT`
  read of the file is harmless.

**Cases** (`max_record_size = 4096`; payload sizes chosen so offsets are page-aligned: a 4012-byte
payload frames to 4032 bytes and ends the first page with the 64-byte header; a 1000-byte payload
frames to 1024):

- **P1a, active segment** (`segment_size = 1 MiB`). Batch A: one 4012-byte record and 252
  1000-byte records ⇒ `Ok(253)`, end of records at 262144. Fault on. Batch B: six 1000-byte
  records ⇒ must be `FsyncFailed(e)`; `durable_lsn() == 253`. Fault off, drop the handle. Reopen
  ⇒ `d1`. Append one record, commit ⇒ `Ok(w)`. Drop, evict, reopen ⇒ `d2`, and read back
  `1..=d2` byte-identical to what was appended.
  Fixed build: `d1 = 253`, `w = 254`, `d2 = 254`. Feature build: `d1 = 259`, `w = 260`,
  `d2 = 253`. (The batch sits past 256 KiB on purpose: a drop limited to a first chunk fails this
  case. These numbers are derived: the 253-record run made two commits after the reopen, and the
  one-commit sequence was run with 13 records: 13, 14, 14 against 19, 20, 13.)
  This case does not depend on the kernel version: the first page of the failed batch is clean
  and nothing writes it again.
  The verdict uses `d1`, `w`, `d2` and the read-back only, **not `tail_state`**: in the feature
  build the last reopen reported `Clean` on ext4 and `StaleBytesCleared { offset: 262144,
  first_stale: 266240 }` on XFS and Btrfs (the second page of the batch was rewritten by the
  open-time zeroing and stored there; pass 3, 253-record run).
- **P1b, roll** (`segment_size = 65536`). Batch A: one 4012-byte record and 60 1000-byte records
  ⇒ `Ok(61)`, segment exactly full. Fault on. Batch B: six records ⇒ the roll fails,
  `Io(e)`. Fault off, drop. Reopen ⇒ `d1`; commit one record twice ⇒ `Ok`, `Ok(w)`. Drop,
  evict, reopen ⇒ `d2`.
  Record `aside` = whether `…062.wal.discarded` exists right after the first reopen.
  Fixed build: `d1 = 61`, `aside = yes` (the device holds no header, so the file is an incomplete
  create), `w = 63`, `d2 = 63`.
  Feature build: `d1 = 61`, `aside = no` (the cached header was accepted), `w = 63`, and
  `d2 = 61` on kernel 6.18 (`VIOLATION(F1)`).
  **Kernel-dependent, and the script must allow for it:** the loss in the feature build needs
  the ext4 behaviour measured above (a rewrite of a failed page does not persist). On a kernel
  where it does persist, the open-time zeroing rewrites the header's page, step 5 stores it, and
  the feature build ends with `d2 = 63`. For P1b the feature build is therefore accepted as
  `VIOLATION(F1)` (`d2 = 61`) **or** `MASKED` (`aside = no`, `d2 = 63`); the script prints which.
  `aside = no` is P1b's proof that the cached header was read. `aside = yes` on the feature
  build ⇒ exit 4.
- **P1c, sealed segment after a failed `open`** (`segment_size = 65536`). Build the two-segment
  log of P1b's healthy shape (61 + 6 records) in a directory on a healthy file system. On the new
  file system: copy the highest segment (plain read and write), `sync`. Fault on. Copy segment 1.
  `open` ⇒ `f`. Fault off. Reopen ⇒ `r`.
  Fixed build: `f` is `FsyncFailed(e)` **or `BadSegmentHeader`**; `r = Err(BadSegmentHeader)`,
  and it is never `Ok`. Feature build: `f = FsyncFailed(e)`, `r = Ok(durable = 67)`, a commit
  returns `Ok(68)`, and after eviction `open` fails with `BadSegmentHeader`.
  **Why `f` has two values on the fixed build (pass 3, run):** the copy leaves dirty pages. If
  their write-back has already failed when `open` runs, the pages are clean, the drop removes
  them, and `open` reads a zero header from the device ⇒ `BadSegmentHeader`. With the open
  issued right after `cp` the result was `FsyncFailed` 20 times of 20; with write-back started
  first and a 0.5 s pause it was `BadSegmentHeader`. A slow runner can land on either. Both
  show that the fault fired (V1 for this case); do not add a sleep to force one.

File systems: ext4 is required for a, b and c. XFS and Btrfs run P1a and are informational (the
drafting agent ran P1a's 13-record variant on both, once each way: same numbers as ext4).

**Verdict lines and anti-vacuity.** The test prints one line per case,
`F1-VERDICT <case> <fs> <class> failed=<variant>(<errno>) d1=… w=… d2=…`, and the script compares
them with a table in the script. Classes:

- **V1, the fault fired:** the call under the fault returned the expected variant with errno
  `ENOSPC` or `EIO` (P1c on the fixed build: also `BadSegmentHeader`, see that case). If it
  returned `Ok`, or another variant ⇒ `INCONCLUSIVE(fault-did-not-fire)`.
- `PASS`: V1 holds and the numbers are the fixed-build numbers.
- `VIOLATION(F1)`: V1 holds and the numbers are the feature-build numbers. The test then panics
  with a message that starts `AUDIT-F1:`.
- Anything else ⇒ `FAIL` with the numbers.

The script runs every case on **both builds**, each on its own new file system:

- default build: every case `PASS`;
- `--features inject_no_cache_drop`: P1a and P1c `VIOLATION(F1)`; P1b `VIOLATION(F1)` or
  `MASKED` as defined in that case. If the feature build prints `PASS` for a case, the
  environment does not produce the F1 state and the default build's `PASS` proves nothing ⇒
  exit 4 (`HARNESS`), red.
- The hosted runners have an older kernel than the sandbox where these numbers were measured
  (6.18). The first CI run of P1 is therefore an observation, not a formality: report its
  verdict lines in the PR. If a case behaves differently there, report it; do not change the
  expected table to match without saying so.
- Exit codes as in `dm-flakey.sh`: 0 pass, 1 `FAIL`, 2 `INCONCLUSIVE`, 4 `HARNESS`. The per-PR
  job retries a case that is `INCONCLUSIVE` up to three times and is red on 1, 2 and 4.
- Informational, printed when available, never part of the verdict: on ext4, before the reopen,
  a buffered read and an `O_DIRECT` read of the segment differ (they did, from byte 16385 in the
  13-record variant; on Btrfs they did not differ although the F1 state was there, so this is not
  a usable guard); the kernel log holds a write error for the loop device.

Run P1 50 times in your environment and report the counts per verdict. If it is not 50 of 50,
report and stop; do not relax a verdict.

**P1m, the mapped-page limit (informational, never part of the verdict).** P1a on the default
build, with one addition: after the failed commit and before the reopen, a second process maps
the segment read-only (`mmap`, `PROT_READ`, `MAP_SHARED`), reads one byte of every page and
stays alive until after the eviction step. Print `F1-LIMIT mapped d1=… w=… d2=…`. Pass 3 ran
this on ext4 with the prototype: `d1 = 259`, two commits `Ok(260)`, `Ok(261)`, `d2 = 253`, the
same as `main`. A process that only holds the file open, after reading all of it with `read`,
did not prevent the drop (`d1 = 253`). The line documents the limit with a number; if it ever
prints `d1 = 253`, report it (the kernel's rule changed) and change nothing.

### P2: behavioural on device-mapper (CI only: `m8-dmflakey.yml`)

New subcommand `scripts/m8/dm-flakey.sh f1` and one step in the workflow. It runs **P1a only**,
with the fault supplied by dm-flakey instead of the tmpfs: the test takes two shell commands from
the environment (`F1_FAULT_ON`, `F1_FAULT_OFF`) and runs them itself, immediately before and
immediately after the failing `commit`, so the window is one `commit` long. For P1 they are the
fill and the delete; for P2 they are `flakey_fault error_writes` and `flakey_up` (both already
suspend with `--noflush --nolockfs`). Expected errno: `EIO`.

**Not verified by anyone yet.** The drafting sandbox has no device-mapper. Known risk:
`error_writes` fails every write on the device, including the journal's. A journal commit inside
the window aborts the journal and the reopen cannot work. The window is short because the test
runs the two commands itself, but a 5-second commit timer started by an earlier write can still
land in it.

- Verdicts: as P1, both builds, plus the existing source-confirmed block-layer error scrape
  (`_block_eio_since`) as a condition of V1.
- A reopen that fails with a read-only or shut-down file system, or a feature build that does not
  print `VIOLATION(F1)` ⇒ `INCONCLUSIVE`, exit 2, loud, not red (the workflow's existing rule).
  Never `PASS`.
- If `error_writes` proves unusable in the first CI runs, the designated replacement is a table
  that maps only the segment's extents (from `filefrag -v`) to the `error` target and the rest to
  `linear`, restored to all-`linear` before the reopen. Report which one you shipped and why.
- P2 is not a merge condition for this PR. Report its first CI result, or say that it has not
  run.

### P3: presence guard, per PR (strace)

New `scripts/m8/cache-drop-presence.sh` and a per-PR job `§8.1 cache-drop presence (strace)`,
in the style of `open-sync-presence.sh` (`power_pull_workload`, 4096-byte segments, 200-byte
payloads, `strace -y -f`, trace `openat,close,fadvise64,pread64,pwrite64,fdatasync,fsync`; the
syscall is named `fadvise64` on x86_64 and aarch64; descriptor numbers are reused, so pair each
call with its `openat` by position, not by number).
Build the same fixtures as K2's cases 1 to 5; do not edit `open-sync-presence.sh`.

For every reopen case (three segments; empty active segment; torn tail; discard):

1. For every `openat` of a `.wal` whose descriptor later receives a `pread64`: there is exactly
   one `fadvise64(fd, 0, 0, POSIX_FADV_DONTNEED) = 0` on that descriptor, and it comes after the
   `openat` and before the first `pread64` and the first `pwrite64` on that descriptor.
2. The arguments are exactly offset 0, length 0, `POSIX_FADV_DONTNEED`.
3. Counts per path: each sealed segment 1; the highest file 2 (the §8.4 check and recovery); in
   the discard case the discarded file 1 and every remaining segment 1.
4. No `fadvise64` on a descriptor that never reads (the sealed segments reopened by step 5), none
   on `LOCK`, none on a directory.
5. No `fdatasync` on any `.wal` precedes that file's last `fadvise64` (no sync before the drop).
6. **Cold start:** zero `fadvise64` calls on any `.wal`.

Error cases, with strace's own fault injection (`-e inject=fadvise64:error=<E>`; checked in the
sandbox: it works on the raw syscall):

7. `ENOSYS` and `EOPNOTSUPP`: the workload's `open` succeeds and the rest of the trace satisfies
   K2's counts.
8. `EIO` and `EINVAL`: `open` fails with `Io` carrying that errno (the workload exits non-zero and
   prints it), and the trace holds no `pwrite64` and no `fdatasync` on any `.wal`.
   Run each **twice**: injected on every call, which fails at the §8.4 site, and with
   `:when=2` (`-e inject=fadvise64:error=EIO:when=2`), which lets the §8.4 call pass and fails
   the first call in `recover_all`. Without the second run, an error swallowed at the
   `recover_all` site passes. Checked in pass 3 on the prototype: `when=2` and `when=3` fail
   `open` with `Io(EIO)` on the second and third call, and the injected `EPERM` gives
   `Io(Os { code: 1, kind: PermissionDenied, .. })`.

Inverse check, so the script cannot pass on a build without the call:

9. The `--features inject_no_cache_drop` build of the three-segment case shows zero `fadvise64`
   calls, and the script reports that as the expected failure of rule 1.

### P4: nothing else moves

`cargo test` (and `--features fuzzing`), the proptests, `tests/model_oracle.rs`, the SIGKILL
matrices, `tests/zero_alloc*.rs`, `tests/differential.rs`, the three existing strace scripts,
`scripts/m8/fsync-fault.sh`, the LazyFS gate and torn scripts, both replica suites: all pass
without an edit.

### Not covered: say so in the PR

- macOS and every non-Linux target (a no-op there).
- A page the kernel declines to drop (mapped, pinned, under write-back). No test creates one.
- A metadata analogue (a directory entry or a size that is in memory and not on the device).
- Any file system other than ext4, XFS and Btrfs; any kernel other than the ones the jobs run.

## Mutation table

Apply, observe, revert; patches in `docs/mutation-rows/seed/m_p.py` in the style of `m_o.py`,
plus the README index row. "P1" rows need root; say where you ran them.

| Mutation | Must fail |
|---|---|
| helper is a no-op (the call removed) | P1a, P1b, P1c (`VIOLATION(F1)`), P3 rule 1 |
| call only in `recover_all`, not in `discard_incomplete_highest` | P1b (prototype: the first reopen fails with `BadSegmentHeader`), P3 rule 3 |
| call only in `discard_incomplete_highest` | P1c, P3 rule 3 (not P1a or P1b: there the highest file is the one that matters and this site drops it) |
| `recover_all` skips the sealed segments (active only) | P1c (prototype: reopen `Ok(67)`), P3 rule 3 |
| the highest file is advised at neither site | P1a, P1b, P3 rule 3 |
| `recover_all` skips the active segment, the §8.4 site intact | P3 rule 3 only (the §8.4 site already dropped that file; nothing reads it in between) |
| in `discard_incomplete_highest`, the call placed after the header read | P1b (`aside = no`, then `BadSegmentHeader`), P3 rule 1 |
| in `recover_all`, the call placed after the header read | P3 rule 1 (P1c may also print `FAIL`: the cached header of segment 1 is accepted and its records are then read as zeros from the device, so the reopen fails with an error other than `BadSegmentHeader`; not required, report what you see) |
| in `recover_all`, the call placed after `recover_segment` | P1c, P3 rule 1 |
| length bounded (for example 65536) instead of 0 | P3 rule 2, P1a (the batch is past 256 KiB) |
| offset 64 instead of 0 (the header's page is kept) | P3 rule 2 (P1b too on a kernel with the ext4 rewrite behaviour; not required) |
| advice `POSIX_FADV_NORMAL` or `WILLNEED` | P3 rule 2, P1a |
| every errno tolerated | P3 rule 8 |
| errors tolerated at the `recover_all` site only | P3 rule 8, the `when=2` run |
| errors tolerated at the §8.4 site only | P3 rule 8, the run injected on every call |
| `ENOSYS` returned as `Io` | P3 rule 7 |
| a `fdatasync` added before the drop | P3 rule 5, K2 (`open-sync-presence.sh`: two syncs on a segment) |
| the call also issued on a cold start | P3 rule 6 |
| the call also issued in `sync_recovered_log` | P3 rule 4 |
| feature `inject_no_cache_drop` enabled by default | P1 (default build prints `VIOLATION(F1)`), P3 |

Several rows fail the strace script only (marked above, and the two per-site error rows); that
is accepted, as for earlier kickoffs. Expected to survive everything: none known. If a row does not fail the named test,
stop and report.

## Cost (measure before and after, report in the PR)

The drop makes every recovery a cold read. Drafting agent's numbers (this sandbox, ext4 on a
virtual disk, release build, `Wal::open` wall time, three rounds; "main cold" is `main` after a
global `drop_caches`):

| Log | `main`, warm cache | with the drop | `main` cold |
|---|---|---|---|
| 128 MiB segment, full, 4000-byte payloads | 46 to 76 ms | 101 to 117 ms | 105 to 132 ms |
| 128 MiB segment, full, 100-byte payloads | 450 to 703 ms | 444 to 591 ms | 499 to 552 ms |
| 128 MiB segment, no record (tail = whole segment) | 120 to 174 ms | 145 to 169 ms | 153 to 162 ms |
| 1 GiB segment, full, 4000-byte payloads | 334 to 405 ms | 694 ms to 1.09 s | 735 to 945 ms |
| 1 GiB segment, no record | 0.93 to 1.38 s | 1.22 to 1.59 s | 1.33 to 1.40 s |

`cargo test`, whole root suite: 21.9 and 22.3 s on `main` behaviour, 23.4 and 24.6 s with the
drop.

Pass 3 added the shape the table lacks, many small segments (509 segments of 64 KiB, 32,000
records of 1000 bytes, root ext4, release build, three rounds):

| Log | `main` | with the drop |
|---|---|---|
| reopened warm | 21 to 25 ms | 84 to 97 ms |
| opened right after `cp -r` (every page dirty) | 98 to 110 ms | 32 to 36 ms |

So a warm reopen of a many-segment log costs about four times as much, and a restore by copy
costs less (the call starts the write-back that step 5 then waits for). Add both rows to what
you measure. The call also runs `lru_add_drain_all` (work on every CPU) for each file that
keeps a page; say so in the spec's cost paragraph.

Measure and report: the same five rows; the `recovery` bench; wall time of `cargo test`,
`-p open-wal-replica`, `-p open-wal-replica-harness`; the fuzz smoke for `recovery`, `structure`
and `model` at the CI run counts. If a suite slows by more than about a quarter, report which
tests and their segment sizes; do not change an existing test's configuration to hide it.

State in the spec and the book: every restart reads the whole log from the device, and it also
evicts those pages for any other process that was reading the files.

## Docs

- Spec `docs/wal_design_v7.md`:
  - §8.1: the rule as a new numbered step before the first read, the order diagram above, the
    table of what the call guarantees, the two tolerated errnos.
  - §8.3: Linux only; nothing on macOS, with the reason.
  - §8.4: the §8.4 check of the highest file drops first.
  - §12: add the **commit** case (today only the failed-`open` case is stated); replace "The WAL
    cannot detect this" with the rule and the remaining limit below; the integrator's steps.
  - §14.4 (a new sub-section for P1 and P2), §14.11 (the two per-PR jobs and the dm step),
    §14.12 (D1 and D3 rows), §17 (a decision record: options A to E, why E, why no sync before
    the drop, the measured costs, the ext4 rewrite result), §18 (sources above), changelog.
- Book: `book/src/durability-model.md` (the paragraph "A later `open` that succeeds does not
  prove…": rewrite with the rule, the limit and the steps), `book/src/recovery.md` ("What `open`
  does": the new first step and its cost).
- `docs/research/crash_consistency_audit.md`: F1 reproduced, with the numbers, and mitigated
  (best effort) with the PR number. `docs/research/prior_art_f1_f2_f3.md`: option E is now
  tested; option B does not work on ext4 6.18.
- Root `CLAUDE.md`: the one bullet. Not the status section.

## The limit that remains (use this wording; do not write "closes F1")

The drop is a request. After it, `open` reads from the device every page the kernel agreed to
release. It is not a proof.

- The kernel keeps a page that is dirty, under write-back, locked, mapped by any process or
  pinned by a concurrent reader. `open` does not check what was kept.
  **Measured (pass 3, ext4, 6.18):** with the segment mapped by another process, the prototype
  behaved exactly as `main`: it reported the failed batch durable, acknowledged two more commits
  and lost all of them at eviction. State in the spec and the book: no process may `mmap` a
  segment file of a live log (a backup or tailing tool that maps the files removes this
  mitigation without any sign).
- Reading the device at every restart also means a media **read** error in a sealed segment now
  fails `open` at once, where `main` would have served the page from the cache until eviction.
- `open` can fail with `FsyncFailed` for a write-back error that happened before it and that
  nobody had been told about (see "Order", point 1). The next `open` does not.
- A page dirty at `open` is read from the cache; step 5 then makes it durable or `open` fails.
  For a sealed segment that relies on the kernel reporting a write-back error to a descriptor
  opened after it; another process that calls `fsync` on that file first consumes the report.
- Linux only. On every other target nothing is done.
- File-system metadata is not covered: a name, a size or an extent map that is in memory and not
  on the device.
- A device or driver that reports success for a write it did not store is outside the contract
  (observed: a loop device completes a short write as success).
- After the failed batch, the device can hold none of it, all of it, or some blocks of it. The
  reopen can therefore report `Clean`, `TruncatedAt` or `StaleBytesCleared`, or fail with
  `TornMidLog` for a batch that was never acknowledged (audit F3, undecided).
  This matters more after this change than before it: on `main` the same-boot reopen that §12
  prescribes reads the cache and succeeds; with the drop it reads the device, so a failed batch
  with a middle block missing (one bad sector under a multi-block batch) makes that reopen fail
  with `TornMidLog`, every time, although no acknowledged record is lost. A reboot on `main`
  gives the same result; the drop brings it forward. Not reproduced (the tmpfs fault cannot
  store a later block and refuse an earlier one). Decision 13.

What an integrator must still do after `FsyncFailed` or `Io` from `commit` or `open`:

1. Treat the storage as suspect. Read the errno and the kernel log before reopening. Never call
   `open` in a loop until it succeeds.
2. After a reopen, compare `RecoveryReport::durable_lsn` with the last LSN for which `commit`
   returned `Ok`. Lower ⇒ acknowledged data is gone; stop and restore or re-seed. Higher is
   legal: records of the failed batch that did reach the device.
3. Where a replica exists, promote it and re-seed this node instead of continuing on it.
4. Only an unmount and mount, a reboot, or a system-wide cache drop removes the dependence on
   what the kernel agreed to release.

## Gates before you open the PR

`cargo test` (and `--features fuzzing`), `cargo clippy --all-targets -- -D warnings` (both, and
once with `--features inject_no_cache_drop`), `cargo fmt --check`, MSRV 1.85 check,
`cargo bench --no-run`, the three existing strace scripts and P3, `scripts/m8/fsync-fault.sh`,
P1 (50 runs), `scripts/lazyfs-gate.sh all` and `scripts/lazyfs-torn.sh run` if LazyFS builds for
you (say so if it does not), `cargo test -p open-wal-replica`, `-p open-wal-replica-harness`, the
fuzz smoke ×4, `shellcheck` and `actionlint` on what you added.

**Fuzz clock (proposed; the designer confirms):** all four targets carry over. No classifier,
decoder or write-path change; recovery gains one advisory syscall before its reads. Do not edit
`fuzz-gate.yml`.

## PR

One PR against `main`. In the description: the rule, the diff summary, the P1 verdict table for
both builds with the observed numbers, the 50-run counts, the P3 output, the mutation table with
the observed failure message per row, the cost numbers, P2's state, what was not run, and "not
claimed" (the section "The limit that remains"). Reference D1 and D3. Then stop: the designer
reviews, the owner merges.

## Guardrails

- Never weaken a test to make it pass. No existing test is edited.
- Do not add a sync, a rewrite of recovered records, `O_DIRECT`, `mincore`, `cachestat` or a
  marker file. If you think one is needed, say so in the PR and build what is specified.
- F3 (`UNDECIDED(F3:TornMidLog)`) is not part of this change; its pin and manifest entry stay.
- Do not edit the "Project status" section of root `CLAUDE.md`.
- If the spec or this file contradicts the code, stop and report; do not pick an interpretation.
- No model identifiers in commits, code or the PR.

---

## Decisions to confirm (designer)

1. **No sync before the drop.** One `fdatasync` per segment stays the rule. The alternative
   (sync, drop, read) reads device content for pages dirty at `open` too, costs a second sync per
   segment and needs K2 / N4 edited.
2. **Tolerated errnos: exactly `ENOSYS` and `EOPNOTSUPP`; anything else is `Io` from `open`.**
   The alternative is to ignore every error because the call is advisory. A stricter rule can
   make `open` fail on a file system that answers something unexpected; none was found (ext4,
   XFS, Btrfs, tmpfs, FUSE, procfs, sysfs all returned 0).
3. **A Cargo feature `inject_no_cache_drop`** as the negative control, as `inject_no_dir_fsync`.
4. **P1 on a loop device over a full tmpfs is the per-PR behavioural gate**; the dm-flakey run
   (P2) is the nightly, informational one, because nobody has run it. P1 was measured on kernel
   6.18 only; P1b's feature-build outcome is allowed two values for that reason.
5. **`INCONCLUSIVE` is red in the per-PR job** after three attempts.
6. **`open` does not verify the drop.** `cachestat(2)` (Linux 6.5 and later; rustix does not
   expose it) or `mincore` could count the pages still cached and let `open` fail or retry. Not
   in this kickoff.
7. **macOS: nothing.**
8. **Fuzz clock: all four targets carry over.**
9. **The highest file is advised twice** (once per open site). Opening it once and passing the
   descriptor along would change `recover_all`'s shape for no gain.
10. **Wording: "mitigated, best effort", never "fixed".**
11. **(new, pass 3) Decisions 1 and 6 are one decision.** Without a sync before the drop, pages
    that are legitimately dirty at `open` stay cached, so "pages still resident after the drop"
    is normal and `open` can never check that the drop worked. With `fdatasync`, then drop,
    then read, nothing should be resident afterwards unless a page is mapped or pinned, and a
    `mincore` / `cachestat` check becomes meaningful (fail `open`, or report it). The mapped
    case is not theoretical: P1m shows the mitigation removed entirely by one `mmap` in another
    process. The kickoff as written builds "drop, read, no check"; confirm that, or ask for the
    other order (a second sync per segment, K2 / N4 edited, a new contract).
12. **(new, pass 3) `EPERM` (or any unlisted errno) from a sandbox fails `open`.** Keep it
    strict (the precedent: the parent fsync tolerated nothing until `EINVAL` was shown on a real
    file system), or tolerate every errno of an advisory call. No file system tried returns one.
13. **(new, pass 3) F3 before or after this.** With the drop, the §12 reopen after a failed
    multi-block commit can end in `TornMidLog` with no way out (the opt-in recovery mode of F3
    is not built). Merge this first and accept that, or land the F3 mode first.

## Evidence (drafting agent, 2026-12-25, sandbox: kernel 6.18.44, x86_64, root, no device-mapper)

All under `/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad/f1/`
(a scratch directory; it does not survive the session):

- `prototype.diff`: the helper and the two call sites against `f190a8a`, with three environment
  switches that exist only to imitate mutants (not for the real change).
- `probe/`: a small binary on the WAL's public API (the modes used above).
- `f1d.sh` (cases a and b), `f1e.sh` and `f1f.sh` (case c), `t1.py` and `t2.py` (the kernel
  behaviour without the WAL: second `fdatasync` returns 0, a new descriptor's `fdatasync` returns
  0, buffered read new data, `O_DIRECT` read zeros; the ext4 rewrite result), `cost.sh`.

Run there: P1a (13-record and 253-record variants) on ext4, 10 of 10 each way for the 253-record
variant; P1a's 13-record variant on XFS and Btrfs, once each way; P1b and P1c on ext4 with the
mutants "no drop", "no drop in the §8.4 check", "active segment only"; the strace injection of
four errnos; the suites named under "Scope".

Not run: P2 (no device-mapper); anything on macOS; `scripts/lazyfs-gate.sh` (the private mount
failed on a LazyFS configuration path and was not investigated); the harness suite; the fuzz
smoke; MSRV; clippy; P1 as the Rust test this file specifies (the runs used the probe binary and
shell scripts); P1c with a copy made by Rust code (the runs used `cp`); P1b and P1c on XFS and
Btrfs; a kernel other than 6.18.

**The scripts were later copied to `docs/research/f1/`.** They hard-code the scratch path, and
the source of the `probe` binary they call is not in that directory (its modes: `two` = cold
start, batch A, wait for a line on stdin, batch B, print the result; `one` = open, append one
1000-byte record, commit; `open` = open and print the report; `SEG` and `N1` from the
environment). Treat them as a description of what was run, not as something to execute.

## Critique pass 1 (the drafting agent against its own first draft and the code)

Blockers in the first draft:

1. **The drop was placed in `recover_all` only.** `discard_incomplete_highest` reads the highest
   file's header first, through the cache. After a failed `segment::create` sync the cached
   header is valid, the §8.4 check keeps the file, and `recover_all` then drops and reads zeros:
   `BadSegmentHeader`, a fatal error for a state that is an incomplete create. Run: the first
   reopen fails, the second works. ⇒ both open sites; a mutation row; P1b.
2. **The behavioural test could not fire after a reopen.** Since kickoff N every recovering
   `open` writes the whole tail, so every block of the segment is already written and the tmpfs
   fault never triggers. The first attempt returned `Ok`. ⇒ cases a and b write through the
   cold-start handle only.
3. **A commit under the fault returned `Ok(18)` and lost data** (the loop driver's short-write
   rule), which a test would have read as "no F1 here". ⇒ page-aligned batch start, and V1.

Majors:

4. The first test design had one case with the batch at 16 KiB. A drop bounded to a first chunk
   passes it. ⇒ the batch sits past 256 KiB, and P3 pins the arguments.
5. "Buffered read differs from `O_DIRECT` read" was the planned proof that the F1 state exists.
   On Btrfs the two were equal while the state was there. ⇒ the feature build's
   `VIOLATION(F1)` is the proof; the comparison is informational.
6. No row could tell "active segment only" from the rule: with all segments failed, the mutant
   also fails loudly (the highest file is discarded and the next one becomes active). ⇒ P1c
   copies the highest segment before the fault and only segment 1 under it.
7. The negative control was an environment variable in the prototype. Recovery must not read the
   environment. ⇒ a Cargo feature.
8. The dm-flakey test was first written as the gate. Nobody can run it before CI, and
   `error_writes` can abort the journal. ⇒ P2 is informational, with a named replacement.
9. An earlier roll run reported `Corruption` and `TruncatedAt` at offset 65536. Cause: the
   script reused the name of the variable that carried the segment size, so the reopen ran with
   a 1 MiB configuration. Those lines were discarded and the case re-run; the numbers above are
   from the corrected script.

Checked and left as it is: `sync_recovered_log`'s new descriptors (no read, no call); the F2
verify read now reads the device, and "always zero" stays; `tests/reader_at_no_prefix_scan.rs`
counts read syscalls, not device reads, and passes; `recover_segment` called directly by unit
tests and the `fuzzing` accessor has no drop and needs none.

## Critique pass 2 (the same agent, re-reading the written draft against the code and the runs)

Majors, all fixed above:

10. **Four mutation rows named a test that cannot fail.** With a single-segment log the §8.4
    site alone drops the whole file, so "call only in `discard_incomplete_highest`" and
    "`recover_all` skips the active segment" pass P1a; "call after the header read in
    `recover_all`" passes every behavioural case; "call after `recover_segment`" passes P1a and
    fails P1c. ⇒ rows rewritten per site, with the strace-only rows marked.
11. **P1b's negative control depends on the kernel.** The acknowledged commits are lost in the
    feature build only because ext4 6.18 does not store a later rewrite of the failed page. On a
    kernel that stores it, the open-time zeroing rewrites the header's page and the feature build
    loses nothing; "feature build must print `VIOLATION`" would then turn the job red for no
    defect. ⇒ `aside` is P1b's observable, and `MASKED` is an accepted feature-build outcome.
12. The top table showed one commit after the reopen for the 253-record run; the run made two.
    ⇒ table corrected, and P1a's one-commit numbers marked as derived.
13. "No `sync` and no `O_DIRECT` read between the failure and the reopen" was wrong on both
    counts (neither evicts a clean page) and contradicted the informational `O_DIRECT`
    comparison. ⇒ reworded.
14. The strace filter named `fadvise64_64`, which is not a syscall name on the CI architectures,
    and did not trace `close`, without which reused descriptor numbers cannot be paired. ⇒ fixed.

Still open after both passes (nothing in the draft can settle them):

- Whether P1 behaves on a hosted runner's kernel as it did on 6.18 (the first CI run decides).
- Whether `flakey_fault error_writes` leaves ext4 usable for the reopen (P2's first run decides).
- Whether `power_pull_workload`'s panic message on a failed `open` shows the errno clearly enough
  for P3 rule 8 (it prints the `Debug` form of the error; check, and add nothing to the workload
  unless needed).

## Critique pass 3 (independent reviewer, 2026-12-25; own worktrees of `f190a8a`, own probe and scripts, kernel 6.18.44, root)

No blocker. `main` has since moved to `1e197db`; `src/wal.rs`, `src/segment.rs`, `src/recovery.rs`
and `Cargo.toml` are unchanged from `f190a8a` (only test binaries under `src/bin/` differ), so
the runs below still describe `main`. The defect and the mitigation both reproduce:

- **P1a** (253 + 6 records, two commits after the reopen), ext4: `main` 259 / 260 / 261 then 253
  after eviction, 14 runs of 14; prototype 253 / 254 / 255 then 255, 14 of 14. XFS and Btrfs:
  the same numbers, once each way.
- **P1b**, ext4: `main` 61, `Ok(62)`, `Ok(63)`, then 61 with `…062.wal.discarded` (6 of 6);
  prototype ends at 63 (6 of 6).
- **P1c**, ext4: `main` `FsyncFailed`, then `Ok(67)` and `Ok(68)`, then `BadSegmentHeader`;
  prototype `FsyncFailed`, `BadSegmentHeader`, `BadSegmentHeader`.
- The two kernel scripts (`t1.py`, `t2.py`) give what the draft says, including the ext4 rewrite
  that returns 0 and is not on the device.
- On the prototype: `cargo test` (0 failed), the three strace scripts, `scripts/m8/fsync-fault.sh`,
  `scripts/lazyfs-gate.sh run` (7 + 4 + 4, which the draft had not run) and
  `scripts/lazyfs-torn.sh run` (12 of 12).
- **The drop does not make the LazyFS gates vacuous.** With the call present and the step-5 sync
  removed, `zeroed_tail_survives_power_loss` fails and K1a to K1d fail with their usual messages
  (12 against 18, `ContiguityViolation`, 24 against 30, `BadSegmentHeader`). The call is not
  forwarded to a FUSE daemon.

Majors, all folded in above:

15. **P1c's "the open under the fault must be `FsyncFailed`" is a race on the fixed build.**
    If write-back fails before `open`, the drop works and the result is `BadSegmentHeader`. ⇒
    both accepted for the fixed build.
16. **The fault damages the file system if it lasts.** 45 s under the fault ⇒ ext4 read-only and
    an unreadable directory. ⇒ `sync` right before the fault, the test switches the fault itself,
    `INCONCLUSIVE(fs-damaged)`.
17. **No size on the tmpfs.** ⇒ `size=` required.
18. **No row or rule for an error swallowed at one site only.** Injection on every call fails at
    the §8.4 site and never reaches `recover_all`. ⇒ the `when=2` run and two rows.
19. **The mapped-page limit was a sentence; it is the whole mitigation.** One `mmap` in another
    process and the prototype equals `main`. ⇒ P1m, the wording in the limits, decision 11.
20. **Cost was measured on large segments only.** 509 small segments: a warm reopen goes from
    about 23 ms to about 90 ms. ⇒ rows added.

Smaller, folded in: P1a's verdict must not use `tail_state` (differs by file system in the
feature build); the stale `FsyncFailed` at the first `open` after a background write-back
failure; the 4.17 floor for the error report to a new description; media read errors now
surface at `open`; the F3 consequence stated as a decision; one mutation row can also fail P1c;
the evidence scripts are not runnable as checked in.

Checked and left as it is:

- No sync before the drop is safe for F1 itself: dirty pages at the reopen, with the fault
  present, end in `FsyncFailed` on both builds (run). What the other order would add is
  verifiability (decision 11), not safety.
- The errno policy: no file system available here returns an error (list under "Errors from
  the call").
- The negative-control feature follows `inject_no_dir_fsync` exactly (an empty feature, not in
  `default`, no workflow uses `--all-features`, no docs.rs `all-features`). Build the two
  variants into separate target directories or copy the binaries, so a script can never run the
  wrong one.
- The replica's `open_seeded` opens the log through `Wal::options()` and compares
  `durable_lsn` with the seed: a lower recovered value only sets the directory aside more often.

Not verified by pass 3: anything on a hosted runner or a kernel other than 6.18; P2; macOS; P1
and P3 as the Rust test and the script this file specifies (the runs used a probe binary, shell
scripts and `strace` by hand); the fuzz smoke, MSRV, clippy and both replica suites on the
prototype; the five large-segment cost rows; that P1b's `MASKED` outcome exists on any kernel;
the F3 consequence (reasoned, not run); what a seccomp profile other than Docker's default
returns.


## Designer rulings (2026-12-25)

All thirteen "decisions to confirm" are settled as the kickoff is written:

- 1 to 10: confirmed as drafted.
- 11: no sync before the drop and no verification of the drop. The mapped-page case is a documented limit (no supported use maps a segment).
- 12: strict. Only `ENOSYS` and `EOPNOTSUPP` are tolerated; any other errno fails `open` with `Io`. The error text must name `posix_fadvise` so an operator in a restrictive sandbox can tell what failed.
- 13: F1 merges before the F3 recovery mode. The same-boot reopen that ends in `TornMidLog` after a failed multi-block commit is accepted: it is loud, and the success it replaces was the defect. State it in the spec's limits.

Base: `origin/main` at `1e197db` or later. Branch: `claude/wal-f1-cache-drop`.
