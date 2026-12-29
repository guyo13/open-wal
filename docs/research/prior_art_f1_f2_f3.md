# Prior art for audit findings F1, F2, F3 and the directory-fsync `EINVAL` rule

Date: 2026-12-04. Source: shallow clones of each project's default branch, read by three research
agents; the designer spot-checked the citations marked ✔. Nothing in the other projects was
executed. Reference pages, including the body of the Rebello paper, were fetched later the same
day (section "Reference pages" at the end).

Commits read: etcd `ba12fad`, RocksDB `3d85999`, PostgreSQL `f4849f2`, Pebble `e09f2be`,
TigerBeetle `625e533`, SQLite `2cb96ee`, Kafka `d9dac44`, Redis `ff28c55`, LevelDB `2946558`,
raft-engine `32b68d3`, hashicorp/raft-wal `8f01f25`, LMDB `ba47717`.

The findings themselves are in `crash_consistency_audit.md`.

## F1: reopen after a failed sync

Options: A document only; B rewrite recovered data at open, then sync; C read with `O_DIRECT`;
D a durable marker; E (designer's idea, no precedent found) sync, drop the page cache for the
segment files, then read.

| System | On sync failure | At the next start | Option |
|---|---|---|---|
| PostgreSQL | PANIC for WAL (`src/backend/access/transam/xlog.c:9941-9952`) | `SyncDataDirectory()` after a crash, errors not fatal (`fd.c:3581-3587`); WAL read buffered | A for the WAL; data files are rewritten by replay (`fd.c:3589-3590`) |
| RocksDB | background error, writes stop (`db/db_impl/db_impl.cc:2725-2739`) | default: replayed WAL is written to a new SST, new WAL created (`db_impl_open.cc:1943-1952`); skipped with `avoid_flush_during_recovery` | B by copy to a new file |
| LevelDB | all later writes fail (`db/db_impl.cc:1248-1252`) | replayed log written to a new table (`db_impl.cc:493-498`) | B by copy |
| Pebble | fatal (`db.go:837-840`) | flushes replayed memtables, new log (`open.go:448-456`) | B by copy |
| etcd | server `Fatal` (`server/etcdserver/raft.go:256-257`) | buffered read; valid records trusted | A |
| SQLite (WAL) | error returned before the index header moves (`src/wal.c:4329-4332`) | nothing found | A |
| Redis AOF (`always`) | `exit(1)` (`src/aof.c:1646-1654`) | nothing found | A |
| Kafka | log directory offline until restart | CRC re-validation above the recovery point, through the page cache (`LogLoader.java:456-490`) | A for F1 |
| raft-engine, raft-wal, bbolt | panic / error returned | nothing found | A |
| TigerBeetle | `@panic("fsync failure")` (`src/storage.zig:497`) | `O_DIRECT` required (`src/stdx/io/linux.zig:1536-1545`); fsync at open before any read (`:1649-1653` ✔) | C |
| LMDB | writes the old meta page back (`mdb.c:4981-4997`) | not needed (ordering) | structural |

Stated intent in the repositories:
- PostgreSQL, `fd.c:3972-3981`: "A later attempt to fsync again might falsely report success."
- Pebble, `vfs/disk_full.go:426-433`: "NOT safe to retry the Sync. See the PostgreSQL 'fsyncgate'
  discussion."
- TigerBeetle, `docs/ARCHITECTURE.md:697-700` ✔: "the kernel page cache is a dangerous way to
  recover the journal, even when restarting from an fsync() failure panic." The only in-repo
  statement of F1 itself.
- No surveyed system writes a durable "sync failed" marker.

What this says about the options:
- **A** is what every buffered log does for its own log. PostgreSQL leaves the WAL-side hole open.
- **B** has precedent only as copy-forward into a new file (the LSM engines). In-place B has none.
  Measured here (ext4, kernel 6.18): rewriting identical bytes does re-dirty the pages (`Dirty`
  124 kB → 65,632 kB for 64 MiB), so the following sync does real work. Pitfalls:
  1. It rewrites acknowledged records in place at every open; a crash in the rewrite can tear data
     that was durable. SQLite gates the same assumption behind `SQLITE_IOCAP_POWERSAFE_OVERWRITE`.
  2. A split batch's failed sync can cover a sealed segment; rewriting it conflicts with D12.
  3. Up to a segment of writes per open.
- **C** needs aligned buffers and fails on file systems without direct I/O (tmpfs, LazyFS).
- **E** is not tested and has no precedent: after the open-time sync, `posix_fadvise(DONTNEED)` on
  each segment, then read. It drops only clean pages and is advisory.
  **Update (kickoff P, 2026-12-25, PR #76): E is now tested and is what the WAL does**, in the form
  "drop, then read; no sync before the drop" (spec §8.1 step 1a). On ext4, XFS and Btrfs (kernel
  6.18) it turned each reproduced F1 case from a loss into the correct report; with the segment
  mapped by another process it changes nothing. See spec §12 for the limits.
- **B does not work in place on ext4, kernel 6.18** (measured for kickoff P): after a failed write
  into a preallocated (unwritten) extent, a later successful `pwrite` + `fdatasync` of the same
  cached page on a healthy device returns 0 and an `O_DIRECT` read still returns zeros (the extent
  stays unwritten). With `POSIX_FADV_DONTNEED` between the failure and the rewrite, the rewrite
  persists.

## F2: stale records beyond the tail

| System | Layout | What rejects a stale, CRC-valid record | Erase at open |
|---|---|---|---|
| etcd | preallocated zeros, zero record = end | chained CRC, plus the erase | **unconditional** on every write-mode open (`server/storage/wal/wal.go:562-573` ✔) |
| RocksDB | optional recycling | log number in the record header (`db/log_format.h:32-36`) | never |
| Pebble | preallocate and recycle | log number (`record/record.go:71-85`) | not seen |
| PostgreSQL | zero-filled or recycled segments | `xl_prev` and `xlp_pageaddr` (`xlogreader.c:1276-1289`, `1422-1437`) | rest of the last page only |
| SQLite | WAL reused from the start | salt and cumulative checksum (`wal.c:1047`) | never |
| Kafka | optional preallocate | file truncated at the first invalid batch (`LogSegment.java:514-522`) | on unclean shutdown |
| TigerBeetle | fixed ring | hash chain, redundant headers | per-slot repair |
| raft-engine | recycling | checksum XORed with a file signature | truncate at the first bad batch |
| raft-wal | preallocated | commit frame CRC over the batch | cursor reset to the last commit |

etcd has the same layout as open-wal and names the same failure in its comment ✔: "this zero
record may be followed by non-zero records from a torn write … Since the records were never fully
synced to disk in the first place, it's safe to zero them out". Its erase is `Truncate` then
`Preallocate` (`client/pkg/fileutil/fileutil.go:101-120` ✔): no zeros written, nothing read, no
fsync inside that function.

- No surveyed system treats "zero header followed by valid records" as fatal.
- No surveyed system reads the remainder and zeroes only if it is not zero.
- Log numbers and file signatures guard against a recycled file, not against the same file's own
  earlier batch. Only chaining (etcd, SQLite, PostgreSQL, TigerBeetle) covers that, and it is a
  format change.

## F3: an invalid record followed by valid ones

| Behaviour | Systems |
|---|---|
| Fatal, strict | RocksDB `kTolerateCorruptedTailRecords` / `kAbsoluteConsistency`; raft-engine `AbsoluteConsistency`; etcd for non-zero corruption |
| Stop there, drop what follows silently | SQLite (`wal.c:1548-1549`); Kafka (also deletes later segments, `LogLoader.java:478-484`); raft-engine default (last file); RocksDB default `kPointInTimeRecovery`; raft-wal; PostgreSQL (confirmed 2026-12-29: `xlogrecovery.c` `ReadRecord()` returns NULL on any invalid record, which ends replay) |
| Heuristic | etcd `isTornEntry` (`decoder.go:170-200` ✔): any all-zero 512-byte sector inside the failed record ⇒ torn; then an explicit `Repair` truncates |
| Promise in the format | Pebble: every chunk carries the synced offset at the time it was written; a later valid chunk whose promise exceeds the invalid offset proves corruption, otherwise it is a tail (`record/record.go:87-97` ✔, `452-585`) |
| Batch commit frame | raft-wal, SQLite commit frames |
| Ask the other replicas | TigerBeetle, when it cannot tell torn from corrupt (`journal.zig:1405-1424`) |

RocksDB states the ambiguity ✔ (`db/db_impl/db_impl_open.cc:109-125`): the strict mode "must fail
upon encountering any such corrupt record, as it cannot differentiate between this and a real
corruption, which would cause committed updates to be truncated".

- Strictness has precedent, always paired with a way out: a recovery-mode option (RocksDB,
  raft-engine) or a repair call (etcd). open-wal has neither.
- The etcd heuristic needs no format change and would turn the F3 state into a truncation. It also
  truncates acknowledged data when a fault zeroes a whole sector of it.
- Pebble's promise fits open-wal's existing forward scan (the scan already finds the later valid
  record). It is a format change. Its limit: corruption inside the last synced batch still reads as
  a tail.
- No side-file watermark is used anywhere to separate torn from corrupt.

## Directory fsync errors

| System | Tolerated errno on a directory fsync | Applies to |
|---|---|---|
| PostgreSQL | `EBADF`, `EINVAL` (`src/backend/storage/file/fd.c:3884-3891` ✔) | every directory fsync |
| Redis | `EBADF`, `EINVAL` (`src/util.c:1289-1323`) | every directory fsync |
| Pebble | `EINVAL`, AIX build only (`vfs/default_aix.go:56-87`) | every directory fsync |
| SQLite | every error in `unixSync` (`src/os_unix.c:3938-3953`) | directory sync after create |
| Lucene | every `IOException` for a directory | every directory fsync |
| etcd, RocksDB, LevelDB, WiredTiger, TigerBeetle, raft-engine, Kafka, sled | none | |

Observed on kernel 6.18 as root (open `O_RDONLY|O_DIRECTORY`, then `fsync`):
- success: tmpfs, ext4 read-write, ext4 remounted read-only, overlayfs (merged and lower-only);
- `EINVAL`: `/proc`, `/sys`, squashfs, erofs.
- Not tested: NFS, CIFS, 9p, virtiofs, FUSE, vfat.

Kickoff L's rule (parent directory only, exactly `EINVAL`) is narrower than every tolerant system
above.

## Reference pages (fetched 2026-12-04)

- **Rebello et al., "Can Applications Recover from fsync Failures?", USENIX ATC '20** (paper
  body read):
  - §3.3.4, Table 1: ext4 (both journal modes), XFS and Btrfs all mark the page clean after a
    failed fsync. On ext4 and XFS "the page contains the latest write"; Btrfs "reverts the
    in-memory state to be consistent with what is on disk".
  - §3.3.2: "if the failed blocks remain in the page cache, applications can read those blocks";
    once evicted, a read returns the old on-disk content.
  - LevelDB (§4): after a failed log fsync and a restart with the cache kept, "since the log entry
    is in the page cache, LevelDB includes it" (their "FalseFailure"). With the cache evicted the
    CRC rejects the entry. This is F1, observed on ext4-ordered and XFS.
  - Lesson #8: "Applications that depend on the page cache for faster recovery are susceptible to
    FalseFailures … Applications should read the on-disk content of files when performing
    recovery." That is option C or E; the paper names no mechanism.
  - Consequences for open-wal: on ext4 and XFS the same-boot reopen reads the failed batch whole,
    so the F1 state is "records reported durable that are not on disk". The mixed-page shape needs
    partial eviction first. On Btrfs the reopen reads the on-disk state and F1 does not arise.
- **PostgreSQL wiki, "Fsync Errors"**:
  - PostgreSQL 12 PANICs on fsync failure, backpatched to 9.4.
  - Linux ≥ 4.16: "you still only get the error once (so retrying fsync() is not OK) … buffers
    are still thrown away (either immediately or on memory pressure, depending on choice of fs)
    so you might read back an older version of the page than you most recently wrote".
  - So after F1 a restart can read the new content, the old content, or a mix of pages. The mix
    is the F2 / F3 shape.
  - FreeBSD keeps the buffers dirty; macOS, NetBSD and OpenBSD invalidate them.
- **LWN 752063** ("PostgreSQL's fsync() surprise"): the kernel reports the error once and marks
  the affected pages clean.
- **`fsync(2)` (man7.org)**: "`EROFS`, `EINVAL`: fd is bound to a special file (e.g., a pipe,
  FIFO, or socket) which does not support synchronization." Directories on file systems without
  a directory fsync are not mentioned; the `EINVAL` on squashfs / erofs is from the local run.
