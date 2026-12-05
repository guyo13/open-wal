# Prior art: etcd's sector heuristic (F3), lock files (F9), incomplete newest segment (F10)

Read on 2026-12-05 by a research agent from shallow clones at HEAD (etcd `ba12fad`,
bbolt `17875a2`, leveldb `2946558`, rocksdb `2cf19e0`, pebble `e09f2be`, lmdb `ba47717`,
postgres `91d71a7`, kafka `da765e4`, raft-wal `8f01f25`, tidwall/wal `4b09f95`,
nats-server `e3ade0a`, redis `ff28c55`, tigerbeetle `b595841`). **Not re-verified by the
designer. Nothing executed.** etcd issue and PR text came from the search API only.

## 1. etcd torn-entry heuristic

- `server/storage/wal/decoder.go`: `const minSectorSize = 512`, with no comment.
- The rationale is on the writer side, `encoder.go`: `const walPageBytes = 8 * minSectorSize`,
  "It should be a multiple of the minimum sector size so that WAL can safely distinguish
  between torn writes and ordinary data corruption." Records are flushed through
  `ioutil.NewPageWriter(w, walPageBytes, pageOffset)` in 4096-byte pages.
- `isTornEntry` runs only on the last file and only after a CRC or unmarshal failure. It
  splits the failed record into chunks aligned to the absolute file offset
  (`chunkLen := int(minSectorSize - (fileOff % minSectorSize))`) and reports torn if any
  chunk is all zero. It relies on preallocated space reading as zeros.
- Nothing in the code mentions 4K-native drives.
- Origin: commit `774030e1b` "wal: repair torn writes" (PR #5250, 2016); the page writer
  came later (`28277b5a6`, "Forces torn writes to only happen on sector boundaries").
- Issues: #6515 (closed) "wal: can't repair with subsequent zero entries in sector";
  #22709 (open, 2026-11-06) "ReadAll's ZeroToEnd is not fsynced, so a second crash can
  resurrect torn-write residue", fix PR #22712 open. The second is open-wal's F2(b).
- A torn verdict fixes nothing in place: write-mode `ReadAll` accepts only `io.EOF`, the
  caller must run `Repair`, which copies the file to `<name>.broken` first.

## 2. Lock files

| System | Lock | Detects the lock file being replaced? |
|---|---|---|
| LevelDB, RocksDB, Pebble | `fcntl(F_SETLK)` on a dedicated `LOCK` file, plus an in-process name set | No |
| Kafka | `FileChannel.tryLock` on `.lock` | No |
| LMDB | `fcntl(F_SETLK)` on `lock.mdb`; docs say no remote filesystems | No |
| etcd WAL | `F_OFD_SETLK` (fallback `flock`) on the WAL segment files themselves | n/a: the lock target is the data |
| bbolt, TigerBeetle | `flock` on the data file | n/a: same |
| Redis cluster | `flock` on `nodes.conf`, updated in place | n/a: same |
| SQLite | (lock calls not read) `fileHasMoved` compares `st_ino` of the path with the open file | Yes, logs only |
| PostgreSQL | `postmaster.pid` created `O_EXCL` + shared-memory liveness; `RecheckDataDirLockFile` once a minute | Yes, immediate shutdown |

Nobody surveyed locks the directory file descriptor.

## 3. Incomplete newest segment at open

| System | What it does |
|---|---|
| etcd | Segment is created as `0.tmp` / `1.tmp`, filled, synced, renamed, directory fsynced. Leftover `.tmp` skipped by name. |
| PostgreSQL | `xlogtemp.<pid>`, zero-filled, `durable_rename`. Recovery removes temp files by name. |
| Kafka | Truncates a corrupt segment to its last valid offset; later segments renamed to `.deleted`, removed asynchronously. |
| LevelDB, Pebble | No per-file header, so the state does not exist. |
| hashicorp/raft-wal | A metadata database lists the segments; unlisted files are deleted by ID. |

No system found unlinks a visibly named segment after looking only at its first bytes.
Deletion is driven by a name or by metadata. Safety nets: a temporary name until the
header is durable, or a kept copy (`.broken`, `.deleted`) before a destructive repair.

Not verified: the #5250 diff, RocksDB's empty-WAL path, SQLite's lock calls, tidwall/wal
and NATS content checks.
