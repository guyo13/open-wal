# F3: an opt-in recovery mode for a torn, unacknowledged batch (design proposal)

Date: 2026-12-25. Written by a research agent for the designer. `src/` read at `origin/main`
`f190a8a`. Nothing in the repository was changed except this file.

**Revised 2026-12-25 by an independent critic** (section 11 lists what was found, run and left
open; text changed by the critique is marked "(critique)"). The designer has accepted the
three-part shape and split it into two build contracts: `docs/kickoff_q1_wal_acknowledged_floor.md`
(Part A) and `docs/kickoff_q2_wal_batch_index_and_salvage.md` (Parts B and C, merged only after
the owner confirms the format extension). Where this file and a kickoff differ, the kickoff wins.

Status words:
- **run**: executed in this session, in a scratch worktree (prototype, section 6).
- **read**: read from source at the commit named; not executed.
- **reasoned**: derived, not executed.

## 0. Summary

**The finding.** A batch that was never acknowledged can persist with a middle block missing.
Recovery then finds an invalid record followed by valid ones and fails with `TornMidLog`. The
bytes of that state are the same as the bytes of a corrupted acknowledged record, so recovery
cannot tell them apart. The owner's decision: stay strict by default, add an opt-in mode.

**Recommendation, in one paragraph.** Add a small piece of information to each record and two
open-time options:

1. **A batch index in every record** (the two reserved header bytes, already covered by the
   CRC and already ignored by every decoder in the tree). It lets recovery prove one of two
   things about a `TornMidLog` state: either a record written by a *later* write follows the
   damage (so the damaged record had been synced: real corruption), or everything after the
   damage belongs to the *last write* to the segment (the only write that can be
   unacknowledged).
2. **`acknowledged_floor(lsn)`**: the caller states the highest LSN it knows was
   acknowledged. `open` refuses, before writing anything, to return a log that ends below it.
3. **`salvage(Salvage { segment, offset, acknowledged_floor })`**: a one-shot repair of one
   diagnosed `TornMidLog`, named by the coordinates the strict `open` returned. It is accepted
   only when the batch index proves the damage is confined to the last write, and only when
   the result stays at or above the floor. It copies the bytes it is about to erase to a file,
   makes that file durable, then cuts, zeroes to the end of the segment, and reports a new
   `TailState::Salvaged`.

The default `open` classifies every state exactly as it does today.

**What the mode can still lose.** The records of the last write to the active segment, from
the damage on, when that write had in fact been acknowledged and was damaged later. No format
without a second sync per commit can exclude that (section 5, option c1). The floor is the
only defence, and it is the caller's knowledge, not the WAL's.

**Two things found on the way that are not F3** (section 2.3, run):
- Today's default already truncates acknowledged data, without failing, when a zeroed region
  is longer than the scan bound or starts on a record boundary. Strictness today depends on
  `max_record_size`.
- The two reserved header bytes are specified as "MUST be 0" and no decoder checks them.

## 1. What to read first

- `CLAUDE.md` (D1 to D12), `docs/wal_design_v7.md` §4, §5.3, §8.2, §8.2.1.
- `docs/research/crash_consistency_audit.md` (F3), `docs/research/torn_write_reachability.md`.
- `docs/research/prior_art_f1_f2_f3.md` and `prior_art_f9_f10_sector.md`: the earlier survey.
  Section 3 below adds what each system's non-default mode does, loses and reports.

## 2. The problem, stated exactly

### 2.1 The state

Active segment. Recovery scans a dense run, reaches an invalid record at offset X where it
expected LSN `e`, and the bounded forward scan (`recovery.rs`, `forward_scan_finds_valid`)
finds a CRC-valid record with `lsn >= e` at an 8-aligned offset within `max_record_size + 28`
bytes. Result: `WalError::TornMidLog { segment, offset: X }`. `open` has written nothing
(run: the segment is byte-identical before and after the failed `open`).

Two histories produce these bytes:

- **H1, corruption.** Record `e` was synced and acknowledged, and was damaged later (bit rot,
  a lost or misdirected write, a zeroed block).
- **H2, torn last write.** Records `e..` were written by one `pwrite` whose `fdatasync` never
  returned. The device or file system persisted a later part of that write and not an earlier
  part. Reproduced on LazyFS from the WAL's own writes
  (`scripts/lazyfs-torn.sh case op-f3-middle-block-lost`, re-run here: `TornMidLog { segment:
  1, offset: 3136 }`, 3 acknowledged, 13 appended).

Other histories that give the same bytes (reasoned, not run):
- **H3, a copy taken while the writer runs.** A sequential copy reads offsets below some `c`
  before a commit's write and offsets above it after. If `c` falls inside the first 20 bytes
  of the first record of that write, the copy holds a partly non-zero header followed by valid
  records. (If `c` is past those 20 bytes the header is all zero and the state is F2's
  `StaleBytesCleared`.)
- **H4, after audit F1.** A failed `fdatasync`, a reboot before the pages reach the disk in
  full. This is H2 with a reported error.

### 2.2 Why the current format cannot decide

A record carries its CRC, length, LSN and type. Nothing in it says which write it belonged to
or what had been synced when it was written. H1 and H2 differ only in whether a sync covering
record `e` completed, and no byte on disk records that.

### 2.3 What "strict" means today (run, `tests/f3_default_limits.rs` in the prototype)

A log of 8 commits of 5 records (40 acknowledged, 500-byte payloads, 64 KiB segment). A zeroed
range inside acknowledged data, then a default `open`:

| Damage | `max_record_size` | Default `open` today | Acknowledged records erased |
|---|---|---|---|
| (a) records 6 to 12 zeroed exactly (the hole starts on a record boundary) | 512 | `Ok`, `durable_lsn = 5`, `StaleBytesCleared` | 35 |
| (b) one 4096-byte block zeroed (the hole starts inside a record) | 512 (scan bound 540) | `Ok`, `durable_lsn = 7`, `TruncatedAt` | 33 |
| (c) the same block | 8192 | `Err(TornMidLog)` | 0 |

So the default is fatal only when a valid record lies within `max_record_size + 28` bytes of
the damage and the damage does not begin with 20 zero bytes. Cases (a) and (b) are the limits
the spec already states for `StaleBytesCleared` (§8.2.1) and implies for the torn-tail rule;
the table shows their size. Case (b) reports `TruncatedAt`, which is also what an ordinary
torn tail reports.

This matters for the design in two ways. The salvage mode is not the first path that can
remove acknowledged data, so its rules should be at least as careful as the default's. And the
mechanism that detects such a loss (a floor the caller supplies) is useful on every path.

## 3. Prior art

Read from shallow clones at these commits (the same clones as the earlier survey): RocksDB
`3d85999`, LevelDB `2946558`, Pebble `e09f2be`, etcd `ba12fad`, PostgreSQL `f4849f2`, SQLite
`2cb96ee`, Kafka `d9dac44`, TigerBeetle `625e533`, bbolt `69daca4`, raft-engine `32b68d3`.
Nothing was executed. Reach list at the end of this section.

### 3.1 Per system: the non-default mode, what it can lose, how it reports

**RocksDB** (`include/rocksdb/options.h:420-457`, `db/log_reader.cc:65-68` and `238-335`,
`db/db_impl/db_impl_open.cc`):
- `kTolerateCorruptedTailRecords`: tolerates an incomplete last record and trailing zeros;
  any other corruption fails `Open`. The wiki page calls it "a heuristic mode, the system
  cannot differentiate between corruption at the tail of the log and incomplete write"
  (`raw.githubusercontent.com/wiki/facebook/rocksdb/WAL-Recovery-Modes.md`, fetched).
- `kAbsoluteConsistency`: any error fails, including an incomplete last record.
- `kPointInTimeRecovery` (**the default** since 6.6): replay stops at the first inconsistency
  and everything after it is dropped, in that WAL and in later WALs
  (`HandleNonOkStatusOrOldLogRecord`, `db_impl_open.cc:1764-1818`, sets
  `stop_replay_for_corruption`). Replay resumes only if a later WAL's first sequence number is
  exactly the next expected one (`MaybeReviseStopReplayForCorruption`, `:1662-1676`).
  - **Guard.** `MaybeHandleStopReplayForCorruptionForInconsistency` (`:1857-1905`) fails the
    open with `Corruption("... SST file contains data beyond the point of corruption ...")`
    when a column family's flushed files prove that data existed after the cut. This is a
    floor taken from other durable state.
  - **Report.** Log lines only (`"%s: dropping %d bytes; %s"`, `:1217`). No API field.
- `kSkipAnyCorruptedRecords`: every error is ignored and replay continues after it
  (`:1784-1787`). It produces holes. "Last ditch effort" in the header comment.
- **Recyclable record format** (`db/log_format.h:22-60`): record types 5 to 8 add a 4-byte log
  number to the header, so a record left from the file's previous life reads as `kOldRecord`
  and ends the log. It guards against a recycled file's old content, not against the same
  log's own earlier write. `db_impl_open.cc:109-125` turns recycling off under the two strict
  modes because the strict mode "cannot differentiate between this and a real corruption,
  which would cause committed updates to be truncated". That sentence is F3.
- `track_and_verify_wals` (`options.h:715-733`, experimental): each new WAL records its
  predecessor's last sequence number and size, to detect "a WAL hole". A lagging in-band
  witness, at file granularity.

**LevelDB** (`include/leveldb/options.h:53-60`, `db/db_impl.cc:388-420`,
`db/log_reader.cc:224-256`):
- Default `paranoid_checks = false`: a checksum mismatch drops the rest of the 32 KiB block
  and replay **continues with the next block**. Holes are possible. The reader still
  checksums "so that corruptions cause entire commits to be skipped" (`db_impl.cc:418-421`).
- `paranoid_checks = true`: the first corruption fails the open.
- Report: an info-log line, `"(ignoring error) %s: dropping %d bytes; %s"`.

**Pebble** (`record/record.go:87-97`, `452-584`; `record/log_writer.go:750-753`,
`1118-1139`; `recovery.go:545-572`):
- No recovery-mode option. The decision is in the format. Every chunk written in the "WAL
  sync" format carries `SyncOffset`: the file offset known to be synced when the chunk was
  written. On an invalid or zeroed chunk the reader **reads ahead to the end of the file**; a
  later valid chunk whose `SyncOffset` exceeds the invalid offset confirms corruption
  (`ErrInvalidChunk`, fatal). If none is found the invalid chunk is an unclean end
  (`ErrUnexpectedEOF`), tolerated on the newest WAL only (`strictWALTail`).
- The stated reason (`record.go:91-95`): "A promised synced offset is needed because cloud
  providers may write blocks out of order". That is H2, observed in production.
- Limit, by construction: damage inside the last synced batch has no later witness and reads
  as a tail.

**etcd** (`server/storage/wal/decoder.go:168-200`, `repair.go:32-106`,
`server/etcdserver/bootstrap.go:672-695`):
- A CRC failure on the last file is called torn if any 512-byte sector of the failed record
  is all zero (`isTornEntry`). The reader then returns `io.ErrUnexpectedEOF`.
- `wal.Repair` is a separate call. It copies the **whole** last file to `<name>.broken`,
  truncates the original at the last valid offset and fsyncs the original. The copy is not
  fsynced before the truncate (read: `io.Copy(bf, f)` then `f.Truncate`; the only fsync is on
  `f`).
- The server calls `Repair` by itself at bootstrap, once: "we can only repair
  ErrUnexpectedEOF and we never repair twice" (`bootstrap.go:684`).
- Loss: everything after the torn entry. Raft re-replicates it from the quorum.
- Report: log lines `"repairing"` / `"repaired"`, and the `.broken` file.

**PostgreSQL** (`src/backend/access/transam/xlogreader.c:1255-1293`, `1323`, `1357`, `1434`;
`xlogrecovery.c:3204-3275`, `4081-4094`; `xlog.c:6597-6618`;
`doc/src/sgml/ref/pg_resetwal.sgml:51-83`):
- No strict mode. In crash recovery every invalid record (bad length, bad CRC, wrong
  `xl_prev`, wrong page address or magic) is the end of WAL, logged at `LOG` level
  (`emode_for_corrupt_record`). Whatever follows is dropped.
- How it tells a stale record from a live one: each record's `xl_prev` must equal the address
  of the previous record ("This check guards against torn WAL pages where a stale but
  valid-looking WAL record starts on a sector boundary", `xlogreader.c:1276-1289`), and each
  page header carries its own address (`xlp_pageaddr`) so a recycled segment's old pages do
  not match. Neither tells a torn tail from corruption of acknowledged WAL.
- **Guard.** `minRecoveryPoint` in the control file is advanced when data pages newer than
  the WAL flush point reach disk. In archive recovery, WAL that ends before it is `FATAL:
  "WAL ends before consistent recovery point"` (`xlog.c:6597-6618`). A floor kept outside the
  WAL. In plain crash recovery that check is not applied.
- `pg_resetwal`: an offline tool that discards the WAL and writes a new starting point. It
  demands `-f` on a cluster that was not shut down cleanly. The page says "last resort" and
  "the database might contain inconsistent data ... immediately dump your data, run initdb,
  and restore".
- `wal_log_hints` (`doc/src/sgml/config.sgml:3645-3667`) is about full-page images for hint
  bits (needed by `pg_rewind`). It plays no part in telling the end of WAL from corruption.
  `pg_rewind` itself is PostgreSQL's answer to "a former primary is ahead of the new one",
  which is the replication question of section 5.5.

**SQLite, WAL mode** (`src/wal.c:60-68`, `91-97`, `1641`):
- A frame is valid only if its salts match the WAL header and its checksum continues the
  cumulative checksum of every earlier frame. Recovery stops at the first frame that fails.
  A transaction counts only up to its commit frame. The salts change at every checkpoint, so
  frames from before a restart of the WAL never validate.
- Loss: every frame after the first invalid one. Report: one `sqlite3_log` line,
  `"recovered %d frames from WAL file %s"`. No strict mode.

**Kafka** (`storage/.../log/LogLoader.java:456-490`, `LogSegment.java:482-528`):
- After an unclean shutdown every segment above the recovery point is re-validated. A segment
  is truncated at its first invalid batch, and **all later segments are deleted** (`"Corruption
  found in segment {}, truncating to offset {}"`, a `warn` line).
- The recovery point is a side file written periodically; it lags. Below it nothing is
  re-read.
- Loss: everything after the first invalid batch on that broker. The replication protocol
  (leader epochs, high watermark) restores it from other replicas. Without them the loss
  stands. Report: log lines.

**TigerBeetle** (`src/vsr/journal.zig:1345-1482`, `2204-2230`, `2346-2366`):
- A prepare with a bad checksum is truncated as torn (`cut_torn`) only when the head of the
  log is certain: no other fault in the range where the head could be, and no more torn slots
  than the number of concurrent journal writes. Otherwise the slot is marked faulty and
  repaired from other replicas (`vsr`). The comment at `:1420-1424`: "we can't say if a torn
  prepare was truly torn (safe to truncate) or corrupted (not safe to truncate)".
- A single-replica cluster cannot repair: "Fail; cannot recover safely" (`:2360-2361`).
- Report: `log.warn("recover_slots: torn prepare in slot=...")`.

**raft-engine** (`src/config.rs:14-23`, `src/file_pipe_log/pipe_builder.rs:409-483`):
- `AbsoluteConsistency`: any broken batch fails. `TolerateTailCorruption` (default): truncate
  the last file at the first broken batch, fail on an older file. `TolerateAnyCorruption`:
  truncate any file.
- The code carries `// TODO: More reliable tail detection.` Report: `warn!` lines. The
  truncate is followed by a sync; nothing is kept aside.

**bbolt** (`db.go:1141-1162`; `cmd/bbolt/command/command_surgery*.go`):
- No log. Two meta pages with checksums; the valid one with the higher transaction id wins,
  and if it is invalid the other is used, which silently rolls back one transaction.
- Repair is offline: `bbolt surgery` subcommands (revert a meta page, clear a page, rebuild
  the freelist) that write a new file and leave the source alone.

**Not read:** FoundationDB (`DiskQueue`; the raw file URL returned nothing), sled (the
checked-out tree is the rewrite and has no such log). **Not reachable from this sandbox:**
`sqlite.org`, `www.postgresql.org`, `etcd.io`, `docs.tigerbeetle.com` (proxy 403). PostgreSQL
and SQLite statements above come from the source trees, including PostgreSQL's SGML docs.
`wiki.postgresql.org`, `lwn.net` and `usenix.org` answered; they were read for the earlier
survey and add nothing on F3.

### 3.2 What the survey says

1. **Every system with a strict mode also has a way out**: a mode (RocksDB, raft-engine,
   LevelDB), a repair call (etcd), an offline tool (PostgreSQL, bbolt) or other replicas
   (TigerBeetle, Kafka). open-wal has none.
2. **The lossy modes report through log lines.** None returns what it dropped through its
   API. Only etcd and bbolt keep the removed bytes, and etcd does not sync its copy first.
3. **Two systems guard a truncation with outside knowledge**: RocksDB (flushed files beyond
   the corruption point) and PostgreSQL (`minRecoveryPoint`). Both refuse to open rather than
   accept a log that ends before something known to be durable. PostgreSQL's guard applies
   to archive and standby recovery only (`StartupXLOG`: FATAL "WAL ends before consistent
   recovery point" under `ArchiveRecoveryRequested` or `backupEndRequired`); plain crash
   recovery has none (checked against source, 2026-12-29).
4. **Only one system decides torn against corrupt from the bytes: Pebble**, with a lagging
   in-band promise and a read-ahead to the end of the file. Its limit is the last synced
   batch. No system uses a side file synced after each commit for this.
5. **Skip-and-continue modes exist** (`kSkipAnyCorruptedRecords`, LevelDB's default). They
   create holes. For open-wal that would break D2 and is not considered further.
6. **etcd's zero-sector test** needs no format change and would decide the LazyFS F3 state.
   It also truncates acknowledged data whenever a fault zeroes a sector of it, which is what
   lost writes and discarded blocks look like. The owner has ruled it out; section 2.3 shows
   the default already behaves this way for longer zero runs.

## 4. What any design must respect

- **D5.** Mid-log corruption is fatal and loud by default. An opt-in must be explicit, must
  never fire by configuration alone on a state the operator has not seen, and must report.
- **D2.** Never a hole. The only possible repair is a cut: keep `P..=k`, drop everything above.
- **D10.** After a cut, `[X, segment_size)` is zeroed and synced before `open` returns, as for
  every other tail (§8.2.1, one sync, §8.1 step 5).
- **D12.** A sealed segment is never written.
- **D11.** Whatever extra scanning the mode does is bounded for any input.
- **Evidence.** The bytes a salvage erases may be the only copy of acknowledged records. They
  must be durable somewhere else before the first zero is written.
- **Determinism (§8.6).** No clock, no environment, no iteration order in any name or choice.

## 5. The options

### 5.1 Option (a): point-in-time salvage at open, no format change

`OpenOptions::recovery_mode(Salvage)`. On `TornMidLog` in the active segment: preserve
`[X, segment_size)` aside, cut at X, zero, report.

- **Accepts:** every `TornMidLog` state of the active segment.
- **Can lose:** every record from `e` to the end of the active segment. Under H1 these are
  acknowledged, and there can be a whole segment of them (run, S2 in section 6: a one-byte
  flip in record 5 of 20 acknowledged records leaves `durable_lsn = 4`).
- **Detectable by the caller:** only by comparing the reported `durable_lsn` with an LSN it
  knows was acknowledged. The WAL can report what it removed (first LSN, how many intact
  records, the highest intact LSN); it cannot say which of them had been acknowledged.
- **D5:** suspended for the active segment whenever the option is set. If the option lives in
  a configuration file it stays set, and every later corruption of acknowledged data in an
  active segment is cut at the next restart. This is RocksDB's default behaviour.
- **D10, D12:** as in section 4. **u64::MAX:** see 5.6.
- **Verdict:** workable only with the floor of 5.4 and with a binding to one diagnosed
  failure (5.7). Even then the loss is bounded by the segment, not by the last write.

### 5.2 Option (b): an offline `repair` / `inspect` API or binary

The same cut, as `Wal::repair(dir, config, ...)` or a CLI, with `open` untouched.

- **For:** `open` keeps one behaviour; no `TailState` change; a repair cannot be left switched
  on; a read-only `inspect` fits naturally. This is etcd's and PostgreSQL's shape.
- **Against:** it is the same code path (discovery, recovery of every sealed segment, the
  lock, the syncs of §8.1 step 5) behind a second entry point, and the two must stay in step.
  The report of what was removed is returned by the repair call, and the next `open` reports
  `Clean`, so an integrator that only logs `RecoveryReport` loses the trace. A binary adds a
  deliverable to a library crate.
- **Same acceptance set and the same loss as (a).** The entry point does not change what can
  be lost.
- **Verdict:** the property worth keeping from (b) is "cannot be left on". Section 5.7 gets
  it inside `open`.

### 5.3 Option (c): make the distinction decidable in the format

**c1. A side watermark synced after each commit.** After the data `fdatasync`, write
`durable_lsn` to a small file (two alternating checksummed slots) and `fdatasync` it, then
return `Ok`. Recovery: damage at `e <= W` is corruption (fatal); damage at `e > W` was never
acknowledged (cut).
- **Decides everything**, including damage inside the last acknowledged batch, as long as the
  file is intact and not older than the segments. `acked <= W <= synced` holds because `Ok`
  is returned only after the second sync.
- **Its own crash windows (reasoned):** a crash between the two syncs leaves W one batch
  behind; that batch was not acknowledged, so treating its damage as torn is correct. A torn
  watermark write can only happen during a commit that was not acknowledged, so falling back
  to the other slot is sound. Both slots unreadable: fall back to strict. `open` must write W
  before it reports `durable_lsn`.
- **Where it is unsafe:** a watermark **older** than the segments (a restore that copied the
  file before the segments, a file put back by hand) makes acknowledged records look
  unacknowledged, and damage to them is then cut without a failure.
- **Cost (run, this sandbox, ext4 on a virtual disk, one 256-byte record per commit, 400
  commits, two rounds):** commit p50 39 to 40 µs without, 79 to 84 µs with. One more sync per
  commit, so about double on any device where the sync dominates. Not measured on real
  hardware.
- It is also a manifest, which §5.1 of the spec rules out ("one more thing that can desync").
- **Verdict:** exact, and too expensive for the commit path. Listed as an owner alternative.

**c2. A lagging in-band marker (Pebble's idea, sized for this format).** Each record carries
its index in its commit batch. Then for any valid record Q, `batch_first(Q) = lsn(Q) -
index(Q)`. For damage at expected LSN `e` and a valid record Q after it, both in the active
segment:
- `batch_first(Q) <= e`: `e` and Q are in the same batch, and a commit writes the part of a
  batch that lands in one segment with one `pwrite` and one `fdatasync` (§7.2). They were
  written by the same write.
- `batch_first(Q) > e`: Q's batch was written after the write that held `e` had been synced
  (a commit does not write batch N+1 before batch N's sync succeeded; after a restart, §8.1
  step 5 syncs everything `open` accepts). So `e` was durable. This is proof of H1.
- **Decides:** H1 whenever any record of a later batch survives after the damage. What is
  left undecided is damage confined to the **last write** to the segment: that write may or
  may not have been acknowledged.
- **Cost:** none on the commit path (the marker is covered by the same sync). One counter in
  `append`. No header growth: the record header has three reserved bytes.
- **Compatibility (read: `record::decode`, `tests/differential.rs`, the fuzz targets):** no
  decoder checks `rflags` or `reserved`; the CRC covers them. A binary without the change
  reads marked records as it reads any record. A binary without the change writes zeros,
  which the new code reads as "no information" and treats strictly. No `format_version` bump
  is needed for safety in either direction.
- **Verdict:** this is what makes a salvage mode principled. Recommended, section 7.

**c3. A commit frame per batch** (raft-wal, SQLite): a trailer record with a CRC over the
batch. It makes a single-segment batch all-or-nothing, which §4.1 says the WAL does not
promise and no caller may rely on, and it leaves the same question for the last batch (a
missing or bad trailer: torn or corrupt?). It costs a record per commit. Nothing over c2.

**c4. A watermark in the segment header, rewritten after each sync.** Needs the second sync
of c1, and rewrites a header whose damage is fatal (`BadSegmentHeader`). Rejected.

### 5.4 The floor: detecting loss with outside knowledge

Whatever the option, one limit stays: the WAL cannot know whether the last write was
acknowledged. Something outside can:
- a replica's durable LSN (it received only records the primary had committed, R1);
- the integrator's own durable state: the LSN of a durable snapshot, the highest LSN whose
  effect was published or stored elsewhere, a downstream consumer's cursor.

Each is a lower bound on what was acknowledged. Given such a bound `f`, an `open` that would
report `durable_lsn < f` has lost acknowledged data for certain, and the right time to say so
is **before** recovery zeroes anything. Today the comparison is the integrator's job, after
the fact, when the tail has already been erased (§8.2.1: "the report is the only trace").
RocksDB has this guard, and PostgreSQL has it for archive and standby recovery (section 3.2
point 3).

A floor passed to `open` turns that into a rule the WAL enforces: below the floor, fail and
write nothing. It helps on every path of section 2.3, not only on a salvage.

### 5.5 Replication (`docs/replica_design_v1.md` §5 R1, R5; §9 step 2; §12)

A primary that cuts its log at `k` may now be **behind a replica** that holds durable records
above `k`. That replica is then exactly what §12.2 calls a former primary: the one node that
is not a prefix.

- §9 step 2 rejects its HELLO (`d > wal.durable_lsn()`) only while it is still ahead. As soon
  as the salvaged primary has written past `d` with new records, the replica is served on top
  of a divergent tail and nothing in the protocol notices (§5.1 of that spec: "tripwire, not
  a guard"). Same LSNs, different bytes, on two nodes.
- So for a primary with replicas the floor is not optional: it must be at least the highest
  `durable_lsn` of any replica, read the way §12.1 step 2 prescribes (receivers stopped
  first). If the cut would land below it, the salvage must be refused and the operator
  promotes that replica (§12.1); the damaged primary is wiped and re-seeded (§12.2).
- A replica whose `durable_lsn` cannot be read must be treated as possibly ahead: wipe and
  re-seed it, or do not salvage.
- A cut at or above every replica's `durable_lsn` keeps R5. The shipper holds no persistent
  state (R7); `acked` and the re-seed hold are rebuilt from HELLOs.
- **A replica's own log in the F3 state.** `Receiver::open_seeded` propagates the `open`
  error (read: `receiver.rs`, the `?` on `.open(dir, cfg.wal_config)`), so today the replica
  cannot start. A salvage there is safe for content: everything it removes is on the primary
  (R1) and is shipped again with the same LSNs, or the primary answers `RESEED_REQUIRED` (R6)
  if it has checkpointed past the cut. The replica's earlier acks above the cut were honest
  when sent and are lowered by its next HELLO. The simple alternative is the existing one:
  set the directory aside and re-seed. For an archive replica (§11.1) a re-seed leaves a hole
  and a salvage does not.
- In-process consumers fed by `DurabilityObserver` saw watermarks above the cut. The WAL does
  not call the observer at `open`. Their cursors belong in the floor.

### 5.6 Sealed segments, `u64::MAX`, F2

**Sealed segments (D12).** No salvage, ever.
- Every record of a sealed segment was synced before a later segment received anything (by
  its commit, or by §8.1 step 5). There is no unacknowledged tail in a sealed segment, so an
  invalid record there has no innocent reading: H2 cannot occur.
- A cut inside a sealed segment would also require deleting every later segment to keep D2
  (Kafka does this). That is the loss of whole segments of acknowledged data, and it writes a
  sealed segment.
- Corruption in a sealed segment that is followed by later segments stays `Corruption`,
  fatal. The remedies are outside the WAL: promote a replica, restore a backup, or set the
  directory aside and cold-start from a snapshot with `seed` (what `open_seeded` does for a
  replica).

**The `u64::MAX` rules (v7.1).**
- After a `u64::MAX` record recovery has no expected LSN, and anything but the sentinel is
  `Corruption` with no forward scan. A salvage does not apply there: no `TornMidLog` is
  raised, and no writer could have produced a torn write after the last LSN.
- Damage **below** a `u64::MAX` record (the forward scan finds the `u64::MAX` record) is an
  ordinary `TornMidLog`. A cut there puts `durable_lsn` below `u64::MAX` again, so appends
  work until the space is exhausted again. The zeroing to EOF removes the old `u64::MAX`
  record, so no duplicate LSN can arise (run, S5).
- The scan that inspects what follows the damage must not stop at a `u64::MAX` record
  (run, M11).
- All LSN arithmetic in the new code uses checked operations.

**F2's tail zeroing.**
- A salvage ends in the same zero write over `[X, segment_size)` and the same single sync
  (§8.1 step 5). Nothing new for D10.
- A crash inside a salvaging `open`, after the evidence is durable: the zeros may be persisted
  in part. The next strict `open` sees one of: the same `TornMidLog` (repeat the salvage); a
  zero header at X with bytes after it (`StaleBytesCleared`, the default path, same
  `durable_lsn`); a clean tail. Run for the first two (S6, S7).
- The F2 state itself (a hole that begins with a zero header) is still handled by the
  default, without evidence and without a floor today. See decision 9 in section 9.

### 5.7 Combinations, and the two design choices that are independent of the format

**Binding the mode to one failure.** The strict `open` returns `TornMidLog { segment, offset
}`. The salvage request names those coordinates and applies only if recovery reaches
`TornMidLog` at exactly that position. In any other state the request has no effect and
`open` behaves strictly. This gives most of option (b)'s property: a request left in code or
configuration does nothing at a later incident **at another position**.

(critique, run as C4 in section 11) It is not a binding to one incident. After a salvage at X
the new timeline's first record starts at X, so later damage to that one record gives the same
`(segment, offset)`, and a request left in place then applies again, with its old floor. In the
run, 7 records were acknowledged and the stale request cut back to 4. The request must be built
from the error just returned and from a floor read at that moment, never stored.

**Preserving what is erased.** Copy `[X, segment_size)` to a file in the WAL directory,
sync it, give it its final name, fsync the directory, and only then write zeros. The
acknowledged prefix `[0, X)` is never rewritten (the alternative, etcd's whole-file copy and
truncate, or a copy-forward into a new segment, rewrites or moves durable records and opens
windows in which the active segment is missing).

The recommended design is c2 + the floor + a bound, evidence-preserving salvage: a
combination of (a), the useful part of (b), and (c).

## 6. Prototype (scratch worktree, `src/` equal to `f190a8a`)

Location: `/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad/f3proto`
(the diff is saved beside it as `f3proto.diff`). The scratch directory is not durable. The
prototype is driven by environment variables and is not a proposal for the code's shape.

**Salvage without a format change (`tests/f3_proto.rs`, run, passes):**

| Case | Result |
|---|---|
| S1: the audit's E2 state (1 acknowledged; batch 2 to 11 written; block `[4096, 8192)` zeroed) | strict: `TornMidLog { 1, 3256 }`, file unchanged. Salvage: `durable_lsn = 4` (records 2 to 4 of the batch persisted whole and are kept), evidence file of 62280 bytes equal to the old `[3256, 65536)`, `[0, 3256)` unchanged, tail all zero. Three new records of the old size, reopen: `Clean`, `durable_lsn = 7`, no old payload. |
| wrong coordinates, or a floor of 5 | `TornMidLog` as before, file unchanged, no evidence file |
| S2: 20 acknowledged, one byte flipped in record 5 | floor 20: refused, unchanged. Floor 0: `durable_lsn = 4`; 15 intact acknowledged records removed and 1 damaged |
| S4: damage in a sealed segment, salvage enabled | `Corruption`, no evidence file |
| S5: seed `u64::MAX - 3`, four records, damage in `MAX - 1` | strict `TornMidLog`; salvage: `durable_lsn = MAX - 2`; two appends reach `MAX`, the third is `LsnExhausted`; reopen: 4 records, the last is the new one |
| S6: segment put back to its pre-salvage bytes with the evidence file present (a crash before any zero persisted) | strict fails as before; a second salvage succeeds and writes evidence file `.1` |
| S7: the first 512 zero bytes persisted only | strict `open`: `durable_lsn = 4`, `StaleBytesCleared` |

**The same on the LazyFS F3 state (run):** `scripts/lazyfs-torn.sh case
op-f3-middle-block-lost` with the prototype enabled and floor 3 printed
`UNDECIDED(F3:Ok) ... open=Ok(durable=3,tail=TruncatedAt { segment_base: Lsn(1), offset: 3136
}) ... new-commits=11 m4-holds`: every assertion of the harness's `verify_m4` held after the
cut. The survey line: `first_valid_after=lsn 9 @ 8256 chain_last=13 chain_count=5`.

**The batch index, c2 (`tests/f3_marker.rs`, run, passes):**

| Case | Verdict |
|---|---|
| M1: E2 state | last write only: cut, `durable_lsn = 4` |
| M2: 4 acknowledged commits of 5, flip in record 5 | later batch follows (witness: record 6, `batch_first = 6`): `TornMidLog` |
| M3: flip in record 17 of the last, **acknowledged** commit (16 to 20) | last write only: cut at 16. **The limit that remains.** |
| M4: one zeroed range over the tail of commit 2 and the head of commit 3 | witness: record 13, `batch_first = 11 > 8`: `TornMidLog` |
| M5: two holes in the last write | last write only, 2 damaged extents, 17 intact records after |
| M6: a log written without the marker | no information: `TornMidLog` |
| M7: a batch that persisted whole, reopen, a new batch, then damage in the first | witness: `TornMidLog` |
| M8: the damaged record's payload embeds a CRC-valid frame (LSN 5, claims the same batch); a real later batch follows | witness found: `TornMidLog` (after the fix of section 8.1) |
| M9: damage in acknowledged commit 1; commit 2 and the head of commit 3 zeroed, a hole far longer than the scan bound | witness found beyond the hole: `TornMidLog` (after the fix of section 8.2) |
| M10: last write with damage, then a hole longer than the bound, then more of it | last write only, 21 intact records after |
| M11: embedded frame with LSN `u64::MAX` | no decision (saturated marker): `TornMidLog` |

**The LazyFS F3 image written with markers (run):** the faulted segment
(`[4096, 8192)` lost, written through the mount) opened outside the mount: strict
`TornMidLog { 1, 3136 }`; with the marker classifier `FinalUnit { valid_after: 5, last: 13 }`,
`durable_lsn = 3`.

**A side effect to plan for (run):** with markers written, every case of
`scripts/lazyfs-torn.sh run` is `INCONCLUSIVE`: the harness (`tests/torn_common`,
`tests/lazyfs_torn.rs`) compares the segment image with its own encoding of the records, which
has zero reserved bytes.

## 7. Recommendation

One design in three parts. Each part is useful alone and they can land as three changes, in
this order.

### 7.1 Part A: `acknowledged_floor`

```rust
impl<O: DurabilityObserver> OpenOptions<O> {
    /// The highest LSN the caller knows was acknowledged (returned by `commit`, or reported
    /// as `durable_lsn` by an earlier `open`). Default: none.
    pub fn acknowledged_floor(self, lsn: Lsn) -> Self;
}

// WalError (already #[non_exhaustive]); not a poison condition, no handle exists.
BelowAcknowledgedFloor {
    floor: Lsn,
    /// The `durable_lsn` this `open` would have reported.
    recovered: Lsn,
    /// The tail state this `open` would have reported.
    tail_state: TailState,
}
```

Rules (critique: made exact against `src/wal.rs` and `src/recovery.rs` at `f190a8a`, and
prototyped; section 11, A1 to A8):
0. `Lsn(0)` is "no floor". If a floor is set, `seed - 1 < floor`, and `dir` does not exist,
   `open` returns `BelowAcknowledgedFloor` before it creates any directory.
1. `open` then runs a **read phase**: lock, discovery, the §8.4 examination of the highest file
   (decision only), every header, every sealed segment, the scan and classification of the
   active segment including the §8.2 step 1 verify read. Any error it finds is returned as
   today, and takes precedence over the floor (a `TornMidLog` log with a floor returns
   `TornMidLog`).
2. If the `durable_lsn` it would report is below the floor, `open` returns
   `BelowAcknowledgedFloor`. On a cold start the value compared is `seed - 1`.
3. Only then the **write phase**, in today's order: the §8.4 rename of an incomplete highest
   file and its directory fsync; (cold start) segment creation; (recovery) the zero write over
   the active segment's tail; §8.1 step 5; §8.4.1.
4. Without a floor the result, the bytes and the order of the write-class system calls are the
   same as today.

**What a failed floor check may have done.** Created `LOCK` in an existing directory, and
(after kickoff P) advised the kernel to drop cached pages. Nothing else: no directory, no
segment, no rename, no zero write (so the F2 zeroing has **not** happened), no sync.

**What must move in `src/`.**
- `recovery.rs`: the three `zero_to_eof` calls (`clean_end`, `classify`, `at_capacity_invalid`)
  leave the decision functions. In all three the zeroing starts at the returned `write_offset`,
  so the caller can issue it. A read-only `recover_segment_plan` plus the old `recover_segment`
  as "plan, then zero" keeps every unit test and the `fuzzing` accessor unedited.
- `wal.rs`: `discard_incomplete_highest` returns its decision and no longer renames;
  `recover_all` and the cold-start arm check the floor, then rename, then zero, then sync.
- A side effect that is a behaviour change: an `open` that fails in the read phase (for
  example `Corruption` in a sealed segment) no longer renames an incomplete highest file first.

On `main` every error a recovering `open` can return after its first write is an I/O or sync
error, because the active segment is recovered last. So the restructuring only has to move
those writes behind one comparison; it does not reorder any decision.

`acknowledged_floor(Lsn(u64::MAX))` is a dry run: it returns what recovery would report and
changes nothing (unless the log really ends at `u64::MAX`). The `tail_state` in the error is
the one `open` would have reported; `StaleBytesCleared` there means "would be cleared".

**Limits to document.** The floor is compared with `durable_lsn` only (a floor below
`oldest_lsn` passes). A floor taken from `append`'s return value is wrong (not acknowledged).
A deliberate restore of an older backup needs the floor lowered or removed. The comparison
reads through the page cache like the rest of recovery (kickoff P narrows that).

### 7.2 Part B: the batch index

**Format (§5.3).** The two bytes at record offset 18 become `batch_index`, little-endian
`u16`:
- `0`: not recorded (every record written before this change).
- `n` in `1..=65534`: this record is the n-th record appended to the staging buffer since it
  was last empty, that is since `open` or since the last `commit` that returned `Ok` with
  records. (critique: a failed commit poisons the handle, so there is no third case; an empty
  `commit` and a failed `append` change nothing.)
- `65535`: the 65535th or later.

`rflags` stays reserved and zero. `format_version` stays 1 (section 5.3, compatibility). The
CRC already covers the field.

**Write path.** `append` keeps a counter of records in the staging buffer, writes
`min(counter, 65534) + 1`, and `commit` resets it when it clears the buffer. `append` stays
pure memory and segment-agnostic; the index is relative to the commit batch, not to a
segment. No allocation. Nothing else on the write path changes.

**Meaning used by recovery.** For a valid record Q in the active segment with index `n`:
- `n` in `1..=65534`: `batch_first(Q) = lsn(Q) - (n - 1)`.
- `n = 65535`: `batch_first(Q) <= lsn(Q) - 65534`.
- `n = 0`: unknown.

A batch split across segments (§7.3) needs no special case: for a record in the active
segment whose batch began in the previous one, `batch_first` is below the segment's base and
therefore `<= e` for any `e` in the segment, which is the right answer (same write).

**No behaviour change in this part.** The default `open` does not read the field.

(critique, run: section 11, E1) With the index written by every `append`, the root suite, the
differential test, the replica suite and the harness suite pass unedited, except the tests that
compare segment bytes with their own encoder: `tests/torn_fabricated.rs` (5 of 5 fail) and
`tests/stale_tail.rs` (`n3h_…`), both through `tests/torn_common`, and the LazyFS
`tests/lazyfs_torn.rs`. `tests/stale_tail.rs` was missing from section 6's list.

**Limit (critique, run as C7).** In a batch of more than 65,534 records, the saturated records
decide only when `lsn - 65534 <= e`. A torn 70,000-record last batch damaged at its 10th record
is refused with `NoBatchInformation`.

### 7.3 Part C: the salvage

```rust
/// A request to repair one diagnosed `TornMidLog`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Salvage {
    /// `segment` of the `WalError::TornMidLog` a strict `open` returned.
    pub segment: Lsn,
    /// `offset` of that error.
    pub offset: u64,
    /// As `OpenOptions::acknowledged_floor`. Mandatory here. `Lsn(0)` states that the caller
    /// knows of no acknowledged record.
    pub acknowledged_floor: Lsn,
}

impl<O: DurabilityObserver> OpenOptions<O> {
    pub fn salvage(self, request: Salvage) -> Self;
}

// TailState (exhaustive by the owner's decision of 2026-12-09: a new variant is a breaking
// change, and here that is wanted: every `match` on the tail state must say what it does).
Salvaged {
    segment_base: Lsn,
    /// The cut point X. `[offset, segment_size)` was copied aside, then zeroed.
    offset: u64,
    /// Lowest LSN removed; equals the reported `durable_lsn + 1`.
    first_dropped: Lsn,
    /// Highest LSN of an intact record that was removed.
    last_valid_dropped: Lsn,
    /// Number of intact records removed. The damaged ones cannot be counted.
    valid_dropped: u64,
    /// `n` in the evidence file's name.
    evidence_seq: u32,
}

// WalError; not a poison condition; nothing was modified.
SalvageRefused { segment: Lsn, offset: u64, reason: SalvageRefusal }

#[non_exhaustive]
pub enum SalvageRefusal {
    /// A record written by a later write follows the damage: the damaged record had been
    /// synced. Acknowledged data is damaged.
    AcknowledgedDataFollows { lsn: Lsn, offset: u64 },
    /// A record after the damage has no usable batch index (written before the index
    /// existed, or the index is saturated and does not decide).
    NoBatchInformation { lsn: Lsn, offset: u64 },
    /// More damaged extents after the cut point than the scan budget.
    TooDamaged,
}
```

The effective floor is the larger of `Salvage::acknowledged_floor` and
`OpenOptions::acknowledged_floor`.

**Steps of an `open` with a salvage request** (everything before step 3 is today's code):

1. Recover as today. Every error other than the named one is returned unchanged: a
   `TornMidLog` at other coordinates, `Corruption` (sealed segment, or after `u64::MAX`),
   `BadSegmentHeader`, `ContiguityViolation`, I/O errors. If recovery succeeds without
   reaching the named damage, `open` returns its ordinary result; the request had no effect.
2. Recovery reaches `TornMidLog { segment, offset: X }` in the active segment, equal to the
   request, with expected LSN `e` and last valid LSN `k = e - 1`.
3. **Coverage scan** of `[X + 8, segment_size)`, read-only, with position `y = X + 8`:
   1. Find the first non-zero byte at or after `y`. None: the scan ends (accept). Otherwise
      move `y` forward to that byte minus 16, rounded down to a multiple of 8, if that is
      beyond `y`. (Byte 16 of a record is `rec_type = 1`, never zero, so a record that owns
      the first non-zero byte starts at most 16 bytes before it.) A zero header ends nothing:
      it proves nothing about what follows.
   2. Window: decode at `y, y + 8, ...` up to `y + max_record_size + 28`. The first valid
      record that is **plausible at its offset** is a hit. **The bound `e` is never raised by
      what the scan has found.**
      (critique) Plausible at offset `p` means `e + ceil((p - X) / F) <= lsn <= e + (p - X) / 24`
      with `F` the largest framed size (`20 + max_record_size`, rounded up to 8) and 24 the
      smallest, in saturating arithmetic. Every real record of this log satisfies it, because
      the record at X is `e` and LSNs are dense, so the test can only reject bytes that are not
      a record of this log: a frame embedded in a payload, or a foreign record. Without it a
      torn, unacknowledged last batch whose damaged record carries such a frame was refused as
      `AcknowledgedDataFollows` (run as C2, section 11). A valid record that is not plausible
      is treated as bytes: not a hit, not walked, not counted.
   3. A window whose hit is not at its first offset, or that has no hit, costs one unit of a
      budget of 8; the ninth is `TooDamaged`. (critique: the first version charged only
      windows without a hit, which bounds nothing: hits separated by garbage could repeat a
      full window `segment_size / 24` times. The prototype already charged both.) After a
      window without a hit, continue at its end, step 3.1.
   4. Hit: walk forward while each next record is valid and has the next LSN. For each record
      Q walked: index 0 gives `NoBatchInformation`; `batch_first(Q) > e` gives
      `AcknowledgedDataFollows`; a saturated index decides only if `lsn(Q) - 65534 <= e`,
      otherwise `NoBatchInformation`. Count Q into `valid_dropped` and
      `last_valid_dropped`. When the walk stops (a zero header, an invalid record, a valid
      record with another LSN or one that is not plausible, or after a `u64::MAX` record has
      been judged), continue at that offset itself, step 3.1. With no record counted,
      `last_valid_dropped` is `e - 1`.
4. Floor: if `k < floor`, return `BelowAcknowledgedFloor { recovered: k, tail_state:
   Salvaged { .. } }`, with `evidence_seq` the number step 5 would have used. (critique) The
   request's floor applies to every outcome of that `open`, also when the request had no
   effect and on a cold start.
5. Evidence. In the WAL directory: write `[X, segment_size)` (up to the file's physical end if
   it is shorter) to
   `<base, 20 digits>.wal.salvaging` (created or truncated), data-sync it, rename it to
   `<base, 20 digits>.wal.salvaged.<X, 20 digits>.<n>` with `n` the smallest number for which
   no such file exists, fsync the directory (the data sync and the directory fsync are the calls
   §8.1 step 5 uses, so `F_FULLFSYNC` on macOS). Any failure returns `Io`; the active segment
   has not been written. A second attempt after a crash writes a new file `n + 1` holding the
   tail **as that attempt found it**, which may already be zero in part (critique, run as C5). These names do not match segment discovery, and recovery, `checkpoint`
   and rolls never touch them (as `.discarded`, §8.4).
6. Cut: `pwrite` zeros over `[X, segment_size)`, not synced here.
7. §8.1 step 5 as today: one data sync per segment, the directory, its parent.
8. Return `Ok` with `durable_lsn = k`, `tail_state = Salvaged { .. }`.

Refusals and the floor check (steps 3 and 4) come before step 5, so a refused request leaves
the directory byte-identical.

**Intended use by an integrator:**

```rust
match Wal::open(dir, cfg) {
    Err(WalError::TornMidLog { segment, offset }) => {
        // Operator decision, with the highest LSN known to be acknowledged
        // (every replica's durable_lsn, snapshot LSN, downstream cursors).
        let req = Salvage { segment, offset, acknowledged_floor: known };
        Wal::options().salvage(req).open(dir, cfg)
    }
    other => other,
}
```

### 7.4 Guarantees, as testable sentences

- **G1.** Without `salvage` and without `acknowledged_floor`, `open` returns the same result
  and leaves the same bytes as before this change, for every directory content.
- **G2.** With a floor `f`, `open` never returns `Ok` with `durable_lsn < f`. When it returns
  `BelowAcknowledgedFloor`, no byte of any file that existed before the call has changed, no
  file has been renamed, and nothing has been created except `LOCK` in an existing directory
  (critique: `LOCK` is created before discovery, and the F10 rename had to be deferred).
- **G3.** A salvage request changes the outcome only when recovery reaches `TornMidLog` in
  the active segment at exactly the requested `(segment, offset)`.
- **G4.** A salvage succeeds only if the coverage scan found no record with `batch_first > e`
  and no record without usable batch information in `[X, segment_size)`.
- **G5.** After a successful salvage: `durable_lsn = e - 1`; bytes `[0, X)` of the active
  segment and every byte of every sealed segment are unchanged (D12); a reader returns
  exactly the records `oldest_lsn..=durable_lsn`, byte-identical to before (D6).
- **G6.** At the moment the first zero is written to the active segment, a file with its final
  name holds exactly the bytes `[X, segment_size)` as they were, its data is synced and the
  directory is fsynced.
- **G7.** When `open` returns from a salvage, `[X, segment_size)` is zero and synced. No record
  with LSN `>= e` from before the salvage is returned by any reader, or recovered by any later
  `open`, whatever is appended afterwards (D10).
- **G8.** A salvage is reported as `TailState::Salvaged` with `first_dropped = e`. It is never
  reported as `TruncatedAt`, `StaleBytesCleared` or `Clean`.
- **G9.** The next `open`, with no options, reports `Clean` and the same `durable_lsn` (D7).
- **G10.** After a crash at any point inside a salvaging `open`, a strict `open` returns
  either the same `TornMidLog` or `Ok` with `durable_lsn = e - 1`; every file with a
  `.salvaged.` name is complete, the lowest-numbered one for these coordinates equals the
  pre-salvage `[X, segment_size)`, and every later one equals it except where it is zero.
  (critique: "every evidence file equals the pre-salvage bytes" was false, C5.)
- **G11.** A salvage never applies to a sealed segment, and never when recovery has accepted a
  `u64::MAX` record before the damage (that state is `Corruption`, not `TornMidLog`).
- **G12 (the bound on loss).** Every intact record a salvage removes belongs to the commit
  batch that contains LSN `e`, and no intact record of a later batch exists in
  `[X, segment_size)`. (critique: the first wording, "written by the last write", is false
  when every later batch has been destroyed completely: run as C1, 20 acknowledged, damage in
  batch 2 and batches 3 and 4 zeroed, accepted with `durable_lsn = 6`. No scan can see that;
  only the floor refuses it.) Conditions: section 7.5, last two items.
- **G13.** The coverage scan performs at most 9 windows that do not hit at their first offset;
  every other step makes forward progress of at least one record or skips zeros. It allocates
  one bounded buffer (D11, §8.5).

### 7.5 What it deliberately does not do

- It does not change the default. `TornMidLog` stays fatal for every caller that passes no
  salvage request (D5).
- It never skips damage and continues. The result is always a dense prefix (D2).
- It never touches a sealed segment and never deletes a segment.
- It does not salvage a log whose records after the damage carry no batch index. Logs written
  before Part B stay strict. (The index only has to be present after the damage, so a log
  whose last write came from a new binary is covered.)
- It does not use the content of the damaged bytes (zero sectors or otherwise) as evidence.
- It does not decide whether the last write had been acknowledged. Only the floor can.
- It does not repair a replica set. Section 5.5 is the integrator's procedure.
- It gives no protection against payloads crafted against the WAL's own framing: a payload
  that contains a CRC-valid frame whose length runs over the records that will follow it can
  hide them from the scan (section 8.3). Payloads are the integrator's own data.
- G12 holds for what the coverage scan can see. It reads every non-zero byte from X to the end
  of the segment once, but inside a damaged extent it recognises a record only at an 8-aligned
  offset inside a window, and it gives up (refuses) after 8 unparseable extents.

### 7.6 Tests

New, with the invariant each one pins. LazyFS cases go into `scripts/lazyfs-torn.sh` and its
manifest.

1. **Fabricated F3** (`tests/torn_fabricated.rs`): the strict pin stays (`TornMidLog`); a new
   test salvages it and runs all of `verify_m4`. G5, G7, G8, G9.
2. **LazyFS `op-f3-middle-block-lost`**: strict `TornMidLog`, then salvage, then `verify_m4`.
   The manifest entry stops being `UNDECIDED(F3:...)` in the same change: the expected verdict
   becomes a `PASS` whose detail names both results.
3. **LazyFS, new cases**: two lost blocks in the last write; a lost block when the torn record
   is the first of the batch; a hole longer than the scan bound inside the last write.
4. **Crash inside the salvage (LazyFS)**: tear the zero write of step 6 (`torn-seq` on the
   zeroing requests, as `seq-f2b-torn-zeroing` does), remount, strict `open`, then salvage
   again if it fails. Assert G10 as reworded: the first evidence file equals the pre-salvage
   bytes; a later one equals them except where it is zero. (critique: the first wording fails
   on a correct build whenever the retry happens, and passes only when it does not.)
5. **Syscall order** (a `strace` script beside `scripts/m8/open-sync-presence.sh`): write and
   `fdatasync` of the `.salvaging` file, `rename`, `fsync` of the directory, and only then the
   first `pwrite64` on the active segment; one `fdatasync` on it after the last `pwrite64`.
   G6. No `pwrite64` on a sealed segment.
6. **Refusals leave no trace**: for each refusal reason and for the floor, compare a hash of
   every file and the directory listing before and after. G2, G4.
7. **Unchanged errors**: with a salvage request present, damage in a sealed segment, data
   after `u64::MAX`, a bad header, a contiguity gap and a `TornMidLog` at other coordinates
   each return what they return today. G3, G11.
8. **Batch-index unit and property tests**: after any script of appends, commits, rolls,
   split batches, reopens and failed commits, every record's index equals its position in its
   commit batch (the test's own model); saturation at 65535; `tests/zero_alloc.rs` unchanged.
9. **Verdict property test**: a random multi-commit log; a random damaged range. The test's
   model knows the batch boundaries and which batch is last. Assert, **only for cases in which
   the strict `open` returned `TornMidLog`** (the default truncates or clears many damaged
   ranges by itself, section 2.3, and the request then has no effect): damage that touches
   only the last batch is accepted and the result is the model's prefix; damage after which a
   whole record of a later batch survives is refused with `AcknowledgedDataFollows`. The test
   counts the cases that reached each arm and fails below a minimum. (critique: unconditional,
   the property is false; without the count it can pass without ever salvaging.)
10. **Embedded frames** (M8, M11): a payload that contains valid frames with a high LSN, with
    `u64::MAX`, with an index that claims the same batch.
11. **Long holes** (M9, M10), with a pinned small `max_record_size` so that the hole exceeds
    the scan bound.
12. **Floor on every path**: `Clean`, `TruncatedAt`, `StaleBytesCleared`, `Salvaged`, cold
    start; floor equal to, one below and one above the would-be `durable_lsn`. (critique) On
    the `Clean` path "nothing was written" cannot be seen in the bytes (zeros over zeros) and a
    premature sync cannot be seen in any path: a `strace` case asserts no `pwrite64`, no
    `fdatasync`, no `fsync`, no rename and no `mkdir` in a floor-refused `open`.
13. **`u64::MAX`** (S5).
14. **Differential test and fuzz**: the reference parser in `tests/differential.rs` gains an
    independent implementation of the verdict; the F3 `structure` target writes indexes, gains
    mutations that damage one or several ranges, and asserts the verdict against the batch
    boundaries it built. F4 `model` gains a "tear the last batch and salvage" op.
15. **Replica (separate change, harness crate)**: a primary salvaged below a replica is refused
    by a floor equal to that replica's `durable_lsn`; without the floor, §9 step 2 rejects the
    replica only until the primary passes it (a characterization of the hazard).
16. **Existing byte-exact harnesses** (`tests/torn_common`, `tests/lazyfs_torn.rs`) must encode
    the index (section 6, side effect). That edit has to be authorized in the kickoff.

### 7.7 Mutation rows

Each is a patch; the named test must fail.

| # | Mutation | Must fail |
|---|---|---|
| 1 | evidence file not synced before the rename | test 5 |
| 2 | no directory fsync after the rename | test 5 |
| 3 | zeros written before the evidence is durable | test 5 |
| 4 | evidence copy reads only the first chunk | test 1 with `segment_size = 4 x 64 KiB` |
| 5 | floor check skipped in the salvage path | tests 6, 12 |
| 6 | floor compared with `last_valid_dropped` instead of `e - 1` | test 12 |
| 7 | floor check placed after the zero write | test 6 |
| 8 | request coordinates ignored (any `TornMidLog` is salvaged) | test 7 |
| 9 | `is_active` not checked (sealed segment salvaged) | test 7 |
| 10 | scan's LSN bound raised to the last LSN found | test 10 (M8) |
| 11 | scan stops at a zero header | test 11 (M9) |
| 12 | scan stops at a window without a hit | test 11 (M9 variant with a torn fragment at the hole's edge) |
| 13 | scan resumes 8 bytes after a break instead of at it | a case with a valid later-batch record exactly at the break **that is the last record in the segment** (critique: otherwise the window finds the next record of that batch and the row cannot fail) |
| 14 | `batch_first > e` changed to `>= e` | test 3 (torn record is the first of its batch) |
| 15 | `batch_first > e` changed to `> e + 1` | a case with damage in the last record of the previous, acknowledged batch **and exactly one later batch** (critique: a second later batch still refuses) |
| 16 | index 0 treated as "same batch" | M6 |
| 17 | saturated index treated as exact | a batch of 70,000 small records with a late witness |
| 18 | walk stops at a `u64::MAX` record without judging it | (critique) a log seeded near the end: batch 1 ends at `MAX - 1`, batch 2 is the single record `MAX`, damage in `MAX - 1`. The embedded-frame M11 no longer reaches this code: the frame is not plausible |
| 19 | extent budget removed | (critique: a time bound cannot fail reliably) a state with 9 unparseable extents separated by same-batch records: the result must be `TooDamaged`, and is `Ok` without the budget |
| 20 | batch counter not reset by `commit` | test 8 |
| 21 | index restarts in the part of a batch that lands in the next segment | test 8 (split batch) and test 9 |
| 26 | (critique) plausibility test removed | C2: a torn last batch whose damaged record embeds a frame with a far LSN is accepted, and refused without the test |
| 27 | (critique) plausibility upper bound uses a divisor above 24, or the lower bound a divisor below `F` | a real witness at the smallest and at the largest record size must still refuse (M2 with 0-byte and with `max_record_size` payloads) |
| 28 | (critique) hit windows not charged to the budget | row 19's state with a valid same-batch record after each extent |
| 22 | salvage reported as `TruncatedAt` | test 1 |
| 23 | zeroing after the cut limited to a window | test 1 with a long stale tail (pinned configuration) |
| 24 | active segment not synced after the cut | test 4 and the K2 script |
| 25 | cold start ignores the floor | test 12 |

### 7.8 Fuzz clock

- **Part A** moves the zero writes after the decision. Classification is unchanged; the F1
  `recovery` target should still be reset at that merge, because the recovery control flow it
  covers changes.
- **Part B** changes the bytes the writer produces and gives two header bytes a meaning. The
  decoder is byte-identical. F2 `decode` carries over. F3 `structure` must be regrown (its
  generators own the record bytes), so its clock resets. F1 carries over from Part A unless
  it lands in the same change.
- **Part C** adds a classification arm reachable only with the option. F1 and F3 reset at its
  merge, and both targets must drive the option, or the new arm has no fuzz coverage at all.
  F4 `model` resets only if the new op is added to it; it should be.
- The regrow ritual of `fuzz/README.md` applies to F3 at Part B and Part C.

### 7.9 Spec edits the build contract will need

§4 D5 (the opt-in exception, in one sentence), §5.3 (`batch_index`; `rflags` still reserved),
§6 (API), §7.1 (the counter), §8.2 step 5 (the salvage branch and the coverage scan), §8.2.1
(the evidence step precedes the zeroing), §8.4 (`.salvaged` and `.salvaging` names), §10
(two errors), §14.4 (tests), §14.12 (D5, D9, D10 rows), §15 (evidence files in a backup; the
replica rule of 5.5), §17 (a decision entry). The replica book needs the procedure of 5.5.

## 8. Adversarial review of the recommendation

Goal: a state in which the mode removes acknowledged data without saying so, or brings stale
records back. Three defects were found in the first version of the design and fixed; the
fixes are in section 7 already.

### 8.1 Found by the prototype: an embedded frame hid the real records (fixed)

First version of the scan: after a hit, raise the LSN bound to the last LSN walked. Test M8:
the damaged record's payload contains a CRC-valid frame with LSN 5 and an index that claims
the same batch; three real records (LSN 3 to 5) of a later, acknowledged batch follow. The
scan took the embedded frame, raised the bound to 6, rejected the real records as too low,
found nothing more and accepted. Result: `durable_lsn = 1` with 5 acknowledged, reported as an
ordinary cut. Payloads that contain this format's frames are not exotic: an output journal
that stores input-journal records raw would do it.

Fix: the bound stays `e`. After the fix M8 finds the witness (record 3, `batch_first = 3`)
and refuses.

### 8.2 Found by reasoning, confirmed by a negative control: the scan stopped at zeros (fixed)

First version: a zero header, or a window without a hit, ended the scan with "last write
only". State M9: damage in acknowledged batch 1; all of batch 2 and the head of batch 3 lost
as one zeroed range, longer than the scan bound; the rest of batch 3 intact. The first
version accepted and left `durable_lsn = 2` of 40 acknowledged (run with the prototype's
`OPEN_WAL_PROTO_NO_ZERO_SKIP` switch).

Fix: the coverage scan of step 3. Zeros are skipped, not trusted, and the scan runs to the
end of the segment. After the fix M9 finds record 13 (`batch_first = 11 > 3`) and refuses.

The default torn-tail rule has the same weakness (section 2.3, case (b)), and so has the
clean-end rule (case (a)). They are outside this design; see decision 8.

### 8.3 Found by reasoning: a frame that swallows what follows (documented, not fixed)

A payload can end with a frame header whose `length` runs past the end of its own record and
over the next real records, with a CRC computed over them. The application writes those next
records itself, so it can compute that CRC. If the record holding the payload is then
damaged, the walk steps over the real records inside the fake frame. Only a deliberately
built payload does this (an accidental one needs a 32-bit CRC to match over bytes not yet
written). Stated as a non-goal in 7.5. The evidence file still holds everything.

### 8.4 States examined that hold (reasoned unless marked)

- **The last write was acknowledged, then damaged** (M3, run). Accepted when the floor
  permits it. Not silent: `Salvaged` names the range. With a correct floor it is refused.
  This is the irreducible case; the document does not claim otherwise.
- **Damage across a batch boundary** (M4, run): the tail of an acknowledged batch and the
  head of the last write. The first surviving record of the last write has `batch_first > e`.
  Refused. Correct: acknowledged records are damaged.
- **A batch that persisted whole without being acknowledged, then a restart** (M7, run). The
  `open` reported it durable, so it is acknowledged from then on, and the next batch
  witnesses it.
- **After audit F1** (failed sync, same-boot reopen reports unsynced records). Those records
  count as acknowledged because `open` reported them. If they are later missing and a newer
  batch survives, the verdict is `AcknowledgedDataFollows`. That is the true description.
- **Stale records from an earlier timeline as false witnesses.** After any cut at expected
  LSN `e0`, leftovers of an interrupted zeroing belong to the write that was cut, so their
  `batch_first <= e0`, and every later expected LSN is `>= e0`. They can never have
  `batch_first > e`. They can only read as "same write", which is what they are.
- **Records of a copied or foreign log in the tail.** Their indexes are unrelated. They can
  cause a false `AcknowledgedDataFollows` (a refusal, the safe direction) or read as "same
  write" and be cut, which removes nothing that belongs to this log's history.
- **Resurrection after the cut.** `[X, segment_size)` is zeroed to EOF under the existing
  single sync. The active segment is the highest, so no later segment exists. Evidence names
  are not segment names (run: reopen with an evidence file present).
- **Crash windows of the salvage** (S6, S7 run; the rest reasoned). Before the rename: a
  leftover `.salvaging` file, truncated by the next attempt. After the rename, before any
  zero: the same `TornMidLog`; a second salvage writes evidence `n + 1`. Zeros partly
  persisted: the same `TornMidLog`, or `StaleBytesCleared` / `Clean` with the same
  `durable_lsn`. After the sync: done.
- **A kept prefix of the unacknowledged batch.** In the E2 state records 2 to 4 of the torn
  batch survive whole and become durable. That is what any crash does with a persisted,
  unacknowledged tail: D3 allows the WAL to lose such records and does not require it to. An
  integrator that resubmits unacknowledged input after a crash already has to cope with both
  outcomes.
- **The request left in place.** It names one position. At an incident at another position it
  does nothing. At a later incident at the same position it applies again (section 5.7, C4).
- **The page cache.** The salvage decides from what `read` returns, like all of recovery. If
  the F1 cache-drop (kickoff P) lands, the salvage must run after it.
- **`reader_at` positions** taken before the restart are gone with the process.

### 8.5 What the review could not settle

- Whether real ext4 or XFS produce H2 at all for a write into a preallocated, unwritten
  extent. LazyFS does; Pebble's comment says cloud block storage does. If they never do, the
  mode is needed only for H3, H4 and exotic storage, and its risk stays the same.
- Whether a lost block always reads as zeros. The design does not depend on it: a garbage
  extent is scanned window by window within the budget.

## 9. Decisions the owner might make differently

1. **The batch index (Part B).** Alternative: no format extension. Then the salvage accepts
   every `TornMidLog` of the active segment (option (a) with the floor, the binding and the
   evidence file); G4 and G12 are dropped, and S2 shows the size of what can go. The API of
   7.3 stays the same without `SalvageRefusal`.
2. **Strict default kept even where the index proves the last write.** Alternative (Pebble):
   with the index present, cut automatically when the damage is confined to the last write and
   report `TruncatedAt`. No operator step for F3, at the price of M3 becoming a default
   behaviour.
3. **One-shot, bound to coordinates.** Alternative: a standing `RecoveryMode` option, as in
   RocksDB. Simpler to call; it can be left on.
4. **An option of `open`.** Alternative: `Wal::salvage(dir, config, request) ->
   SalvageReport` as a separate call (etcd's shape), or a binary. `TailState` then does not
   change and the next `open` reports `Clean`.
5. **A new `TailState` variant.** Alternative: `RecoveryReport::salvage: Option<...>` and
   `TailState::TruncatedAt`. Not a compile break for callers that match on the tail state,
   and for that reason easier to overlook.
6. **Evidence is mandatory and is the cut region only.** Alternatives: a `preserve: false`
   switch for a full disk; a copy of the whole segment (as etcd's `.broken`); a reflink where
   the file system has one.
7. **The floor is a general `open` option (Part A) and mandatory in the request.**
   Alternatives: salvage only; optional everywhere.
8. **The default paths keep their scan.** Alternative, made possible by Part B: let the
   default torn-tail and clean-end paths run the coverage scan and fail when a record of a
   later batch survives beyond the damage (section 2.3, cases (a) and (b) would then be
   fatal). This makes the default stricter and costs one read of the active segment's tail at
   a torn-tail `open` (a clean-end `open` already reads it).
9. **`StaleBytesCleared` keeps erasing without a copy.** Alternative: preserve the erased
   bytes there too, for symmetry. It would write up to a segment at every restart that finds
   stale bytes.
10. **Sixteen bits, saturating, in `reserved`; `format_version` unchanged.** Alternatives:
    24 bits with `rflags`; a version bump, which makes older binaries refuse the log
    (`BadSegmentHeader`) instead of reading it.
11. **Scan budget of 8 damaged extents.** Any small constant; TigerBeetle uses its number of
    concurrent journal writes.
12. **Unmarked logs are refused.** Alternative: a second, explicitly named scope ("whole
    active segment") for logs without the index and for disaster recovery after
    `AcknowledgedDataFollows`. It is decision 1's fallback offered beside the main mode.
13. **Replicas.** Alternative to salvaging a replica's log: `open_seeded` sets the directory
    aside on `TornMidLog` and re-seeds. A replica-crate decision.
14. **The exact side watermark (c1)** as a configuration for deployments that accept two
    syncs per commit and want M3 decided too.
15. **Names**: `acknowledged_floor`, `Salvage`, `Salvaged`, `batch_index`, the evidence file
    name.

## 10. Not verified

- Nothing was run on real hardware, on ext4 or XFS under a block-level fault, or on macOS.
  LazyFS runs used the mount this sandbox provides (LazyFS `045a0b3`, FUSE 3).
- The prototype is not the design of section 7: its salvage is not bound to Part B's verdict
  (the two were prototyped separately), it has no `Salvaged` variant, no
  `BelowAcknowledgedFloor`, and Part A's "decide first, write second" restructuring was not
  built. Tests 4, 5, 9, 12, 14 and 15 of section 7.6 and all mutation rows except the two
  negative controls of 8.1 and 8.2 exist only on paper.
- The crash windows of the salvage were simulated by editing files (S6, S7), not by a power
  cut.
- The side-watermark cost is from this sandbox's virtual disk, where a sync takes about
  40 µs. The ratio, not the numbers, is the finding.
- The cost of the batch index on `append` and of the coverage scan on a large segment was not
  measured.
- Section 8.3 (the swallowing frame) and histories H3 and H4 are reasoned, not built.
- Prior art: read from source, not executed. FoundationDB and sled were not read. Four
  documentation sites were unreachable (section 3.1). RocksDB's behaviour was read at
  `3d85999`; the wiki page describing the modes may lag the code.
- The claim that no decoder checks the reserved bytes was checked by search in `src/`,
  `tests/differential.rs`, `fuzz/fuzz_targets/` and the replica crates, not by a test.

## 11. Independent critique (2026-12-25)

By a second agent, working in a scratch worktree of `f190a8a` with the prototype diff applied
and extended. Its additions to the prototype are saved as
`/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad/qcrit_critique_prototype.diff`
(the scratch directory is not durable). Status words as at the top of this file.

### 11.1 Findings

Blockers (the design as written would have been built wrong, or its contract would have
stopped the implementing agent):

1. **G2 was not achievable as written** (read, then prototyped). `open` creates the directory
   and `LOCK`, and performs the F10 rename, before recovery reads anything. Fixed in 7.1: a
   pre-check for a missing directory, the rename deferred behind the floor check, `LOCK`
   named as the one permitted side effect.
2. **Byte-exact tests missed** (run, E1). The proposal listed `tests/torn_common` and
   `tests/lazyfs_torn.rs`. With the index on, `tests/torn_fabricated.rs` fails 5 of 5 and
   `tests/stale_tail.rs` fails 1 of 9 as well. `tests/fsync_fault_gate.rs` compares with the
   same encoder in two places (read; it runs only under the EIO shim and was not run). A
   contract that did not authorize those edits would have stopped its agent, or invited a
   weakened comparison.
3. **Test 4 asserted something false** (run, C5): after a crash that persisted part of the
   zeros and left the same `TornMidLog`, the second salvage's evidence file is not the
   pre-salvage tail. G10 and test 4 reworded.

Majors:

4. **A false `AcknowledgedDataFollows` for a genuinely unacknowledged torn batch** (run, C2).
   A frame embedded in the damaged record's payload, with a far LSN and index 1, read as a
   later batch. Section 8.1 had fixed the dangerous direction only. Fixed by the plausibility
   test of 7.3 step 3.2 (prototyped: C2 is then accepted, M1 to M11 are unchanged).
5. **The same embedded frame makes today's default fail** (run, C3, no index involved): a torn
   **last** record with an aligned valid frame in its payload gives `TornMidLog` on `main`
   although nothing follows it. Not F3 and not changed here; with Part C such a state can be
   salvaged, because the coverage scan does not count the frame.
6. **G12 was false** for complete loss of every later batch (run, C1). Reworded; the floor is
   the only defence and the document now says so at G12.
7. **The binding to one failure is weaker than claimed** (run, C4). Sections 5.7 and 8.4
   corrected. No code remedy adopted; see 11.4.
8. **The scan budget did not bound the scan** as written in 7.3 (read against the prototype,
   which was stricter than the text). Text fixed; row 28 added.
9. **Mutation rows 13, 15, 18, 19 and test 9 could not fail** as specified. Each respecified
   in place. Tests 6 and 12 could not see a premature zero write on a clean tail or a
   premature sync anywhere; a `strace` case was added.
10. **Undefined results:** `evidence_seq` in a floor refusal, `last_valid_dropped` with nothing
    counted, a physically short active segment, and whether the request's floor applies when
    the request has no effect. Defined in 7.3.

Checked and found sound:

- "0 = not recorded, old binaries ignore it": no decoder, reader, recovery path, reference
  parser, fuzz generator, replica path or harness validator reads bytes 18 and 19 (run, E1:
  only the byte-exact comparisons above fail).
- A batch split across segments, many appends before one commit, a reopen, a batch that
  persisted whole before a restart, the F1 state, leftovers of an interrupted zeroing: no
  history was found or built in which the index proves "same batch" for a record of a later
  batch, or "later batch" for a record of the last write of this log. The two ways to a wrong
  answer are complete loss of the later batches (finding 6) and bytes that are not records of
  this log (finding 4).
- A hot copy with zeros in the first 8 bytes of an acknowledged batch's first header is
  refused with a witness (run, C6). Safe; the copy cannot be opened without restoring again.
- Crash windows of the salvage converge to `durable_lsn = e - 1` (S6, S7 by the author; C5).
  D12: the sealed check precedes everything. D10: the cut ends in the ordinary zero write to
  the end of the segment under §8.1 step 5's one sync.
- Part A: a floor above `durable_lsn` after the loss of an unacknowledged tail cannot occur
  with a floor that is a lower bound on acknowledged LSNs; a floor below `oldest_lsn`, a
  seeded cold start, and the replica crate's `open_seeded` (which passes no floor) behave as
  7.1 says (run, A1, A6; replica suite unedited).

### 11.2 What was run

| Id | What | Result |
|---|---|---|
| base | the author's `f3_proto` and `f3_marker` tests | pass as reported |
| E1 | index written by every `append`; `cargo test --features fuzzing`; `-p open-wal-replica -p open-wal-replica-harness` | root: only `torn_fabricated` (5) and `stale_tail::n3h` fail; replica and harness: all pass |
| C1 | 20 acknowledged; flip in record 7; batches 3 and 4 zeroed to the end | verdict "last write only", `durable_lsn = 6` |
| C2 | torn last batch, damaged record embeds a frame with LSN 900 | index 1: `LaterUnitFollows`; index 0: "unmarked"; with the plausibility test: accepted, `durable_lsn = 1` |
| C3 | default `open` (classifier of `main`): torn last record with an embedded aligned frame | `TornMidLog` |
| C4 | salvage, 3 new acknowledged records, flip in the record at X, the old request still set | strict: the same `TornMidLog { 1, 3256 }`; with the request: `durable_lsn = 4` of 7 |
| C5 | evidence `.0` present, zeros persisted from offset 9400 on | strict: same `TornMidLog`; second salvage writes `.1`, which differs from the pre-salvage tail |
| C6 | hot-copy shape | `LaterUnitFollows`, refused |
| C7 | torn last batch of 70,000 empty records | "saturated marker", refused; the scan of 1.7 MB took 63 ms (debug build) |
| A1 to A8 | Part A prototype (plan / write split, deferred rename, pre-check): cold start with and without a seed, clean, torn tail, stale bytes, incomplete highest file, checkpointed prefix, dry run, `TornMidLog` precedence | as the rules of 7.1 say; bytes and listing unchanged on every refusal |
| suite | the same Part A prototype with the index off: `cargo test --features fuzzing`, the three `strace` scripts, `-p open-wal-replica` | 238 root tests pass unedited (the only failures were the prototype's own env-var tests); the three scripts pass, including the discard case; replica 168 pass |

### 11.3 Not verified

- Nothing on LazyFS, on macOS, under the EIO shim, or with a fuzz target. The LazyFS torn
  harness was not re-run with the index or the salvage.
- Part A was prototyped before kickoff P exists on `main`; the combination was read, not run.
- The plausibility test was run on the cases above only; no property test, no fuzzing.
- The combined Part B + Part C design (verdict bound to the request, `Salvaged`, the evidence
  step after the verdict) still does not exist as code.
- Costs: the index on `append` (the prototype recomputes the CRC, so its cost says nothing),
  the coverage scan on a 128 MiB segment.
- The swallowing frame of 8.3 was not built.
- clippy, fmt, MSRV on any prototype.

### 11.4 Still open (designer or owner)

1. The plausibility test (finding 4) is the critic's addition to the accepted design. It is in
   kickoff Q2; the designer can strike it, at the price of C2.
2. A stale request at the same coordinates (finding 7). Options not adopted: refuse when an
   evidence file for the coordinates exists that the current tail does not match; carry the
   damaged header's bytes in the request. Both need more API.
3. Whether the default should use the plausibility test too (finding 5). It would turn some
   false `TornMidLog` results into `TruncatedAt`. Decision 8 keeps the default scan unchanged,
   so it is in neither kickoff.
4. Saturation at 65,534 (C7). Decision 10 (16 bits) stands; 24 bits with `rflags` would move
   the limit to 16 million records per commit.
5. The budget of 8 also counts every hole that is followed by a record which does not start at
   the back-off offset, so a torn write with more than about 8 lost blocks is `TooDamaged`.
   The constant is decision 11.
6. Deferring the F10 rename changes what a failed `open` leaves behind (7.1). The alternative
   is to keep the rename where it is and exclude it from G2.
