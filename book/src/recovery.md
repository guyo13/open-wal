# Recovery

Recovery is not an error path bolted on afterwards — it is the other half of
the durability contract, and most of this crate's engineering (and testing)
lives here. It runs inside every `Wal::open`, before the handle is returned.

## What `open` does

1. **Discover.** List the directory, collect `*.wal` segment files, parse each
   base LSN from the filename, and sort. (Never trusting directory iteration
   order — recovery must be deterministic.)
   Then, for every segment file and before reading a byte of it, `open` asks
   the kernel to **release the file's cached pages**
   (`posix_fadvise(…, POSIX_FADV_DONTNEED)`; Linux and Android only), so that
   recovery reads what the disk holds and not what an earlier failed write
   left in memory (see
   [Reopening after a failed sync](durability-model.md#reopening-after-a-failed-sync)).
   The cost: every restart reads the whole log from the disk, and the pages
   are also evicted for any other process that was reading the files. The
   kernel may decline (a page mapped by another process stays), and `open`
   does not check. If the call itself fails with anything other than "not
   supported", `open` returns `Io`, and the error text names `posix_fadvise`;
   a sandbox that forbids the `fadvise64` system call is the one known cause.
2. **Validate headers.** Each segment starts with a checksummed header written
   and synced at creation. A corrupt header on a sealed segment is fatal. One
   special case is forgiven: a highest-base file with a bad header and
   **nothing but zeros after it** is the residue of a crash *during* segment
   creation. It holds no record, so recovery sets it aside: the file is renamed
   to `<name>.wal.discarded` and the previous segment becomes the active one.
   It is never deleted. If a single byte after the header is non-zero, the file
   may hold records, and `open` fails with `BadSegmentHeader` and leaves the
   file exactly as it is. See [Set-aside files](#set-aside-files) below.
3. **Scan records.** Each segment's records are walked in order, checking
   length bounds, CRC-32C, and LSN continuity, until the end-of-records
   sentinel (an all-zero header in the pre-allocated zero region).
4. **Handle the tail** — see below. Whatever the tail looks like, recovery
   then **zeroes the active segment from the end of the records to the end of
   the segment**, every time, so that nothing a later commit could run into is
   left behind. Sealed segments are never written.
5. **Check cross-segment continuity.** The last LSN of each segment must be
   exactly followed by the next segment's base. An internal gap is fatal
   (`ContiguityViolation`).
6. **Make it durable.** Recovery accepts what it can *read*, and a read comes
   from the page cache whether or not the bytes ever reached the disk — records
   written by a process that died before its `fdatasync` returned look exactly
   like committed ones. So before `open` returns, it syncs **every** segment it
   kept (`fdatasync`; `F_FULLFSYNC` on macOS) and fsyncs the directory. The
   rule: `open` never reports a `durable_lsn` that covers anything it has not
   made durable. (A brand-new log skips this — creating it already synced
   everything.) If one of these syncs fails, `open` returns `FsyncFailed` (or
   `Io` for the directory); no handle exists, and the durability of what it was
   syncing is unknown.
7. **Make the directory itself durable.** As its last step, every successful
   `open` — of a new log or an existing one — fsyncs the directory's *parent*,
   so the directory's own entry survives a power loss. Two cases are skipped
   silently: a directory that already existed whose parent cannot be opened
   (`PermissionDenied`), and a parent whose file system has no directory fsync
   (the fsync returns `EINVAL`). Any other failure is `Io` from `open`.

The result is a `(Wal, RecoveryReport)` pair:

```rust,ignore
use open_wal::TailState;

let (wal, report) = Wal::open(dir, WalConfig::default())?;
println!(
    "recovered LSNs {}..={} across {} segment(s)",
    report.oldest_lsn, report.durable_lsn, report.segments_scanned
);
match report.tail_state {
    TailState::Clean => { /* the common case */ }
    TailState::TruncatedAt { segment_base, offset } => {
        // A torn tail (crash mid-write) was truncated and durably zeroed.
        // Only un-committed records were lost.
        eprintln!("torn tail truncated in segment {segment_base} at byte {offset}");
    }
    TailState::StaleBytesCleared { segment_base, offset, first_stale } => {
        // The records ended cleanly, but non-zero bytes followed them and
        // were erased. Compare `report.durable_lsn` with what you were
        // acknowledged.
        eprintln!(
            "stale bytes cleared in segment {segment_base}: records end at byte {offset}, \
             first stale byte at {first_stale}"
        );
    }
    TailState::Salvaged {
        segment_base,
        offset,
        first_dropped,
        last_valid_dropped,
        valid_dropped,
        evidence_seq,
    } => {
        // Only after an `open` with a `Salvage` request: the log was cut
        // at the damage. The erased bytes are in the evidence file.
        eprintln!(
            "salvaged segment {segment_base} at byte {offset}: records from {first_dropped} \
             on were removed ({valid_dropped} intact, the last of them {last_valid_dropped}); \
             evidence file number {evidence_seq}"
        );
    }
}
```

A `TruncatedAt` tail is *normal* after a crash and worth logging, but requires
no action: nothing at or below any previously returned `durable_lsn` was lost.

`TailState` is an exhaustive enum: match every variant and the compiler tells
you when a release adds one (which is therefore a breaking change).

`Salvaged` is reported only by an `open` that you gave a `Salvage` request; a
plain `Wal::open` never returns it. See
[Salvaging a diagnosed `TornMidLog`](#salvaging-a-diagnosed-tornmidlog).

## `StaleBytesCleared` — what it means for an operator

On every `open` of an existing log, recovery looks at the active segment from
the end of the records to the end of the segment. If it finds a non-zero byte
there, `open` still succeeds and reports

```text
TailState::StaleBytesCleared { segment_base, offset, first_stale }
```

where `offset` is where the records end and `first_stale` is the first
non-zero byte found. It means exactly this: **non-zero bytes followed the end
of records in the active segment and were erased. Nothing at or below the
reported `durable_lsn` was removed.**

Three known causes:

- the storage lost or reordered the writes of a batch that was never
  acknowledged (for example its first block did not reach the disk and later
  blocks did);
- an earlier recovery was interrupted while it was zeroing the tail;
- the directory was restored from a copy taken while the writer was running.

The same bytes can also come from a zeroed block **inside acknowledged data**.
The on-disk format cannot tell these cases apart: the log ends at the zero
block, the records after it are erased, and this report is the only trace. So
when you see `StaleBytesCleared`, **compare `report.durable_lsn` with the last
LSN you were acknowledged** (your downstream cursor, your snapshot, the LSN a
backup was meant to contain). If it is lower, acknowledged data was lost by the
storage or by the copy, and you are in restore-from-backup territory. If it is
not lower, log the event and carry on.

A second `open` right after the first reports `Clean`: the report is given
once, by the `open` that erased the bytes.

## Refusing a log that ends too early

`StaleBytesCleared` and `TruncatedAt` are reports given **after** the tail was
erased. If you know an LSN that was acknowledged, you can have `open` compare
first: pass it as
[`acknowledged_floor`](getting-started.md#the-acknowledged-floor).

`open` then works in two phases. It first reads everything it needs to decide:
the directory, every header, every record, and the active segment's tail. Any
error it finds there (`TornMidLog`, `Corruption`, `BadSegmentHeader`,
`ContiguityViolation`) is returned as usual. Then it compares the `durable_lsn`
it is about to report with your floor. Only if the floor is met does it write:
set an incomplete segment file aside, clear the active segment's tail, sync.

If the log ends below the floor, `open` returns

```text
WalError::BelowAcknowledgedFloor { floor, recovered, tail_state }
```

and has written nothing: the torn or stale bytes are still in the active
segment, an incomplete segment file still has its name, and no directory or
segment was created. `recovered` and `tail_state` are what an `open` without
the floor would report. No handle exists and the directory lock is released.

What to do with it: acknowledged records are missing from this log. Keep the
directory (it is the evidence, and a copy of it may be all that is left of
those records), and restore from a backup or re-seed from a replica. Opening
again without the floor accepts the loss: recovery clears the tail and carries
on from `recovered`.

The floor is your knowledge, not the WAL's. It cannot be checked, an LSN from
`append` must never be used for it, and a floor that is too low lets a loss
above it through. Without a floor, `open` behaves as described in the rest of
this chapter.

## Torn tail vs. mid-log corruption — the crucial distinction

A crash mid-`commit` leaves a partially written record at the physical tail of
the active segment. That record was never covered by a returned `commit`, so
dropping it is correct. Recovery detects it (bad length or CRC), **truncates**
at that point, and then durably **zeroes everything from the truncation point
to the end of the segment**. The zeroing matters: without it, a *stale but
CRC-valid* record from an earlier generation could lurk past the tail and be
"resurrected" as if it were live data on some later recovery.

The same zeroing happens when the tail is **not** torn. A clean end is an
all-zero record header, and an all-zero header says nothing about the bytes
after it: a batch can lose its first block and keep the rest. So recovery
does not trust it. It reads the rest of the active segment once (to be able to
tell you, see `StaleBytesCleared` above) and then writes zeros over it
unconditionally — also when the read found nothing, because a read is served
from the page cache and the page cache can disagree with the disk after an
earlier failed sync. The zeros are synced before `open` returns.

Corruption *before* the tail is a different animal entirely. If a record fails
validation but a valid record still exists after it, the bad record cannot be
a torn tail — data after it was genuinely written and acknowledged. Truncating
there would silently discard acknowledged records. Recovery instead fails
loudly with `TornMidLog` (or `Corruption` in a sealed segment, which can never
contain a torn tail). This is deliberate: **mid-log corruption means the
storage lied**, and the correct response is to stop and involve the operator —
restore from backup or accept explicit, visible data loss — not to quietly
shrink the log.

There is one state in which `TornMidLog` is returned although nothing
acknowledged is damaged: a commit batch that was **never acknowledged** and
reached the disk with a middle part missing. Its first records are there, one
is damaged, and later records of the same batch are intact after it. Those
bytes look like damage to an acknowledged record, and a plain `open` treats
them that way. The next section is the procedure for that state.

## Salvaging a diagnosed `TornMidLog`

`open` stays strict unless you ask otherwise, for one failure at a time. The
request is a `Salvage` value passed to `OpenOptions::salvage`. It names the
`TornMidLog` a strict `open` has just returned and carries an acknowledged
floor.

### What the WAL can and cannot tell

Every record carries its position in its commit batch (the
[batch index](on-disk-format.md#records)). From a record's LSN and its index,
recovery computes the LSN of the first record of that record's batch. A commit
never writes a record of the next batch before the previous batch's sync has
succeeded. So, with `e` the LSN the damaged record should have had:

- An intact record after the damage whose batch starts **after** `e` proves
  that the damaged record had been synced. Acknowledged data is damaged. The
  request is refused.
- If every intact record after the damage belongs to the batch that contains
  `e`, the damage is confined to one batch, the last one written to the
  segment. **The WAL cannot know whether that batch had been acknowledged.**
  Only your floor speaks to that.

### The procedure

1. **Open strictly.** `Wal::open` returns
   `WalError::TornMidLog { segment, offset }`. Nothing was written.
2. **Decide, with the floor.** Find the highest LSN you know was acknowledged:
   the last LSN `commit` returned to a caller that recorded it, your durable
   snapshot's LSN, downstream cursors, and the durable LSN of every replica
   (read with their receivers stopped, see
   [External access](external-access.md#replication-what-v1-gives-you-and-what-it-doesnt)).
   If you know of none, the floor is `Lsn(0)`, and you are accepting the first
   limit in the list below.
3. **Open once with the request,** built from the error of step 1 and the
   floor of step 2.

```rust,ignore
use std::path::Path;

use open_wal::{Lsn, RecoveryReport, Salvage, TailState, Wal, WalConfig, WalError};

/// `floor`: the highest LSN you know was acknowledged, read **now** (replicas
/// with their receivers stopped, the durable snapshot, downstream cursors).
fn open_or_salvage(
    dir: &Path,
    config: WalConfig,
    floor: Lsn,
) -> Result<(Wal, RecoveryReport), WalError> {
    // 1. The strict open, always first.
    let (segment, offset) = match Wal::open(dir, config) {
        Err(WalError::TornMidLog { segment, offset }) => (segment, offset),
        other => return other,
    };

    // 2. The request: the coordinates of the error just returned, and the
    //    floor. Build it here, use it once, do not store it.
    let request = Salvage {
        segment,
        offset,
        acknowledged_floor: floor,
    };

    // 3. One open with the request.
    match Wal::options().salvage(request).open(dir, config) {
        Ok((wal, report)) => {
            if let TailState::Salvaged {
                first_dropped,
                last_valid_dropped,
                valid_dropped,
                evidence_seq,
                ..
            } = report.tail_state
            {
                // The log was cut. It now ends at `report.durable_lsn`, which
                // is `first_dropped - 1`. Log this: the next `open` reports
                // `Clean`.
                eprintln!(
                    "salvaged: records from {first_dropped} on were removed \
                     ({valid_dropped} intact, the last of them {last_valid_dropped}); \
                     evidence file number {evidence_seq}"
                );
            }
            Ok((wal, report))
        }
        Err(WalError::SalvageRefused { reason, .. }) => {
            // Nothing was written. `AcknowledgedDataFollows`: acknowledged
            // records are damaged; restore from a backup or re-seed.
            eprintln!("salvage refused: {reason}");
            Err(WalError::SalvageRefused {
                segment,
                offset,
                reason,
            })
        }
        Err(WalError::BelowAcknowledgedFloor {
            floor,
            recovered,
            tail_state,
        }) => {
            // Nothing was written. The cut would have ended the log at
            // `recovered`, below what you were acknowledged.
            eprintln!("salvage would end the log at {recovered}, acknowledged {floor}");
            Err(WalError::BelowAcknowledgedFloor {
                floor,
                recovered,
                tail_state,
            })
        }
        Err(e) => Err(e),
    }
}
```

### What an accepted request does

In this order:

1. `open` reads the whole log as usual, and then the rest of the active
   segment after the damage. It decides. Up to here nothing is written.
2. It compares the LSN the log would end at (`e - 1`) with the floor. Below the
   floor: `BelowAcknowledgedFloor`, nothing written.
3. It copies the bytes it is about to erase, from the damage to the end of the
   segment, into an **evidence file** in the WAL directory, syncs that file,
   gives it its final name and fsyncs the directory.
4. Only then it writes zeros from the damage to the end of the segment.
5. It syncs the log and the directory as every recovering `open` does, and
   returns.

### What `Salvaged` reports

```text
TailState::Salvaged {
    segment_base, offset,
    first_dropped, last_valid_dropped, valid_dropped,
    evidence_seq,
}
```

- `offset` is where the log was cut; it is the `offset` of the `TornMidLog`.
- `first_dropped` is the lowest LSN removed. `report.durable_lsn` is
  `first_dropped - 1`.
- `valid_dropped` is the number of **intact** records removed, and
  `last_valid_dropped` the highest LSN among them (`first_dropped - 1` if there
  was none). Damaged records cannot be counted, so the batch may have held more
  records than `first_dropped..=last_valid_dropped`.
- `evidence_seq` is the number at the end of the evidence file's name.

The report is given once. The next `open` finds a zero tail and reports
`Clean` with the same `durable_lsn`. Log the report when you get it.

### When the request is refused

`WalError::SalvageRefused { segment, offset, reason }` means the request named
the damage correctly and the WAL will not cut there. Nothing was written: no
evidence file, no zeros, no sync. A strict `open` still returns the same
`TornMidLog`. The reasons:

- `AcknowledgedDataFollows { lsn, offset }`: the intact record `lsn` after the
  damage belongs to a later batch. Acknowledged data is damaged. Restore from
  a backup or re-seed from a replica.
- `NoBatchInformation { lsn, offset }`: the intact record `lsn` after the
  damage has no usable batch index. Either it was written by a version of the
  crate that did not record the index, or it sits beyond position 65,534 of a
  very large batch.
- `TooDamaged`: the bytes after the damage hold more than 8 separate stretches
  that do not parse as records.
- `RollHadStarted { base }`: next to the damaged segment the directory holds an
  incomplete segment file with a higher base (what a crash inside a roll
  leaves). The writer creates the next segment only after it has synced the
  one it leaves, so the damaged record had been synced. The file is left under
  its own name.

`BelowAcknowledgedFloor` means the WAL would have cut, and the cut would end
the log below your floor. Its `recovered` field is where the log would have
ended, and its `tail_state` is the `Salvaged` report the cut would have given.

A request has an effect only when recovery reaches `TornMidLog` in the active
segment at exactly the `segment` and `offset` it names. In every other case
`open` returns what it returns without the request: a `TornMidLog` at other
coordinates, `Corruption` in a sealed segment, a log that opens normally. The
request's floor still applies to that result.

### Evidence files

An evidence file is named

```text
<segment file name>.salvaged.<offset, 20 digits>.<n>
```

for example `00000000000000000001.wal.salvaged.00000000000000000544.0`. It
holds the bytes of the active segment from the cut to the end of the segment,
as the salvaging `open` found them. `n` is the smallest number not yet used for
that segment and offset, starting at 0, so a second salvage at the same place
does not replace the first file.

- The WAL never reads, writes or deletes an evidence file again. `checkpoint`
  and later segment rolls leave it alone. **It is yours to delete.**
- It is as large as the erased tail, which can be nearly a whole segment.
  Salvaging needs that much free space in the WAL directory. If the copy
  fails, `open` returns `Io` and the active segment has not been written.
- While it is being written the file is named `<segment file name>.salvaging`.
  If you find one, a salvage was interrupted before it erased anything. The
  next salvage of that segment overwrites it; otherwise nothing touches it.
- It is not part of a backup. See [External access](external-access.md#backup).

If the machine fails during a salvage, open strictly again. Either the same
`TornMidLog` comes back, and you repeat the procedure with a floor read again,
or the log opens and ends at `first_dropped - 1`. After such a repeat there
are two evidence files for the same offset: the lowest-numbered one holds the
tail as it was before the first attempt, and a later one can hold zeros where
the first attempt had already erased.

### Limits

Read these before you use the mode. They are part of its contract.

- **It can remove acknowledged records in two cases the WAL cannot see.** One:
  the damaged batch was the last one written and had been acknowledged, or had
  been reported as durable by an earlier `open`. Two: every later batch was
  destroyed completely, so no intact record of a later batch is left to prove
  anything. **Only the floor refuses these.** A floor of `Lsn(0)` accepts them.
- **The coordinates do not identify one incident.** After a salvage at an
  offset, the next record you write starts at that offset. If that record is
  damaged later, the strict `open` returns the same `segment` and `offset`
  again. A request you stored from the first incident would then apply to the
  second one, with its old floor, and could remove records acknowledged in
  between. Build the request from the error you have just been given and a
  floor you have just read, and do not keep it in a configuration file.
- **A batch of more than 65,534 records can be refused** with
  `NoBatchInformation`.
- **A torn write with more than about 8 lost blocks is refused** with
  `TooDamaged`.
- **A payload can hide records from the check.** If a damaged record's payload
  was built to contain a valid record frame whose length runs over the records
  that follow it, those records are not examined. The evidence file still holds
  every erased byte.
- **Logs written before the batch index existed are refused**
  (`NoBatchInformation`). There is no fallback mode.
- **With replicas, the floor must be at least the highest durable LSN of any
  replica,** read with the receivers stopped. A replica that is ahead of a
  salvaged primary is a former primary and must be re-seeded.
- **Evidence files are not part of a backup set,** are as large as the erased
  tail, and are yours to delete.

Not covered by the mode at all: damage in a sealed segment (`Corruption`),
anything after a record with LSN `u64::MAX`, a bad segment header, a gap
between segments. Those errors are returned whatever request you pass.

## Properties you can rely on

- **Deterministic and idempotent.** Recovery is a pure function of the on-disk
  bytes — no clocks, no environment. Opening the same directory repeatedly
  converges: the second recovery sees what the first left and changes nothing.
- **Bounded.** Recovery never panics, reads out of bounds, or scans/allocates
  unboundedly — for *any* input bytes, including adversarial ones. The parser
  is fuzzed continuously and cross-checked against an independent reference
  implementation.
- **Honest about durability.** The `durable_lsn` in the `RecoveryReport` is
  durable in the same sense as one returned by `commit`: `open` synced what it
  covers before reporting it. The price, on every reopen: one sync per segment
  plus one directory fsync, and **a rewrite of the active segment's tail** (up
  to one whole segment of zeros, read once and written once). On a 128 MiB
  segment that is a fraction of a second, on a 1 GiB segment about a second or
  more; size `segment_size` with your restart budget in mind. It also means
  that every restart turns the active segment's unwritten extents into written
  ones, and that snapshot, thin-provisioned or copy-on-write storage takes up
  to a full-segment delta per restart.
- **Can refuse a read-only log.** Because every recovering `open` writes the
  active segment's tail, opening a log on a read-only medium fails with `Io`,
  and re-extending a physically short active segment can fail with `ENOSPC`.
- **Frugal with memory.** Recovery never loads payloads into memory; it keeps
  only a small per-segment index. Opening a multi-GB log does not OOM.
- **Read-back fidelity.** What replay yields after recovery is exactly what
  was committed: same records, same order, byte-identical.

These are user-facing distillations of invariants D1–D12; the precise
normative statements and their test mapping are in
[§4 of the design spec](https://github.com/guyo13/open-wal/blob/main/docs/wal_design_v7.md).

## One operational note: reopening after a crash

When a writer process dies, the OS releases its directory lock during process
teardown — which can complete slightly *after* the process is otherwise gone.
A supervisor that restarts the writer immediately may see a brief, spurious
`WalError::Locked` on the first `open`. Retry with a short backoff (up to
about a second) before treating `Locked` as a genuine concurrent writer.

## Set-aside files

A crash while a segment is being created (at a cold start, or when a commit
rolls to a new segment) can leave a file with the segment's name and no valid
header. The next `open` renames it to `<name>.wal.discarded`, for example
`00000000000000000042.wal.discarded`, and carries on with the previous segment.
The rename is one of `open`'s writes, so it happens only once `open` has read
the whole log without an error and the acknowledged floor, if you passed one,
is met. An `open` that fails or is refused leaves the file under its own name.

- The WAL never reads, writes or deletes a `.discarded` file again, and a new
  segment with the same number does not collide with it. **It is yours to
  delete.** Each one is as large as a segment (or empty), and one is left per
  crashed create, so remove them as part of routine cleanup.
- `open` sets a file aside only when everything after its 64-byte header is
  zero. Otherwise it returns `BadSegmentHeader` and touches nothing: a segment
  that may contain records is never removed or hidden behind your back. Look at
  the file before you decide what to do with it.
- If something that is not a file already has the `.discarded` name (a
  directory), `open` fails with an I/O error.

The other files recovery can leave in the directory are the
[evidence files](#evidence-files) of a salvage.
