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
}
```

A `TruncatedAt` tail is *normal* after a crash and worth logging, but requires
no action: nothing at or below any previously returned `durable_lsn` was lost.

`TailState` is an exhaustive enum: match every variant and the compiler tells
you when a release adds one (which is therefore a breaking change).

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
