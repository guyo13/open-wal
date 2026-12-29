# External readers, backup, and replication

The log is single-writer, but its on-disk format is deliberately *tailable*:
records are self-describing, LSN-stamped, and CRC-protected, and **sealed
segments are immutable** — once a newer segment exists, a sealed segment's
bytes never change until a checkpoint deletes the whole file. That immutability
is what makes everything in this chapter safe.

This chapter covers what v1 supports directly, the one hazard every external
consumer must understand, and where the crate's responsibility ends.

## The durability-visibility gap — the central hazard

The writer's `write(2)` makes bytes visible in the OS page cache *before* the
`fdatasync` that makes them durable. A concurrent reader (another process
tailing the files, or even a thread reading between the writer's `write` and
sync) can therefore see records that are complete and **CRC-valid but not yet
durable**. On power loss, those records vanish.

**A valid CRC proves integrity, not durability.** Any consumer whose actions
must never outrun the primary's durable state — a replica, a downstream system
receiving acknowledgements — must consume only up to the **published durable
watermark**, no matter how many valid-looking records are visible past it.
(A pure backup consumer is the exception; see below.)

## Publishing the watermark: `DurabilityObserver`

The writer publishes its watermark through a pluggable observer. `Wal` is
generic over it — `Wal<O: DurabilityObserver = NullObserver>` — and the
default `NullObserver` compiles to nothing, so you pay for the hook only if
you use it. The observer fires on the writer thread at the end of each
`commit`, strictly *after* durability has advanced, so it can never affect the
durability guarantees; it receives a monotonic `durable_lsn`.

```rust,ignore
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use open_wal::{DurabilityObserver, Lsn, Wal, WalConfig};

/// Publishes the durable watermark to an atomic another thread reads.
struct WatermarkPublisher(Arc<AtomicU64>);

impl DurabilityObserver for WatermarkPublisher {
    fn on_durable(&mut self, durable_lsn: Lsn) {
        // Contract: cheap, non-blocking, no I/O, must not panic.
        // A release-store (or a queue push) is the intended shape.
        self.0.store(durable_lsn.0, Ordering::Release);
    }
}

let watermark = Arc::new(AtomicU64::new(0));
let (mut wal, _report) = Wal::open_with(
    dir,
    WalConfig::default(),
    WatermarkPublisher(Arc::clone(&watermark)),
)?;
```

Keep `on_durable` to exactly that shape — an atomic store or a queue push. It
runs synchronously inside `commit`, so blocking or doing I/O there puts your
observer's latency on the commit path. The observer carries only the
*watermark*; shipping actual record bytes is a separate consumer's job,
reading via a `Reader` up to the watermark it was handed.

## Backup

Backup needs no watermark and no coordination beyond retention:

1. **Sealed segments:** copy freely, any time, in any order — they are
   immutable, so a copy is coherent by construction. You can checksum one once
   and trust it until it is deleted.
2. **Active segment:** copy it as-is, even mid-write. The copy may end in a
   torn record; that is fine, because restoring is just running normal
   recovery — `Wal::open` on the copied directory truncates the torn tail and
   yields a consistent dense prefix.

**Restoring** is copying the files back into a directory and calling
`Wal::open` on it. Your copy tool does not need to sync anything: a copy leaves
the files in the page cache, and `open` syncs every segment and fsyncs the
directory before it reports `durable_lsn` — `open` is what makes the restored
log durable. It also fsyncs the restored directory's parent, so the directory's
*own* entry is durable too; your restore procedure does not need to. What is
still your job: finish the copy before you call `open` (it syncs the files it
finds and cannot know one is missing or short), and note the two cases where
`open` skips the parent fsync without telling you — the parent cannot be opened
(`PermissionDenied`), or its file system has no directory fsync (`EINVAL`, e.g.
a read-only image such as squashfs). In those cases, and when the path you pass
is a symlink, the directory's own entry is the deployment's responsibility.

A copy of the **active** segment taken while the writer is running can also
contain a block of zeros followed by later records (the copy read that block
before the writer filled it). The restoring `open` ends the log at the zeros,
erases what follows and reports `TailState::StaleBytesCleared`. The WAL cannot
tell a block the copy missed inside acknowledged data from an unacknowledged
tail, so after a restore **compare the reported `durable_lsn` with the LSN the
backup was meant to contain**, and treat a lower value as an incomplete backup.
See [Recovery](recovery.md#stalebytescleared--what-it-means-for-an-operator).
Note also that every `open` of an existing log rewrites the active segment's
tail with zeros, which costs up to one segment of new blocks on snapshot or
thin-provisioned storage.

A backup taken this way may include a few records that were never durable on
the primary (the visibility gap above). For backup that is harmless: the
restore is still an internally consistent log. Only if a backup must match an
exact durability point do you need to trim to the watermark.

Schedule copies against your [checkpoint cadence](checkpointing.md) so a slow
copy isn't undercut by segment deletion.

**Evidence files are not part of a backup.** A
[salvage](recovery.md#salvaging-a-diagnosed-tornmidlog) leaves
`<name>.wal.salvaged.<offset>.<n>` files in the WAL directory (and an
interrupted one a `<name>.wal.salvaging` file). They are not segments: a
restore does not need them and `open` never reads them. Each is as large as
the tail that was erased, up to nearly a whole segment. Copy them somewhere
else if you want to keep them for analysis, and delete them from the WAL
directory when you are done; the WAL never does. The same holds for
`.wal.discarded` files.

## The retention floor: gap is fatal

A checkpoint can delete segments a lagging reader still needs. When a reader's
next-expected LSN is older than the oldest available LSN, it must **fail
loudly** — silently skipping to the oldest available record would be silent
data loss on the consumer's side. The in-process `Reader` enforces this
(`reader_from` an already-reclaimed LSN errors), and any external reader you
write must do the same. Recovery from a gap is operational: re-seed the
consumer from a fresh snapshot or backup. The v1 writer does not track or wait
for readers; retention margin is integrator policy.

## Replication: what v1 gives you and what it doesn't

v1 supports **in-process log shipping**: a consumer in the writer's process
learns the watermark from the observer (or your own cursor), reads newly
durable records with a `Reader`, copies them out (`.to_vec()` — the network
serialization boundary pays that copy anyway), and ships them. The one
inviolable rule: **never ship a record above `durable_lsn`** — otherwise a
power loss on the primary leaves the replica *ahead* of the primary, which is
divergence.

What v1 does **not** include: a cross-process watermark channel (so
*replication* readers in another process are deferred — cross-process
*backup* is fine, as above), the transport, the replica-ack protocol, and
failover. The crate's responsibility ends at providing committed records in
order plus a truthful watermark, `oldest_lsn()` (so a shipper can tell
"serve from the log" from "the replica must re-seed"), a `reader_from` that
seeks straight to the segment containing `from`, a
[resumable reader position](writing-and-reading.md#resuming-a-reader) so a
shipper serving catch-up in bounded chunks does not rescan a segment prefix per
chunk, and a cold-start
[`seed`](getting-started.md#open-time-options) so a replica can mirror the
primary's LSN space. Async primary/replica replication on top of those is the
companion `open-wal-replica` crate's job; operating it (checkpoint policy,
re-seed, manual failover) is the [next chapter](replication.md).

**Salvaging a primary that has replicas.** If the primary's log fails to open
with `TornMidLog` and you consider a
[salvage](recovery.md#salvaging-a-diagnosed-tornmidlog), the floor you pass
must be at least the highest durable LSN of any replica. Read it with the
receivers stopped, so that it cannot move while you decide (step 2 of
[Promotion](replication.md#promotion-manual-failover) shows how). A replica only ever receives records the
primary had committed, so its durable LSN is a lower bound on what the primary
acknowledged; a salvage that would end the primary's log below it is refused
by the floor. If you salvage with a lower floor and the primary's log then
ends below a replica's, that replica is ahead of the primary. It is treated
as a former primary: it cannot follow this primary and must be re-seeded.
Promoting the replica and re-seeding the damaged node is the other way out,
and it loses nothing the replica holds. The salvage changes nothing in the
`open-wal-replica` crate, which passes neither a floor nor a request itself.

See
[§15 of the design spec](https://github.com/guyo13/open-wal/blob/main/docs/wal_design_v7.md)
for the full normative treatment of external access.
