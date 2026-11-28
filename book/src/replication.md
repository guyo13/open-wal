# Replication: operating a primary and its replicas

The companion crate `open-wal-replica` ships a primary's log to one or more
replicas: one static primary, N replicas, asynchronous, no election. Each
replica runs its own `open-wal` and holds a **dense, byte-identical prefix** of
the primary's durable log, at the same LSNs. This chapter is the operator's
runbook for the three things the crate leaves to you: **when the primary may
checkpoint**, **how a replica is re-seeded**, and **how to fail over by hand**.

The normative text is the
[replica design](https://github.com/guyo13/open-wal/blob/main/docs/replica_design_v1.md)
(§10–§12). What you get, in one sentence: *data redundancy with manual
promotion*. Failover is not automatic, and the records the primary committed
but had not yet shipped are **lost** when it dies.

## The moving parts

On the **primary**, the writer thread owns the `Wal` and a `Shipper`:

- `shipper.capture(lsn, payload)` after each `wal.append`;
- `shipper.on_commit(w)` after each `wal.commit() → Ok(w)`;
- `shipper.poll(&wal)` after every `on_commit`, and at least once per
  heartbeat when idle. Replicas are admitted and caught up only inside `poll`.

On each **replica**, a `Receiver` owns that replica's `Wal`, appends what the
primary sends, commits, and acknowledges its own `durable_lsn`. The primary
keeps **no replica state on disk**: after a primary restart it learns where
each replica is from that replica's next `HELLO`.

## Checkpointing the primary

A record the primary deletes can no longer be sent. A replica that still
needs it cannot catch up from the log and must be **re-seeded** from a
snapshot. So the primary's `checkpoint(up_to)` has two bounds:

1. your latest **durable snapshot** LSN — the WAL's own rule (see
   [Checkpointing and retention](checkpointing.md)); and
2. what the replicas still need.

`Shipper::checkpoint_bound` computes both into one value:

```rust,ignore
let policy = RetentionPolicy {
    margin: 10_000,           // keep 10k records behind every protected replica
    max_lag: Some(5_000_000), // give up a disconnected replica this far behind…
    pinned: vec![ARCHIVE],    // …but never this one
    excluded: vec![],
};

// On the writer thread, once a snapshot at `snapshot_lsn` is durable:
shipper.poll(&wal)?; // always immediately before
let bound = shipper.checkpoint_bound(&wal, snapshot_lsn, &policy)?;
for id in &bound.unseen {
    // Replica `id` has not connected since this process started. It holds
    // `up_to` at 0 until it does, or until you list it in `excluded`.
    alert_unseen(*id);
}
for id in &bound.unprotected {
    // Replica `id` is not protected by this bound: it will be told
    // RESEED_REQUIRED when it next connects.
    alert_unprotected(*id);
}
wal.checkpoint(bound.up_to)?;
```

`snapshot_lsn` is the LSN of your latest durable snapshot — never
`wal.durable_lsn()`. `up_to` never exceeds it.

### What each replica contributes

For every replica the first matching line applies:

| Replica | Its bound | Reported in |
|---|---|---|
| has a re-seed in flight (`begin_reseed(s)`) | `s`, exactly | — |
| listed in `excluded` | none | `unprotected` |
| was told `RESEED_REQUIRED` and has no re-seed in flight | none | `unprotected` |
| **not seen yet** since this `Shipper` started | `0` | `unseen` |
| listed in `pinned` | `acked − margin` | — |
| more than `max_lag` behind **and not connected** | none | `unprotected` |
| otherwise | `acked − margin` | — |

`up_to` is the smallest of those and of `snapshot_lsn`.

### What each policy field trades

- **`margin`** keeps extra log behind every protected replica. It costs disk
  and buys slack for whatever else reads the primary's log near the replicas'
  position. It is not needed for correctness: a replica that acked `a` next
  needs `a + 1`, and a bound of `a` keeps it.
- **`max_lag`** is the availability-versus-disk decision. `None` means a
  replica that goes away holds the primary's log **forever**: no replica is
  ever forced to re-seed for lag, and the disk fills if one never returns.
  `Some(m)` caps that: a replica that is more than `m` records behind **and is
  not connected** stops being protected, the log is reclaimed past it, and it
  must be re-seeded when it returns. A replica that is connected and catching
  up is never given up, however far behind it is.
  - The "connected" test reads live connection state, so a far-behind replica
    caught in the moment between two connections can be given up. If you want
    a grace period, pass `max_lag: None` until your own timer says the replica
    is really gone.
- **`pinned`** exempts a replica from `max_lag`. Use it for a replica whose
  log must stay gap-free (an archive, below). The price is the one `max_lag`
  was protecting you from: while that replica is down, the primary's disk
  grows.
- **`excluded`** is for a replica you have given up on: decommissioned, or
  known dead. Its acknowledged position no longer bounds anything. The one
  thing that still does is a re-seed you have begun for it: a `begin_reseed`
  hold is honoured until that replica connects or you call `end_reseed`, even
  for an excluded replica. A replica listed in both `pinned` and `excluded` is
  excluded.

```rust,ignore
// Replica DEAD was decommissioned: stop letting it hold the log.
policy.excluded.push(DEAD);
```

An id in `pinned` or `excluded` that is not a configured replica is an error
(`UnknownReplica`), not a silent no-op.

### After a primary restart: `unseen`

The primary persists nothing about its replicas. Right after a restart it
knows nothing about any of them, and a naive lag rule would conclude that all
of them are infinitely far behind and checkpoint past every healthy replica
that simply has not reconnected yet.

`checkpoint_bound` does not do that. A replica that has not been **seen** —
no `HELLO` from it has been answered since this `Shipper` started — holds
`up_to` at 0 whatever `max_lag` says, and is named in `unseen`. The bound
rises by itself once every replica has reconnected.

The other side of that rule: **a replica that never arrives pins the log
forever.** That is a replica with a wrong address, and it is also a former
primary that was not wiped (below), whose every `HELLO` is rejected. Watch
`unseen`. If an entry stays, fix the replica or list it in `excluded`.

## Archive replicas

A replica's log is its own: nothing the primary deletes is propagated. A
replica whose integrator **never calls `checkpoint`** therefore keeps the
whole log while the primary reclaims its own. That is an *archive replica*.
There is no special mode; it is a policy on both sides:

- **On the archive:** do not checkpoint.
- **On the primary:** list the archive in `pinned`, and never in `excluded`.
  Every checkpoint is then bounded by what the archive has acknowledged, with
  no "disconnected too long" exception.

Limits you should know:

- The archive is asynchronous. It lags, and if the primary is lost it lacks
  the un-shipped tail like any other replica.
- The primary's disk grows while the archive is down.
- If the primary checkpoints past the archive anyway (it was excluded, or the
  policy was bypassed), the archive is told `RESEED_REQUIRED`. A re-seed
  starts a new log at the snapshot, so the archive then has a **hole** between
  the end of its old log and the snapshot. The crate cannot repair that. The
  old log is set aside, not deleted (next section); keep it if the prefix
  matters.
- Across a failover the archive stays gap-free only if the promoted node
  still holds the record after the archive's last one. The simplest way to
  guarantee that is to promote the archive itself, or to keep the other
  replicas from checkpointing past it.

## Re-seeding a replica

A replica must be re-seeded when its `Receiver::run` returns
`Err(ReseedRequired { .. })`, or when it is new and the primary's log no
longer starts at LSN 1. Producing, transporting and installing the snapshot is
yours; the crate owns one call on each side.

**On the primary**, as soon as you have chosen the snapshot (LSN `s`: it
reflects exactly the records `≤ s`), and **before the next checkpoint**:

```rust,ignore
// Writer thread. From now on `checkpoint_bound` keeps `s + 1` in the log
// until the re-seeded replica has connected.
shipper.begin_reseed(&wal, replica, s)?;
```

It fails with `InvalidSnapshotLsn` if `s` is above the primary's
`durable_lsn` (a snapshot must not contain a record the primary has not
durably committed) or if `s + 1` has already been checkpointed away. The hold
releases itself when that replica connects at exactly `s`. If you abandon the
re-seed, call `end_reseed(replica)` — a hold pins the log until then. Holds
are not persisted: after a primary restart, call `begin_reseed` again for a
re-seed still in flight.

**On the replica**, in this order:

1. Drop the receiver.
2. Install the snapshot into your application state **durably, including the
   value `s` itself**.
3. Open the receiver with the installed LSN:

```rust,ignore
let (mut receiver, report) = Receiver::open_seeded(dir, cfg, Some(s), || NullObserver)?;
if let Some(old_log) = &report.set_aside {
    // The replica's previous log, renamed to `<dir>.stale.<k>`. Never
    // deleted by the crate: remove it when you no longer want it.
    note_stale_log(old_log);
}
receiver.run(&listener)?;
```

4. On every later start, pass the same `Some(s)`, read back from your durable
   state (`None` if this replica was never re-seeded).

`open_seeded` is safe to repeat: a crash anywhere in it converges on the same
result when it is called again. The replica's directory must be dedicated to
the WAL, because the stale log is set aside by renaming the whole directory.

## Promotion (manual failover)

When the primary is lost, one replica becomes the new primary. Nothing in the
protocol fences the old primary or picks the replica: both are operational
steps, and their order matters.

1. **Fence the old primary.** Stop its process and make sure it cannot come
   back as a primary. Do this first.
2. **Stop every replica's receiver, then read each replica's `durable_lsn`.**
   Bytes the old primary already sent are still sitting in socket buffers and
   are appended and committed after it is gone; a value read while a receiver
   is running can still rise.

   ```rust,ignore
   // With the receiver stopped, the replica's directory is an ordinary WAL.
   let (wal, _) = Wal::open(replica_dir, cfg)?;
   let (durable, oldest) = (wal.durable_lsn(), wal.oldest_lsn());
   drop(wal);
   ```

3. **Choose the replica with the highest `durable_lsn`.** Every replica is a
   prefix of the old primary, so every other replica is a prefix of that one
   and can continue from it without truncating anything.
   - Then compare the candidate's `oldest_lsn` with each other replica: a
     replica whose next record is below it cannot be served and will be told
     `RESEED_REQUIRED` (the candidate had checkpointed, or was itself
     re-seeded, past what that replica needs).

   ```rust,ignore
   let can_continue = other_durable
       .checked_next()
       .is_some_and(|next| next >= candidate_oldest);
   ```

4. **Start the application as primary on that replica's directory.** It is
   already a valid primary log: open it as the writer and start a `Shipper`
   for the remaining replicas.

   ```rust,ignore
   let (mut wal, _) = Wal::open(candidate_dir, cfg)?;
   let mut shipper = Shipper::new(ShipperConfig::new(remaining_replicas), &wal)?;
   ```

5. **Point the remaining replicas at the new primary** and start their
   receivers. Each says `HELLO` with its own `durable_lsn` and is served from
   the next record.
6. **Discard every re-seed snapshot the old primary produced that is not yet
   installed and being served**, and start those re-seeds over against the
   new primary. Such a snapshot may contain records from the lost tail.

Until every remaining replica has connected, the new primary's
`checkpoint_bound` is 0 (they are `unseen`): nothing is reclaimed before the
new primary knows where its replicas are.

### What is lost

The old primary's **un-shipped tail**: every record it had committed above
the new primary's `durable_lsn`. Your application must treat those as lost.
The new primary assigns those LSNs again, to different records.

### Do not promote a lower replica

If you promote a replica that is behind another one, the higher replica holds
records the new primary never had. While the new primary is still behind it,
the higher replica's `HELLO` is rejected (`ERR(Contiguity)`), which is your
signal that the wrong node was promoted. That rejection is a **tripwire, not
a guard**: see the next section.

## The former primary must be wiped

If the old primary's machine comes back, its log may hold durable records
**beyond** what the new primary had — the lost tail. It is the one node that
is not a prefix of the new primary, and there is no way to cut that tail off.

**It must never be resumed as a replica. Wipe its WAL directory and re-seed
it** (the previous section), like a new replica.

The crate gives you one tripwire, and you should not rely on it:

- While the former primary is still **ahead** of the new primary, its `HELLO`
  claims more than the new primary has, and it is rejected with
  `ERR(Contiguity)`. Nothing is sent to it. While that goes on it is also
  `unseen`, so it holds the new primary's `checkpoint_bound` at 0 until you
  wipe and re-seed it or list it in `excluded`.
- Once the new primary's `durable_lsn` **passes** the former primary's, the
  former primary looks exactly like an honest replica that is a little
  behind. It is served, on top of its divergent tail, and from then on the
  two nodes hold **different records at the same LSNs — silently**.

Nothing in v1 detects the second case. The fence in step 1 and the wipe are
the only protection. A busy new primary passes the old one within moments, so
in practice the tripwire only catches a former primary that returns almost
immediately.
