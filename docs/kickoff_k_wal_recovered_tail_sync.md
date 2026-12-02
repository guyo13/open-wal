# Kickoff K — `open-wal`: `open` makes a recovered log durable before it reports `durable_lsn` (D1, D3)

You are fixing one durability bug in the root crate `open-wal`. It is small and independent
of the replica work, but the replica's RM7b tests depend on it. Copy this file into your
branch (it is on `claude/epic-hopper-2jb32q`, not on `main`).

## The bug (reproduced on LazyFS by the designer, 2026-12-02)
`Wal::open` reads a log, finds a clean dense run, and reports its last record as
`durable_lsn`. Recovery syncs nothing unless it zeroes a torn tail. So anything recovery
*reads* is reported durable whether or not it ever reached stable storage.

Reproduced sequence (`segment_size: 4096`, `max_record_size: 256`, 200-byte payloads: a
framed record is 224 bytes and 18 of them fill a segment exactly):
1. Two batches of six committed: `durable = 12`.
2. A third batch (13–18) is written; the process dies before `fdatasync` returns.
3. Restart: `open` reports `durable = 18`, tail `Clean`.
4. One more batch (19–23). Nothing fits, so `commit` rolls with an **empty prefix**: segment
   1 is sealed without a sync, segment 2 is created and synced. `commit` returns `Ok(23)`.
5. Power loss.
6. `open` fails with `ContiguityViolation`: segment 1 holds 1–12, segment 2 starts at 19.

That breaks D1, D2, D3 and D9 after a returned `Ok`. Three more cases have the same cause:
- **A restored backup.** Spec §15.6 says a copied backup is made durable by restore. A copy
  leaves every segment in the page cache; `open` reports all of it durable.
- **A segment adopted without a durable name.** A crash in `roll` (or in a cold start) after
  `segment::create` and before the directory fsync leaves a valid segment that the next
  `open` adopts as active. Nothing ever fsyncs the directory for it, so later commits sync
  records into a file whose name is not durable. `wal::tests::v7_crash_before_dir_fsync_recovers`
  exercises exactly this adoption and treats it as fine.
- **An adopted empty segment** whose header was written and never synced.

## Read first
1. Root `CLAUDE.md`: prime directives, D1–D12, the fsync discipline.
2. `docs/wal_design_v7.md` §4, §7.3–§7.4, §8.1–§8.2.1, §8.4, §8.4.1, §12, §14.4, §15.6.
3. `src/wal.rs` (`open_seeded`, `discard_incomplete_highest`, `recover_all`, `cold_start`,
   `commit`, `roll`), `src/recovery.rs`, `src/segment.rs`.
4. `tests/lazyfs_gate.rs`, `tests/lazyfs_v7.rs` (the unsynced plain-handle `pwrite` pattern),
   `scripts/lazyfs-gate.sh`, `tests/fsync_fault_gate.rs`, `scripts/m8/fsync-fault.sh`,
   `scripts/m8/parent-dirfsync-presence.sh`, `src/bin/power_pull_workload.rs`.

## The rule to implement (NORMATIVE; write it into the spec as given)
**`open` never reports a `durable_lsn` that covers anything it has not made durable.** When
`open` recovers an existing log, then after recovery has accepted the segments and before
`open` returns `Ok`:
1. it calls `sync_data_fully` on **every retained segment**, sealed and active, including an
   active segment that holds no record;
2. it fsyncs the WAL directory once.

- Place it in `recover_all` (or directly after it in `open_seeded`), **not** in
  `recovery::recover_segment`: the fuzz targets and the differential test call that function
  directly and must not change.
- It is unconditional. Where torn-tail zeroing already synced a file, syncing it again is
  permitted; do not add a branch to avoid it.
- A cold start is unchanged (`segment::create` syncs and `cold_start` fsyncs the directory).
- A data-sync failure is returned as `WalError::FsyncFailed`, a directory-fsync failure as
  `WalError::Io`, like the existing helpers. No handle exists yet, so nothing is poisoned and
  the directory lock is released. Correct the `FsyncFailed` documentation and message, which
  say "handle is poisoned".
- **Limit to state in the spec (§12):** after `open` fails with `FsyncFailed`, the durability
  of what it tried to sync is undetermined; the kernel may have dropped the dirty pages, so a
  later successful `open` in the same boot does not prove it. The WAL cannot detect that.
- A sync changes no byte, so D7 and D12 are unaffected. Say so.

**Spec text this changes; update each:** §8.2.1 ("cost incurred only on torn-tail recovery");
§8.4.1 rule 3 and root `CLAUDE.md` ("a reopen issues none": it issues no **parent** fsync);
§8.2 step 5 and the `recovery.rs` comments saying sealed segments are always synced before
the next exists (true only given this rule: an empty-prefix roll seals without a sync);
§15.6 (restore: `open` is what makes the copy durable). Cite D1 and D3; no new invariant ID.

## Guardrails
- **No change** to `append`, `commit`, `roll`, `checkpoint`, `classify`,
  `recovery::recover_segment`, `record::decode`, the reader, the sentinel rule or the on-disk
  format.
- **Zero edits to existing tests, benches, bins and fuzz targets**, with two authorized
  exceptions: adding the K3 test to `tests/fsync_fault_gate.rs`, and a comment on
  `v7_crash_before_dir_fsync_recovers` saying the adoption is now followed by a directory
  fsync. No existing test asserts an exact sync count (checked: `fsync_fault_gate.rs` and
  `poisoned_primary.rs` arm the shim after their open; the presence scripts count only parent
  and directory fsyncs). Run the existing suite unchanged first and say what happened.
- Do not touch `crates/`. No new dependency. Do not bump the crate version.
- **Fuzz clock:** unchanged (designer decision: no classifier or decoder change).
- **Cost, to measure and report:** the `recovery` bench before and after; the fuzz smoke time
  for `recovery` and `structure` (they open on-disk temp directories); the replica harness
  suite time. If the fuzz smoke slows noticeably, propose `TMPDIR=/dev/shm` for those jobs
  in the PR; do not change the workflows without saying so.

## Tests
- **K1, on LazyFS (the gate).** A **new file** `tests/lazyfs_recovered_tail.rs` (`#[ignore]`,
  LazyFS environment, serial), added to `scripts/lazyfs-gate.sh`'s run step and to both
  `paths:` lists of `.github/workflows/lazyfs.yml`. The gate script builds without the
  `fuzzing` feature, so **fabricate without it**: write the full record set with a real `Wal`
  in a scratch directory off LazyFS, read the bytes of the extra records from that segment,
  and `pwrite` them at the same offsets into the LazyFS segment through a plain handle, with
  no sync. Drop every handle before `clear-cache`.
  - **K1a** one segment: 12 committed, 13–18 fabricated; `open` reports 18; `clear-cache`;
    `open` reports 18 and replays 1–18 byte for byte.
  - **K1b** the six-step sequence above: after the reopen, one commit of five records rolls
    with an empty prefix and returns `Ok(23)`; `clear-cache`; `open` succeeds and replays a
    dense 1–23.
  - **K1c** two segments at reopen: segment 1 full and synced, segment 2 partly committed,
    then fabricated records appended to segment 2; `open`; `clear-cache`; same `durable_lsn`.
  - **K1d** an unsynced **sealed** segment: a whole two-segment log copied onto the mount
    with plain writes and no sync (a restore); `open`; `clear-cache`; `open` reports the same
    `durable_lsn` and replays everything.
  - **Anti-vacuity:** the script must show these four tests ran (grep their names in the
    output); a run that compiled them out is a failure.
  - **Negative control:** show K1b failing on unmodified `main` with `ContiguityViolation`,
    and K1d failing there too, before the fix.
- **K2, syscall presence (per PR, `strace`).** A script modelled on
  `parent-dirfsync-presence.sh`, added to `ci.yml` beside it. Use
  `power_pull_workload` with `WAL_SEGMENT_SIZE=4096 WAL_MAX_RECORD_SIZE=256`:
  (a) populate a log of at least two segments; (b) run it again with `total` equal to the
  existing count, so it opens and exits without committing, under
  `strace -y -f -e trace=openat,fsync,fdatasync,pwrite64`; (c) assert: no `pwrite64` on any
  `.wal`; one `fdatasync` on **each** `.wal` path; one `fsync` on the WAL directory; all
  before exit; (d) cold-start control: its syncs are what they are today. No `strace` is a
  loud failure. The directory fsync has no behavioural test (LazyFS does not model metadata):
  say "not claimed" in the spec, as for §8.4.1.
- **K3, a failing sync at open** (added to `tests/fsync_fault_gate.rs`; it is `#[ignore]` and
  runs only through `scripts/m8/fsync-fault.sh`; say so). A clean reopen issues no other
  libc `fdatasync` first, so `arm(k)` fails the sync of segment `k + 1`. Assert: the
  injection fired once; `open` returned `FsyncFailed`; a following un-armed `open` is not
  `Locked`. A directory-fsync failure is not reachable by the shim (a raw syscall): state it
  as not covered.
- **Mutation rows — each applied, the named test shown failing with its message, reverted:**
  | Mutation | Must fail |
  |---|---|
  | no sync and no directory fsync at open (today's code) | K1a–K1d, K2 |
  | sync only the active segment | K1d, K2 |
  | sync only the first segment | K1c, K2 |
  | skip the sync when the active segment has no record | K2 on a log whose active segment is empty (add that case to K2) |
  | no directory fsync at open | K2 |
  | sync error swallowed | K3 |
- Add the mutation patches to `docs/mutation-rows/seed/` in the format of the files there
  (take `seed/` and `README.md` from `claude/epic-hopper-2jb32q`, which is newer than `main`).

## Docs
- `docs/wal_design_v7.md`: a changelog entry (durability fix, no format or API change); the
  rule in §8.1 / §8.2; the spec text listed above; §14.4 rows for K1–K3; §14.12 / §14.13 rows.
- **Prior art (added after dispatch, owner agreed):** cite in §18 and from the new rule:
  PostgreSQL's "Recursively fsync PGDATA at startup after a crash" (2014 patch, committed 2015
  as `2ce439f3`: the same bug and the same fix), the later cost complaints and the `syncfs`
  option, KAFKA-10101 (the same class of bug), Rebello et al. ATC 2020 (recover from on-disk
  state only; a failed fsync can mark pages clean), RocksDB's 2022 lost-buffered-writes crash
  tests. Add a deferred entry: a clean-shutdown marker to skip the open-time sync (PostgreSQL
  and Kafka both have one); deferred because it adds crash states and is only an optimisation.
- Root `CLAUDE.md`: the fsync-discipline rule ("recovery: `open` syncs every retained segment
  and the directory before it reports `durable_lsn`"), the "no parent fsync" wording, and a
  LATEST status entry with the mutation table and the measured costs.
- Book / README where they describe what `open` syncs, and the backup / restore page.

## Before pushing, run
`cargo test` and `cargo test --features fuzzing`; clippy `-D warnings` (both); fmt;
`cargo +1.85.0 check --all-targets --locked`; `cargo bench --no-run`;
`cargo test -p open-wal-replica` and `-p open-wal-replica-harness`; the fuzz smoke for all
four targets with its time; `scripts/lazyfs-gate.sh all` (report its output; if LazyFS cannot
be mounted, stop and say so; note `LAZYFS_WORK` / `TMPDIR` must not contain `-o`);
`scripts/m8/fsync-fault.sh`; every strace presence script; `shellcheck` and `actionlint` on
what you add.

## Definition of done
The rule is implemented; K1–K3 green with every mutation row and the negative controls shown;
the existing suite green; costs measured; spec and `CLAUDE.md` updated. Open a PR against
`main` titled "open-wal: open syncs the recovered log before it reports durable_lsn (D1, D3)".
Report CI only after observing it, including the LazyFS job's lines for K1. The designer
reviews against the diff; the owner merges.
