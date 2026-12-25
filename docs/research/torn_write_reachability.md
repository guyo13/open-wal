# Torn-write reachability on LazyFS (kickoff M, Phase 1)

2026-12-03. `main` at `8587192`, tests and evidence only (no `src/` change).
Work order: `docs/kickoff_m_wal_torn_write_tests.md`. Audit:
`docs/research/crash_consistency_audit.md`, findings F2, F3, F4.

Where it ran: Linux 6.18.44, libfuse / `fusermount3` 3.14.0, LazyFS at
`045a0b3a1126725e693934e29d3ba15e08cc39ec`, as root, ext4 under LazyFS's root
directory. The FUSE request size on this mount is 1 MiB.

## Summary

1. **Audit F2 is reachable on a real mount, from the WAL's own writes.** Five
   LazyFS cases end in a resurrection: `commit` returns `Ok(n)`, the live reader
   goes on to record `n + 1` of a batch that was never committed in the
   surviving timeline, and a clean reopen reports a `durable_lsn` above anything
   `commit` returned. D10 and D6 do not hold.
2. **Audit F3 is reachable the same way.** A never-acknowledged batch that lost
   a middle block makes `open` return `TornMidLog { segment: 1, offset: 3136 }`.
   Nothing acknowledged was lost on disk. No verdict is claimed: spec §8.2 step 5
   mandates this result (D5) and D9 forbids it.
3. **The torn-tail path holds.** A persisted prefix, and a hole longer than the
   scan bound, are truncated and zeroed to EOF; nothing is resurrected. Four
   LazyFS cases pass every M4 assertion.
4. **Every F2 and F3 state arose with tears on 4096-byte file offsets.** None
   needed a sub-page tear.
5. None of this says anything about ext4 or XFS. See "What this does not show".

Nothing is fixed here. F2's fix has an open contract question (kickoff, "Out of
scope"), and F3 is an owner decision.

| Case | Fault(s), derived from the dry run | State on disk before recovery | Verdict |
|---|---|---|---|
| `op-prefix` | `torn-op parts_bytes=5056,5184 persist=1` | torn record 8 at 7232, nothing after | PASS |
| `op-f2-first-block-lost` | `torn-op parts_bytes=960,9280 persist=2` | zero header at 3136; stale 5–13 from 4160 | **VIOLATION(F2)** at LSN 4 |
| `op-f3-middle-block-lost` | `torn-op parts_bytes=960,4096,5184 persist=1,3` | torn record 4 at 3136; stale 9–13 from 8256, within the scan bound (8220) | **UNDECIDED(F3:TornMidLog)**: `TornMidLog { offset: 3136 }` |
| `op-hole-beyond-scan-bound` | the same fault, `max_record_size` 1024 | the same bytes; 8256 is beyond the scan bound (1052) | PASS |
| `op-f2-after-recovery-new-process` | `torn-op parts_bytes=960,9280 persist=2` | as `op-f2-first-block-lost` | **VIOLATION(F2)** at LSN 4 |
| `seq-prefix` | `torn-seq op=write persist=1` | records 4–25 whole, torn record 26, nothing after | PASS |
| `seq-all-but-first` | `torn-seq op=write persist=2,3,4` | zero header at 139264; stale 27–75 from 1206464 | **VIOLATION(F2)** at LSN 26 |
| `seq-first-and-last` | `torn-seq op=write persist=1,4` | torn record 26; stale 72–75 from 3294464, beyond the scan bound | PASS |
| `seq-f2b-torn-zeroing` | `torn-op parts_bytes=960,12288,68672 persist=1,3`, remount, `torn-seq op=write persist=1` before `open` | zero header at 3136; stale 68–83 from 68672 | **VIOLATION(F2)** at LSN 67 |
| `op-f2b-torn-zeroing-first-block` | the same first fault, remount, `torn-op parts_bytes=960,64576 persist=1` before `open` | zero header at 3136; stale 17–83 from 16448 | **VIOLATION(F2)** at LSN 16 |

The numbers match the critic's pre-run in the kickoff for the three cases it
lists (F2, F3, F2(b)); they were derived here from dry runs, not copied.

## How a case runs

`scripts/lazyfs-torn.sh run` runs `tests/lazyfs_torn.rs` once per case and
compares each `TORN-VERDICT` line with `scripts/lazyfs-torn.manifest`. It fails
on a mismatch, a missing line, or any INCONCLUSIVE.

A case with one fault mounts LazyFS three times; an F2(b) case (two faults) six times.

1. **Dry run.** Fresh root, mount, run the steps with no fault, read the
   `lfs_write(size=,off=)` lines after the arming point. The case's intent
   (which bytes persist) is mapped onto those requests: one request ⇒ `torn-op`
   with `parts_bytes` cut at the intent's edges; several requests ⇒ `torn-seq`
   if the intent is a set of whole requests, otherwise INCONCLUSIVE.
2. **Faulted run.** Fresh root, mount, same steps in the same process layout.
   The workload child stops at its arming point; the harness reads the segment
   image from LazyFS's root (everything before that point is synced), writes the
   fault to the FIFO, waits for LazyFS to log that it parsed it, and releases
   the child. Then it requires, or the case is INCONCLUSIVE:
   - the LazyFS process died, and the log has `Killing LazyFS pid`;
   - `will persist N bytes from offset O` for exactly the intended parts
     (`torn-op`), or `Going to persist the write i` for each index (`torn-seq`);
   - the requests after arming equal the dry run's (a prefix of them, for
     `torn-seq`);
   - the segment image equals the image at arming overlaid with exactly the
     intended bytes (the batch's bytes come from an encoder written from spec
     §5.3, not from the crate);
   - an independent parser (`tests/torn_common/mod.rs`) classifies the image as
     the state the case is about: zero header or torn record at the write
     offset, and where the first CRC-valid stale record sits relative to the
     scan bound.
3. **Verify.** `fusermount3 -uz`, remount the same root with no fault, run
   `torn_common::verify_m4` in the harness process:
   - `open` succeeds; `acked <= durable_lsn <= appended`; replay is dense,
     byte-identical and ends at `durable_lsn`;
   - **from the image, `[write_offset, EOF)` is all zero after the recovering
     `open`** (checked once, before any other `open` touches the tail);
   - no resurrection, in **two passes** from the same crashed state (the
     second works on a copy taken before the first `open`). Both commit new
     records one at a time, same framed size and a different payload, until the
     write offset has passed the end of the old batch, and check after each
     commit that the live `reader_from(0)` ends at the LSN just committed. The
     first pass also reopens after every commit and requires the reopen to
     report exactly that `durable_lsn`. The second never reopens until the end;
   - a second reopen reports the same state, in each pass.

   The image assertion and the second pass were added by the round-1 review.
   Every reopen re-runs recovery, so with the first pass alone a recovery that
   cleans only a window ahead of the write offset is handed a fresh window
   before every commit and is never seen to fail.

Acknowledgements are written by the workload child to a ledger outside the
mount, after each `commit` returns. Each LazyFS runs in the foreground and is
killed by its own pid.

Two self-tests run first. One arms `op-f2-first-block-lost` with an extra
`::occurrence=1`, which LazyFS accepts on the FIFO (`configured successfully`)
and never injects; the case must report INCONCLUSIVE (observed: "LazyFS did not
die after the armed step: no fault was injected"). The other checks the fault
derivation on request shapes this kernel did not produce (the first-page split).

## Per case

Lines are from one run of `scripts/lazyfs-torn.sh run` (the per-case files it
writes under `<TORN_WORK>/report/`). "Write shape" is `count x size@offset` of
the FUSE requests to the segment after the arming point. The lines are from a
run after the round-1 review changes; every other run of the ten cases, before
and after them, gave the same ten verdicts (the F3 verdict gained its class).

### `op-prefix`

torn-op: a prefix of the batch persists ([x, 8192)); plain torn tail.

- geometry: segment 65536 B, max_record_size 8192 (scan bound 8220), 1024-byte frames, 3 committed, batch of 10 at [3136, 13376)
- fault 1: `torn-op parts_bytes=5056,5184 persist=1`
  - write shape after arming: dry run [10240@3136], faulted run [10240@3136]
  - persisted [(3136, 8192)]; persisted / lost boundaries: 4096
  - non-zero ranges left: [0,8192)
  - state from the dump: TornTail[run=1..=7 x=7232 torn-record no-stale-record]
- verdict:

  ```text
  TORN-VERDICT op-prefix PASS fault=torn-op parts_bytes=5056,5184 persist=1 dry=[10240@3136] align=4096 state=TornTail[run=1..=7 x=7232 torn-record no-stale-record] acked=3 appended=13 open=Ok(durable=7,tail=TruncatedAt { segment_base: Lsn(1), offset: 7232 }) d10=not-exercised(no stale record in this state) new-commits=7 m4-holds(tail-zero,both-passes)
  ```

### `op-f2-first-block-lost`

torn-op: everything but the first block [x, 4096) persists; the lost part starts on a record boundary (audit F2).

- geometry: segment 65536 B, max_record_size 8192 (scan bound 8220), 1024-byte frames, 3 committed, batch of 10 at [3136, 13376)
- fault 1: `torn-op parts_bytes=960,9280 persist=2`
  - write shape after arming: dry run [10240@3136], faulted run [10240@3136]
  - persisted [(4096, 13376)]; persisted / lost boundaries: 4096
  - non-zero ranges left: [0,3132) [4096,13372)
  - state from the dump: F2[run=1..=3 x=3136 zero-header first-stale@4160(lsn 5,chain 9,distance 1016 within scan-bound)]
- verdict:

  ```text
  TORN-VERDICT op-f2-first-block-lost VIOLATION(F2) fault=torn-op parts_bytes=960,9280 persist=2 dry=[10240@3136] align=4096 state=F2[run=1..=3 x=3136 zero-header first-stale@4160(lsn 5,chain 9,distance 1016 within scan-bound)] acked=3 appended=13 open=Ok(durable=3,tail=Clean) at-lsn=4: the recovering open reported durable_lsn 3 with a Clean tail and left non-zero bytes beyond the write offset 3136 (first at 4096) | reopen-per-commit pass: commit returned Ok(4); the live reader went on to record 5, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 13 | no-reopen pass: commit returned Ok(4); the live reader went on to record 5, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 13
  ```

### `op-f3-middle-block-lost`

torn-op: first and last parts persist, [4096, 8192) is lost; it starts inside record 4 and record 9 is intact within the scan bound (audit F3).

- geometry: segment 65536 B, max_record_size 8192 (scan bound 8220), 1024-byte frames, 3 committed, batch of 10 at [3136, 13376)
- fault 1: `torn-op parts_bytes=960,4096,5184 persist=1,3`
  - write shape after arming: dry run [10240@3136], faulted run [10240@3136]
  - persisted [(3136, 4096), (8192, 13376)]; persisted / lost boundaries: 4096
  - non-zero ranges left: [0,4096) [8192,13372)
  - state from the dump: F3[run=1..=3 x=3136 torn-record first-stale@8256(lsn 9,chain 5,distance 5112 within scan-bound)]
- verdict:

  ```text
  TORN-VERDICT op-f3-middle-block-lost UNDECIDED(F3:TornMidLog) fault=torn-op parts_bytes=960,4096,5184 persist=1,3 dry=[10240@3136] align=4096 state=F3[run=1..=3 x=3136 torn-record first-stale@8256(lsn 9,chain 5,distance 5112 within scan-bound)] acked=3 appended=13 open=Err(TornMidLog { segment: Lsn(1), offset: 3136 }) nothing-acknowledged-lost-on-disk=yes(dump run 1..=3)
  ```

### `op-hole-beyond-scan-bound`

torn-op: the same hole [4096, 8192) with max_record_size 1024, so the next intact record is beyond the scan bound; a correct truncation.

- geometry: segment 65536 B, max_record_size 1024 (scan bound 1052), 1024-byte frames, 3 committed, batch of 10 at [3136, 13376)
- fault 1: `torn-op parts_bytes=960,4096,5184 persist=1,3`
  - write shape after arming: dry run [10240@3136], faulted run [10240@3136]
  - persisted [(3136, 4096), (8192, 13376)]; persisted / lost boundaries: 4096
  - non-zero ranges left: [0,4096) [8192,13372)
  - state from the dump: LongHole[run=1..=3 x=3136 torn-record first-stale@8256(lsn 9,chain 5,distance 5112 beyond scan-bound)]
- verdict:

  ```text
  TORN-VERDICT op-hole-beyond-scan-bound PASS fault=torn-op parts_bytes=960,4096,5184 persist=1,3 dry=[10240@3136] align=4096 state=LongHole[run=1..=3 x=3136 torn-record first-stale@8256(lsn 9,chain 5,distance 5112 beyond scan-bound)] acked=3 appended=13 open=Ok(durable=3,tail=TruncatedAt { segment_base: Lsn(1), offset: 3136 }) d10=exercised(stale record present before recovery) new-commits=11 m4-holds(tail-zero,both-passes)
  ```

### `op-f2-after-recovery-new-process`

the F2 tear ([x, 4096) lost) when the torn commit follows a recovery in a new process; on LazyFS this differs from op-f2-first-block-lost only in the write shape.

- geometry: segment 65536 B, max_record_size 8192 (scan bound 8220), 1024-byte frames, 3 committed, batch of 10 at [3136, 13376)
- fault 1: `torn-op parts_bytes=960,9280 persist=2`
  - write shape after arming: dry run [10240@3136], faulted run [10240@3136]
  - persisted [(4096, 13376)]; persisted / lost boundaries: 4096
  - non-zero ranges left: [0,3132) [4096,13372)
  - state from the dump: F2[run=1..=3 x=3136 zero-header first-stale@4160(lsn 5,chain 9,distance 1016 within scan-bound)]
- verdict:

  ```text
  TORN-VERDICT op-f2-after-recovery-new-process VIOLATION(F2) fault=torn-op parts_bytes=960,9280 persist=2 dry=[10240@3136] align=4096 state=F2[run=1..=3 x=3136 zero-header first-stale@4160(lsn 5,chain 9,distance 1016 within scan-bound)] acked=3 appended=13 open=Ok(durable=3,tail=Clean) at-lsn=4: the recovering open reported durable_lsn 3 with a Clean tail and left non-zero bytes beyond the write offset 3136 (first at 4096) | reopen-per-commit pass: commit returned Ok(4); the live reader went on to record 5, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 13 | no-reopen pass: commit returned Ok(4); the live reader went on to record 5, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 13
  ```

### `seq-prefix`

torn-seq: only the first request of a multi-request batch persists.

- geometry: segment 4194304 B, max_record_size 49152 (scan bound 49180), 46400-byte frames, 3 committed, batch of 72 at [139264, 3480064)
- fault 1: `torn-seq op=write persist=1`
  - write shape after arming: dry run [3x1048576@139264 195072@3284992], faulted run [2x1048576@139264]
  - persisted [(139264, 1187840)]; persisted / lost boundaries: request-boundary/4096
  - non-zero ranges left: [0,1187840)
  - state from the dump: TornTail[run=1..=25 x=1160064 torn-record no-stale-record]
- verdict:

  ```text
  TORN-VERDICT seq-prefix PASS fault=torn-seq op=write persist=1 dry=[3x1048576@139264 195072@3284992] align=request-boundary/4096 state=TornTail[run=1..=25 x=1160064 torn-record no-stale-record] acked=3 appended=75 open=Ok(durable=25,tail=TruncatedAt { segment_base: Lsn(1), offset: 1160064 }) d10=not-exercised(no stale record in this state) new-commits=51 m4-holds(tail-zero,both-passes)
  ```

### `seq-all-but-first`

torn-seq: every request but the first persists; the batch's first header is zero and stale records follow (audit F2).

- geometry: segment 4194304 B, max_record_size 49152 (scan bound 49180), 46400-byte frames, 3 committed, batch of 72 at [139264, 3480064)
- fault 1: `torn-seq op=write persist=2,3,4`
  - write shape after arming: dry run [3x1048576@139264 195072@3284992], faulted run [3x1048576@139264 195072@3284992]
  - persisted [(1187840, 2236416), (2236416, 3284992), (3284992, 3480064)]; persisted / lost boundaries: request-boundary/4096
  - non-zero ranges left: [0,139264) [1187840,3480064)
  - state from the dump: F2[run=1..=3 x=139264 zero-header first-stale@1206464(lsn 27,chain 49,distance 1067192 beyond scan-bound)]
- verdict:

  ```text
  TORN-VERDICT seq-all-but-first VIOLATION(F2) fault=torn-seq op=write persist=2,3,4 dry=[3x1048576@139264 195072@3284992] align=request-boundary/4096 state=F2[run=1..=3 x=139264 zero-header first-stale@1206464(lsn 27,chain 49,distance 1067192 beyond scan-bound)] acked=3 appended=75 open=Ok(durable=3,tail=Clean) at-lsn=26: the recovering open reported durable_lsn 3 with a Clean tail and left non-zero bytes beyond the write offset 139264 (first at 1187840) | reopen-per-commit pass: commit returned Ok(26); the live reader went on to record 27, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 75 | no-reopen pass: commit returned Ok(26); the live reader went on to record 27, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 75
  ```

### `seq-first-and-last`

torn-seq: the first and the last request persist; the hole starts inside a record and is longer than the scan bound; a correct truncation.

- geometry: segment 4194304 B, max_record_size 49152 (scan bound 49180), 46400-byte frames, 3 committed, batch of 72 at [139264, 3480064)
- fault 1: `torn-seq op=write persist=1,4`
  - write shape after arming: dry run [3x1048576@139264 195072@3284992], faulted run [3x1048576@139264 195072@3284992]
  - persisted [(139264, 1187840), (3284992, 3480064)]; persisted / lost boundaries: request-boundary/4096
  - non-zero ranges left: [0,1187840) [3284992,3480064)
  - state from the dump: LongHole[run=1..=25 x=1160064 torn-record first-stale@3294464(lsn 72,chain 4,distance 2134392 beyond scan-bound)]
- verdict:

  ```text
  TORN-VERDICT seq-first-and-last PASS fault=torn-seq op=write persist=1,4 dry=[3x1048576@139264 195072@3284992] align=request-boundary/4096 state=LongHole[run=1..=25 x=1160064 torn-record first-stale@3294464(lsn 72,chain 4,distance 2134392 beyond scan-bound)] acked=3 appended=75 open=Ok(durable=25,tail=TruncatedAt { segment_base: Lsn(1), offset: 1160064 }) d10=exercised(stale record present before recovery) new-commits=51 m4-holds(tail-zero,both-passes)
  ```

### `seq-f2b-torn-zeroing`

F2(b): a torn-op leaves stale records beyond the scan bound ([4096, 16384) lost); after a remount, torn-seq persist=1 armed just before open tears recovery's own zero_to_eof.

- geometry: segment 262144 B, max_record_size 8192 (scan bound 8220), 1024-byte frames, 3 committed, batch of 80 at [3136, 85056)
- fault 1: `torn-op parts_bytes=960,12288,68672 persist=1,3`
  - write shape after arming: dry run [81920@3136], faulted run [81920@3136]
  - persisted [(3136, 4096), (16384, 85056)]; persisted / lost boundaries: 4096
  - non-zero ranges left: [0,4096) [16384,85052)
  - state from the dump: LongHole[run=1..=3 x=3136 torn-record first-stale@16448(lsn 17,chain 67,distance 13304 beyond scan-bound)]
- fault 2: `torn-seq op=write persist=1`
  - write shape after arming: dry run [65536@3136 960@68672 64576@69632 960@134208 64576@135168 960@199744 61440@200704], faulted run [65536@3136 960@68672]
  - persisted [(3136, 68672)]; persisted / lost boundaries: request-boundary/sub-512
  - non-zero ranges left: [0,3132) [68672,85052)
  - state from the dump: F2[run=1..=3 x=3136 zero-header first-stale@68672(lsn 68,chain 16,distance 65528 beyond scan-bound)]
- verdict:

  ```text
  TORN-VERDICT seq-f2b-torn-zeroing VIOLATION(F2) fault=torn-op parts_bytes=960,12288,68672 persist=1,3 dry=[81920@3136] align=4096 + fault=torn-seq op=write persist=1 dry=[65536@3136 960@68672 64576@69632 960@134208 64576@135168 960@199744 61440@200704] align=request-boundary/sub-512 state=F2[run=1..=3 x=3136 zero-header first-stale@68672(lsn 68,chain 16,distance 65528 beyond scan-bound)] acked=3 appended=83 open=Ok(durable=3,tail=Clean) at-lsn=67: the recovering open reported durable_lsn 3 with a Clean tail and left non-zero bytes beyond the write offset 3136 (first at 68672) | reopen-per-commit pass: commit returned Ok(67); the live reader went on to record 68, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 83 | no-reopen pass: commit returned Ok(67); the live reader went on to record 68, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 83
  ```

### `op-f2b-torn-zeroing-first-block`

F2(b) with a block-aligned tear: the same first fault, then torn-op on the first write of recovery's zero_to_eof so that only its first block [x, 4096) persists.

- geometry: segment 262144 B, max_record_size 8192 (scan bound 8220), 1024-byte frames, 3 committed, batch of 80 at [3136, 85056)
- fault 1: `torn-op parts_bytes=960,12288,68672 persist=1,3`
  - write shape after arming: dry run [81920@3136], faulted run [81920@3136]
  - persisted [(3136, 4096), (16384, 85056)]; persisted / lost boundaries: 4096
  - non-zero ranges left: [0,4096) [16384,85052)
  - state from the dump: LongHole[run=1..=3 x=3136 torn-record first-stale@16448(lsn 17,chain 67,distance 13304 beyond scan-bound)]
- fault 2: `torn-op parts_bytes=960,64576 persist=1`
  - write shape after arming: dry run [65536@3136 960@68672 64576@69632 960@134208 64576@135168 960@199744 61440@200704], faulted run [65536@3136]
  - persisted [(3136, 4096)]; persisted / lost boundaries: 4096
  - non-zero ranges left: [0,3132) [16384,85052)
  - state from the dump: F2[run=1..=3 x=3136 zero-header first-stale@16448(lsn 17,chain 67,distance 13304 beyond scan-bound)]
- verdict:

  ```text
  TORN-VERDICT op-f2b-torn-zeroing-first-block VIOLATION(F2) fault=torn-op parts_bytes=960,12288,68672 persist=1,3 dry=[81920@3136] align=4096 + fault=torn-op parts_bytes=960,64576 persist=1 dry=[65536@3136 960@68672 64576@69632 960@134208 64576@135168 960@199744 61440@200704] align=4096 state=F2[run=1..=3 x=3136 zero-header first-stale@16448(lsn 17,chain 67,distance 13304 beyond scan-bound)] acked=3 appended=83 open=Ok(durable=3,tail=Clean) at-lsn=16: the recovering open reported durable_lsn 3 with a Clean tail and left non-zero bytes beyond the write offset 3136 (first at 16384) | reopen-per-commit pass: commit returned Ok(16); the live reader went on to record 17, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 83 | no-reopen pass: commit returned Ok(16); the live reader went on to record 17, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn 83
  ```

## Which states need sub-page tears

None of them.

- F2 (`op-f2-first-block-lost`, `op-f2-after-recovery-new-process`), F3
  (`op-f3-middle-block-lost`) and the first fault of both F2(b) cases: every
  boundary between persisted and lost bytes is a multiple of 4096 (4096, 8192,
  16384). The batch starts at 3136, inside the block `[0, 4096)`; "the first
  block is lost" means `[3136, 4096)` reads as the zeros that were there before.
- `op-f2b-torn-zeroing-first-block`: the tear of `zero_to_eof`'s first write is
  at 4096.
- The three `torn-seq` cases on the big geometry: request boundaries are
  `139264 + k MiB`, multiples of 4096 (the geometry was chosen so that the batch
  starts on a page boundary).
- `seq-f2b-torn-zeroing` is the one case whose boundary is not block-aligned:
  68672 = 3136 + 65536. It is not a tear inside a write. It is the boundary
  between the first and the second `pwrite` of `zero_to_eof`, which writes
  64 KiB chunks starting at the truncation offset. A process crash between those
  two calls leaves this state with no reordering at all (the fabricated test
  `known_failing_f2b_…` models exactly that).

Not run: the critic's `parts_bytes=1024,9216` variant (a tear at 4160, on a
record boundary but not on a 512-byte offset). The 4096-aligned variant reaches
the same state, so no case here depends on a finer tear.

## Write shapes observed

- A commit of 10240 bytes at offset 3136 arrived as **one** request, both when
  the committing process had created the segment and when it had recovered it
  in a new process. Recovery reads the header at the write offset, so the page
  holding it is up to date and the kernel does not split there. The kickoff
  reports `960 + 9280` "from a fresh process"; that did not occur here for a
  process that ran `Wal::open` first. So `op-f2-after-recovery-new-process`
  differs from `op-f2-first-block-lost` in process layout only, not in write
  shape, on this kernel. Had it split, the same intent would have been armed as
  `torn-seq op=write persist=2` (the derivation self-test covers that mapping;
  no LazyFS run exercised it).
- The split does occur in `zero_to_eof`: its second 64 KiB chunk starts at
  68672, in a page recovery never read, and arrives as `960 + 64576`.
- A 3,340,800-byte commit arrived as `3 x 1048576 + 195072`.

## What this shows and does not show about `fallocate`d space on ext4 / XFS

LazyFS has no `fallocate`. `segment::create` falls back to writing zeros, and
syncs them. So in every case here, **every block of the segment had been
written and synced before the torn write**. A lost part reads as zeros because
zeros were on disk, and a persisted part is LazyFS writing those bytes straight
into its backing file.

What it shows: *if* the storage stack persists a later block of one `pwrite`
(or a later `pwrite`) without an earlier one, over blocks that already hold
synced zeros, then recovery does what the cases record. That precondition holds
for the active segment's tail after any torn-tail recovery (`zero_to_eof` wrote
it) and always on a file system without `fallocate`.

What it does not show:

- That ext4 or XFS persist the blocks of one overwrite out of order. LazyFS
  injects the state; it does not derive it from a file system's writeback and
  journal. The audit takes that from the literature and marks it "recalled".
- Anything about a freshly `fallocate`d segment, which is the normal case on
  ext4 and XFS. There the tail blocks are unwritten extents. A write becomes
  visible after a crash only if its extent conversion was committed, and a lost
  block reads as zeros either way. Whether the conversion of a later block of
  one write can commit without an earlier one was not determined, here or in
  the audit.
- F1 of the audit (reopen after a failed sync), which also leaves zeros followed
  by valid records. It needs a fault below the page cache.

A block-level tool (dm-log-writes replay, or dm-flakey with a write filter) on
ext4 and XFS is what would settle reachability there. It was not available.

## What LazyFS's torn faults do not model

- **Metadata and directory entries.** LazyFS passes them through; a new file's
  entry and a file's size are never lost.
- **Unwritten extents** (above).
- **Reordering or tearing across files.** A fault names one file. Unsynced data
  in other files is dropped as a whole at the kill.
- **More than one fault per mount.** LazyFS kills itself after injecting. A
  second fault needs a remount, which is how the F2(b) cases are built.
- **A tear that does not coincide with the kill.** The torn `pwrite` returns
  `ECONNABORTED` (observed in the ledgers: `commit-err Io(Os { code: 103, … })`).
  There is no state "all writes returned, the sync is in flight, and then some
  blocks persist".
- **A tear of any write but the next one.** On the FIFO a `torn-op` applies to
  the first write to the file after arming, and `occurrence` cannot be set.
- **Partial persistence within `torn-seq`.** It keeps or drops whole requests.
- **Earlier unsynced writes to the same file** survive only if a fault persists
  them; everything else unsynced is dropped. That is a power loss, not a process
  crash.

## What the cases assert, and what they leave open

- Cases expected to PASS assert all of the list above. In `op-prefix` and
  `seq-prefix` the state has no stale record after the torn one, so the
  no-resurrection passes run with nothing to resurrect; their verdict lines
  say `d10=not-exercised`. `op-hole-beyond-scan-bound` and `seq-first-and-last`
  do have stale valid records before recovery (`d10=exercised`).
- `VIOLATION(F2)` means one of three things and nothing else: a recovery that
  reported a clean tail left non-zero bytes beyond the write offset; after
  `commit` returned `Ok(n)` the reader surfaced a record above `n` whose bytes
  are the old timeline's record for that LSN; a reopen reported a
  `durable_lsn` above the last commit. The line gives the first LSN at which a
  reader or a reopen ran ahead. The manifest expects it; the day a case stops
  showing it the run goes red. It is not coverage of D10.
- `UNDECIDED(F3:<class>)` asserts that the state was reached and that the dump
  still holds every acknowledged record, and carries the class of what `open`
  returned (`TornMidLog` today) in the compared verdict. That class is an
  observation, not an endorsement: it is there so that a change of behaviour
  fails the run. If `open` succeeds in that state, the full list applies before
  anything is reported.
- Any other contract failure prints `FAIL`, a fifth word the kickoff does not
  list: a `durable_lsn` below the ledger's last acknowledgement, a reader
  error, a record that is neither timeline's, a torn tail reported truncated
  but not zeroed to EOF. No manifest entry can match it, so it fails the run.
  None occurred.

## Fabricated-state tests (no FUSE, per PR)

`tests/torn_fabricated.rs`, same assertions (`torn_common::verify_m4`):

| Test | State | Result |
|---|---|---|
| `torn_tail_prefix_persisted_holds_m4` | prefix `[3136, 8192)` persisted | passes |
| `hole_longer_than_scan_bound_is_truncated_and_holds_m4` | 256 KiB segment, 80-record batch, `[4096, 8192)` lost, `max_record_size` 1024; stale records 9–83 reach beyond the first 64 KiB chunk of the zeroing | passes |
| `known_failing_f2_first_block_lost_resurrects_stale_records` | `[3136, 4096)` lost | `should_panic(expected = "AUDIT-F2:")`; panics with `AUDIT-F2: stale records survive recovery (D10/D6), at LSN 4: the recovering open reported durable_lsn 3 with a Clean tail and left non-zero bytes beyond the write offset 3136 (first at 4096) \| reopen-per-commit pass: commit returned Ok(4); the live reader went on to record 5, which is the old timeline's record … a reopen reports durable_lsn 13 \| no-reopen pass: …` |
| `known_failing_f2b_crash_inside_zeroing_resurrects_stale_records` | 256 KiB segment, `[4096, 16384)` lost, then the first 64 KiB chunk of `zero_to_eof(3136)` applied | the same tag, `at LSN 67 … (first at 68672) … went on to record 68 … durable_lsn 83` |
| `f3_middle_block_of_unacked_batch_lost_characterization` | `[4096, 8192)` lost, `max_record_size` 8192 | prints `AUDIT-F3 observed: open returned Err(TornMidLog { segment: Lsn(1), offset: 3136 })` and pins that class as an observation; if `open` succeeds, all of `verify_m4` must hold first |

The two `known_failing_f2_…` tests are green while the defect exists, red when
it is fixed (no panic), and red on any other failure (no other assertion's
message contains the tag).

## Round-1 review: what the reviewers' mutations do now

The designer's review of this work at `ad00611` found three holes in the
tests. Each is closed, and each row below was run twice, on `ad00611` and on
the changed tests, with the reviewers' own patches
(`docs/mutation-rows/seed/pr68_independent_review.py` on the designer branch)
applied to `src/` in a separate worktree.

| Mutation of `src/` | `torn_fabricated` before | `torn_fabricated` after | LazyFS cases after |
|---|---|---|---|
| `f2_fix`: the audit's fix (zero a non-zero remainder to EOF on a clean end) | both pins fail, "did not panic" | the same: both pins fail, "did not panic" | five cases report PASS; five manifest mismatches |
| `f2_fix_bounded_window`: a wrong fix that zeros only `[offset, offset + 8 + scan_bound)` | **both pins fail, "did not panic": the wrong fix read as "fixed"** | 5 passed: both pins keep panicking with the tag (`left non-zero bytes beyond the write offset 3136 (first at 11364) \| no-reopen pass: commit returned Ok(12); the live reader went on to record 13`; F2(b): `first at 68672`, `Ok(67)`, record 68) | 10 of 10 match: the five cases still report VIOLATION(F2), from the image assertion and the no-reopen pass |
| `never_torn_mid_log`: mid-log damage is never fatal | **5 passed** | F3 test fails: `AUDIT-F3 observation changed: open's result in the F3 state is now Ok, it was TornMidLog` | `op-f3-middle-block-lost` reports `UNDECIDED(F3:Ok)`: one manifest mismatch |
| `f2_fix` + `reader_err_past_end`: the reader returns an error at a clean end | **both pins pass** (the two controls fail; one of them with the `AUDIT-F2:` tag) | all four M4 tests fail without the tag: `reopen-per-commit pass: after commit 4: reader error: at record 5: Poisoned` | not run |
| `f2_fix` + `reader_ghost_record`: the reader invents one record at the end | **both pins pass** (same as above) | all four fail without the tag: `after commit 4: record 5 is not what was appended under that LSN (D6)` | not run |
| `zero_to_eof_first_chunk_only` | **5 passed** | the hole control fails: `recovery reported TruncatedAt { … offset: 3136 } but [3136, EOF) is not all zero: first non-zero byte at 68672 (D4/D10, §8.2.1)` | not run |

What changed in the tests:

1. `verify_m4` reads the segment after the recovering `open` and requires
   `[write_offset, EOF)` to be all zero. After a clean-tail recovery a
   non-zero byte is `VIOLATION(F2)`; after a recovery that reported
   `TruncatedAt` it is `FAIL` (that is the torn-tail path not zeroing to EOF,
   a different defect).
2. The no-resurrection step runs twice from the same crashed state, with and
   without a reopen after each commit.
3. The F2 verdict (and the `AUDIT-F2:` tag) is given only for the three
   signatures listed above. A reader error, a non-dense replay, or a record
   that is neither timeline's is `FAIL`, and a `FAIL` in either pass wins over
   an F2 finding.
4. The F3 verdict carries the observed class and the fabricated F3 test pins
   it; when `open` succeeds in the F3 state both run all of `verify_m4`, so a
   build that opens the log and resurrects records 9–13 fails.
5. The hole control needs more than one 64 KiB zeroing chunk; `analyze`
   checks a frame's size before slicing its payload.
