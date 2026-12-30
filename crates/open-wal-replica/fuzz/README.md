# open-wal-replica fuzz targets (RM8a, replica spec §15.6)

cargo-fuzz / libFuzzer targets for the replication crate. This is a separate
package with its own workspace (never published, excluded from the root
workspace, as the WAL's `fuzz/` is).

## Targets

| Target | What it fuzzes | Oracle |
|---|---|---|
| `wire_decode` (R-F1) | The frame decoder. **The raw fuzzer bytes are the input stream.** `decode_frame` is walked over them under six `max_record_size` limits; `FrameReader` reads them whole, one byte at a time, and in input-seeded pieces with `WouldBlock` and `Interrupted` errors between pieces. | No panic / out-of-bounds / hang. A counting global allocator aborts if `decode_frame` allocates at all, or if a `FrameReader` holds more than two maximal frames plus two read chunks. Every accepted frame re-encodes to the bytes it came from and those decode to an equal frame. Every verdict equals the reference parser's. The incremental path equals the one-shot path for every split. Every `WouldBlock` and `Interrupted` the source injects comes out of `read_frame` exactly once. |
| `receiver_peer` (R-F2) | A real `Receiver::serve_connection` on a real `Wal`, over loopback TCP. The fuzzer is the primary: its bytes decode (`src/peer.rs`) into a receiver configuration and up to 40 steps (well-formed frames with chosen fields, a corrupted RECORD, a truncated frame, raw bytes, frames a primary never sends, closes; up to 8 connections). | A model written from spec §6 and §7 that shares no code with the receiver or the crate's decoder. After every step on a frame boundary: `last_lsn`, HEARTBEAT answers, the exact ACK list. R4 at send time (a marker written by the WAL's `DurabilityObserver` into the same stream, so ACKs and commits are ordered on the wire). At a session end: the exact `ReplError` and its fields, the `ERR` frame, everything committed and ACKed, the log read back equal to the model's records. With a 1 ms `batch_interval`, records pending at a `Pause` must be committed and ACKed by the timer alone (nothing further is sent). At the end: the same after a reopen. A 10 s read timeout, a 30 s watchdog, a 256 KiB single-allocation cap. |
| `model` (R-F3) | The RM6 executor, `tests/model/mod.rs::run`, included by `#[path]` with `tests/common/mod.rs` (no copy). The fuzzer's bytes decode (`src/mscript.rs`) into at most 40 ops with the proptest generator's weights, plus a rare short `Wait`. | The executor's own (see its header). **Process-crash state machine only**: no SIGKILL, no power loss, no torn write. |

`src/refwire.rs` is the reference frame parser and encoder, written from spec
§6. It calls nothing in `open_wal_replica::wire`; only the `crc32c` primitive is
shared. One rule in it is an observation of the decoder, not something §6
states: a RECORD that is both over-long and has a bad CRC is a protocol error
(the size is checked first).

## Running

Nightly toolchain and `cargo-fuzz` (`cargo install cargo-fuzz`), from
`crates/open-wal-replica`:

```bash
cargo +nightly fuzz build
# Each run reads the grown corpus AND the permanent seeds; new inputs go to the
# first directory.
TMPDIR=/dev/shm cargo +nightly fuzz run wire_decode   fuzz/corpus/wire_decode   fuzz/seeds/wire_decode
TMPDIR=/dev/shm cargo +nightly fuzz run receiver_peer fuzz/corpus/receiver_peer fuzz/seeds/receiver_peer -- -timeout=120
TMPDIR=/dev/shm cargo +nightly fuzz run model         fuzz/corpus/model         fuzz/seeds/model -- -timeout=300
```

`TMPDIR` on tmpfs is recommended for `receiver_peer` and `model`: they open real
WALs on every iteration. The targets test logic over adversarial input, not disk
durability.

The crate's own tests run on stable: `cargo test --manifest-path fuzz/Cargo.toml`
(script formats round-trip; `seeds/` is what the generator writes; `tests/signal.rs`:
a signal on a real receiver thread does not end its session, and periodic signals
neither keep a dead primary's session open nor hold back the `batch_interval`
commit).

## Seeds and corpus

- `seeds/<target>/` — permanent inputs written by the generator in
  `src/seeds.rs` from genuine frames and hand-written scripts
  (`WRITE_SEEDS=1 cargo test` rewrites them; a plain `cargo test` fails if the
  directory differs). `cargo fuzz cmin` never touches them, so it cannot drop a
  shape that must stay.
- `corpus/<target>/` — grown by fuzzing, then minimised with `cargo fuzz cmin`.
  Regrow and re-minimise after a change to a script format or to the code a
  target is about.

Committed with this crate (grown for 6 minutes per target on top of the seeds,
then minimised): `wire_decode` 134 entries (+49 seeds), `receiver_peer` 364
(+42), `model` 506 (+17).

A crash input is kept: minimise it (`cargo +nightly fuzz tmin`), commit it under
`corpus/<target>/` (or add its shape to the generator; `seeds/` is owned by the
generator test), and fix the defect in its own commit. Never tune a target to
hide it.

## Measured rates

On the 4-vCPU development sandbox, ASan build, `TMPDIR=/dev/shm`, one target at
a time. They are measurements of one machine, not a guarantee.

| Target | Rate | Note |
|---|---|---|
| `wire_decode` | 416–471 exec/s (25,000 runs, 53–61 s; two runs) | A `FrameReader` zero-fills a 64 KiB read buffer: about 0.9 ms in an instrumented build (1.4 µs in a plain release build). The target therefore runs three readers per input, each under one limit chosen by the input, not all fifteen (limit, split) pairs. |
| `receiver_peer` | 98–105 exec/s (6,000 runs, 58–61 s; two runs): about 10 ms mean over the grown corpus | One connection with ten records: about 3 ms. Each further connection about 1 ms (the receiver's own `FrameReader` buffer); each step about 0.17 ms (one loopback round trip for the barrier). A script at the bounds (40 steps, 8 connections, 3 pauses) is about 20 ms. |
| `model` | 14 exec/s (700 runs, 50 s) | About 60 ms per script: three WALs, a shipper, two receivers, two proxies and their threads, and a settle at the end. Not rewritten for speed. |

## Limits of these targets

- `receiver_peer` never makes `commit` fail: the replica-poison path needs fault
  injection (RM7b). It serves one connection at a time and never restarts the
  receiver on an unclean log.
- With a 1 ms `batch_interval` (one configuration bit) ACK timing is not
  predictable, so the exact-ACK-list check is replaced by "the last ACK is the
  last record"; R4 is still checked on every ACK.
- `model` has timing-based steps (`Settle` waits up to 20 s for convergence). On
  a heavily loaded machine a timeout there is possible without a defect. A crash
  is triaged by re-running its reproducer; one that does not reproduce on an
  idle machine is reported with that fact.
- libFuzzer's timer signal lands on the main thread. If it landed on a proxy
  thread of the `model` target (a blocking read without a timeout, in
  `tests/common`), that proxy would cut its session; the executor treats a cut
  session as a partition, so this is not expected to fail a run, and it has not
  been observed.

## Memory growth under ASan (measured)

The resident memory of `receiver_peer` and `model` grows with every execution in
an ASan build, and does not grow without the sanitizer. A run by hand of the
gate in its first form (one process per target, `-rss_limit_mb=1400`) ended
`receiver_peer` with a libFuzzer out-of-memory after 1,083,184 executions.

**Cause: ASan keeps about 0.2 KB for every thread a process has ever created
and never gives it back.** Both targets create threads on every execution.
It is not a leak in the targets, in `open-wal-replica` or in `open-wal`.

Measured on the 4-vCPU development sandbox (`TMPDIR=/dev/shm`, one process
pinned to a core, RSS sampled from `/proc/<pid>/status` every 10 s):

| Run | Executions | RSS at start → end | Growth |
|---|---|---|---|
| `receiver_peer`, ASan, fuzzing, 400 s | 73,684 | 375 → 472 MB | 1.36 KB / execution |
| `receiver_peer`, ASan, one 42-byte corpus input, `-runs=60000` | 60,000 | 358 → 437 MB | 1.32 KB / execution |
| the same input, `ASAN_OPTIONS=quarantine_size_mb=0:thread_local_quarantine_size_kb=0`, `-runs=30000` | 30,000 | 47 → 85 MB | 1.26 KB / execution |
| `receiver_peer`, **no sanitizer** (`cargo fuzz build -s none`), fuzzing, 400 s | 154,818 | 32.5 → 32.8 MB | none (flat from 70 s on) |
| `model`, ASan, quarantine 0, fuzzing, 420 s | 7,414 | 57 → 91 MB | 4.1 KB / execution (between 70 s and 370 s) |
| `model`, no sanitizer, fuzzing, 420 s | 9,098 | 32 → 37 MB | 2.3 MB in the first 5 minutes, then 0.07 KB / execution and falling |
| `wire_decode` (creates no thread), ASan, 122 s under the segment script | 66,311 | peak 328 MB | none seen (the hand-run gate held 298 MB) |

What ties the growth to threads, and to nothing else:

- **Threads per execution** (`strace -f -c -e trace=clone,clone3`): 7.0 for that
  `receiver_peer` input (3,509 over 500 executions), 17.1 for `model` over its
  corpus (8,762 over 511). 1.32 KB / 7.0 = 0.19 KB per thread; 4.1 KB / 17.1 =
  0.24 KB per thread.
- **A program that does nothing but spawn and join threads** (a 20-line Rust
  file, `-Zsanitizer=address`, quarantine 0): 44.7 MB after 200,000 threads,
  375.6 MB after 2,000,000, a straight line of 0.184 KB per thread. Built
  without the sanitizer, the same program stays at 2.4 MB.
- **The ASan heap does not grow.** `ASAN_OPTIONS=atexit=1:print_stats=1` after
  3,000 and after 30,000 executions of the same input prints the same numbers:
  `347M mmaped; 1300 maps`, the quarantine full at its 256 MB limit both times,
  the stack depot at `416 ids; 9M`. The process RSS grew by 38 MB in between.
  The growth is in memory that ASan's allocator statistics do not count.
- **The quarantine is not it**: with the quarantine at 0 the slope is the same
  (third row).
- **LeakSanitizer reports nothing** at the end of any of these runs (each
  exited 0; LeakSanitizer does run at exit: it aborts a run made under
  `strace`, where it cannot work).

`detect_stack_use_after_return=0` and `detect_leaks=0` were not tried
separately: the thread-only program reproduces the slope with neither in play.
The reading "ASan's thread registry keeps one context per thread ever created"
fits these numbers; the sanitizer's source was not read to confirm it. A loop
outside libFuzzer was not built: libFuzzer's own fixed-input mode (`-runs=N` on
one file) and the thread-only program cover what it would show.

So a process has a budget of executions, not of hours: at 1,400 MB,
`receiver_peer` has about 0.8 million (1,083,184 in the hand run) and `model`
about 0.25 million. **The gate therefore runs each target in bounded segments**
(`scripts/replica/fuzz-segments.sh`): one libFuzzer process per segment
(default 1,800 s), the next one on the same corpus directory, until the
measured CPU seconds add up. In a 1,800 s segment `receiver_peer` grows by
about 240 MB and `model` by about 130 MB.

The harness was not changed. Reusing threads across executions would remove the
growth, and would also remove what the two targets test: a real
`Receiver::serve_connection` thread per connection, and the shipper's and
receivers' own threads.

**Do not list `/proc/<pid>/fd` of a running fuzzer** (`ls`, `lsof`). While
another process reads that directory the kernel holds a reference to each open
file, the WAL's `LOCK` included; a `Wal` dropped at that moment keeps its
`flock` until the reader lets go, and the reopen that follows fails with
`WalError::Locked`. Seen on the WAL's own `model` target while it was being
sampled that way (`reopen: Locked`, exit 77), and reproduced 3 times in 3 with
a tight `ls /proc/<pid>/fd` loop (about 90 s each); without the loop the same
input ran for 946 s without it, and was then stopped. A fuzz gate run would record it as a crash.

## Threads and the leak check (measured)

**Every thread a target's execution starts must have been joined when the
execution returns.** libFuzzer runs LeakSanitizer's check between executions,
and with this toolchain's sanitizer runtime a thread that is still alive at
that moment can have its `std::thread::Thread` handle (64 bytes) and a
thread-local destructor record (32 bytes) reported as leaked. Nothing is
leaked: the thread frees both when it exits.

How it was found: a hand run of `model` (8 processes on 4 cores) stopped after
about 14,500 executions in one process with

```
ERROR: LeakSanitizer: detected memory leaks
Direct leak of 64 byte(s) ... std::thread::Thread::new ... tests/common/mod.rs (Proxy::start, a pump thread)
Direct leak of 32 byte(s) ... __cxa_thread_atexit_impl ... SPAWN_HOOKS (the same thread)
```

The test proxy (`tests/common`, `Proxy`) started two pump threads per session
and detached them. At the end of an execution the executor shut their sockets
down, so they ended by themselves a moment after the execution had returned.

What was measured (nightly `86e1353db` 2026-12-29, 4-vCPU sandbox):

- A 30-line program without any of this repository's code (threads that only
  allocate and return; `__lsan_do_recoverable_leak_check` after each batch)
  gets the same two-allocation report when the threads are not joined before
  the check, and never when they are: detached and checked as soon as their
  closures had returned, 21 of 21 runs on 4 cores; detached and sleeping 5 or
  50 ms after their work, 2 of 2; kept alive and joined only after the check,
  1 of 1; joined before the check, 0 of 3 runs of 20,000 batches; detached
  with a 2 ms wait before the check, 0 of 3 runs of 12,000 batches. (Pinned
  to one core the detached variant did not report in 2 runs of 20,000
  batches; not investigated.)
- The report is not random. It came at the first check made with such a thread
  alive once the process had created about 32,000 threads (threads created
  plus checks made: 32,380 to 32,390 in 20 of the 21 runs, with 1, 2, 4 and 8
  threads per batch, and 31,905 in one), not at a wrap of the kernel's thread
  ids. One long-lived thread started before that point, which is what the
  watchdog of `receiver_peer` is, did not cause it (1 run of 12,000 batches). **Why the sanitizer misses
  that thread's stack and thread-local storage was not investigated**; the
  observation is tied to this toolchain.
- In the real target, on the reported input (18 bytes) replayed in one process:
  with the proxy as it was, 1 of 8 processes reported the leak at the pump's
  spawn site (the other 7 ended on `EADDRINUSE`, below); with a 50 ms sleep
  added at the end of each pump thread, 4 of 4 processes reported it (the two
  that were timed: after 18 s); with the same sleep and the joining proxy,
  0 of 4 processes in 8,000 executions each.

The fix is in the helper: `Proxy::stop` shuts every connection down, then
joins the accept loop and every pump, with a bounded wait (it panics if a
thread is still running after it). `tests/proxy_threads.rs` checks that no
thread of a stopped proxy remains, for pumps blocked in `read` and pumps
waiting in a pause. It cannot tell "joined" from "about to exit": only the
sanitizer sees that (the recorded survivor `proxy-join-stop-does-not-join-pumps`
in `mutants/manifest.toml`).

Threads of the targets, and who joins them:

| Thread | Started by | Ended by |
|---|---|---|
| shipper network thread, one per replica (and its scoped ACK reader) | `Shipper::new` | `Shipper::shutdown` joins |
| receiver `run` loop | `SeededServer::start_on` (`model`) | `SeededServer::stop` / `join` joins |
| proxy accept loop, two pumps per session | `Proxy::start` (`model`) | `Proxy::stop` joins |
| receiver session | `Session::open` (`receiver_peer`) | `Session::finish` joins |
| watchdog | `watchdog::arm`, once per process (`receiver_peer`) | never: it lives as long as the process |

Do not answer a report of this kind with `-detect_leaks=0` or a suppression:
they would also hide a real leak.

**Many processes on one machine: loopback ports.** Every `model` execution
binds four or more listeners on `127.0.0.1:0`, and each closed connection
keeps its port busy for a while. Replaying one short input 30,000 times in
each of 8 processes at once (one process alone runs it about 43 times a
second) ended 7 of them with `bind: AddrInUse` (the ephemeral range here is
32768–60999). That is the machine running out of ports, not a defect, but a
fuzz run would record it as a crash. It was not seen when fuzzing from the
corpus: 8 processes on 4 cores for 30 minutes, about 12 executions a second
each.

## Release gate (replica spec §15.6)

**24 CPU-hours per target, zero crashes**, measured on a dedicated runner,
counted from the last commit that changed

- `src/wire.rs` — for `wire_decode`;
- `src/wire.rs`, `src/receiver.rs` or `src/timed.rs` — for `receiver_peer`;
- `src/shipper.rs`, `src/slot.rs`, `src/receiver.rs`, `src/ring.rs` or
  `src/timed.rs` — for `model`.

`.github/workflows/replica-fuzz-gate.yml` (dispatch only, self-hosted
`fuzz-rig`) runs it, reads each baseline from git history and records the
evidence JSON. The nightly `replica-fuzz.yml` and the per-PR smoke in `ci.yml`
are not the gate. **The gate has not been run.**

How the gate accumulates its hours (`scripts/replica/fuzz-segments.sh`, one
call per target):

- A target is a sequence of libFuzzer processes (`segment_seconds`, default
  1,800) on one corpus directory. A new segment starts while the CPU seconds
  measured so far (User + System of each fuzzer process, from `/usr/bin/time`;
  the binary is run directly, so no `cargo` time is counted) are below the
  requirement. Executions are summed over segments; every segment reads the
  corpus again and those executions are counted.
- **A restart never hides a failure.** A segment that exits non-zero (crash,
  timeout, out-of-memory, leak report), leaves a file in `fuzz/artifacts/<target>/`,
  or reports no executions ends its target: no further segment starts, nothing
  is retried, the gate fails. The script also refuses to start if the artifact
  directory is not empty.
- `wire_decode` runs on core 0 and `receiver_peer` on core 1. `model` gets one
  worker on each remaining core, all on the same corpus directory (libFuzzer's
  default `-reload=1` passes new inputs between them), and their CPU seconds
  add up. The runner needs at least 4 cores.
- The evidence JSON keeps its fields and adds, per target: `segments`,
  `failed_segments`, `segments_ok`, `segment_status`, `workers`, `wall_seconds`,
  `peak_rss_kb`. `evidence/segments_<target>.tsv` has one row per segment.
- The requirement is the full number of CPU seconds (the 5 % allowance of the
  first form is gone: the segments run until the number is reached).

Expected wall time for 24 CPU-hours, from CPU / wall ratios measured on the
sandbox (one machine; not a promise):

| Target | CPU s per wall s | Wall time |
|---|---|---|
| `wire_decode` | 0.99 (121 CPU s in 122 s) | about 24 h |
| `receiver_peer` | 0.93 (620 in 667 s; 372 in 400 s) | about 26 h |
| `model`, per worker | 0.30 to 0.33 (139 in 421 s alone; 18 in 61 s with two workers on two cores) | 2 workers (4-core runner): 36 to 41 h; 3 workers: 24 to 27 h; 1 worker: 73 to 80 h |

The job timeout is 60 h, and `max_wall_hours` (default 56) fails a target that
has not reached its hours by then, with its evidence. `model_workers_per_core`
(default 1) puts more workers on each of `model`'s cores: three workers on one
core measured 0.25 each for 6 minutes with no failure, but `model` has
timing-based steps (see "Limits"), so a crowded core can produce a timeout that
is not a defect.

What was run of this, and what was not: the script on a stand-in fuzzer for
every failure case; on the real targets for 2 to 11 minutes (one worker, two
workers on two cores, three on one core, and a real libFuzzer out-of-memory
forced with `-rss_limit_mb=300`, which stopped the target at its first
segment); the workflow's own "run" and "evaluate" steps, extracted and run in a
scratch checkout with a 90 CPU-second requirement (PASS; then FAIL for a failed
segment, a planted artifact, 89 of 90 seconds, a missing summary). **The
workflow itself has not been executed, and no segment longer than 200 s has
been run.**
