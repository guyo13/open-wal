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
then minimised): `wire_decode` 134 entries (+48 seeds), `receiver_peer` 364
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
