# Kickoff R: replica RM8a (fuzz targets for the wire decoder, a hostile peer, and the model executor)

STATUS: DISPATCHED (2026-12-25). Not critiqued by an independent agent before dispatch (test-only work; designer decision, recorded in the decision log).

You are an implementing agent on guyo13/open-wal. Read the root CLAUDE.md (prime directives, hard rules), `crates/open-wal-replica/CLAUDE.md`, and `docs/replica_design_v1.md` §5 (R1 to R9), §6 (wire protocol), §7, §14 (milestones: RM8), §15.1, §15.4, §15.6. Work from `main`. Branch: `claude/replica-rm8a-fuzz`. Open one PR; a designer session reviews and merges.

## Scope

RM8 in the spec is "fuzz the wire decoder; the soak; CI". This kickoff is the fuzzing half only. The soak (RM8b) comes later, after RM7b, and is out of scope here. Do not touch `crates/open-wal-replica-harness`.

Build a cargo-fuzz crate for the replica at `crates/open-wal-replica/fuzz/` (its own workspace, `publish = false`, excluded from the root workspace the same way `fuzz/` is), with three targets.

### R-F1 `wire_decode`: the frame decoder on arbitrary bytes

The raw fuzzer bytes are the input stream. Drive the real decoding entry points in `crates/open-wal-replica/src/wire.rs` exactly as the receiver and the shipper's ACK reader use them (including the incremental path that reads from a `Read`, with reads split at fuzzer-chosen points, so short reads are exercised). Assert:
- no panic, no out-of-bounds, termination;
- no allocation driven by an unvalidated length: a frame header claiming a large length must be rejected before any buffer of that size is allocated. Prove this with an allocation cap in the target (a counting global allocator that aborts above a bound derived from the configured `max_record_size`), not by reading the code;
- for every frame the decoder accepts: re-encoding it yields bytes that decode to an equal frame (round trip), and the consumed length is within the input.

If the decoder needs a small `#[doc(hidden)]` accessor behind an off-by-default Cargo feature (name it `fuzzing`, as the WAL does) to be reachable from the fuzz crate, add exactly that and nothing else to `src/`. No behaviour change in `src/`. If you find a real defect, do not fix it silently: add a failing regression test, fix it in its own commit, and describe it at the top of the PR description.

### R-F2 `receiver_peer`: a hostile primary against a real `Receiver`

The fuzzer plays the primary. Decode the fuzzer bytes with `arbitrary` into a script of steps: well-formed frames with fuzzer-chosen fields (SERVING with arbitrary `oldest` / `last`, RECORD with arbitrary LSN and payload within `max_record_size`, HEARTBEAT, ERR, RESEED_REQUIRED), frames with a corrupted CRC, truncated frames, raw garbage, and connection close. Feed them over a loopback socket or an in-memory duplex (prefer whatever lets one iteration run in well under 10 ms; say what you measured) to a real receiver session (`serve_connection` on a real `Wal` in a temp directory, `TMPDIR` on tmpfs is fine). Oracle, checked after every step and at the end by reopening the replica's WAL:
- R3: the replica's WAL is a dense run with no gap and no duplicate, and every record in it is byte-identical to the RECORD frame the fuzzer sent for that LSN;
- R4: every ACK the receiver sent names an LSN that was durable in the replica's WAL at the time (use a `DurabilityObserver` tap on the replica's WAL, as `tests/common` does);
- a frame with a bad CRC, a non-contiguous LSN, or a protocol violation ends the session with the matching `ReplError` and appends nothing from that frame;
- no panic, no hang (a per-iteration watchdog), no unbounded allocation.

### R-F3 `model`: the RM6 executor as a fuzz target

`crates/open-wal-replica/tests/model/mod.rs` is the proptest-free executor (§15.4). Include it by `#[path]` (no copy) and drive it from fuzzer bytes decoded into its op type, with payloads clamped as the proptest generator clamps them. If one iteration is too slow for fuzzing (it uses real sockets and threads), measure it, say so plainly, keep the target, and give it a small per-PR smoke count; do not rewrite the executor.

## Falsifiability (mandatory; each applied, observed, reverted, and recorded in the PR description with the failure message)

| Mutation | Must be caught by |
|---|---|
| decoder skips the frame CRC check | R-F2 (corrupted-CRC step appended) |
| decoder allocates the claimed length before validating it | R-F1 (allocation cap) |
| decoder accepts a length above the maximum | R-F1 or R-F2 |
| receiver drops the contiguity check (R3) | R-F2 |
| receiver ACKs `last appended` before `commit()` | R-F2 (R4 tap) |
| encoder writes a wrong length field | R-F1 (round trip) |
| a seeded executor bug of your choice in the shipper (for example release on capture) | R-F3 |

A row that cannot be made to fail within about two minutes of fuzzing from the committed corpus is a finding about the target: strengthen the target or the seeds, do not drop the row.

## Corpus and CI

- Seed corpora built from genuine frames (a small generator test that writes them), then grown for a few minutes per target and minimised with `cargo fuzz cmin`. Commit the minimised corpora.
- Per-PR: add the three targets to a blocking smoke job (model it on the `fuzz smoke` job in `.github/workflows/ci.yml`), a fixed run count sized to about one minute per target.
- Scheduled: a `replica-fuzz.yml` workflow (nightly plus dispatch, time-boxed, uploads crashes and corpus), with the same honest banner the WAL's `fuzz.yml` carries: a nightly run is not the release gate.
- Release gate: document in `docs/replica_design_v1.md` §15.6 that the gate is 24 CPU-hours per target with zero crashes, counted from the last change to `wire.rs` (R-F1, R-F2) or to the shipper, receiver or ring (R-F3), and add a dispatchable gate workflow modelled on `.github/workflows/fuzz-gate.yml` that records the evidence. Do not claim the gate passed.

## Rules

- Do not edit the "Project status" ledger of the root CLAUDE.md. You may update `crates/open-wal-replica/CLAUDE.md` and the replica spec sections named above.
- No edits to existing tests except additive lines in `tests/common` if a helper must become reusable; say which.
- No change to the WAL's `src/`.
- No model names in commits, code or the PR text.
- Before pushing: `cargo test`, `cargo test -p open-wal-replica`, `cargo clippy --all-targets -- -D warnings` (root and `-p open-wal-replica`), `cargo fmt --check`, the loom suite if you touched anything it covers, `cargo +nightly fuzz build` for the new crate, each target's smoke, `actionlint`.
- PR description: what was built, exec/s per target, corpus sizes, the mutation table with messages, defects found (or "none"), and a plain list of what was not run. Then subscribe to the PR and fix CI until green.
