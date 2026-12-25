//! R-F1 — the frame decoder on arbitrary bytes (replica spec §6, §15.1, §15.6;
//! kickoff R).
//!
//! **The raw fuzzer bytes are the input stream.** Each input is run through
//! the two entry points of `open_wal_replica::wire` the way their callers use
//! them, under several `max_record_size` limits (0 is the shipper's ACK
//! reader; the rest are receivers):
//!
//! 1. **One-shot** — `decode_frame` walked over the stream, frame by frame.
//! 2. **Incremental** — `FrameReader` over a `Read` that hands the same bytes
//!    out whole, one byte at a time, and in pieces whose sizes come from a
//!    generator seeded by the input (so the fuzzer chooses the split points),
//!    with `WouldBlock` errors injected between pieces (the receiver's
//!    group-commit timeout path) and `Interrupted` ones (a signal). Each must
//!    come out of `read_frame` exactly once, with no buffered byte lost.
//!    Each of the three runs uses one limit; the input decides which.
//!
//! Asserted:
//! - **no panic, no out-of-bounds, termination** (ASan + the loops below);
//! - **no allocation driven by an unvalidated length** — a counting global
//!   allocator aborts the process if `decode_frame` allocates at all, or if a
//!   `FrameReader` holds more than two maximal frames plus two read chunks
//!   ([`reader_cap`]). The cap is derived from the configured
//!   `max_record_size`; a header claiming more is rejected before anything of
//!   that size exists;
//! - **round trip** — every accepted frame re-encodes to exactly the bytes it
//!   was decoded from, those bytes decode to an equal frame, and the consumed
//!   length is within the input;
//! - **bounds** — an accepted RECORD payload is `≤ max_record_size`; an
//!   incomplete frame's announced total is above what is buffered and within
//!   the frame limit;
//! - **differential** — every verdict of `decode_frame` (frame and fields,
//!   incomplete and total, protocol error, CRC error) equals the verdict of
//!   the spec-derived reference parser (`src/refwire.rs`), which shares no
//!   code with the decoder;
//! - **the incremental path equals the one-shot path**: the same frames in
//!   the same order and the same ending, for every split.

#![no_main]

use std::io::{self, Read};

use libfuzzer_sys::fuzz_target;
use open_wal_replica::ReplError;
use open_wal_replica::wire::{
    Decoded, ErrCode, Frame, FrameReader, LEN_PREFIX, Limits, decode_frame, encode_frame,
};
use open_wal_replica_fuzz::alloc_cap;
use open_wal_replica_fuzz::refwire::{self, Parsed, RefFrame};

/// `max_record_size` values for the one-shot path. `u32::MAX` is included:
/// `decode_frame` never allocates, whatever the limit.
const ONE_SHOT: [u32; 6] = [0, 1, 64, 4096, 65_536, u32::MAX];
/// For the incremental path. No `u32::MAX`: a `FrameReader` may buffer one
/// maximal frame by design, and that one would be 4 GiB.
const STREAMED: [u32; 5] = [0, 1, 64, 4096, 65_536];

/// `wire::READ_CHUNK` (private): the bytes a `FrameReader` asks for per read.
/// If the crate changes it, this target must change with it.
const READ_CHUNK: usize = 64 * 1024;

/// The most a `FrameReader` may hold, as a function of the configured limit:
/// its buffer is asked to be `max(frame, buffered + READ_CHUNK)` bytes, which
/// is at most one maximal frame plus a chunk, and `Vec` growth may double
/// that. 4 KiB on top for the `io::Error` of an end of stream.
fn reader_cap(limits: &Limits) -> usize {
    let frame = limits.max_len() as usize + LEN_PREFIX;
    2 * (frame + READ_CHUNK) + 4096
}

/// How a stream ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The bytes ran out (cleanly or inside a frame).
    Eof,
    Protocol,
    WireCrc,
}

fn same(real: &Frame<'_>, reference: &RefFrame<'_>) -> bool {
    match (*real, *reference) {
        (
            Frame::Hello {
                proto_ver,
                replica_id,
                durable_lsn,
            },
            RefFrame::Hello { ver, id, durable },
        ) => proto_ver == ver && replica_id == id && durable_lsn.0 == durable,
        (
            Frame::Serving {
                from_lsn,
                primary_oldest,
            },
            RefFrame::Serving { from, oldest },
        ) => from_lsn.0 == from && primary_oldest.0 == oldest,
        (Frame::ReseedRequired { primary_oldest }, RefFrame::Reseed { oldest }) => {
            primary_oldest.0 == oldest
        }
        (Frame::Record { lsn, payload }, RefFrame::Record { lsn: l, payload: p }) => {
            lsn.0 == l && payload == p
        }
        (Frame::Ack { durable_lsn }, RefFrame::Ack { durable }) => durable_lsn.0 == durable,
        (Frame::Heartbeat { durable_lsn }, RefFrame::Heartbeat { durable }) => {
            durable_lsn.0 == durable
        }
        (Frame::Err { code, msg }, RefFrame::Err { code: c, msg: m }) => {
            let want = match c {
                1 => ErrCode::Contiguity,
                2 => ErrCode::WireCrc,
                3 => ErrCode::Protocol,
                _ => ErrCode::Poisoned,
            };
            code == want && msg == m
        }
        _ => false,
    }
}

/// Walk `data` with `decode_frame`. Returns the bytes consumed by whole
/// frames and how the stream ended.
fn one_shot(data: &[u8], max: u32) -> (usize, End) {
    let limits = Limits::new(max);
    let mut at = 0usize;
    let mut scratch = Vec::new();
    loop {
        let rest = &data[at..];
        // `decode_frame` is documented allocation-free: any allocation aborts.
        let got = alloc_cap::window(0, 0, || decode_frame(rest, &limits));
        let reference = refwire::parse(rest, max);
        match got {
            Ok(Decoded::Frame(f, n)) => {
                assert!(
                    n > LEN_PREFIX && n <= rest.len(),
                    "consumed {n} of {}",
                    rest.len()
                );
                match reference {
                    Parsed::Frame(rf, rn) => assert!(
                        rn == n && same(&f, &rf),
                        "max {max}: decoder {f:?} ({n} bytes), reference {rf:?} ({rn} bytes)"
                    ),
                    other => panic!("max {max}: decoder accepted {f:?}, reference says {other:?}"),
                }
                if let Frame::Record { payload, .. } = f {
                    assert!(
                        payload.len() as u64 <= u64::from(max),
                        "accepted a {}-byte payload with max_record_size {max}",
                        payload.len()
                    );
                }
                // Round trip: canonical bytes, and they decode to an equal frame.
                scratch.clear();
                encode_frame(&f, &mut scratch);
                assert!(
                    scratch == rest[..n],
                    "max {max}: {f:?} re-encodes to {} bytes that differ from the {n} it was \
                     decoded from",
                    scratch.len()
                );
                match decode_frame(&scratch, &limits) {
                    Ok(Decoded::Frame(g, m)) => {
                        assert!(
                            g == f && m == scratch.len(),
                            "round trip: {f:?} became {g:?}"
                        )
                    }
                    other => panic!("round trip: {f:?} re-encoded decodes as {other:?}"),
                }
                at += n;
            }
            Ok(Decoded::Incomplete { total }) => {
                assert!(
                    total > rest.len(),
                    "incomplete, but {total} ≤ {} buffered",
                    rest.len()
                );
                assert!(
                    total as u64 <= limits.max_len() + LEN_PREFIX as u64,
                    "max {max}: an incomplete frame announces {total} bytes, above the limit {}",
                    limits.max_len() + LEN_PREFIX as u64
                );
                assert!(
                    reference == Parsed::NeedMore(total),
                    "max {max}: decoder needs {total} bytes, reference says {reference:?}"
                );
                return (at, End::Eof);
            }
            Err(ReplError::Protocol(why)) => {
                assert!(
                    reference == Parsed::Protocol,
                    "max {max}: decoder says Protocol({why}), reference says {reference:?}"
                );
                return (at, End::Protocol);
            }
            Err(ReplError::WireCrc) => {
                assert!(
                    reference == Parsed::WireCrc,
                    "max {max}: decoder says WireCrc, reference says {reference:?}"
                );
                return (at, End::WireCrc);
            }
            Err(e) => panic!("decode_frame returned an error it has no business returning: {e:?}"),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Split {
    Whole,
    Trickle,
    /// Piece sizes and injected `WouldBlock`s from a generator with this seed.
    Random(u64),
}

/// A `Read` over `data` that hands it out as `split` says. Allocates nothing.
struct Pieces<'a> {
    data: &'a [u8],
    at: usize,
    split: Split,
    blocked_last: bool,
    /// Errors injected so far: `WouldBlock` (a timeout) and `Interrupted`.
    timeouts: u32,
    signals: u32,
}

impl Pieces<'_> {
    fn next_rand(state: &mut u64) -> u64 {
        // xorshift64*; never zero (seeded with `| 1`).
        *state ^= *state >> 12;
        *state ^= *state << 25;
        *state ^= *state >> 27;
        state.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

impl Read for Pieces<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let left = self.data.len() - self.at;
        let want = match &mut self.split {
            Split::Whole => left,
            Split::Trickle => 1,
            Split::Random(state) => {
                let r = Self::next_rand(state);
                // One read in eight is a timeout — never two in a row, so the
                // run terminates.
                if r % 8 == 0 && !self.blocked_last {
                    self.blocked_last = true;
                    self.timeouts += 1;
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                // And one in sixteen is interrupted by a signal.
                if r % 16 == 1 && !self.blocked_last {
                    self.blocked_last = true;
                    self.signals += 1;
                    return Err(io::ErrorKind::Interrupted.into());
                }
                // Mostly small pieces (inside a header), sometimes large ones.
                match (r >> 8) % 4 {
                    0 => 1,
                    1 => 1 + ((r >> 16) % 5) as usize,
                    2 => 1 + ((r >> 16) % 23) as usize,
                    _ => 1 + ((r >> 16) % 4096) as usize,
                }
            }
        };
        self.blocked_last = false;
        let n = want.min(left).min(out.len());
        out[..n].copy_from_slice(&self.data[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

/// Read `data` through a `FrameReader`; `seen` receives the re-encoding of
/// every frame it returns (within its capacity: no allocation of ours inside
/// the capped window).
fn streamed(data: &[u8], max: u32, split: Split, seen: &mut Vec<u8>) -> End {
    let limits = Limits::new(max);
    seen.clear();
    alloc_cap::window(reader_cap(&limits), reader_cap(&limits), || {
        let src = Pieces {
            data,
            at: 0,
            split,
            blocked_last: false,
            timeouts: 0,
            signals: 0,
        };
        let mut rd = FrameReader::new(src, limits);
        // A timeout or a signal of the source must come out of `read_frame`,
        // each one once, with nothing lost: the receiver's group commit runs
        // on the first, and its timeouts must not be swallowed by a retry.
        let (mut timeouts, mut signals) = (0u32, 0u32);
        let end = loop {
            match rd.read_frame() {
                Ok(f) => {
                    if let Frame::Record { payload, .. } = f {
                        assert!(payload.len() as u64 <= u64::from(max));
                    }
                    encode_frame(&f, seen);
                }
                Err(ReplError::Io(e)) if e.kind() == io::ErrorKind::WouldBlock => timeouts += 1,
                Err(ReplError::Io(e)) if e.kind() == io::ErrorKind::Interrupted => signals += 1,
                Err(ReplError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    break End::Eof;
                }
                Err(ReplError::Protocol(_)) => break End::Protocol,
                Err(ReplError::WireCrc) => break End::WireCrc,
                Err(e) => {
                    panic!("FrameReader returned an error it has no business returning: {e:?}")
                }
            }
        };
        let src = rd.get_ref();
        assert!(
            timeouts == src.timeouts && signals == src.signals,
            "max {max}, {split:?}: the source timed out {} times and was interrupted {} times; \
             read_frame reported {timeouts} timeouts and {signals} interruptions",
            src.timeouts,
            src.signals
        );
        end
    })
}

fuzz_target!(|data: &[u8]| {
    let mut verdicts = [(0usize, End::Eof); ONE_SHOT.len()];
    for (i, &max) in ONE_SHOT.iter().enumerate() {
        verdicts[i] = one_shot(data, max);
    }
    // The split seed is a function of the whole input: any mutation moves the
    // split points.
    let seed = u64::from(crc32c::crc32c(data)) << 32 | data.len() as u64 | 1;
    // Re-encoded frames are a prefix of `data`: this capacity always suffices.
    let mut seen = Vec::with_capacity(data.len() + 16);
    // Three readers per input, not fifteen: a `FrameReader` zero-fills a 64 KiB
    // read buffer, which costs about 0.9 ms in an instrumented build (measured;
    // 1.4 µs in a plain release build). Each split runs under one limit, and the
    // seed rotates which, so every (limit, split) pair is reached across inputs.
    let splits = [Split::Whole, Split::Trickle, Split::Random(seed)];
    for (k, split) in splits.into_iter().enumerate() {
        let i = ((seed >> 32) as usize + k) % STREAMED.len();
        let max = STREAMED[i];
        let (consumed, end) = verdicts[i];
        let got = streamed(data, max, split, &mut seen);
        assert!(
            got == end && seen == data[..consumed],
            "max {max}, {split:?}: FrameReader returned {} bytes of frames and ended with \
             {got:?}; decode_frame over the same bytes consumed {consumed} and ended with \
             {end:?}",
            seen.len()
        );
    }
});
