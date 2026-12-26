//! The byte format of a `receiver_peer` script: what the hostile primary does.
//!
//! Decoded with [`arbitrary::Unstructured`] used as a plain byte cursor (`u8`,
//! `u64`, `bytes`), so [`encode`] can write the same format for the seeds. Any
//! byte string decodes to a script; decoding never fails.
//!
//! ```text
//! script := cfg0 cfg1 step*            (at most MAX_STEPS steps)
//! cfg0   := bits 0-2 batch_records − 1 | bit 3 short batch_interval
//!           | bit 4 large max_record_size | bits 5-6 start
//! start  := 0,1 fresh log at LSN 1 | 2 seeded, s = cfg1
//!           | 3 seeded, s = u64::MAX − 1 − cfg1 % 4
//! step   := tag operands               (tag % 16; 12..=15 are RECORD at next LSN)
//! ```

use arbitrary::Unstructured;

/// Steps per script.
pub const MAX_STEPS: usize = 40;
/// Raw bytes per `Garbage` step.
pub const MAX_GARBAGE: usize = 31;

/// The receiver under test.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cfg {
    /// Group commit size, 1..=8.
    pub batch_records: u8,
    /// `batch_interval` of 1 ms (the timer path fires, ACK timing is then not
    /// predictable) instead of 60 s (never fires: every ACK is predictable).
    pub short_interval: bool,
    /// `max_record_size` 1500 (the RECORD bound decides the frame limit)
    /// instead of 64 (the ERR bound decides it).
    pub large_records: bool,
    /// Where the replica's log starts.
    pub start: Start,
}

impl Cfg {
    pub fn max_record_size(&self) -> u32 {
        if self.large_records { 1500 } else { 64 }
    }
}

/// Where the replica's log starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    /// `Receiver::open_with` on an empty directory: first LSN 1.
    Fresh,
    /// `Receiver::open_seeded(.., Some(s), ..)` on an empty directory: first
    /// LSN `s + 1`. `s` near `u64::MAX` reaches the end of the LSN space.
    Seeded(u64),
}

/// How a step picks an LSN, relative to the model's `last` (the last LSN the
/// replica has appended).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pick {
    /// `last + 1`: the only LSN the receiver may accept.
    Next,
    /// `last`: a duplicate.
    Dup,
    /// `last + 2`: a gap.
    Gap,
    Zero,
    Max,
    Abs(u64),
}

/// A payload length, relative to `max_record_size`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Len {
    Zero,
    One,
    Eight,
    Max,
    /// `max_record_size + 1`: a record the receiver must refuse.
    Over,
    /// `x * (max + 1) / 256`.
    Frac(u8),
}

impl Len {
    pub fn bytes(self, max: u32) -> usize {
        let max = max as usize;
        match self {
            Len::Zero => 0,
            Len::One => 1.min(max),
            Len::Eight => 8.min(max),
            Len::Max => max,
            Len::Over => max + 1,
            Len::Frac(x) => usize::from(x) * (max + 1) / 256,
        }
    }
}

/// One thing the hostile primary does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    /// A well-formed SERVING.
    Serving {
        from: Pick,
        oldest: u8,
    },
    /// A well-formed RECORD (valid CRC).
    Record {
        lsn: Pick,
        len: Len,
        fill: u8,
    },
    /// A RECORD at the next LSN with one byte of its body (LSN, CRC or
    /// payload) XORed with a non-zero mask.
    BadCrc {
        len: Len,
        fill: u8,
        at: u8,
        mask: u8,
    },
    Heartbeat(u8),
    Reseed(u8),
    /// An ERR frame; `code` 0..=5 (0 and 5 are not ERR codes).
    Err {
        code: u8,
        msg_len: u8,
    },
    /// The first `keep`-th part of a RECORD at the next LSN; what follows on
    /// the wire is whatever the next step sends.
    Truncated {
        len: Len,
        fill: u8,
        keep: u8,
    },
    /// Raw bytes.
    Garbage(Vec<u8>),
    /// Close the connection; the next step opens a new one.
    Close,
    /// Frames a primary never sends.
    Hello,
    Ack(u8),
    /// Under a short `batch_interval`: if records are pending, wait for the
    /// timer's commit and its ACK, sending nothing; otherwise sleep 2 ms. At
    /// most three per script. Nothing under a long interval.
    Pause,
}

/// A decoded script.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Script {
    pub cfg: Cfg,
    pub steps: Vec<Step>,
}

fn b(u: &mut Unstructured<'_>) -> u8 {
    u.arbitrary::<u8>().unwrap_or(0)
}

fn pick(u: &mut Unstructured<'_>) -> Pick {
    match b(u) % 6 {
        0 => Pick::Next,
        1 => Pick::Dup,
        2 => Pick::Gap,
        3 => Pick::Zero,
        4 => Pick::Max,
        _ => Pick::Abs(u.arbitrary::<u64>().unwrap_or(0)),
    }
}

fn len(u: &mut Unstructured<'_>) -> Len {
    match b(u) % 6 {
        0 => Len::Zero,
        1 => Len::One,
        2 => Len::Eight,
        3 => Len::Max,
        4 => Len::Over,
        _ => Len::Frac(b(u)),
    }
}

/// Decode any bytes into a script.
pub fn decode(data: &[u8]) -> Script {
    let mut u = Unstructured::new(data);
    let (c0, c1) = (b(&mut u), b(&mut u));
    let cfg = Cfg {
        batch_records: 1 + (c0 & 7),
        short_interval: c0 & 8 != 0,
        large_records: c0 & 16 != 0,
        start: match (c0 >> 5) & 3 {
            2 => Start::Seeded(u64::from(c1)),
            3 => Start::Seeded(u64::MAX - 1 - u64::from(c1 % 4)),
            _ => Start::Fresh,
        },
    };
    let mut steps = Vec::new();
    while !u.is_empty() && steps.len() < MAX_STEPS {
        let step = match b(&mut u) % 16 {
            0 => Step::Serving {
                from: pick(&mut u),
                oldest: b(&mut u),
            },
            1 => Step::Record {
                lsn: pick(&mut u),
                len: len(&mut u),
                fill: b(&mut u),
            },
            2 => Step::BadCrc {
                len: len(&mut u),
                fill: b(&mut u),
                at: b(&mut u),
                mask: b(&mut u),
            },
            3 => Step::Heartbeat(b(&mut u)),
            4 => Step::Reseed(b(&mut u)),
            5 => Step::Err {
                code: b(&mut u) % 6,
                msg_len: b(&mut u),
            },
            6 => Step::Truncated {
                len: len(&mut u),
                fill: b(&mut u),
                keep: b(&mut u),
            },
            7 => {
                let n = usize::from(b(&mut u)) % (MAX_GARBAGE + 1);
                let n = n.min(u.len());
                Step::Garbage(u.bytes(n).unwrap_or(&[]).to_vec())
            }
            8 => Step::Close,
            9 => Step::Hello,
            10 => Step::Ack(b(&mut u)),
            11 => Step::Pause,
            _ => Step::Record {
                lsn: Pick::Next,
                len: len(&mut u),
                fill: b(&mut u),
            },
        };
        steps.push(step);
    }
    Script { cfg, steps }
}

fn put_pick(out: &mut Vec<u8>, p: Pick) {
    match p {
        Pick::Next => out.push(0),
        Pick::Dup => out.push(1),
        Pick::Gap => out.push(2),
        Pick::Zero => out.push(3),
        Pick::Max => out.push(4),
        Pick::Abs(v) => {
            out.push(5);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
}

fn put_len(out: &mut Vec<u8>, l: Len) {
    match l {
        Len::Zero => out.push(0),
        Len::One => out.push(1),
        Len::Eight => out.push(2),
        Len::Max => out.push(3),
        Len::Over => out.push(4),
        Len::Frac(x) => out.extend_from_slice(&[5, x]),
    }
}

/// Encode a script so that [`decode`] returns it (for the seeds).
///
/// # Panics
/// On a script `decode` cannot produce: `batch_records` outside 1..=8, a
/// `Seeded` start it cannot express, more than [`MAX_STEPS`] steps, an
/// over-long `Garbage`, an `Err` code above 5.
pub fn encode(s: &Script) -> Vec<u8> {
    assert!((1..=8).contains(&s.cfg.batch_records));
    assert!(s.steps.len() <= MAX_STEPS);
    let (start, c1) = match s.cfg.start {
        Start::Fresh => (0u8, 0u8),
        Start::Seeded(v) if v <= 255 => (2, v as u8),
        Start::Seeded(v) if (u64::MAX - 4..u64::MAX).contains(&v) => (3, (u64::MAX - 1 - v) as u8),
        Start::Seeded(v) => panic!("start {v} is not expressible"),
    };
    let c0 = (s.cfg.batch_records - 1)
        | u8::from(s.cfg.short_interval) << 3
        | u8::from(s.cfg.large_records) << 4
        | start << 5;
    let mut out = vec![c0, c1];
    for step in &s.steps {
        match step {
            Step::Serving { from, oldest } => {
                out.push(0);
                put_pick(&mut out, *from);
                out.push(*oldest);
            }
            Step::Record { lsn, len, fill } => {
                out.push(1);
                put_pick(&mut out, *lsn);
                put_len(&mut out, *len);
                out.push(*fill);
            }
            Step::BadCrc {
                len,
                fill,
                at,
                mask,
            } => {
                out.push(2);
                put_len(&mut out, *len);
                out.extend_from_slice(&[*fill, *at, *mask]);
            }
            Step::Heartbeat(v) => out.extend_from_slice(&[3, *v]),
            Step::Reseed(v) => out.extend_from_slice(&[4, *v]),
            Step::Err { code, msg_len } => {
                assert!(*code < 6);
                out.extend_from_slice(&[5, *code, *msg_len]);
            }
            Step::Truncated { len, fill, keep } => {
                out.push(6);
                put_len(&mut out, *len);
                out.extend_from_slice(&[*fill, *keep]);
            }
            Step::Garbage(g) => {
                assert!(g.len() <= MAX_GARBAGE);
                out.extend_from_slice(&[7, g.len() as u8]);
                out.extend_from_slice(g);
            }
            Step::Close => out.push(8),
            Step::Hello => out.push(9),
            Step::Ack(v) => out.extend_from_slice(&[10, *v]),
            Step::Pause => out.push(11),
        }
    }
    out
}

/// The payload of a script record: a function of the LSN it is sent at, the
/// step's `fill` byte and its length, so records at different LSNs differ.
pub fn payload(lsn: u64, fill: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| fill ^ (lsn as u8).wrapping_mul(31) ^ (i as u8).wrapping_mul(7))
        .collect()
}
