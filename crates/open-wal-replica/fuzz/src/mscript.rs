//! The byte format of a `model` script (R-F3): a mirror of the op type of
//! `crates/open-wal-replica/tests/model/mod.rs`, which only the fuzz target
//! itself can name (it includes that file by `#[path]`). The target maps
//! [`MOp`] to `model::Op` one to one.
//!
//! The weights are the proptest generator's (`tests/model_oracle.rs`), plus a
//! rare, short `Wait`: without one, a script cannot hold a staged record long
//! enough for a shipper that leaks it (R1) to be seen. `ExpectFullBound` is
//! left out: it is an assertion with preconditions, valid in hand-written
//! scripts only. Lengths are clamped as the generator clamps them.

use arbitrary::Unstructured;

/// Ops per script (the generator's bound).
pub const MAX_OPS: usize = 40;
/// `ModelConfig::small().wal.max_record_size`. The target asserts it.
pub const MAX_LEN: usize = 64;
/// The longest `Wait`, in milliseconds.
pub const MAX_WAIT_MS: u64 = 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MPick {
    Lowest,
    Highest,
    At(u16),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MOp {
    Append(usize),
    Commit,
    Poll,
    /// 9..=24 records: more than the 8-slot ring holds.
    Burst(usize),
    /// `(margin 0..=4, behind 0..=6)`.
    CheckpointBounded(u64, u64),
    /// 0..=12.
    CheckpointRaw(u64),
    PrimaryCrash,
    ReplicaRestart(usize),
    Partition(usize),
    Heal(usize),
    Reseed(usize, MPick),
    Settle,
    /// 1..=[`MAX_WAIT_MS`] milliseconds.
    Wait(u64),
}

fn b(u: &mut Unstructured<'_>) -> u8 {
    u.arbitrary::<u8>().unwrap_or(0)
}

/// Decode any bytes into a script of at most [`MAX_OPS`] ops.
pub fn decode(data: &[u8]) -> Vec<MOp> {
    let mut u = Unstructured::new(data);
    let mut ops = Vec::new();
    while !u.is_empty() && ops.len() < MAX_OPS {
        let op = match b(&mut u) % 38 {
            0..=6 => MOp::Append(match b(&mut u) % 7 {
                0 => 0,
                1 => 1,
                2 => 8,
                3 => MAX_LEN,
                _ => usize::from(b(&mut u)) % (MAX_LEN + 1),
            }),
            7..=12 => MOp::Commit,
            13..=14 => MOp::Poll,
            15..=17 => MOp::Burst(9 + usize::from(b(&mut u)) % 16),
            18..=20 => {
                let (m, x) = (b(&mut u), b(&mut u));
                let behind = if x & 0x80 == 0 {
                    0
                } else {
                    u64::from(x & 7).min(6)
                };
                MOp::CheckpointBounded(u64::from(m % 5), behind)
            }
            21..=22 => MOp::CheckpointRaw(u64::from(b(&mut u) % 13)),
            23 => MOp::PrimaryCrash,
            24..=25 => MOp::ReplicaRestart(usize::from(b(&mut u) % 2)),
            26..=27 => MOp::Partition(usize::from(b(&mut u) % 2)),
            28..=29 => MOp::Heal(usize::from(b(&mut u) % 2)),
            30..=31 => {
                let i = usize::from(b(&mut u) % 2);
                let p = match b(&mut u) % 7 {
                    0 | 1 => MPick::Lowest,
                    2 | 3 => MPick::Highest,
                    _ => MPick::At(u16::from_le_bytes([b(&mut u), b(&mut u)])),
                };
                MOp::Reseed(i, p)
            }
            32..=36 => MOp::Settle,
            _ => MOp::Wait(1 + u64::from(b(&mut u)) % MAX_WAIT_MS),
        };
        ops.push(op);
    }
    ops
}

/// Encode a script so that [`decode`] returns it (for the seeds).
///
/// # Panics
/// On an op outside the ranges `decode` produces.
pub fn encode(ops: &[MOp]) -> Vec<u8> {
    assert!(ops.len() <= MAX_OPS);
    let mut out = Vec::new();
    for op in ops {
        match *op {
            MOp::Append(n) => {
                assert!(n <= MAX_LEN);
                match n {
                    0 => out.extend_from_slice(&[0, 0]),
                    1 => out.extend_from_slice(&[0, 1]),
                    8 => out.extend_from_slice(&[0, 2]),
                    MAX_LEN => out.extend_from_slice(&[0, 3]),
                    n => out.extend_from_slice(&[0, 4, n as u8]),
                }
            }
            MOp::Commit => out.push(7),
            MOp::Poll => out.push(13),
            MOp::Burst(n) => {
                assert!((9..=24).contains(&n));
                out.extend_from_slice(&[15, (n - 9) as u8]);
            }
            MOp::CheckpointBounded(m, behind) => {
                assert!(m <= 4 && behind <= 6);
                let x = if behind == 0 { 0 } else { 0x80 | behind as u8 };
                out.extend_from_slice(&[18, m as u8, x]);
            }
            MOp::CheckpointRaw(k) => {
                assert!(k <= 12);
                out.extend_from_slice(&[21, k as u8]);
            }
            MOp::PrimaryCrash => out.push(23),
            MOp::ReplicaRestart(i) => out.extend_from_slice(&[24, i as u8]),
            MOp::Partition(i) => out.extend_from_slice(&[26, i as u8]),
            MOp::Heal(i) => out.extend_from_slice(&[28, i as u8]),
            MOp::Reseed(i, p) => {
                out.extend_from_slice(&[30, i as u8]);
                match p {
                    MPick::Lowest => out.push(0),
                    MPick::Highest => out.push(2),
                    MPick::At(x) => {
                        out.push(4);
                        out.extend_from_slice(&x.to_le_bytes());
                    }
                }
            }
            MOp::Settle => out.push(32),
            MOp::Wait(ms) => {
                assert!((1..=MAX_WAIT_MS).contains(&ms));
                out.extend_from_slice(&[37, (ms - 1) as u8]);
            }
        }
    }
    out
}
