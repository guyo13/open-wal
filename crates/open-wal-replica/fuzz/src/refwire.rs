//! A reference frame parser written from `docs/replica_design_v1.md` §6.
//!
//! It calls **no** code of `open_wal_replica::wire`: only the shared `crc32c`
//! primitive. The fuzz targets run it next to the real decoder (`wire_decode`)
//! and use it to predict what a real `Receiver` must do with a byte stream
//! (`receiver_peer`). Two implementations that disagree is the failure.
//!
//! §6 as read here:
//! - a frame is `len:u32 | type:u8 | body`, little-endian; `len` counts the
//!   bytes after the prefix, so a frame is `4 + len` bytes;
//! - `len = 0`, or `len` above the bound, is a protocol error **from the
//!   4-byte prefix alone**. The bound is `1 + 12 + max_record_size`, or the
//!   `ERR` bound `1 + 2 + 1024` if that is larger;
//! - types 1..=7 are HELLO, SERVING, RESEED_REQUIRED, RECORD, ACK, HEARTBEAT,
//!   ERR; any other type is a protocol error;
//! - fixed bodies: HELLO 18, SERVING 16, RESEED_REQUIRED 8, ACK 8, HEARTBEAT 8;
//! - RECORD: `lsn:u64, crc:u32, payload`; a payload above `max_record_size`
//!   is a protocol error; `crc != crc32c(lsn_le ‖ payload)` is a CRC error;
//! - ERR: `code:u16` in 1..=4, then a UTF-8 message of at most 1024 bytes.
//!
//! One thing §6 does not order: a RECORD that is both over-long and has a bad
//! CRC. The size is checked first here, as the decoder does (documented in the
//! crate's README as an observation, not a derived rule).

/// The `ERR` message bound of §6.
pub const MAX_ERR_MSG: usize = 1024;

/// One parsed frame. Variable parts borrow from the input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefFrame<'a> {
    Hello { ver: u16, id: u64, durable: u64 },
    Serving { from: u64, oldest: u64 },
    Reseed { oldest: u64 },
    Record { lsn: u64, payload: &'a [u8] },
    Ack { durable: u64 },
    Heartbeat { durable: u64 },
    Err { code: u16, msg: &'a str },
}

/// What the first frame of a buffer is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Parsed<'a> {
    /// A whole valid frame of `usize` bytes.
    Frame(RefFrame<'a>, usize),
    /// Not enough bytes yet; the first frame needs `usize` bytes in all (4 if
    /// even the prefix is incomplete).
    NeedMore(usize),
    /// Malformed, oversize, unknown.
    Protocol,
    /// A RECORD whose CRC does not match.
    WireCrc,
}

/// The largest legal `len` for a receiver configured with `max_record_size`.
pub fn max_len(max_record_size: u32) -> u64 {
    let record = 1 + 12 + u64::from(max_record_size);
    let err = 1 + 2 + MAX_ERR_MSG as u64;
    record.max(err)
}

fn le64(b: &[u8]) -> u64 {
    let mut v = 0u64;
    for (i, x) in b.iter().take(8).enumerate() {
        v |= u64::from(*x) << (8 * i);
    }
    v
}

/// `crc32c(lsn_le ‖ payload)`.
pub fn record_crc(lsn: u64, payload: &[u8]) -> u32 {
    let mut cat = Vec::with_capacity(8 + payload.len());
    cat.extend_from_slice(&lsn.to_le_bytes());
    cat.extend_from_slice(payload);
    crc32c::crc32c(&cat)
}

/// Classify the first frame of `buf`.
pub fn parse(buf: &[u8], max_record_size: u32) -> Parsed<'_> {
    if buf.len() < 4 {
        return Parsed::NeedMore(4);
    }
    let len = u64::from(buf[0])
        | u64::from(buf[1]) << 8
        | u64::from(buf[2]) << 16
        | u64::from(buf[3]) << 24;
    if len == 0 || len > max_len(max_record_size) {
        return Parsed::Protocol;
    }
    let total = 4 + len as usize;
    if buf.len() < total {
        return Parsed::NeedMore(total);
    }
    let ty = buf[4];
    let body = &buf[5..total];
    let fixed = |n: usize| body.len() == n;
    let frame = match ty {
        1 if fixed(18) => RefFrame::Hello {
            ver: u16::from(body[0]) | u16::from(body[1]) << 8,
            id: le64(&body[2..10]),
            durable: le64(&body[10..18]),
        },
        2 if fixed(16) => RefFrame::Serving {
            from: le64(&body[0..8]),
            oldest: le64(&body[8..16]),
        },
        3 if fixed(8) => RefFrame::Reseed { oldest: le64(body) },
        4 => {
            if body.len() < 12 {
                return Parsed::Protocol;
            }
            let payload = &body[12..];
            if payload.len() as u64 > u64::from(max_record_size) {
                return Parsed::Protocol;
            }
            let lsn = le64(&body[0..8]);
            let crc = u32::from(body[8])
                | u32::from(body[9]) << 8
                | u32::from(body[10]) << 16
                | u32::from(body[11]) << 24;
            if crc != record_crc(lsn, payload) {
                return Parsed::WireCrc;
            }
            RefFrame::Record { lsn, payload }
        }
        5 if fixed(8) => RefFrame::Ack {
            durable: le64(body),
        },
        6 if fixed(8) => RefFrame::Heartbeat {
            durable: le64(body),
        },
        7 => {
            if body.len() < 2 {
                return Parsed::Protocol;
            }
            let code = u16::from(body[0]) | u16::from(body[1]) << 8;
            if !(1..=4).contains(&code) || body.len() - 2 > MAX_ERR_MSG {
                return Parsed::Protocol;
            }
            match std::str::from_utf8(&body[2..]) {
                Ok(msg) => RefFrame::Err { code, msg },
                Err(_) => return Parsed::Protocol,
            }
        }
        _ => return Parsed::Protocol,
    };
    Parsed::Frame(frame, total)
}

/// Encode a frame from the §6 table (the seed generator and the hostile peer
/// build their frames with this, not with the crate's encoder).
pub fn encode(f: &RefFrame<'_>, out: &mut Vec<u8>) {
    let mut body = Vec::new();
    let ty = match *f {
        RefFrame::Hello { ver, id, durable } => {
            body.extend_from_slice(&ver.to_le_bytes());
            body.extend_from_slice(&id.to_le_bytes());
            body.extend_from_slice(&durable.to_le_bytes());
            1u8
        }
        RefFrame::Serving { from, oldest } => {
            body.extend_from_slice(&from.to_le_bytes());
            body.extend_from_slice(&oldest.to_le_bytes());
            2
        }
        RefFrame::Reseed { oldest } => {
            body.extend_from_slice(&oldest.to_le_bytes());
            3
        }
        RefFrame::Record { lsn, payload } => {
            body.extend_from_slice(&lsn.to_le_bytes());
            body.extend_from_slice(&record_crc(lsn, payload).to_le_bytes());
            body.extend_from_slice(payload);
            4
        }
        RefFrame::Ack { durable } => {
            body.extend_from_slice(&durable.to_le_bytes());
            5
        }
        RefFrame::Heartbeat { durable } => {
            body.extend_from_slice(&durable.to_le_bytes());
            6
        }
        RefFrame::Err { code, msg } => {
            body.extend_from_slice(&code.to_le_bytes());
            body.extend_from_slice(msg.as_bytes());
            7
        }
    };
    out.extend_from_slice(&(1 + body.len() as u32).to_le_bytes());
    out.push(ty);
    out.extend_from_slice(&body);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_spec_crc_vector() {
        // crc32c("123456789") = 0xE3069283 (the Castagnoli check value).
        assert_eq!(crc32c::crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn roundtrip_and_bounds() {
        let frames = [
            RefFrame::Hello {
                ver: 1,
                id: 9,
                durable: 4,
            },
            RefFrame::Serving { from: 5, oldest: 1 },
            RefFrame::Reseed { oldest: 77 },
            RefFrame::Record {
                lsn: 5,
                payload: b"abc",
            },
            RefFrame::Ack { durable: u64::MAX },
            RefFrame::Heartbeat { durable: 0 },
            RefFrame::Err { code: 3, msg: "x" },
        ];
        for f in frames {
            let mut b = Vec::new();
            encode(&f, &mut b);
            assert_eq!(parse(&b, 64), Parsed::Frame(f, b.len()));
            for cut in 0..b.len() {
                assert!(matches!(parse(&b[..cut], 64), Parsed::NeedMore(_)));
            }
        }
        assert_eq!(parse(&0u32.to_le_bytes(), 64), Parsed::Protocol);
        let over = (max_len(64) + 1) as u32;
        assert_eq!(parse(&over.to_le_bytes(), 64), Parsed::Protocol);
        let at = max_len(64) as u32;
        assert_eq!(
            parse(&at.to_le_bytes(), 64),
            Parsed::NeedMore(4 + at as usize)
        );
    }
}
