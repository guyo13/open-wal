//! The workload's payloads: a pure function of `(seed, incarnation, lsn)`, so
//! the validator can re-derive any record without trusting any node.

/// SplitMix64 step.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn key(seed: u64, incarnation: u64, lsn: u64) -> u64 {
    mix(mix(mix(seed) ^ incarnation) ^ lsn)
}

/// The payload length for `lsn`: `0` when `lsn % 16 == 0`, `max_record_size`
/// when `lsn % 16 == 1`, otherwise pseudo-random in `1..=max_record_size`.
/// Any two consecutive LSNs therefore include a non-empty payload.
#[must_use]
pub fn payload_len(seed: u64, incarnation: u64, lsn: u64, max_record_size: u32) -> usize {
    let max = max_record_size as usize;
    match lsn % 16 {
        0 => 0,
        1 => max,
        _ if max == 0 => 0,
        _ => 1 + (key(seed, incarnation, lsn) % max as u64) as usize,
    }
}

/// Write the payload of `(seed, incarnation, lsn)` into `out` (cleared first).
pub fn fill(seed: u64, incarnation: u64, lsn: u64, max_record_size: u32, out: &mut Vec<u8>) {
    out.clear();
    let len = payload_len(seed, incarnation, lsn, max_record_size);
    let mut s = key(seed, incarnation, lsn) ^ 0xA5A5_5A5A_DEAD_BEEF;
    while out.len() < len {
        s = mix(s);
        let b = s.to_le_bytes();
        let take = (len - out.len()).min(8);
        out.extend_from_slice(&b[..take]);
    }
}

/// The payload of `(seed, incarnation, lsn)`.
#[must_use]
pub fn payload(seed: u64, incarnation: u64, lsn: u64, max_record_size: u32) -> Vec<u8> {
    let mut v = Vec::new();
    fill(seed, incarnation, lsn, max_record_size, &mut v);
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lengths_cover_zero_and_max_and_differ_by_incarnation() {
        assert_eq!(payload(7, 1, 16, 64).len(), 0);
        assert_eq!(payload(7, 1, 17, 64).len(), 64);
        for lsn in 1..200u64 {
            let p = payload(7, 1, lsn, 64);
            assert!(p.len() <= 64);
            assert_eq!(p, payload(7, 1, lsn, 64));
            if !p.is_empty() {
                assert_ne!(p, payload(7, 2, lsn, 64), "lsn {lsn}");
                assert_ne!(p, payload(8, 1, lsn, 64), "lsn {lsn}");
            }
        }
    }
}
