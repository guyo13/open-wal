//! §14.9 — differential / reference-parser tester.
//!
//! A deliberately slow, obviously-correct **reference** segment parser, written
//! from the on-disk-format spec (§5.2/§5.3/§8.2) in a **separate code path**, run
//! alongside the production `recover_segment` classifier. **Any divergence in
//! classification is a bug** — this is the one technique that catches a
//! recovery-classifier error *by construction* (two independent implementations
//! disagreeing) rather than probabilistically (a fuzzer happening to hit the
//! trigger). It exists because the issue-#26 sentinel hole was exactly that class
//! of bug: a classifier that mis-mapped one byte pattern.
//!
//! ## Independence (the whole point — see the module's hard rules)
//!
//! The reference below calls **no** production parse code: not `record::decode`,
//! not `recover_segment`, not the `segment.rs` read helpers. It re-derives the
//! constants and re-implements the length-bound check, the all-zero-header
//! sentinel rule, the CRC-validation ordering, the bounded tail-vs-corruption
//! forward scan, and the sealed-vs-active distinction from scratch, reading raw
//! bytes. It **may** use the `crc32c` crate (via `open_wal::crc32c`) — that is a
//! shared *dependency*, not shared *parse logic*; re-implementing CRC-32C would
//! test the crate, not the parser.
//!
//! It also implements the **v7.1 LSN-capacity rule** (§8.2): after a record with
//! LSN `u64::MAX` only the end of records may follow; any other bytes there are
//! `Corruption` (never accepted, no forward scan) — except a physically
//! truncated, all-zero remainder shorter than a record header, which is the zero
//! region cut short and classifies like truncation anywhere (active ⇒ torn tail).
//!
//! It implements the **post-issue-#26 contract**: the sentinel is an all-zero
//! 20-byte header, and a `rec_type == 0` record with a non-zero CRC is `Invalid`
//! (→ `TornMidLog` interior / torn-tail at the end), never a clean sentinel. A
//! naive `rec_type == 0 ⇒ sentinel` reference would make the differential fire on
//! the corpus — which would be catching the *reference's* bug (see the
//! falsifiability note in the PR).
//!
//! ## Inputs
//!
//! 1. A deterministic **scenario matrix** (`scenario_cases`) that enumerates every
//!    classification arm — clean runs, torn tails, interior corruption (incl. the
//!    `rec_type→0` case), reserved types, LSN gaps, physical truncation, buried
//!    stale records, garbage — for both active and sealed segments. This is the
//!    exact-match oracle: production and reference must return the identical
//!    `SegClass` variant *and* offsets/`max_lsn`.
//! 2. The committed **fuzz corpora** (`fuzz/corpus/{recovery,structure}`, the
//!    Task-1 regrown set) fed as raw segment *bodies* after a valid header — real
//!    fuzzer-discovered byte patterns over which the two parsers must still agree.
//!    (Scope: we consume the raw corpus bytes as bodies rather than re-decoding
//!    each target's `arbitrary` envelope — duplicating those generators would be
//!    fragile; the differential property "both parsers agree on these bytes" holds
//!    regardless of how the bytes were originally produced. The envelope-specific
//!    deep states are covered exhaustively by the scenario matrix instead.)
//!
//! ## The salvage verdict (kickoff Q2, Part C, test C14)
//!
//! The reference also holds an independent implementation of the **coverage
//! scan** and its verdict (`reference_salvage`), written from the text of
//! `docs/kickoff_q2_wal_batch_index_and_salvage.md` ("The coverage scan") and
//! from the record layout of §5.3, and not from `src/`. It is compared, as a
//! whole `SalvageClass` value, with `fuzzing::recover_segment_salvage_classify`
//! on a hand-built verdict table (`salvage_table_cases`; each row also states
//! its expected verdict by hand, so that two implementations agreeing on a
//! wrong answer do not pass) and on generated logs with random damage
//! (`differential_salvage_generated`, which fails below a minimum count per
//! verdict kind). The records of those cases are laid out by an encoder
//! restated here (`ref_encode`), checked once against the crate's.
//!
//! Requires the `fuzzing` feature (for the `recover_segment_classify` accessor):
//! `cargo test --features fuzzing --test differential`.
#![cfg(feature = "fuzzing")]

use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::Path;

use open_wal::crc32c;
use open_wal::fuzzing::{self, SalvageClass, SegClass};

// ---- constants, re-derived independently from §5.2/§5.3 (NOT imported) ----
const HEADER_SIZE: usize = 64; // §5.2 segment header
const REC_HEADER: usize = 20; // §5.3 record header
const CRC_OFF: usize = 0;
const LEN_OFF: usize = 4;
const LSN_OFF: usize = 8;
const REC_TYPE_OFF: usize = 16;
const REC_TYPE_FULL: u8 = 1;

/// Padding after a `payload_len`-byte payload to the next 8-byte boundary (§5.3):
/// `pad = (8 − ((20 + payload_len) mod 8)) mod 8`. Re-derived here.
fn ref_padding(payload_len: u64) -> u64 {
    (8 - ((REC_HEADER as u64 + payload_len) % 8)) % 8
}

/// The bounded forward-scan distance (§8.2 step 5): the largest frame a single
/// record can occupy — `max_record_size` payload + 20-byte header + up to 7
/// padding + 1. Re-derived independently (production hoists the same value into
/// `recovery::scan_bound`; we do NOT import it — a differential that shared the
/// constant would not be independent).
fn ref_scan_bound(max_record_size: u32) -> u64 {
    u64::from(max_record_size) + 28
}

/// Outcome of reading one candidate record at an offset (mirrors, independently,
/// `segment::read_record_at`'s three-way split).
enum RScan {
    Record { lsn: u64, framed: u64 },
    CleanEnd,
    Invalid,
}

/// Independent, read-only reimplementation of `segment::read_record_at` (§8.2
/// record-level checks). `bytes` is the physical file content; `segment_size` is
/// the logical bound. A read that runs past `bytes.len()` models a short physical
/// read (a file truncated below `segment_size`, §14.4f) ⇒ `Invalid`.
fn ref_read_record_at(bytes: &[u8], offset: u64, segment_size: u64, max_record_size: u32) -> RScan {
    let remaining = segment_size.saturating_sub(offset);
    // §8.2 step 1: fewer than a header's worth of logical space left ⇒ clean end.
    if remaining < REC_HEADER as u64 {
        return RScan::CleanEnd;
    }
    let off = offset as usize;
    // Physical header read: a short read (truncated file) is a candidate boundary.
    let header = match bytes.get(off..off + REC_HEADER) {
        Some(h) => h,
        None => return RScan::Invalid,
    };
    // §8.2 step 1: the end-of-records sentinel is an ALL-ZERO 20-byte header — NOT
    // `rec_type == 0` alone (issue #26). A `rec_type == 0` record with any non-zero
    // header byte falls through to the CRC check below and is `Invalid`.
    if header.iter().all(|&b| b == 0) {
        return RScan::CleanEnd;
    }
    // Length bound BEFORE touching payload (§5.3 / D11): caps `length` at
    // `max_record_size`, so the framed size below cannot be adversarially huge.
    let length = u32::from_le_bytes(header[LEN_OFF..LEN_OFF + 4].try_into().unwrap());
    if length > max_record_size {
        return RScan::Invalid;
    }
    let framed = REC_HEADER as u64 + u64::from(length) + ref_padding(u64::from(length));
    // Framed record must fit the logical remaining space, else short/torn tail.
    if framed > remaining {
        return RScan::Invalid;
    }
    // Physical payload+padding read: a short read is again a truncated file.
    let full = match bytes.get(off..off + framed as usize) {
        Some(f) => f,
        None => return RScan::Invalid,
    };
    // CRC-32C over [4, framed): header tail + payload + padding (§5.3). Using the
    // shared crc32c crate is sanctioned — it is the checksum primitive, not parse
    // logic.
    let stored = u32::from_le_bytes(full[CRC_OFF..CRC_OFF + 4].try_into().unwrap());
    if crc32c(&full[LEN_OFF..framed as usize]) != stored {
        return RScan::Invalid;
    }
    // CRC is intact ⇒ the bytes are genuine; a non-Full type is then a real
    // reserved/unknown record (UnknownRecType), still `Invalid` to recovery.
    if full[REC_TYPE_OFF] != REC_TYPE_FULL {
        return RScan::Invalid;
    }
    let lsn = u64::from_le_bytes(full[LSN_OFF..LSN_OFF + 8].try_into().unwrap());
    RScan::Record { lsn, framed }
}

/// Independent reimplementation of the §8.2 bounded forward scan: from `x + 8`,
/// step 8 bytes at a time up to `x + 8 + bound` (inclusive), looking for a
/// structurally valid record that *continues the log* (`lsn >= expected`, the
/// v6.1 corrected condition). Read-only — it does not zero anything (the
/// classification of a single pass does not depend on the durable zeroing, which
/// only affects a *later* recovery's idempotence).
fn ref_forward_scan_finds_valid(
    bytes: &[u8],
    x: u64,
    expected: u64,
    segment_size: u64,
    max_record_size: u32,
) -> bool {
    let bound = ref_scan_bound(max_record_size);
    let start = x.saturating_add(8);
    let end = start.saturating_add(bound);
    let mut p = start;
    while p <= end {
        if let RScan::Record { lsn, .. } =
            ref_read_record_at(bytes, p, segment_size, max_record_size)
        {
            if lsn >= expected {
                return true;
            }
        }
        p += 8;
    }
    false
}

/// The independent reference classifier (mirrors `recovery::recover_segment` +
/// `classify`, from scratch). Returns the same `SegClass` the production accessor
/// returns, so a divergence is a plain `assert_eq!` failure.
fn reference_classify(
    bytes: &[u8],
    base_lsn: u64,
    is_active: bool,
    segment_size: u64,
    max_record_size: u32,
) -> SegClass {
    // Production clamps an out-of-range base to the lowest legal value (§5.2:
    // Lsn(0) is the reserved sentinel); mirror it so `base - 1` cannot underflow.
    let base = base_lsn.max(1);
    let mut offset = HEADER_SIZE as u64;
    let mut expected = base;
    let mut last_valid = base - 1; // base-1: empty segment ⇒ Clean{base-1} (§8.1)
    // v7.1 (§4 D2, §8.2): the LSN space is [1, u64::MAX]. Once a record with
    // LSN u64::MAX has been accepted the segment is at capacity: the ONLY legal
    // continuation is the end of records; any further record — valid-looking or
    // invalid — is fatal corruption at its offset, with no forward scan.
    let mut at_capacity = false;

    loop {
        let scan = ref_read_record_at(bytes, offset, segment_size, max_record_size);
        if at_capacity {
            return match scan {
                RScan::CleanEnd => SegClass::Clean {
                    max_lsn: last_valid,
                },
                RScan::Record { .. } => SegClass::Corruption { offset },
                RScan::Invalid => {
                    // Exception: the file physically ENDS within a record header
                    // of `offset` and every remaining byte is zero — the zero
                    // region cut short (§14.4f truncation / partial backup copy).
                    // That is truncation like at any other LSN: a torn tail on
                    // the active segment, fatal on a sealed one.
                    let off = offset as usize;
                    let rest = bytes.get(off..).unwrap_or(&[]);
                    let zero_cut = rest.len() < REC_HEADER && rest.iter().all(|&b| b == 0);
                    if is_active && zero_cut {
                        SegClass::Truncated {
                            offset,
                            max_lsn: last_valid,
                        }
                    } else {
                        SegClass::Corruption { offset }
                    }
                }
            };
        }
        match scan {
            RScan::Record { lsn, framed } => {
                if lsn != expected {
                    // A structurally valid record with the wrong LSN is invalid at
                    // this offset (§8.2 step 4) — classify tail vs corruption.
                    return ref_classify_boundary(
                        bytes,
                        base,
                        is_active,
                        segment_size,
                        max_record_size,
                        offset,
                        expected,
                        last_valid,
                    );
                }
                last_valid = lsn;
                offset += framed;
                if lsn == u64::MAX {
                    at_capacity = true;
                } else {
                    expected = lsn + 1;
                }
            }
            RScan::CleanEnd => {
                return SegClass::Clean {
                    max_lsn: last_valid,
                };
            }
            RScan::Invalid => {
                return ref_classify_boundary(
                    bytes,
                    base,
                    is_active,
                    segment_size,
                    max_record_size,
                    offset,
                    expected,
                    last_valid,
                );
            }
        }
    }
}

/// Classify an invalid record at offset `x` (§8.2 step 5), independently.
#[allow(clippy::too_many_arguments)]
fn ref_classify_boundary(
    bytes: &[u8],
    _base: u64,
    is_active: bool,
    segment_size: u64,
    max_record_size: u32,
    x: u64,
    expected: u64,
    last_valid: u64,
) -> SegClass {
    if !is_active {
        // A sealed segment is fully synced before the next segment exists (§7.3):
        // no torn tail, any invalid record is fatal corruption. No forward scan.
        return SegClass::Corruption { offset: x };
    }
    if ref_forward_scan_finds_valid(bytes, x, expected, segment_size, max_record_size) {
        // A genuine acked record after the gap ⇒ truncating would drop it (D5).
        SegClass::TornMidLog { offset: x }
    } else {
        // Torn tail: truncate at x (production also durably zeroes [x, EOF)).
        SegClass::Truncated {
            offset: x,
            max_lsn: last_valid,
        }
    }
}

// -------------------------------------------------------------------------
// Harness: write bytes to a real file, run BOTH parsers, assert identical.
// -------------------------------------------------------------------------

struct Harness {
    dir: tempfile::TempDir,
    counter: usize,
    checked: usize,
}

impl Harness {
    fn new() -> Self {
        Harness {
            dir: tempfile::tempdir().expect("tempdir"),
            counter: 0,
            checked: 0,
        }
    }

    /// Run production and reference on the same `bytes` and assert they classify
    /// identically. Production gets its OWN file (it may durably zero a torn tail,
    /// §8.2.1); the reference reads the pristine in-memory bytes.
    fn check(&mut self, label: &str, bytes: &[u8], base: u64, is_active: bool, seg: u64, max: u32) {
        self.counter += 1;
        let path = self.dir.path().join(format!("case-{}.bin", self.counter));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("open case file");
        file.write_all_at(bytes, 0).expect("write case bytes");
        file.sync_data().ok();

        let prod = fuzzing::recover_segment_classify(&file, base, is_active, seg, max);
        let reference = reference_classify(bytes, base, is_active, seg, max);
        assert_eq!(
            prod, reference,
            "DIVERGENCE [{label}] active={is_active} base={base} seg={seg} max={max}: \
             production={prod:?} reference={reference:?}"
        );
        self.checked += 1;
    }
}

// -------------------------------------------------------------------------
// Segment builders (use the production encoders to lay valid bytes; corruption
// is applied afterward, so the reference and production see identical inputs).
// -------------------------------------------------------------------------

fn framed_size(payload_len: usize) -> usize {
    REC_HEADER + payload_len + ref_padding(payload_len as u64) as usize
}

/// Build `header + dense records` for `base`, returning the bytes and the
/// absolute offset of each record.
fn build_segment(base: u64, payloads: &[&[u8]]) -> (Vec<u8>, Vec<usize>) {
    let mut bytes = fuzzing::segment_header_bytes(base);
    let mut offsets = Vec::new();
    for (i, p) in payloads.iter().enumerate() {
        offsets.push(bytes.len());
        fuzzing::encode_record_into(&mut bytes, base + i as u64, p);
    }
    (bytes, offsets)
}

/// Build `header(base) + records` with EXPLICIT LSNs (which may repeat or wrap —
/// layouts no writer can produce), returning the bytes and each record's offset.
fn build_segment_lsns(base: u64, records: &[(u64, &[u8])]) -> (Vec<u8>, Vec<usize>) {
    let mut bytes = fuzzing::segment_header_bytes(base);
    let mut offsets = Vec::new();
    for &(lsn, p) in records {
        offsets.push(bytes.len());
        fuzzing::encode_record_into(&mut bytes, lsn, p);
    }
    (bytes, offsets)
}

/// Recompute a record's CRC over [4, framed) in place (for reserved-type cases).
fn refix_crc(bytes: &mut [u8], off: usize, framed: usize) {
    let crc = crc32c(&bytes[off + 4..off + framed]);
    bytes[off..off + 4].copy_from_slice(&crc.to_le_bytes());
}

/// The deterministic scenario matrix — one closure per case that returns
/// `(label, bytes, base, seg, max)`; the harness runs each for active AND sealed.
fn scenario_cases(h: &mut Harness) {
    let configs: &[(u64, u32)] = &[(4096, 256), (65536, 4096)];

    for &(seg, max) in configs {
        let base = 1u64;
        let pcap = (max as usize).min(48);
        let p = |n: usize| vec![0xABu8; n.min(pcap)];
        let sizes = [0usize, 1, 7, 8, 20, pcap];

        // 1. Empty segment (header only, padded with sentinel zeros to seg).
        {
            let mut bytes = fuzzing::segment_header_bytes(base);
            bytes.resize(seg as usize, 0);
            for &active in &[true, false] {
                h.check("empty", &bytes, base, active, seg, max);
            }
        }

        // 2. Clean dense runs of k records, various payload sizes, padded to seg.
        for k in 1..=5usize {
            for &sz in &sizes {
                let pl: Vec<Vec<u8>> = (0..k).map(|_| p(sz)).collect();
                let refs: Vec<&[u8]> = pl.iter().map(|v| v.as_slice()).collect();
                let (mut bytes, _offs) = build_segment(base, &refs);
                if bytes.len() > seg as usize {
                    continue;
                }
                bytes.resize(seg as usize, 0);
                for &active in &[true, false] {
                    h.check("clean-run", &bytes, base, active, seg, max);
                }
            }
        }

        // 3. Torn/invalid LAST record, several corruption kinds.
        //    active ⇒ Truncated (or TornMidLog if a continuation is planted);
        //    sealed ⇒ Corruption.
        for kind in [
            "flip_crc",
            "zero_rectype",
            "extend_len",
            "reserved_type",
            "flip_pad",
        ] {
            let pl = [p(8), p(8), p(8)];
            let refs: Vec<&[u8]> = pl.iter().map(|v| v.as_slice()).collect();
            let (mut bytes, offs) = build_segment(base, &refs);
            let last = *offs.last().unwrap();
            let framed = framed_size(8);
            match kind {
                "flip_crc" => bytes[last] ^= 0xFF,
                "zero_rectype" => bytes[last + REC_TYPE_OFF] = 0, // issue #26 vector
                "extend_len" => {
                    let nl = 8u32.wrapping_add(8);
                    bytes[last + 4..last + 8].copy_from_slice(&nl.to_le_bytes());
                }
                "reserved_type" => {
                    bytes[last + REC_TYPE_OFF] = 2;
                    refix_crc(&mut bytes, last, framed);
                }
                "flip_pad" => {
                    // padding byte (payload 8 ⇒ framed 32 ⇒ 4 pad bytes at 28..32)
                    bytes[last + REC_HEADER + 8] ^= 0xFF;
                }
                _ => unreachable!(),
            }
            bytes.resize(seg as usize, 0);
            for &active in &[true, false] {
                h.check(&format!("torn-last-{kind}"), &bytes, base, active, seg, max);
            }
        }

        // 4. Interior corruption (record 1 of 3 corrupt; record 2 valid after it).
        //    active ⇒ TornMidLog; sealed ⇒ Corruption. Covers the issue-#26
        //    interior rec_type→0 vector explicitly.
        for kind in ["flip_crc", "zero_rectype"] {
            let pl = [p(8), p(8), p(8)];
            let refs: Vec<&[u8]> = pl.iter().map(|v| v.as_slice()).collect();
            let (mut bytes, offs) = build_segment(base, &refs);
            let mid = offs[1];
            match kind {
                "flip_crc" => bytes[mid] ^= 0xFF,
                "zero_rectype" => bytes[mid + REC_TYPE_OFF] = 0,
                _ => unreachable!(),
            }
            bytes.resize(seg as usize, 0);
            for &active in &[true, false] {
                h.check(&format!("interior-{kind}"), &bytes, base, active, seg, max);
            }
        }

        // 5. LSN gap: a structurally valid record with a skipped LSN in the middle.
        {
            let (mut bytes, offs) = build_segment(base, &[&p(8), &p(8)]);
            // Overwrite record 2 with a valid record whose LSN is base+5 (a gap).
            let mut rec = fuzzing::segment_header_bytes(base); // scratch, unused header
            rec.clear();
            fuzzing::encode_record_into(&mut rec, base + 5, &p(8));
            let at = offs[1];
            bytes[at..at + rec.len()].copy_from_slice(&rec);
            bytes.resize(seg as usize, 0);
            for &active in &[true, false] {
                h.check("lsn-gap", &bytes, base, active, seg, max);
            }
        }

        // 6. Sentinel (all-zero header) mid-run ⇒ Clean at that offset.
        {
            let (mut bytes, offs) = build_segment(base, &[&p(8), &p(8)]);
            let at = offs[1];
            for b in &mut bytes[at..at + REC_HEADER] {
                *b = 0;
            }
            bytes.resize(seg as usize, 0);
            for &active in &[true, false] {
                h.check("mid-sentinel", &bytes, base, active, seg, max);
            }
        }

        // 7. Physically truncated file mid-last-record (short read ⇒ Invalid).
        {
            let (bytes, offs) = build_segment(base, &[&p(8), &p(8), &p(8)]);
            let last = *offs.last().unwrap();
            let cut = last + REC_HEADER + 2; // mid-way through the last record
            let short = bytes[..cut.min(bytes.len())].to_vec();
            for &active in &[true, false] {
                h.check("phys-truncated", &short, base, active, seg, max);
            }
        }

        // 8. Interior torn tail with a genuine continuation just WITHIN the bound
        //    (active ⇒ TornMidLog) and one just BEYOND it (active ⇒ Truncated).
        for within in [true, false] {
            let (mut bytes, offs) = build_segment(base, &[&p(8)]);
            let x = offs[0] + framed_size(8); // offset just past record 1 (expected base+1)
            // A torn record at x (bad CRC).
            let mut torn = Vec::new();
            fuzzing::encode_record_into(&mut torn, base + 1, &p(4));
            torn[0] ^= 0xFF;
            if x + torn.len() <= seg as usize {
                bytes.resize(x, 0);
                bytes.extend_from_slice(&torn);
            }
            // Plant a valid continuation (lsn base+1) within/beyond the scan bound.
            let bound = ref_scan_bound(max);
            let end = (x as u64) + 8 + bound;
            let cont_off = if within {
                ((end / 8) * 8) as usize // largest 8-aligned start <= end
            } else {
                (((end / 8) * 8) + 8) as usize // first strictly beyond
            };
            let mut cont = Vec::new();
            fuzzing::encode_record_into(&mut cont, base + 1, &p(8));
            let needed = cont_off + cont.len();
            if needed <= seg as usize {
                if bytes.len() < needed {
                    bytes.resize(needed, 0);
                }
                bytes[cont_off..cont_off + cont.len()].copy_from_slice(&cont);
                bytes.resize(seg as usize, 0);
                for &active in &[true, false] {
                    let label = if within {
                        "cont-within-bound"
                    } else {
                        "cont-beyond-bound"
                    };
                    h.check(label, &bytes, base, active, seg, max);
                }
            }
        }

        // 9. Reserved rec_type on record 1 of 2 (CRC fixed) ⇒ UnknownRecType.
        //    active ⇒ TornMidLog (valid record 2 follows); sealed ⇒ Corruption.
        {
            let (mut bytes, offs) = build_segment(base, &[&p(8), &p(8)]);
            let at = offs[0];
            bytes[at + REC_TYPE_OFF] = 3;
            refix_crc(&mut bytes, at, framed_size(8));
            bytes.resize(seg as usize, 0);
            for &active in &[true, false] {
                h.check("reserved-interior", &bytes, base, active, seg, max);
            }
        }

        // 10. length > max_record_size at the first record ⇒ Invalid boundary.
        {
            let (mut bytes, offs) = build_segment(base, &[&p(8), &p(8)]);
            let at = offs[0];
            let huge = max.wrapping_add(1);
            bytes[at + 4..at + 8].copy_from_slice(&huge.to_le_bytes());
            bytes.resize(seg as usize, 0);
            for &active in &[true, false] {
                h.check("len-over-max", &bytes, base, active, seg, max);
            }
        }

        // 12. v7.1 LSN exhaustion (§8.2): after a `u64::MAX` record only the
        //     all-zero sentinel may follow. [MAX][sentinel] ⇒ Clean{MAX};
        //     [MAX][MAX] (the duplicate-LSN hole), [MAX][wrapped lsn 1] and
        //     [MAX][garbage] ⇒ Corruption at the following offset (no forward
        //     scan / torn tail, active or sealed).
        {
            const M: u64 = u64::MAX;
            let mut cases: Vec<(&str, u64, Vec<u8>)> = Vec::new();
            let (b, _) = build_segment_lsns(M, &[(M, &p(8))]);
            cases.push(("v71-max-then-sentinel", M, b));
            let (b, _) = build_segment_lsns(M - 1, &[(M - 1, &p(1)), (M, &p(20))]);
            cases.push(("v71-run-to-max-then-sentinel", M - 1, b));
            let (b, _) = build_segment_lsns(M, &[(M, &p(8)), (M, &p(8))]);
            cases.push(("v71-dup-max", M, b));
            let (b, _) = build_segment_lsns(M - 1, &[(M - 1, &p(0)), (M, &p(7)), (M, &p(7))]);
            cases.push(("v71-run-to-max-dup", M - 1, b));
            let (b, _) = build_segment_lsns(M, &[(M, &p(8)), (1, &p(8))]);
            cases.push(("v71-max-then-wrapped", M, b));
            let (mut b, _) = build_segment_lsns(M, &[(M, &p(8))]);
            b.extend_from_slice(&[0xC3u8; 40]);
            cases.push(("v71-max-then-garbage", M, b));
            let (mut b, _) = build_segment_lsns(M, &[(M, &p(8))]);
            let crc_dup = build_segment_lsns(M, &[(M, &p(8))]).0[HEADER_SIZE..].to_vec();
            let mut torn = crc_dup;
            torn[CRC_OFF] ^= 0xFF; // a CRC-corrupt (invalid) record after MAX
            b.extend_from_slice(&torn);
            cases.push(("v71-max-then-invalid-record", M, b));
            for (label, base_m, mut bytes) in cases {
                bytes.resize(seg as usize, 0);
                for &active in &[true, false] {
                    h.check(label, &bytes, base_m, active, seg, max);
                }
            }
            // Physically SHORT files after the u64::MAX record (§14.4f truncation /
            // a partial §15.6 backup copy) — NOT resized to `seg`. EOF right after
            // the record, or a few zero bytes then EOF, is the zero region cut
            // short (active ⇒ torn tail, sealed ⇒ Corruption); a few NON-zero
            // bytes then EOF is data after the last LSN ⇒ Corruption.
            let (rec, _) = build_segment_lsns(M, &[(M, &p(8))]);
            let mut short: Vec<(&str, Vec<u8>)> = vec![("v71-max-eof", rec.clone())];
            for k in [1usize, 5, 19] {
                let mut z = rec.clone();
                z.resize(rec.len() + k, 0);
                short.push(("v71-max-short-zeros", z));
                let mut g = rec.clone();
                g.resize(rec.len() + k, 0);
                *g.last_mut().unwrap() = 0x11;
                short.push(("v71-max-short-nonzero", g));
            }
            let mut z20 = rec.clone();
            z20.resize(rec.len() + 20, 0); // a full all-zero header ⇒ clean end
            short.push(("v71-max-zero-header-eof", z20));
            for (label, bytes) in short {
                for &active in &[true, false] {
                    h.check(label, &bytes, M, active, seg, max);
                }
            }
        }

        // 11. A non-1 base (offsets/max_lsn must track it) with a torn tail.
        {
            let b2 = 1000u64;
            let (mut bytes, offs) = build_segment(b2, &[&p(8), &p(8)]);
            let last = *offs.last().unwrap();
            bytes[last] ^= 0xFF;
            bytes.resize(seg as usize, 0);
            for &active in &[true, false] {
                h.check("nonone-base-torn", &bytes, b2, active, seg, max);
            }
        }
    }
}

#[test]
fn differential_scenario_matrix() {
    let mut h = Harness::new();
    scenario_cases(&mut h);
    assert!(
        h.checked > 100,
        "expected a broad scenario matrix, ran {}",
        h.checked
    );
    eprintln!("differential scenario matrix: {} cases agreed", h.checked);
}

#[test]
fn differential_over_fuzz_corpora() {
    // The committed (Task-1 regrown) corpora, consumed as raw segment bodies.
    // Config chosen so a body up to ~64 KiB fits after the header.
    const SEG: u64 = 65536;
    const MAX: u32 = 4096;
    let mut h = Harness::new();

    for sub in ["recovery", "structure", "decode", "model"] {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("fuzz/corpus")
            .join(sub);
        let entries = match std::fs::read_dir(&dir) {
            Ok(e) => e,
            Err(_) => continue, // corpus dir absent in some checkouts — skip, not fail
        };
        for entry in entries.flatten() {
            let raw = match std::fs::read(entry.path()) {
                Ok(b) => b,
                Err(_) => continue,
            };
            // Build a valid header + the corpus bytes as the record body, capped
            // to the segment body capacity. Both parsers see identical bytes.
            let cap = (SEG as usize) - HEADER_SIZE;
            let body = &raw[..raw.len().min(cap)];
            let mut bytes = fuzzing::segment_header_bytes(1);
            bytes.extend_from_slice(body);
            for &active in &[true, false] {
                h.check(&format!("corpus/{sub}"), &bytes, 1, active, SEG, MAX);
            }
        }
    }
    eprintln!(
        "differential over fuzz corpora: {} inputs agreed",
        h.checked
    );
    // Not asserting a minimum count: a fresh checkout may have a thin corpus. The
    // scenario matrix carries the exact-match coverage; this pass adds breadth.
}

// =========================================================================
// Kickoff Q2, Part C (test C14): the salvage verdict, independently.
// =========================================================================
//
// Written from `docs/kickoff_q2_wal_batch_index_and_salvage.md`, section "The
// coverage scan", and from the record layout of §5.3 (`batch_index` is the
// little-endian u16 at record offset 18: 0 = not recorded, 1..=65534 = the
// exact 1-based position in the commit batch, 65535 = saturated). The author
// of this reference did not read `src/recovery.rs`, `src/wal.rs` or
// `src/record.rs`.
//
// Points the contract leaves to the implementer. They are taken here from the
// description of the pull request, not from the code:
//
// 1. The window of step 2 tries the offsets `y, y + 8, ...` while
//    `p <= y + max_record_size + 28` and `p < segment_size`. "The window's
//    end" (where `y` goes after a window without a hit) is the first 8-aligned
//    offset the window did not try.
// 2. Plausibility uses saturating u64 arithmetic, and
//    `F = round_up_8(20 + max_record_size)`.
// 3. `batch_first = lsn - (n - 1)`, saturating at 0; for index 65535 the test
//    is `lsn - 65534 > e`, saturating.
// 4. A record at offset `p` is "valid" exactly as this reference defines a
//    valid record for the default classification (`ref_read_record_at`:
//    header, CRC, length bound, fits in the segment, `rec_type` 1). Bytes past
//    the physical end of a short file count as zero in step 1.
// 5. `last_valid_dropped = e - 1` and `valid_dropped = 0` when nothing is
//    counted.
// 6. The walk judges a record before counting it, in the order the contract
//    lists; after judging a `u64::MAX` record the walk stops.
//
// One reading is this reference's own. The contract's API text says of
// `last_valid_dropped`: "Highest LSN of an intact record that was removed".
// Step 4 of the scan says only "count Q (`valid_dropped`,
// `last_valid_dropped`)". The reference takes the API text literally: the
// maximum of the counted LSNs. The two readings differ only when the scan
// counts a frame that is not a record of this log (a plausible frame inside a
// payload) with an LSN above a record counted after it.
// `REF_LAST_VALID_DROPPED_IS_HIGHEST` selects the reading; `false` is "the LSN
// counted last".
const REF_LAST_VALID_DROPPED_IS_HIGHEST: bool = true;

const BATCH_INDEX_OFF: usize = 18; // §5.3
const REF_SALVAGE_BUDGET: u32 = 8; // contract: BUDGET = 8
const REF_SMALLEST_FRAME: u64 = 24; // contract: 24 (a 0-byte payload)

/// `F`, the largest frame: `round_up_8(20 + max_record_size)`.
fn ref_largest_frame(max_record_size: u32) -> u64 {
    (REC_HEADER as u64 + u64::from(max_record_size)).div_ceil(8) * 8
}

/// "Plausible": `e + ceil((p - X) / F) <= l <= e + (p - X) / 24`.
fn ref_plausible(lsn: u64, p: u64, x: u64, e: u64, max_record_size: u32) -> bool {
    let d = p - x;
    let lo = e.saturating_add(d.div_ceil(ref_largest_frame(max_record_size)));
    let hi = e.saturating_add(d / REF_SMALLEST_FRAME);
    lo <= lsn && lsn <= hi
}

/// Step 1: the first non-zero byte at or after `from`, below `segment_size`.
/// Bytes past the physical end of the file are zero.
fn ref_first_nonzero(bytes: &[u8], from: u64, segment_size: u64) -> Option<u64> {
    let end = (bytes.len() as u64).min(segment_size);
    (from..end).find(|&i| bytes[i as usize] != 0)
}

/// A valid and plausible record at `p`: `(lsn, framed)`.
fn ref_plausible_record_at(
    bytes: &[u8],
    p: u64,
    x: u64,
    e: u64,
    segment_size: u64,
    max_record_size: u32,
) -> Option<(u64, u64)> {
    match ref_read_record_at(bytes, p, segment_size, max_record_size) {
        RScan::Record { lsn, framed } if ref_plausible(lsn, p, x, e, max_record_size) => {
            Some((lsn, framed))
        }
        _ => None,
    }
}

/// The coverage scan for an invalid record at `x` with expected LSN `e`.
fn ref_coverage_scan(
    bytes: &[u8],
    x: u64,
    e: u64,
    segment_size: u64,
    max_record_size: u32,
) -> SalvageClass {
    let mut y = x + 8;
    let mut units = 0u32;
    let mut valid_dropped = 0u64;
    let mut last_valid_dropped = e - 1;
    loop {
        // Step 1.
        let Some(nz) = ref_first_nonzero(bytes, y, segment_size) else {
            return SalvageClass::Cut {
                offset: x,
                max_lsn: e - 1,
                first_dropped: e,
                last_valid_dropped,
                valid_dropped,
            };
        };
        y = y.max(nz.saturating_sub(16) / 8 * 8);

        // Step 2.
        let window_last = y + u64::from(max_record_size) + 28;
        let mut p = y;
        let mut hit = None;
        while p <= window_last && p < segment_size {
            if let Some((lsn, framed)) =
                ref_plausible_record_at(bytes, p, x, e, segment_size, max_record_size)
            {
                hit = Some((p, lsn, framed));
                break;
            }
            p += 8;
        }

        // Step 3.
        if hit.map(|(at, _, _)| at) != Some(y) {
            units += 1;
            if units > REF_SALVAGE_BUDGET {
                return SalvageClass::TooDamaged;
            }
        }
        let Some((mut q, mut lsn, mut framed)) = hit else {
            y = p; // the first offset the window did not try
            continue;
        };

        // Step 4.
        loop {
            let index = u16::from_le_bytes(
                bytes[q as usize + BATCH_INDEX_OFF..q as usize + BATCH_INDEX_OFF + 2]
                    .try_into()
                    .unwrap(),
            );
            match index {
                0 => return SalvageClass::NoBatchInformation { lsn, offset: q },
                65535 => {
                    if lsn.saturating_sub(65534) > e {
                        return SalvageClass::NoBatchInformation { lsn, offset: q };
                    }
                }
                n => {
                    if lsn.saturating_sub(u64::from(n) - 1) > e {
                        return SalvageClass::AcknowledgedDataFollows { lsn, offset: q };
                    }
                }
            }
            valid_dropped += 1;
            last_valid_dropped = if REF_LAST_VALID_DROPPED_IS_HIGHEST {
                last_valid_dropped.max(lsn)
            } else {
                lsn
            };

            let next = q + framed;
            if lsn == u64::MAX {
                y = next;
                break;
            }
            match ref_plausible_record_at(bytes, next, x, e, segment_size, max_record_size) {
                Some((l2, f2)) if l2 == lsn + 1 => {
                    q = next;
                    lsn = l2;
                    framed = f2;
                }
                _ => {
                    y = next;
                    break;
                }
            }
        }
    }
}

/// The expected LSN at `x`, given that the default classification ended at
/// `x`: the dense run from the segment header is walked again.
fn ref_expected_at(bytes: &[u8], base: u64, x: u64, segment_size: u64, max: u32) -> u64 {
    let mut offset = HEADER_SIZE as u64;
    let mut expected = base;
    while offset < x {
        match ref_read_record_at(bytes, offset, segment_size, max) {
            RScan::Record { lsn, framed } if lsn == expected => {
                offset += framed;
                expected = lsn + 1; // a u64::MAX record is never followed by TornMidLog
            }
            _ => panic!("reference: the dense run does not reach {x}"),
        }
    }
    assert_eq!(offset, x, "reference: the dense run steps over {x}");
    expected
}

/// The reference verdict of an `open` of one active segment that carries a
/// salvage request for `request_offset` (the request's segment base is the
/// segment's own, as in the production accessor).
fn reference_salvage(
    bytes: &[u8],
    base_lsn: u64,
    segment_size: u64,
    max_record_size: u32,
    request_offset: u64,
) -> SalvageClass {
    let base = base_lsn.max(1);
    match reference_classify(bytes, base, true, segment_size, max_record_size) {
        SegClass::TornMidLog { offset } if offset == request_offset => {
            let e = ref_expected_at(bytes, base, offset, segment_size, max_record_size);
            ref_coverage_scan(bytes, offset, e, segment_size, max_record_size)
        }
        other => SalvageClass::NoEffect(other),
    }
}

fn salvage_kind(v: &SalvageClass) -> &'static str {
    match v {
        SalvageClass::Cut { .. } => "Cut",
        SalvageClass::AcknowledgedDataFollows { .. } => "AcknowledgedDataFollows",
        SalvageClass::NoBatchInformation { .. } => "NoBatchInformation",
        SalvageClass::TooDamaged => "TooDamaged",
        SalvageClass::NoEffect(_) => "NoEffect",
    }
}

// ---- harness ---------------------------------------------------------------

/// Runs production and the reference on the same bytes for one request.
/// Divergences are collected, not asserted one by one, so that a failing run
/// lists all of them.
struct SalvageHarness {
    dir: tempfile::TempDir,
    counter: usize,
    checked: usize,
    divergences: Vec<String>,
}

impl SalvageHarness {
    fn new() -> Self {
        SalvageHarness {
            dir: tempfile::tempdir().expect("tempdir"),
            counter: 0,
            checked: 0,
            divergences: Vec::new(),
        }
    }

    fn file_with(&mut self, bytes: &[u8]) -> std::fs::File {
        self.counter += 1;
        let path = self
            .dir
            .path()
            .join(format!("salvage-{}.bin", self.counter));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("open case file");
        file.write_all_at(bytes, 0).expect("write case bytes");
        // One file per call: production zeroes a tail on several outcomes.
        std::fs::remove_file(&path).ok();
        file
    }

    /// The default classification of the active segment, by both parsers.
    fn strict(&mut self, label: &str, bytes: &[u8], base: u64, seg: u64, max: u32) -> SegClass {
        let file = self.file_with(bytes);
        let prod = fuzzing::recover_segment_classify(&file, base, true, seg, max);
        let reference = reference_classify(bytes, base, true, seg, max);
        if prod != reference {
            self.divergences.push(format!(
                "STRICT DIVERGENCE [{label}] base={base} seg={seg} max={max}: \
                 production={prod:?} reference={reference:?}"
            ));
        }
        self.checked += 1;
        reference
    }

    /// The verdict for a request at `request`, by both implementations.
    /// Returns `(production, reference)`.
    fn salvage(
        &mut self,
        label: &str,
        bytes: &[u8],
        base: u64,
        seg: u64,
        max: u32,
        request: u64,
    ) -> (SalvageClass, SalvageClass) {
        let file = self.file_with(bytes);
        fuzzing::salvage_probe_reset();
        let prod = fuzzing::recover_segment_salvage_classify(&file, base, seg, max, request);
        let peak = fuzzing::salvage_probe_peak();
        assert!(
            peak <= REF_SALVAGE_BUDGET + 1,
            "[{label}] the production scan charged {peak} units"
        );
        let reference = reference_salvage(bytes, base, seg, max, request);
        if prod != reference {
            self.divergences.push(format!(
                "SALVAGE DIVERGENCE [{label}] base={base} seg={seg} max={max} \
                 request_offset={request}: production={prod:?} reference={reference:?}"
            ));
        }
        self.checked += 1;
        (prod, reference)
    }

    fn finish(self, what: &str) {
        assert!(
            self.divergences.is_empty(),
            "{what}: {} divergence(s) between production and the reference:\n{}",
            self.divergences.len(),
            self.divergences.join("\n")
        );
    }
}

// ---- an encoder and a log builder, restated from §5.3 ----------------------

/// One framed record (§5.3), with `batch_index` at offset 18. Independent of
/// the crate's encoder; `ref_encoder_matches_the_crate` compares the two.
fn ref_encode(lsn: u64, batch_index: u16, payload: &[u8]) -> Vec<u8> {
    let mut b = vec![0u8; framed_size(payload.len())];
    b[LEN_OFF..LEN_OFF + 4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    b[LSN_OFF..LSN_OFF + 8].copy_from_slice(&lsn.to_le_bytes());
    b[REC_TYPE_OFF] = REC_TYPE_FULL;
    b[BATCH_INDEX_OFF..BATCH_INDEX_OFF + 2].copy_from_slice(&batch_index.to_le_bytes());
    b[REC_HEADER..REC_HEADER + payload.len()].copy_from_slice(payload);
    let crc = crc32c(&b[LEN_OFF..]);
    b[CRC_OFF..CRC_OFF + 4].copy_from_slice(&crc.to_le_bytes());
    b
}

/// A payload with no zero byte.
fn fill_payload(lsn: u64, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| 0x80 | ((lsn as u8).wrapping_mul(31).wrapping_add(i as u8) & 0x7F))
        .collect()
}

/// How the builder sets the batch indexes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Indexing {
    /// As a writer does: the 1-based position in the batch, saturated.
    Writer,
    /// A log written before the index existed: 0 everywhere.
    None,
}

struct Rec {
    off: usize,
    lsn: u64,
    framed: usize,
    payload_len: usize,
}

struct Log {
    base: u64,
    bytes: Vec<u8>,
    recs: Vec<Rec>,
}

impl Log {
    /// `batches[i]` lists the payload lengths of the records appended before
    /// the i-th commit. The image is `seg` bytes long.
    fn build(base: u64, seg: u64, batches: &[Vec<usize>], indexing: Indexing) -> Log {
        let mut bytes = fuzzing::segment_header_bytes(base);
        let mut recs = Vec::new();
        let mut lsn = base;
        for batch in batches {
            for (i, &len) in batch.iter().enumerate() {
                let index = match indexing {
                    Indexing::Writer => (i + 1).min(65535) as u16,
                    Indexing::None => 0,
                };
                let frame = ref_encode(lsn, index, &fill_payload(lsn, len));
                recs.push(Rec {
                    off: bytes.len(),
                    lsn,
                    framed: frame.len(),
                    payload_len: len,
                });
                bytes.extend_from_slice(&frame);
                lsn = lsn.wrapping_add(1);
            }
        }
        assert!(bytes.len() as u64 <= seg, "the layout does not fit {seg}");
        bytes.resize(seg as usize, 0);
        Log { base, bytes, recs }
    }

    fn rec(&self, lsn: u64) -> &Rec {
        let r = &self.recs[(lsn - self.base) as usize];
        assert_eq!(r.lsn, lsn);
        r
    }
    fn off(&self, lsn: u64) -> u64 {
        self.rec(lsn).off as u64
    }
    fn end(&self, lsn: u64) -> usize {
        self.rec(lsn).off + self.rec(lsn).framed
    }
    /// The end of the last record.
    fn data_end(&self) -> usize {
        self.recs.last().map_or(HEADER_SIZE, |r| r.off + r.framed)
    }
    /// Damage record `lsn` by flipping one bit pattern of its CRC.
    fn flip(&mut self, lsn: u64) {
        let o = self.rec(lsn).off;
        self.bytes[o] ^= 0xFF;
    }
    fn zero(&mut self, from: usize, to: usize) {
        self.bytes[from..to].fill(0);
    }
    /// Zero the records `from..=to` whole.
    fn zero_recs(&mut self, from: u64, to: u64) {
        let (a, b) = (self.rec(from).off, self.end(to));
        self.zero(a, b);
    }
    fn garbage(&mut self, from: usize, to: usize) {
        for (i, b) in self.bytes[from..to].iter_mut().enumerate() {
            *b = 0x5A ^ (i as u8).wrapping_mul(13) | 1;
        }
    }
    /// Write a CRC-valid frame into the image at `at` (inside a payload).
    fn embed(&mut self, at: usize, lsn: u64, index: u16, payload_len: usize) {
        let frame = ref_encode(lsn, index, &fill_payload(lsn ^ 0x55, payload_len));
        self.bytes[at..at + frame.len()].copy_from_slice(&frame);
    }
}

#[test]
fn ref_encoder_matches_the_crate() {
    for (lsn, index, len) in [
        (1u64, 0u16, 0usize),
        (2, 1, 1),
        (77, 65534, 7),
        (u64::MAX, 65535, 8),
        (1 << 40, 300, 250),
    ] {
        let payload = fill_payload(lsn, len);
        let mut prod = Vec::new();
        fuzzing::encode_record_indexed_into(&mut prod, lsn, index, &payload);
        assert_eq!(
            prod,
            ref_encode(lsn, index, &payload),
            "lsn {lsn} index {index}"
        );
        assert_eq!(fuzzing::record_batch_index(&prod), Some(index));
    }
    // `encode_record_into` writes index 0.
    let mut prod = Vec::new();
    fuzzing::encode_record_into(&mut prod, 9, b"abc");
    assert_eq!(prod, ref_encode(9, 0, b"abc"));
}

// ---- the verdict table ------------------------------------------------------

/// What a table row expects, stated by hand from the contract.
enum Expect {
    /// The whole value.
    Exact(SalvageClass),
}

struct TableRun {
    h: SalvageHarness,
    rows: usize,
    wrong: Vec<String>,
}

impl TableRun {
    /// One row: the strict classification must be `TornMidLog` at `x` (the
    /// row builds the state it means to build), the two verdicts for a request
    /// at `x` must be equal, and both must be what the row expects.
    fn row(&mut self, label: &str, log: &Log, seg: u64, max: u32, x: u64, expect: Expect) {
        self.row_bytes(label, &log.bytes, log.base, seg, max, x, expect);
    }

    #[allow(clippy::too_many_arguments)]
    fn row_bytes(
        &mut self,
        label: &str,
        bytes: &[u8],
        base: u64,
        seg: u64,
        max: u32,
        x: u64,
        expect: Expect,
    ) {
        self.rows += 1;
        let strict = self.h.strict(label, bytes, base, seg, max);
        assert_eq!(
            strict,
            SegClass::TornMidLog { offset: x },
            "[{label}] the row does not build the state it names"
        );
        let (prod, reference) = self.h.salvage(label, bytes, base, seg, max, x);
        for (who, got) in [("production", prod), ("reference", reference)] {
            let Expect::Exact(want) = &expect;
            if *want != got {
                self.wrong.push(format!(
                    "[{label}] {who} returned {got:?}, expected {want:?}"
                ));
            }
        }
    }

    /// A request that must have no effect: the verdict is `NoEffect` of the
    /// default classification, for both implementations.
    fn no_effect(&mut self, label: &str, bytes: &[u8], base: u64, seg: u64, max: u32, req: u64) {
        self.rows += 1;
        let strict = self.h.strict(label, bytes, base, seg, max);
        let (prod, reference) = self.h.salvage(label, bytes, base, seg, max, req);
        for (who, got) in [("production", prod), ("reference", reference)] {
            if got != SalvageClass::NoEffect(strict) {
                self.wrong.push(format!(
                    "[{label}] request at {req}: {who} returned {got:?}, expected \
                     NoEffect({strict:?})"
                ));
            }
        }
    }
}

fn cut(x: u64, e: u64, last_valid_dropped: u64, valid_dropped: u64) -> Expect {
    Expect::Exact(SalvageClass::Cut {
        offset: x,
        max_lsn: e - 1,
        first_dropped: e,
        last_valid_dropped,
        valid_dropped,
    })
}
fn ack(lsn: u64, offset: u64) -> Expect {
    Expect::Exact(SalvageClass::AcknowledgedDataFollows { lsn, offset })
}
fn no_batch(lsn: u64, offset: u64) -> Expect {
    Expect::Exact(SalvageClass::NoBatchInformation { lsn, offset })
}

/// `n` batches of `k` records with `len`-byte payloads.
fn uniform(n: usize, k: usize, len: usize) -> Vec<Vec<usize>> {
    vec![vec![len; k]; n]
}

#[allow(clippy::too_many_lines)]
fn salvage_table_cases(t: &mut TableRun) {
    const SEG: u64 = 65536;
    const W: Indexing = Indexing::Writer;

    // ---- C8: M1 to M11 of the design (section 6) ---------------------------

    // M1, the E2 / F3 state: one acknowledged record; a batch of ten written;
    // the block [4096, 8192) lost. Record 4 (3136..4160) is torn; 5 to 7 are
    // gone; 8 lost its head; 9 to 11 are intact and belong to the torn batch.
    // `max_record_size` is 8192 so that the default forward scan (bound
    // X + 8 + 8220) reaches record 9 at 8256.
    {
        let mut log = Log::build(1, SEG, &[vec![1000], vec![1000; 10]], W);
        log.zero(4096, 8192);
        assert_eq!(log.off(4), 3136);
        t.row("M1 E2 state", &log, SEG, 8192, 3136, cut(3136, 4, 11, 3));
        // Unmatched requests on the same image.
        for req in [0, 64, 3128, 3137, 3144, 4160, 8256, SEG, u64::MAX] {
            t.no_effect("M1 other offset", &log.bytes, 1, SEG, 8192, req);
        }
        // The same image cut short after the last record (a short file).
        let short = &log.bytes[..log.data_end()];
        t.row_bytes(
            "M1 short file",
            short,
            1,
            SEG,
            8192,
            3136,
            cut(3136, 4, 11, 3),
        );
        // ... and cut short inside the hole: nothing intact follows.
        t.no_effect("M1 cut in the hole", &log.bytes[..6000], 1, SEG, 8192, 3136);
        // With a small `max_record_size` the default scan does not reach
        // record 9: a torn tail, and the request has no effect.
        t.no_effect("M1 beyond the bound", &log.bytes, 1, SEG, 1024, 3136);
    }

    // M2: four acknowledged commits of five; damage in record 5, the last of
    // its batch. Record 6 opens the next batch. Three payload sizes: 16 bytes,
    // 0 bytes (the witness sits at the plausibility upper bound, row 24) and
    // `max_record_size` (at the lower bound, row 25).
    for (len, max) in [(16usize, 256u32), (0, 256), (256, 256), (64, 64)] {
        let mut log = Log::build(1, SEG, &uniform(4, 5, len), W);
        log.flip(5);
        let label = format!("M2 later batch follows, payload {len}");
        t.row(&label, &log, SEG, max, log.off(5), ack(6, log.off(6)));
        t.no_effect(&label, &log.bytes, 1, SEG, max, log.off(6));
        t.no_effect(&label, &log.bytes, 1, SEG, max, log.off(4));
    }

    // M3: damage in record 17 of the last, acknowledged commit (16 to 20).
    // The scan accepts; only the floor (not part of this accessor) refuses.
    {
        let mut log = Log::build(1, SEG, &uniform(4, 5, 16), W);
        log.flip(17);
        let x = log.off(17);
        t.row(
            "M3 acknowledged last batch",
            &log,
            SEG,
            256,
            x,
            cut(x, 17, 20, 3),
        );
    }

    // M4: one zeroed range over the tail of commit 2 (6 to 10) and the head of
    // commit 3 (11 to 15): from inside record 8 to the end of record 12.
    {
        let mut log = Log::build(1, SEG, &uniform(3, 5, 16), W);
        let (a, b) = (log.rec(8).off + 12, log.end(12));
        log.zero(a, b);
        t.row(
            "M4 across a boundary",
            &log,
            SEG,
            256,
            log.off(8),
            ack(13, log.off(13)),
        );
    }

    // M5: two holes in the last write (4 to 33): 8..9 and 20..22 lost.
    {
        let mut log = Log::build(1, SEG, &[vec![16; 3], vec![16; 30]], W);
        log.flip(8);
        let a = log.rec(8).off + 8;
        let b = log.end(9);
        log.zero(a, b);
        log.zero_recs(20, 22);
        let x = log.off(8);
        t.row(
            "M5 two holes in the last write",
            &log,
            SEG,
            256,
            x,
            cut(x, 8, 33, 21),
        );
    }

    // M6: a log written without the index (also "a log without indexes").
    {
        let mut log = Log::build(1, SEG, &uniform(4, 5, 16), Indexing::None);
        log.flip(5);
        t.row(
            "M6 no index, later batch",
            &log,
            SEG,
            256,
            log.off(5),
            no_batch(6, log.off(6)),
        );
        // The torn LAST batch of such a log is refused all the same.
        let mut log = Log::build(1, SEG, &uniform(4, 5, 16), Indexing::None);
        log.flip(18);
        t.row(
            "M6 no index, last batch",
            &log,
            SEG,
            256,
            log.off(18),
            no_batch(19, log.off(19)),
        );
    }

    // M7: a batch that persisted whole (1 to 5), a reopen, a new batch (6 to
    // 8, indexes from 1 again), then damage in the first.
    {
        let mut log = Log::build(1, SEG, &[vec![16; 5], vec![16; 3]], W);
        log.flip(3);
        t.row(
            "M7 batch after a reopen",
            &log,
            SEG,
            256,
            log.off(3),
            ack(6, log.off(6)),
        );
    }

    // M8 / C10 (a): the damaged record's payload embeds a CRC-valid frame
    // (LSN 5, index 4: "same batch as e = 2"); a real later batch (3 to 5)
    // follows. The real witness must be found.
    {
        let mut log = Log::build(1, SEG, &[vec![16, 200], vec![16; 3]], W);
        let at = log.rec(2).off + 72;
        log.embed(at, 5, 4, 16);
        log.flip(2);
        t.row(
            "M8 embedded same-batch frame",
            &log,
            SEG,
            256,
            log.off(2),
            ack(3, log.off(3)),
        );
    }

    // M9 / C11: damage in acknowledged commit 1 (1 to 4); commit 2 (5 to 10)
    // and the head of commit 3 (11, 12) zeroed: a hole of 576 bytes with a
    // scan bound of 92. The witness is record 13.
    {
        let build = || {
            let mut log = Log::build(1, SEG, &[vec![48; 4], vec![48; 6], vec![48; 5]], W);
            log.flip(3);
            log.zero_recs(5, 12);
            log
        };
        let log = build();
        t.row(
            "M9 long hole",
            &log,
            SEG,
            64,
            log.off(3),
            ack(13, log.off(13)),
        );
        // Mutation row 13's variant: a torn fragment at the hole's edge, so
        // that the first window after the walk has no hit.
        let mut log = build();
        let a = log.rec(5).off;
        log.garbage(a, a + 24);
        t.row(
            "M9 long hole, fragment at its edge",
            &log,
            SEG,
            64,
            log.off(3),
            ack(13, log.off(13)),
        );
        // The hole is garbage, not zeros: 576 bytes is six windows without a
        // hit (a window tries 12 offsets and the next starts 96 bytes on).
        // With the unit for the damage at X that is seven; the witness is hit
        // at the start of its window and costs nothing.
        let mut log = build();
        let (a, b) = (log.rec(5).off, log.end(12));
        log.garbage(a, b);
        t.row(
            "M9 long garbage hole",
            &log,
            SEG,
            64,
            log.off(3),
            ack(13, log.off(13)),
        );
        // The window's length, through the budget, with `max_record_size` 68
        // so that `y + max_record_size + 28` is itself an offset the window
        // tries: 13 offsets, and the next window starts 104 bytes on. A
        // garbage hole over all of commit 2, then commit 3. One unit for the
        // damage at X (record 3; record 4 is walked), one per window without
        // a hit. A hole of 728 bytes is seven windows (eight units: the
        // witness is reached); 832 bytes is eight (the ninth unit refuses).
        for (small, large, refused) in [(27usize, 1usize, false), (28, 2, true)] {
            let mut commit2 = vec![4; small];
            commit2.extend(vec![60; large]);
            let n = commit2.len();
            let mut log = Log::build(1, SEG, &[vec![4; 4], commit2, vec![4; 5]], W);
            log.flip(3);
            let first3 = 5 + n as u64;
            let (a, b) = (log.rec(5).off, log.end(first3 - 1));
            log.garbage(a, b);
            let expect = if refused {
                Expect::Exact(SalvageClass::TooDamaged)
            } else {
                ack(first3, log.off(first3))
            };
            t.row(
                &format!("garbage hole of {} bytes", b - a),
                &log,
                SEG,
                68,
                log.off(3),
                expect,
            );
        }
    }

    // M10 / C11: the last write (3 to 32) with damage in 5, then a hole longer
    // than the bound (10 to 20), then more of it.
    {
        let mut log = Log::build(1, SEG, &[vec![48; 2], vec![48; 30]], W);
        log.flip(5);
        log.zero_recs(10, 20);
        let x = log.off(5);
        t.row(
            "M10 long hole in the last write",
            &log,
            SEG,
            64,
            x,
            cut(x, 5, 32, 16),
        );
    }

    // M11 and C10 (b), (c), (d): a frame embedded in the damaged LAST record
    // (record 4 of the batch 3..4), 72 bytes after X. With e = 4 the plausible
    // LSNs there are 5 to 7.
    {
        let build = |lsn: u64, index: u16| {
            let mut log = Log::build(1, SEG, &[vec![16; 2], vec![16, 200]], W);
            let at = log.rec(4).off + 72;
            log.embed(at, lsn, index, 16);
            log.flip(4);
            log
        };
        let log = build(1000, 1);
        let x = log.off(4);
        t.row("C10b far LSN, index 1", &log, SEG, 256, x, cut(x, 4, 3, 0));
        let log = build(u64::MAX, 1);
        t.row(
            "C10c / M11 LSN u64::MAX",
            &log,
            SEG,
            256,
            x,
            cut(x, 4, 3, 0),
        );
        let log = build(u64::MAX, 65535);
        t.row(
            "C10c LSN u64::MAX, saturated index",
            &log,
            SEG,
            256,
            x,
            cut(x, 4, 3, 0),
        );
        let log = build(6, 1);
        t.row(
            "C10d plausible LSN, index 1",
            &log,
            SEG,
            256,
            x,
            ack(6, x + 72),
        );
        // The plausible range's two ends, and one past each.
        let log = build(5, 1);
        t.row("C10d lowest plausible", &log, SEG, 256, x, ack(5, x + 72));
        let log = build(7, 1);
        t.row("C10d highest plausible", &log, SEG, 256, x, ack(7, x + 72));
        let log = build(8, 1);
        t.row(
            "C10 one above plausible",
            &log,
            SEG,
            256,
            x,
            cut(x, 4, 3, 0),
        );
        let log = build(4, 1);
        t.row(
            "C10 one below plausible",
            &log,
            SEG,
            256,
            x,
            cut(x, 4, 3, 0),
        );
        // A plausible embedded frame that claims the torn batch is counted.
        let log = build(6, 4);
        t.row(
            "C10 plausible, same batch",
            &log,
            SEG,
            256,
            x,
            cut(x, 4, 6, 1),
        );
        // Two counted LSNs out of order: the embedded frame (LSN 7, index 5:
        // batch_first 3) is counted first, the real record 5 after it. The
        // API text says "highest LSN of an intact record that was removed".
        let mut log = Log::build(1, SEG, &[vec![16; 2], vec![16, 200, 16]], W);
        let at = log.rec(4).off + 72;
        log.embed(at, 7, 5, 16);
        log.flip(4);
        t.row(
            "C10 counted frame above a later counted record (last_valid_dropped)",
            &log,
            SEG,
            256,
            x,
            cut(x, 4, 7, 2),
        );
        // ... and one without an index is "no information".
        let log = build(6, 0);
        t.row(
            "C10 plausible, index 0",
            &log,
            SEG,
            256,
            x,
            no_batch(6, x + 72),
        );
    }

    // ---- C8: the contract's additions --------------------------------------

    // Damage in the last record of a batch with exactly one later batch
    // (refused; mutation row 16).
    {
        let mut log = Log::build(1, SEG, &[vec![16; 5], vec![16; 3]], W);
        log.flip(5);
        t.row(
            "C8 last of its batch, one later batch",
            &log,
            SEG,
            256,
            log.off(5),
            ack(6, log.off(6)),
        );
        // The later batch is a single record, the last in the segment.
        let mut log = Log::build(1, SEG, &[vec![16; 5], vec![16; 1]], W);
        log.flip(5);
        t.row(
            "C8 last of its batch, one later record",
            &log,
            SEG,
            256,
            log.off(5),
            ack(6, log.off(6)),
        );
    }

    // The torn record is the first of its batch (accepted; mutation row 15).
    {
        let mut log = Log::build(1, SEG, &[vec![16; 3], vec![16; 6]], W);
        log.flip(4);
        let x = log.off(4);
        t.row("C8 first of its batch", &log, SEG, 256, x, cut(x, 4, 9, 5));
        // The header at X partly persisted (its first 8 bytes are zero).
        let mut log = Log::build(1, SEG, &[vec![16; 3], vec![16; 6]], W);
        log.zero(x as usize, x as usize + 8);
        t.row(
            "C8 first of its batch, header partly persisted",
            &log,
            SEG,
            256,
            x,
            cut(x, 4, 9, 5),
        );
    }

    // Mutation row 14: the only later-batch record sits exactly where the walk
    // stops and is the last record in the segment. Fabricated (no writer
    // leaves an LSN gap): 1, 2, [3 damaged], 4, then LSN 6 with index 1.
    {
        let mut bytes = fuzzing::segment_header_bytes(1);
        let mut offs = Vec::new();
        for (lsn, index) in [(1u64, 1u16), (2, 2), (3, 3), (4, 4), (6, 1)] {
            offs.push(bytes.len() as u64);
            bytes.extend_from_slice(&ref_encode(lsn, index, &fill_payload(lsn, 16)));
        }
        bytes[offs[2] as usize] ^= 0xFF;
        bytes.resize(SEG as usize, 0);
        t.row_bytes(
            "C8 later-batch record at the walk's stop",
            &bytes,
            1,
            SEG,
            256,
            offs[2],
            ack(6, offs[4]),
        );
    }

    // The double-damage state (critique C1): damage in acknowledged batch 1
    // and every later batch destroyed completely. Accepted by the scan.
    {
        let mut log = Log::build(1, SEG, &[vec![16; 5], vec![16; 5]], W);
        log.flip(3);
        log.zero_recs(6, 10);
        let x = log.off(3);
        t.row("C8 double damage", &log, SEG, 256, x, cut(x, 3, 5, 2));
    }

    // ---- C12: the budget ----------------------------------------------------
    //
    // A batch of 60 small records (3 to 62) after an acknowledged one. Every
    // unparseable stretch costs one unit, the one at X included.
    {
        let build = || Log::build(1, SEG, &[vec![16; 2], vec![16; 60]], W);
        // Second form: each stretch is one damaged record followed by intact
        // same-batch records (every window has a late hit).
        for k in [1u64, 8, 9, 12] {
            let mut log = build();
            for i in 0..k {
                log.flip(5 + 3 * i);
            }
            let x = log.off(5);
            let expect = if k <= 8 {
                cut(x, 5, 62, 57 - (k - 1))
            } else {
                Expect::Exact(SalvageClass::TooDamaged)
            };
            t.row(
                &format!("C12 {k} damaged records"),
                &log,
                SEG,
                64,
                x,
                expect,
            );
        }
        // First form: the last stretch is a fragment with nothing after it
        // (a window without a hit).
        for k in [8u64, 9] {
            let mut log = build();
            for i in 0..k - 1 {
                log.flip(5 + 3 * i);
            }
            let a = log.data_end();
            log.garbage(a, a + 40);
            let x = log.off(5);
            let expect = if k <= 8 {
                cut(x, 5, 62, 57 - (k - 2))
            } else {
                Expect::Exact(SalvageClass::TooDamaged)
            };
            t.row(
                &format!("C12 {k} stretches, the last without a record after"),
                &log,
                SEG,
                64,
                x,
                expect,
            );
        }
        // Zeroed records instead of flipped ones (the first stays a flip: a
        // zero header at X would be a clean end).
        for k in [8u64, 9] {
            let mut log = build();
            log.flip(5);
            for i in 1..k {
                log.zero_recs(5 + 3 * i, 5 + 3 * i);
            }
            let x = log.off(5);
            let expect = if k <= 8 {
                cut(x, 5, 62, 57 - (k - 1))
            } else {
                Expect::Exact(SalvageClass::TooDamaged)
            };
            t.row(&format!("C12 {k} lost records"), &log, SEG, 64, x, expect);
        }
        // The budget refuses before a later witness is reached: nine
        // stretches in batch 2, then an acknowledged batch 3.
        let mut log = Log::build(1, SEG, &[vec![16; 2], vec![16; 60], vec![16; 3]], W);
        for i in 0..9 {
            log.flip(5 + 3 * i);
        }
        t.row(
            "C12 nine stretches before a later batch",
            &log,
            SEG,
            64,
            log.off(5),
            Expect::Exact(SalvageClass::TooDamaged),
        );
        // Eight, then the witness.
        let mut log = Log::build(1, SEG, &[vec![16; 2], vec![16; 60], vec![16; 3]], W);
        for i in 0..8 {
            log.flip(5 + 3 * i);
        }
        t.row(
            "C12 eight stretches before a later batch",
            &log,
            SEG,
            64,
            log.off(5),
            ack(63, log.off(63)),
        );
    }

    // ---- C13: u64::MAX ------------------------------------------------------
    {
        const M: u64 = u64::MAX;
        // S5: four records MAX-3..=MAX in one batch, damage in MAX-1.
        let mut log = Log::build(M - 3, 4096, &[vec![16; 4]], W);
        log.flip(M - 1);
        let x = log.off(M - 1);
        t.row("C13 S5", &log, 4096, 256, x, cut(x, M - 1, M, 1));
        // Batch 1 ends at MAX-1, batch 2 is the single record MAX.
        let mut log = Log::build(M - 3, 4096, &[vec![16; 3], vec![16; 1]], W);
        log.flip(M - 1);
        t.row(
            "C13 later batch is the record u64::MAX",
            &log,
            4096,
            256,
            log.off(M - 1),
            ack(M, log.off(M)),
        );
        // The record MAX without an index.
        let mut log = Log::build(M - 3, 4096, &[vec![16; 4]], Indexing::None);
        log.flip(M - 1);
        t.row(
            "C13 record u64::MAX, no index",
            &log,
            4096,
            256,
            log.off(M - 1),
            no_batch(M, log.off(M)),
        );
        // Bytes after the record MAX: a second, wrapped record is not
        // plausible; the walk has stopped at MAX in any case.
        let mut bytes = Log::build(M - 3, 4096, &[vec![16; 4]], W).bytes;
        let end = HEADER_SIZE + 4 * 40;
        bytes[end..end + 40].copy_from_slice(&ref_encode(1, 1, &fill_payload(1, 16)));
        bytes[HEADER_SIZE + 2 * 40] ^= 0xFF;
        t.row_bytes(
            "C13 a record after u64::MAX",
            &bytes,
            M - 3,
            4096,
            256,
            (HEADER_SIZE + 2 * 40) as u64,
            cut((HEADER_SIZE + 2 * 40) as u64, M - 1, M, 1),
        );
    }

    // ---- the saturated index ------------------------------------------------

    // A forged saturated index on a low LSN: `lsn - 65534` saturates at 0, so
    // it does not decide against the batch; the record is counted.
    {
        let mut bytes = fuzzing::segment_header_bytes(1);
        let mut offs = Vec::new();
        for (lsn, index) in [(1u64, 1u16), (2, 2), (3, 1), (4, 65535), (5, 65535)] {
            offs.push(bytes.len() as u64);
            bytes.extend_from_slice(&ref_encode(lsn, index, &fill_payload(lsn, 16)));
        }
        bytes[offs[2] as usize] ^= 0xFF;
        bytes.resize(SEG as usize, 0);
        t.row_bytes(
            "saturated index on a low LSN",
            &bytes,
            1,
            SEG,
            256,
            offs[2],
            cut(offs[2], 3, 5, 2),
        );
    }

    // Batches of 70,000 empty records (mutation rows 18 and 19), in a 2 MiB
    // segment. Batch 1 is 1..=3, batch 2 is 4..=70003.
    {
        const BIG: u64 = 2 * 1024 * 1024;
        let build = || Log::build(1, BIG, &[vec![0; 3], vec![0; 70_000]], W);
        // Row 18: damage in the 10th record of the big batch (LSN 13). The
        // records up to position 65544 do not decide or are in the batch; the
        // one at position 65545 (LSN 65548) has `lsn - 65534 = 14 > 13`.
        let mut log = build();
        log.flip(13);
        t.row(
            "70,000-record batch damaged at its 10th",
            &log,
            BIG,
            64,
            log.off(13),
            no_batch(65548, log.off(65548)),
        );
        // Row 19: damage in the batch before it, and the big batch's exact
        // indexes all lost: the first intact record of it is saturated.
        let mut log = build();
        log.flip(2);
        log.zero_recs(4, 3 + 65_540);
        t.row(
            "damage before a 70,000-record batch whose head is lost",
            &log,
            BIG,
            64,
            log.off(2),
            no_batch(3 + 65_541, log.off(3 + 65_541)),
        );
        // The same with the big batch intact: its first record is the witness.
        let mut log = build();
        log.flip(2);
        t.row(
            "damage before an intact 70,000-record batch",
            &log,
            BIG,
            64,
            log.off(2),
            ack(4, log.off(4)),
        );
        // Damage at position 65,600 of the big batch, which is the last write:
        // every record after it is saturated, and `lsn - 65534` (at most
        // 4469) is not above e = 65603, so none of them decides against the
        // batch: all 4400 are counted.
        let mut log = build();
        log.flip(3 + 65_600);
        let x = log.off(3 + 65_600);
        t.row(
            "70,000-record batch damaged in its saturated part",
            &log,
            BIG,
            64,
            x,
            cut(x, 65_603, 70_003, 4_400),
        );
    }

    // ---- states in which a request has no effect ----------------------------
    {
        // A clean log.
        let log = Log::build(1, SEG, &uniform(2, 3, 16), W);
        for req in [0, 64, log.off(3), log.data_end() as u64, u64::MAX] {
            t.no_effect("clean log", &log.bytes, 1, SEG, 256, req);
        }
        // A torn tail: the request names the truncation offset.
        let mut log = Log::build(1, SEG, &uniform(2, 3, 16), W);
        log.flip(6);
        t.no_effect("torn tail", &log.bytes, 1, SEG, 256, log.off(6));
        // An empty segment.
        let log = Log::build(7, SEG, &[], W);
        t.no_effect("empty segment", &log.bytes, 7, SEG, 256, 64);
        // Data after a u64::MAX record (Corruption, never a salvage).
        let mut bytes = Log::build(u64::MAX - 1, 4096, &[vec![16; 2]], W).bytes;
        let end = HEADER_SIZE + 2 * 40;
        bytes[end..end + 8].fill(0xEE);
        t.no_effect(
            "after u64::MAX",
            &bytes,
            u64::MAX - 1,
            4096,
            256,
            end as u64,
        );
    }

    // ---- a state no writer produces -------------------------------------------
    {
        // A valid record with the wrong LSN at X (a gap): 1, 2, then 4, 5, 6
        // with indexes 1, 2, 3. The scan starts 8 bytes after X and never
        // looks at the record at X. With e = 3, record 5 (40 bytes after X) is
        // above the plausible range (at most 4 there) and is bytes; record 6
        // (80 bytes after X, at most 6) is plausible, and its batch_first is 4.
        let mut bytes = fuzzing::segment_header_bytes(1);
        for (lsn, index) in [(1u64, 1u16), (2, 2), (4, 1), (5, 2), (6, 3)] {
            bytes.extend_from_slice(&ref_encode(lsn, index, &fill_payload(lsn, 16)));
        }
        bytes.resize(SEG as usize, 0);
        let x = (HEADER_SIZE + 2 * 40) as u64;
        t.row_bytes("LSN gap at X", &bytes, 1, SEG, 256, x, ack(6, x + 80));
    }
}

#[test]
fn differential_salvage_verdict_table() {
    let mut t = TableRun {
        h: SalvageHarness::new(),
        rows: 0,
        wrong: Vec::new(),
    };
    salvage_table_cases(&mut t);
    eprintln!(
        "salvage verdict table: {} rows, {} comparisons",
        t.rows, t.h.checked
    );
    assert!(t.rows >= 60, "expected a broad table, ran {}", t.rows);
    assert!(
        t.wrong.is_empty(),
        "{} table row(s) did not return the verdict stated by hand:\n{}",
        t.wrong.len(),
        t.wrong.join("\n")
    );
    t.h.finish("salvage verdict table");
}

// ---- generated cases ---------------------------------------------------------

/// SplitMix64: a fixed, seeded sequence (no dependency).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// A value in `0..n` (`n > 0`).
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// One generated log: its layout and the damages applied, for the message of
/// a divergence.
#[derive(Debug)]
#[allow(dead_code)] // read through `Debug` only
struct Generated {
    case: u64,
    seg: u64,
    max: u32,
    base: u64,
    /// Payload lengths per batch.
    batches: Vec<Vec<usize>>,
    indexing: Indexing,
    /// `(lsn, index)` of records whose index was overwritten after the build.
    forged_indexes: Vec<(u64, u16)>,
    damages: Vec<String>,
}

fn gen_payload_len(rng: &mut Rng, max: u32) -> usize {
    let max = max as usize;
    match rng.below(10) {
        0..=2 => 0,
        3..=5 => 1 + rng.below(24.min(max as u64)) as usize,
        6..=8 => rng.below(max as u64 + 1) as usize,
        _ => max,
    }
}

/// Build one log and damage it. Returns the description and the image.
fn generate(rng: &mut Rng, case: u64) -> (Generated, Vec<u8>) {
    const CONFIGS: [(u64, u32); 3] = [(8192, 64), (16384, 256), (32768, 1024)];
    let (seg, max) = CONFIGS[rng.below(3) as usize];
    // One case in seven is built to spend the budget: a large last batch of
    // small records with many separate damages.
    let budget_mode = rng.below(7) == 0;

    let mut batches: Vec<Vec<usize>> = Vec::new();
    let mut used = HEADER_SIZE;
    let n_batches = 1 + rng.below(6);
    'layout: for b in 0..n_batches {
        let last = b + 1 == n_batches;
        let k = if budget_mode && last {
            30 + rng.below(50)
        } else {
            1 + rng.below(10)
        };
        let mut batch = Vec::new();
        for _ in 0..k {
            let len = if budget_mode {
                rng.below(17) as usize
            } else {
                gen_payload_len(rng, max)
            };
            if used + framed_size(len) > seg as usize {
                if !batch.is_empty() {
                    batches.push(batch);
                }
                break 'layout;
            }
            used += framed_size(len);
            batch.push(len);
        }
        batches.push(batch);
    }
    let total: u64 = batches.iter().map(|b| b.len() as u64).sum();

    let base = match rng.below(10) {
        0 => 1 + rng.below(1 << 40),
        1 => u64::MAX - (total - 1) - rng.below(3), // the log ends at or near u64::MAX
        _ => 1,
    };
    let indexing = if rng.chance(7) {
        Indexing::None
    } else {
        Indexing::Writer
    };
    let mut log = Log::build(base, seg, &batches, indexing);

    // Sometimes overwrite the index of one or two records (re-encoded, so the
    // record stays valid): 0, saturated, 1, or any value.
    let mut forged_indexes = Vec::new();
    if rng.chance(10) {
        for _ in 0..1 + rng.below(2) {
            let r = &log.recs[rng.below(total) as usize];
            let index = match rng.below(4) {
                0 => 0,
                1 => 65535,
                2 => 1,
                _ => rng.below(65536) as u16,
            };
            let frame = ref_encode(r.lsn, index, &fill_payload(r.lsn, r.payload_len));
            let (off, lsn) = (r.off, r.lsn);
            log.bytes[off..off + frame.len()].copy_from_slice(&frame);
            forged_indexes.push((lsn, index));
        }
    }

    let data_end = log.data_end();
    let last_batch_first = total - batches.last().map_or(0, |b| b.len() as u64);
    let mut damages = Vec::new();
    let n_damages = if budget_mode {
        7 + rng.below(6)
    } else {
        1 + rng.below(4)
    };
    for _ in 0..n_damages {
        // A record to aim at: mostly in the last batch.
        let target = if rng.chance(60) {
            last_batch_first + rng.below(total - last_batch_first)
        } else {
            rng.below(total)
        } as usize;
        let (t_off, t_framed, t_lsn, t_len) = {
            let r = &log.recs[target];
            (r.off, r.framed, r.lsn, r.payload_len)
        };
        let kind = if budget_mode { 0 } else { rng.below(10) };
        match kind {
            // Flip one byte of the record.
            0..=2 => {
                let at = t_off + rng.below(t_framed as u64) as usize;
                let with = 1 + rng.below(255) as u8;
                log.bytes[at] ^= with;
                damages.push(format!("flip byte {at} (record {t_lsn}) with {with:#x}"));
            }
            // Zero or overwrite a range that starts in the record.
            3..=7 => {
                let mut from = t_off + rng.below(t_framed as u64) as usize;
                if rng.chance(30) {
                    from = t_off;
                }
                let span = match rng.below(4) {
                    0 => 1 + rng.below(32),
                    1 => 1 + rng.below(u64::from(max) + 64),
                    2 => 1 + rng.below(4 * (u64::from(max) + 28)),
                    _ => seg, // to the end of the data
                } as usize;
                let to = (from + span).min(data_end);
                if kind <= 5 {
                    log.zero(from, to);
                    damages.push(format!("zero [{from}, {to}) (from record {t_lsn})"));
                } else {
                    for b in &mut log.bytes[from..to] {
                        *b = rng.next() as u8;
                    }
                    damages.push(format!("garbage [{from}, {to}) (from record {t_lsn})"));
                }
            }
            // Embed a CRC-valid frame in the record's payload, 8-aligned, and
            // (mostly) damage the record that holds it.
            _ => {
                if t_len < 28 {
                    let at = t_off;
                    log.bytes[at] ^= 0x01;
                    damages.push(format!("flip byte {at} (record {t_lsn}) with 0x1"));
                    continue;
                }
                // Frames start at t_off + 24 + 8j and must end inside the
                // payload, which ends at t_off + 20 + t_len.
                let room = t_len - 4;
                let slots = (room - 24) / 8 + 1;
                let at = t_off + 24 + 8 * rng.below(slots as u64) as usize;
                let space = t_off + 20 + t_len - at;
                let inner = rng.below(((space - 20) as u64).min(u64::from(max)) + 1) as usize;
                let inner = if framed_size(inner) > space {
                    space - 24
                } else {
                    inner
                };
                let lsn = match rng.below(6) {
                    0 => t_lsn,
                    1..=3 => t_lsn.saturating_add(1 + rng.below(6)),
                    4 => t_lsn.saturating_add(1000),
                    _ => u64::MAX,
                };
                let index = match rng.below(5) {
                    0 => 0,
                    1 => 1,
                    2 => 65535,
                    _ => 1 + rng.below(12) as u16,
                };
                log.embed(at, lsn, index, inner);
                let mut what =
                    format!("embed frame lsn {lsn} index {index} payload {inner} at {at}");
                if rng.chance(75) {
                    log.bytes[t_off] ^= 0x80;
                    what.push_str(&format!(", flip byte {t_off} (record {t_lsn})"));
                } else {
                    // Keep the holding record valid: recompute its CRC.
                    refix_crc(&mut log.bytes, t_off, t_framed);
                    what.push_str(&format!(", record {t_lsn} re-checksummed"));
                }
                damages.push(what);
            }
        }
    }
    // Sometimes the file is physically short.
    let mut bytes = log.bytes;
    if rng.chance(8) {
        let keep = HEADER_SIZE + rng.below((seg as usize - HEADER_SIZE) as u64 + 1) as usize;
        bytes.truncate(keep);
        damages.push(format!("file cut to {keep} bytes"));
    }
    (
        Generated {
            case,
            seg,
            max,
            base,
            batches,
            indexing,
            forged_indexes,
            damages,
        },
        bytes,
    )
}

#[test]
fn differential_salvage_generated() {
    const SEED: u64 = 0x5EED_0F3C_0DE5_A1FA;
    const CASES: u64 = 12_000;
    // Anti-vacuity: fewer matching cases of a kind than this fails the test.
    const MINIMUM: [(&str, u64); 4] = [
        ("Cut", 600),
        ("AcknowledgedDataFollows", 600),
        ("NoBatchInformation", 150),
        ("TooDamaged", 100),
    ];

    let mut rng = Rng(SEED);
    let mut h = SalvageHarness::new();
    let mut counts = std::collections::BTreeMap::<&'static str, u64>::new();
    let mut strict_counts = std::collections::BTreeMap::<&'static str, u64>::new();
    let mut no_effect_requests = 0u64;
    let mut diverging_cases = 0u64;

    for case in 0..CASES {
        let (desc, bytes) = generate(&mut rng, case);
        let (base, seg, max) = (desc.base, desc.seg, desc.max);
        let label = format!("{desc:?}");
        let before = h.divergences.len();

        let strict = h.strict(&label, &bytes, base, seg, max);
        let strict_kind = match strict {
            SegClass::Clean { .. } => "Clean",
            SegClass::Truncated { .. } => "Truncated",
            SegClass::TornMidLog { .. } => "TornMidLog",
            SegClass::Corruption { .. } => "Corruption",
            SegClass::OtherErr => "OtherErr",
        };
        *strict_counts.entry(strict_kind).or_default() += 1;

        if let SegClass::TornMidLog { offset: x } = strict {
            let (_, reference) = h.salvage(&label, &bytes, base, seg, max, x);
            assert_ne!(salvage_kind(&reference), "NoEffect", "{label}");
            *counts.entry(salvage_kind(&reference)).or_default() += 1;
            // Requests that do not match.
            let other = HEADER_SIZE as u64 + 8 * rng.below((seg - HEADER_SIZE as u64) / 8);
            for req in [x + 8, x - 8, other] {
                if req == x {
                    continue;
                }
                let (p, r) = h.salvage(&label, &bytes, base, seg, max, req);
                assert_eq!(r, SalvageClass::NoEffect(strict), "{label}");
                no_effect_requests += u64::from(p == r);
            }
        } else if rng.chance(50) {
            // No TornMidLog: a request at the reported offset, or anywhere,
            // changes nothing.
            let req = match strict {
                SegClass::Truncated { offset, .. } | SegClass::Corruption { offset } => offset,
                _ => HEADER_SIZE as u64 + 8 * rng.below((seg - HEADER_SIZE as u64) / 8),
            };
            let (p, r) = h.salvage(&label, &bytes, base, seg, max, req);
            assert_eq!(r, SalvageClass::NoEffect(strict), "{label}");
            no_effect_requests += u64::from(p == r);
        }

        if h.divergences.len() > before {
            diverging_cases += 1;
        }
    }

    eprintln!(
        "generated salvage cases: {CASES} logs (seed {SEED:#x}); default classification \
         {strict_counts:?}; verdicts for a matching request {counts:?}; \
         {no_effect_requests} non-matching requests agreed; {} comparisons; \
         {diverging_cases} diverging case(s)",
        h.checked
    );
    // The full list is long when a reading differs: print the first twelve.
    let total = h.divergences.len();
    h.divergences.truncate(12);
    assert!(
        h.divergences.is_empty(),
        "generated salvage cases: {total} divergence(s) in {diverging_cases} case(s) \
         between production and the reference; the first {}:\n{}",
        h.divergences.len(),
        h.divergences.join("\n")
    );
    for (kind, minimum) in MINIMUM {
        let got = counts.get(kind).copied().unwrap_or(0);
        assert!(
            got >= minimum,
            "anti-vacuity: only {got} generated cases reached {kind} (minimum {minimum}); \
             counts {counts:?}"
        );
    }
}
