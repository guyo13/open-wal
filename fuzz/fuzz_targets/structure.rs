//! F3 — structure-aware tail-vs-corruption fuzz (§14.5).
//!
//! Builds a **mostly-valid** dense single segment (proper header + CRC-correct
//! frames) from a fuzzer-chosen shape, applies ONE **localized mutation** at a
//! fuzzer-chosen record, then drives the real public `Wal::open` and checks the
//! recovery classifier's verdict. This is the target with teeth on the
//! tail-vs-corruption state machine:
//!
//! - **D4** torn tail: a corrupt **last** record truncates at its offset (and the
//!   region is durably zeroed — verified by an idempotent reopen).
//! - **D5** mid-log corruption is **fatal**, never silently truncated: a corrupt
//!   **interior** record (a valid record still follows) makes `open` error.
//! - **D6/D10** no resurrection / no garbage: the surviving suffix is a dense,
//!   byte-identical prefix of the records we built — nothing past the cut, no
//!   mutated bytes surfaced.
//! - **D11** bounded/total: never panics; the forward scan stays within
//!   `scan_bound` (asserted around the production `open`).
//!
//! ## Kickoff Q2 (C14): damaged ranges and the salvage verdict
//!
//! After the one localized mutation the target may also **damage up to four
//! byte ranges** of the record region (flip, zero or fill, across record
//! boundaries). The strict `open` is then checked against a small model of
//! §8.2 the target derives from the image it built (dense walk, all-zero
//! header ⇒ clean end, invalid record ⇒ `TornMidLog` iff a valid frame with
//! `lsn >= e` starts in the forward-scan window, else a torn tail).
//!
//! When the strict `open` returns `TornMidLog { segment, offset }` the target
//! passes a [`Salvage`] request built from that error, with a fuzzer-chosen
//! floor (0 or a value around the cut), and asserts the verdict against the
//! **batch layout it built** (§8.2 step 5a; G4, G5, G8, G9, G12):
//!
//! - accepted ⇒ `durable_lsn = e − 1`, `TailState::Salvaged` with
//!   `first_dropped = e`, the replay is the byte-identical dense prefix, the
//!   evidence file equals the pre-salvage tail, the reopen is `Clean`, and —
//!   the safety property — **no fully intact record of a later batch than
//!   `e`'s existed after the damage**;
//! - `SalvageRefused` ⇒ nothing changed, a strict `open` returns the same
//!   `TornMidLog`, and `AcknowledgedDataFollows` names a record that is intact
//!   and of a later batch (the first such record);
//! - `BelowAcknowledgedFloor` ⇒ the floor is above `e − 1`, nothing changed.
//!
//! **Frames inside payloads.** Payloads are fuzzer bytes, and libFuzzer can
//! copy a computed CRC into its input, so a payload can hold a CRC-valid
//! frame. The target lists every valid frame at an 8-aligned offset of the
//! damaged image. If each of them is an untouched record it built (the
//! *clean* case, nearly every input) the sharp verdict above is asserted. If
//! not, only what the bytes prove is asserted: a refusal must name an offset
//! at which a CRC-valid frame with the stated property really sits.
//!
//! The coverage scan's budget probe (`salvage_probe_peak <= SALVAGE_BUDGET +
//! 1`) is asserted around every `open` that carries a request.
//!
//! Because *this code* builds the valid frames (correct CRCs via the `fuzzing`
//! generators), the fuzzer only supplies the scenario shape — so the classifier
//! states a blind byte fuzzer can't reach are hit on every run.

#![no_main]

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use open_wal::{Lsn, Salvage, SalvageRefusal, TailState, Wal, WalConfig, WalError};

const HEADER_SIZE: usize = 64;
const RECORD_HEADER_SIZE: usize = 20;
const REC_TYPE_OFF: usize = 16;
/// The most records one scenario builds.
const MAX_RECS: usize = 12;
/// The most damaged ranges one scenario applies.
const MAX_RANGES: usize = 4;

/// What a damaged range does to its bytes.
#[derive(Arbitrary, Debug, Clone, Copy)]
enum DamageKind {
    /// XOR every byte with `0xFF` (always changes it).
    Flip,
    /// Zero the range (a lost block of a pre-allocated segment).
    Zero,
    /// Overwrite with one byte value.
    Fill(u8),
}

/// One damaged range of the record region `[64, end of records)`.
#[derive(Arbitrary, Debug, Clone, Copy)]
struct Damage {
    /// Reduced modulo the record region's length.
    start: u16,
    /// Reduced to `1..=256`, clipped to the end of the record region.
    len: u16,
    kind: DamageKind,
}

/// The localized mutation applied to one record.
#[derive(Arbitrary, Debug, Clone, Copy)]
enum Mutation {
    /// Flip a byte of the 4-byte CRC field ⇒ invalid record.
    FlipCrc,
    /// Flip a CRC-covered body byte ⇒ invalid record.
    FlipBody,
    /// Zero the `rec_type` byte ⇒ a corruption the CRC catches (no longer a
    /// sentinel; a genuine sentinel is an all-zero header — issue #26). Invalid.
    ZeroRecType,
    /// Enlarge the `length` field ⇒ CRC mismatch / overrun ⇒ invalid record.
    ExtendLength,
    /// Flip a padding byte (padding is inside CRC coverage) ⇒ invalid record.
    TamperPadding,
    /// Set `rec_type` to a reserved value AND fix the CRC ⇒ a CRC-valid record
    /// the decoder rejects as `UnknownRecType` (invalid).
    ReservedRecType,
    /// v7.1: lay the run so its last record is LSN `u64::MAX`, then append a
    /// SECOND CRC-valid `u64::MAX` record (the duplicate-LSN hole). No writer can
    /// produce it; recovery MUST classify it as fatal `Corruption` at the
    /// duplicate's offset — never `Ok`. Handled by [`dup_max_case`].
    DuplicateMaxLsn,
}

impl Mutation {
    /// Whether this mutation makes the record *invalid* (a corruption boundary).
    /// After the issue #26 fix the sentinel is recognized only by an all-zero
    /// header, so `ZeroRecType` (zeroing only the `rec_type` byte) leaves a CRC
    /// mismatch the classifier catches — i.e. **every** mutation here now
    /// invalidates the record. Kept as a method for the oracle's structure and any
    /// future non-invalidating mutation.
    fn invalidates(self) -> bool {
        true
    }
}

#[derive(Arbitrary, Debug)]
struct Scenario {
    base: u64,
    seg_big: bool,
    max_sel: u32,
    payloads: Vec<Vec<u8>>,
    mutate: bool,
    mutation: Mutation,
    target_sel: u32,
    byte_sel: u32,
    trailing_zeros: u8,
    /// The batch layout (§5.3, v7.3): bit `i` set ⇒ record `i` is the first of
    /// a commit batch (record 0 always is). Each record is built with the
    /// `batch_index` a writer would have given it under that layout.
    batch_cuts: u8,
    /// The cuts for records 8..16 (same meaning as `batch_cuts`).
    more_cuts: u8,
    /// Kickoff Q2 (C14): ranges damaged after the localized mutation.
    ranges: Vec<Damage>,
    /// Selects the floor of the salvage request: 0, or a value around the cut.
    floor_sel: u8,
}

/// The `batch_index` of each of `n` records under the layout `cuts`: the
/// 1-based position in its batch. Also returns each record's batch number.
fn batch_layout(n: usize, cuts: u16) -> Vec<(u16, usize)> {
    let mut out = Vec::with_capacity(n);
    let (mut pos, mut batch) = (0u16, 0usize);
    for i in 0..n {
        if i > 0 && cuts & (1 << (i % 16)) != 0 {
            pos = 0;
            batch += 1;
        }
        pos += 1;
        out.push((pos, batch));
    }
    out
}

/// Padding to the next 8-byte boundary for a `payload_len`-byte payload.
fn pad_for(payload_len: usize) -> usize {
    (8 - ((RECORD_HEADER_SIZE + payload_len) % 8)) % 8
}
fn framed_size(payload_len: usize) -> usize {
    RECORD_HEADER_SIZE + payload_len + pad_for(payload_len)
}

fuzz_target!(|s: Scenario| {
    // ---- config ----
    let seg: u64 = if s.seg_big { 65536 } else { 4096 };
    let max_hdr = (seg - 91) as u32; // §5.3: max_record_size + 91 <= segment_size
    let max_record_size = s.max_sel % (max_hdr + 1);
    let cfg = WalConfig {
        segment_size: seg,
        max_record_size,
    };
    if s.mutate && matches!(s.mutation, Mutation::DuplicateMaxLsn) {
        dup_max_case(&s, cfg);
        return;
    }
    // base in [1, 1<<40] so base + n never overflows and the header accepts it.
    let base = (s.base % (1u64 << 40)) + 1;

    // ---- build a valid dense segment: header + up to MAX_RECS records ----
    let payload_cap = (max_record_size as usize).min(64);
    let mut bytes = open_wal::fuzzing::segment_header_bytes(base);
    // (offset, framed, payload_len) per record, and the original (lsn, payload).
    let mut recs: Vec<(usize, usize, usize)> = Vec::new();
    let mut origs: Vec<Vec<u8>> = Vec::new();
    let cuts = u16::from(s.batch_cuts) | (u16::from(s.more_cuts) << 8);
    let layout = batch_layout(MAX_RECS, cuts);
    for raw in s.payloads.iter().take(MAX_RECS) {
        let plen = raw.len().min(payload_cap);
        let off = bytes.len();
        if off + framed_size(plen) > seg as usize {
            break; // keep the whole segment within segment_size (single segment)
        }
        let lsn = base + recs.len() as u64;
        let framed = open_wal::fuzzing::encode_record_indexed_into(
            &mut bytes,
            lsn,
            layout[recs.len()].0,
            &raw[..plen],
        );
        // The accessor reads back the index the generator was asked to write.
        assert_eq!(
            open_wal::fuzzing::record_batch_index(&bytes[off..]),
            Some(layout[recs.len()].0),
            "record_batch_index disagrees with the index the record was built with"
        );
        recs.push((off, framed, plen));
        origs.push(raw[..plen].to_vec());
    }
    let n = recs.len();
    let rec_end = bytes.len();
    // The image as built: the reference for "this record is fully intact".
    let pristine = bytes.clone();

    // ---- apply one localized mutation in the record region ----
    let mut mutated_index: Option<usize> = None;
    if s.mutate && n > 0 {
        let m = (s.target_sel as usize) % n;
        let (off, framed, plen) = recs[m];
        apply_mutation(&mut bytes, s.mutation, off, framed, plen, s.byte_sel);
        mutated_index = Some(m);
    }

    // ---- Q2 (C14): damage up to MAX_RANGES ranges of the record region ----
    let mut ranged = false;
    if rec_end > HEADER_SIZE {
        let region = rec_end - HEADER_SIZE;
        for d in s.ranges.iter().take(MAX_RANGES) {
            let start = HEADER_SIZE + (d.start as usize) % region;
            let end = (start + 1 + (d.len as usize) % 256).min(rec_end);
            for b in &mut bytes[start..end] {
                *b = match d.kind {
                    DamageKind::Flip => *b ^ 0xFF,
                    DamageKind::Zero => 0,
                    DamageKind::Fill(v) => v,
                };
            }
            ranged = true;
        }
    }
    // The pre-Q2 oracle (one localized mutation, nothing else) stays as it was
    // for every input without a damaged range.
    let legacy_only = !ranged;

    // Optional trailing zero bytes (a partial sentinel region after the records).
    bytes.extend(std::iter::repeat(0u8).take(s.trailing_zeros as usize));

    // ---- materialize and run the REAL public recovery path ----
    let dir = match tempfile::tempdir() {
        Ok(d) => d,
        Err(_) => return,
    };
    let path = dir.path().join(format!("{base:020}.wal"));
    if fs::write(&path, &bytes).is_err() {
        return;
    }

    // What §8.2 says about this image, derived by the target (not by `src/`).
    let model = strict_model(&bytes, base, cfg);

    open_wal::fuzzing::scan_probe_reset();
    open_wal::fuzzing::salvage_probe_reset();
    let res = Wal::open(dir.path(), cfg);
    let peak = open_wal::fuzzing::scan_probe_peak();
    assert!(
        peak <= open_wal::fuzzing::scan_bound(cfg.max_record_size),
        "forward scan exceeded bound: peak {peak} > {}",
        open_wal::fuzzing::scan_bound(cfg.max_record_size)
    );
    assert_eq!(
        open_wal::fuzzing::salvage_probe_peak(),
        0,
        "G1: an open without a request ran the coverage scan"
    );

    match res {
        Ok((wal, report)) => {
            assert_eq!(report.oldest_lsn, Lsn(base), "oldest must be the segment base");
            // durable is within the records we wrote (never invented).
            assert!(
                report.durable_lsn.0 + 1 >= base && report.durable_lsn.0 <= base + n as u64,
                "durable_lsn {} out of range for base {base}, n {n}",
                report.durable_lsn.0
            );

            // Replay: dense run oldest..=durable, byte-identical to the prefix we
            // built (D2/D6/D10 — nothing past the cut, no mutated/garbage bytes).
            let replay = replay(&wal);
            check_dense_prefix(&replay, base, report.durable_lsn.0, &origs);

            // The strict model: where the log ends and how the tail is reported.
            match model {
                Model::CleanEnd { x, k, first_stale } => {
                    assert_eq!(report.durable_lsn.0, k, "model: clean end at {x}, durable_lsn wrong");
                    let want = match first_stale {
                        None => TailState::Clean,
                        Some(first_stale) => TailState::StaleBytesCleared {
                            segment_base: Lsn(base),
                            offset: x,
                            first_stale,
                        },
                    };
                    assert_eq!(report.tail_state, want, "model: clean end at {x}, tail state wrong");
                }
                Model::Invalid { x, e, scan_hit } => {
                    assert!(
                        !scan_hit,
                        "D5: an invalid record at {x} with a valid record (lsn >= {e}) in the \
                         forward-scan window returned Ok (silent truncation!)"
                    );
                    assert_eq!(report.durable_lsn.0, e - 1, "D4: torn-tail durable_lsn wrong");
                    assert_eq!(
                        report.tail_state,
                        TailState::TruncatedAt {
                            segment_base: Lsn(base),
                            offset: x,
                        },
                        "D4: torn tail at {x} not reported as truncated there"
                    );
                }
            }

            // F3 builds a valid dense segment and applies one localized mutation:
            // nothing non-zero can follow a clean end, so the report of kickoff N
            // must never be raised here. (A zeroed range can produce it: only
            // asserted for inputs without a damaged range.)
            assert!(
                !(legacy_only && matches!(report.tail_state, TailState::StaleBytesCleared { .. })),
                "stale bytes reported for a dense segment with one localized mutation: {:?}",
                report.tail_state
            );
            // No request was passed: a salvage report is an oracle failure.
            assert!(
                !matches!(report.tail_state, TailState::Salvaged { .. }),
                "G1/G3: open without a request reported a salvage: {:?}",
                report.tail_state
            );
            // Idempotence + durable zeroing (D7/D10): reopen must succeed, agree on
            // the watermarks, and present a clean tail.
            drop(wal);
            let (_wal2, report2) = Wal::open(dir.path(), cfg).expect("reopen must succeed");
            assert_eq!(report2.durable_lsn, report.durable_lsn, "D7: durable changed on reopen");
            assert_eq!(report2.oldest_lsn, report.oldest_lsn, "D7: oldest changed on reopen");
            assert_eq!(report2.tail_state, TailState::Clean, "D7/D10: reopen tail not clean");

            // ---- sharp classifier oracle ----
            // Every mutation in the menu invalidates the target record (post
            // issue #26, `ZeroRecType` is a CRC-caught corruption too — see
            // `Mutation::invalidates`). An invalid record that nonetheless returned
            // Ok can ONLY be the LAST record (interior corruption is fatal and is
            // handled in the Err arm); it must be a torn-tail truncation at its
            // offset (D4/D5).
            if let (Some(m), true) = (mutated_index, legacy_only) {
                let (off_m, _, _) = recs[m];
                assert!(s.mutation.invalidates());
                assert_eq!(m, n - 1, "D5: interior corruption returned Ok (silent truncation!)");
                assert_eq!(
                    report.durable_lsn.0,
                    base + m as u64 - 1,
                    "D4: torn-tail durable_lsn wrong"
                );
                match report.tail_state {
                    TailState::TruncatedAt { segment_base, offset } => {
                        assert_eq!(segment_base, Lsn(base));
                        assert_eq!(offset, off_m as u64, "D4: truncation offset wrong");
                    }
                    TailState::Clean => panic!("D4: corrupt last record not reported as truncated"),
                    // A valid dense segment plus one localized mutation leaves
                    // nothing non-zero beyond a clean end (kickoff N).
                    TailState::StaleBytesCleared { .. } => {
                        panic!("D4: corrupt last record reported as stale bytes after a clean end")
                    }
                    // No request is passed on this path.
                    TailState::Salvaged { .. } => {
                        panic!("G1/G3: corrupt last record reported as salvaged without a request")
                    }
                }
            }
        }
        Err(e) => {
            // The ONLY legitimate failure for a header-valid single segment is
            // mid-log corruption: an invalid INTERIOR record with a valid record
            // still after it (D5 — fatal, never silent).
            assert!(
                matches!(
                    e,
                    WalError::TornMidLog { .. } | WalError::Corruption { .. }
                ),
                "unexpected error kind: {e:?}"
            );
            if legacy_only {
                match mutated_index {
                    Some(m) if s.mutation.invalidates() && m < n - 1 => { /* expected D5 */ }
                    _ => panic!("D5: open errored without an interior corruption (m={mutated_index:?}, mutation={:?}, n={n})", s.mutation),
                }
            }
            // The strict model names the exact error.
            let Model::Invalid { x, e: first_bad, scan_hit: true } = model else {
                panic!("D5: open returned {e:?} but the image's model is {model:?}");
            };
            let WalError::TornMidLog { segment, offset } = e else {
                panic!("an active segment below u64::MAX must fail with TornMidLog, got {e:?}");
            };
            assert_eq!((segment, offset), (Lsn(base), x), "TornMidLog coordinates");
            // A failed open wrote nothing (Q1: decide first, write second).
            assert_eq!(fs::read(&path).ok().as_deref(), Some(&bytes[..]), "a failed open changed the segment");

            // ---- Q2 (C14): the salvage verdict against the batch layout ----
            let built = Built {
                base,
                recs: &recs,
                origs: &origs,
                layout: &layout,
                pristine: &pristine,
            };
            salvage_phase(dir.path(), cfg, &built, &bytes, x, first_bad, s.floor_sel);
        }
    }
});

/// What §8.2 does with a single active segment image, derived from the bytes
/// by the target: the dense walk from offset 64 ends either on a clean end or
/// on an invalid record.
#[derive(Debug, Clone, Copy)]
enum Model {
    /// An all-zero header (or the end of the segment) at `x`; the log ends at
    /// LSN `k`. `first_stale`: the first non-zero byte of `[x, file end)`.
    CleanEnd { x: u64, k: u64, first_stale: Option<u64> },
    /// An invalid record at `x` where LSN `e` was expected. `scan_hit`: a valid
    /// frame with `lsn >= e` starts at an 8-aligned offset of the forward-scan
    /// window `[x + 8, x + 8 + scan_bound]` (⇒ `TornMidLog`; else a torn tail).
    Invalid { x: u64, e: u64, scan_hit: bool },
}

/// A valid record frame found in an image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Frame {
    off: u64,
    lsn: u64,
    idx: u16,
    framed: u64,
}

/// The valid record frame at `p` of `img`, if any (§5.3 as `recovery` reads
/// it: length bound, the frame inside the segment and inside the file, CRC over
/// `[4, framed)`, `rec_type == 1`). Written from the spec; calls no parse code
/// of the crate (only the CRC primitive).
fn frame_at(img: &[u8], p: usize, cfg: WalConfig) -> Option<Frame> {
    let seg = cfg.segment_size as usize;
    if p + RECORD_HEADER_SIZE > img.len() || p + RECORD_HEADER_SIZE > seg {
        return None;
    }
    let h = &img[p..];
    let length = u32::from_le_bytes(h[4..8].try_into().unwrap());
    if length > cfg.max_record_size {
        return None;
    }
    let framed = framed_size(length as usize);
    if p + framed > seg || p + framed > img.len() {
        return None;
    }
    if open_wal::crc32c(&h[4..framed]) != u32::from_le_bytes(h[0..4].try_into().unwrap()) {
        return None;
    }
    if h[REC_TYPE_OFF] != 1 {
        return None;
    }
    Some(Frame {
        off: p as u64,
        lsn: u64::from_le_bytes(h[8..16].try_into().unwrap()),
        idx: u16::from_le_bytes(h[18..20].try_into().unwrap()),
        framed: framed as u64,
    })
}

/// Every valid frame at an 8-aligned offset `>= 64` of `img`.
fn valid_frames(img: &[u8], cfg: WalConfig) -> Vec<Frame> {
    (HEADER_SIZE..img.len())
        .step_by(8)
        .filter_map(|p| frame_at(img, p, cfg))
        .collect()
}

fn strict_model(img: &[u8], base: u64, cfg: WalConfig) -> Model {
    let seg = cfg.segment_size as usize;
    let mut p = HEADER_SIZE;
    let mut expected = base;
    loop {
        let clean = |p: usize| Model::CleanEnd {
            x: p as u64,
            k: expected - 1,
            first_stale: img.get(p..).and_then(|t| t.iter().position(|&b| b != 0)).map(|i| (p + i) as u64),
        };
        if seg - p < RECORD_HEADER_SIZE {
            return clean(p);
        }
        // A header the file does not hold in full is a short read: invalid.
        if p + RECORD_HEADER_SIZE <= img.len() && img[p..p + RECORD_HEADER_SIZE].iter().all(|&b| b == 0) {
            return clean(p);
        }
        match frame_at(img, p, cfg) {
            Some(f) if f.lsn == expected => {
                p += f.framed as usize;
                expected += 1;
            }
            _ => {
                let x = p as u64;
                let lo = x + 8;
                let hi = lo + open_wal::fuzzing::scan_bound(cfg.max_record_size);
                let scan_hit = valid_frames(img, cfg)
                    .iter()
                    .any(|f| f.off >= lo && f.off <= hi && f.lsn >= expected);
                return Model::Invalid { x, e: expected, scan_hit };
            }
        }
    }
}

/// The segment as the target built it, before any damage.
struct Built<'a> {
    base: u64,
    recs: &'a [(usize, usize, usize)],
    origs: &'a [Vec<u8>],
    layout: &'a [(u16, usize)],
    pristine: &'a [u8],
}

/// Name → content of every file in `dir`.
fn snapshot(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(dir).expect("read_dir").flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        out.insert(name, fs::read(entry.path()).expect("read file"));
    }
    out
}

/// Pass a request built from the strict `TornMidLog { segment: base, offset:
/// x }` (expected LSN `e`) and assert the verdict against the batch layout.
/// `img` is the segment file as the strict `open` found (and left) it.
fn salvage_phase(
    dir: &Path,
    cfg: WalConfig,
    built: &Built<'_>,
    img: &[u8],
    x: u64,
    e: u64,
    floor_sel: u8,
) {
    let base = built.base;
    let k = e - 1;
    // The floor: none, or a value around the cut (`k` is accepted, above is not).
    let floor = match floor_sel % 6 {
        0 | 1 => 0,
        2 => k,
        3 => k + 1,
        4 => k.saturating_sub(1),
        _ => e + 1,
    };

    // ---- what the image holds after the damage, from the bytes ----
    let frames = valid_frames(img, cfg);
    // Records the target built whose every byte survived, by index.
    let intact: Vec<usize> = (0..built.recs.len())
        .filter(|&i| {
            let (off, framed, _) = built.recs[i];
            img[off..off + framed] == built.pristine[off..off + framed]
        })
        .collect();
    let rec_at = |off: u64| intact.iter().copied().find(|&i| built.recs[i].0 as u64 == off);
    // The clean case: every valid frame of the image is an untouched record of
    // the target (no frame inside a payload, none made by the damage), and the
    // damage starts at one of the target's records.
    let e_idx = built.recs.iter().position(|r| r.0 as u64 == x);
    let clean = e_idx.is_some_and(|i| base + i as u64 == e) && frames.iter().all(|f| rec_at(f.off).is_some());
    // Intact records after the damage, and those of a later batch than `e`'s.
    let after: Vec<usize> = intact.iter().copied().filter(|&i| built.recs[i].0 as u64 > x).collect();
    let later: Vec<usize> = match e_idx {
        Some(ei) => after.iter().copied().filter(|&i| built.layout[i].1 > built.layout[ei].1).collect(),
        None => Vec::new(),
    };
    // §5.3: what a frame's index says about its batch, relative to `e`.
    let later_batch = |f: &Frame| (1..=65_534).contains(&f.idx) && f.lsn.saturating_sub(u64::from(f.idx) - 1) > e;
    let no_info = |f: &Frame| f.idx == 0 || (f.idx == 65_535 && f.lsn.saturating_sub(65_534) > e);

    let before = snapshot(dir);
    let reopen_strict_is_same = || match Wal::open(dir, cfg) {
        Err(WalError::TornMidLog { segment, offset }) => {
            assert_eq!((segment, offset), (Lsn(base), x), "C6: the strict open after a refusal moved");
        }
        other => panic!("C6: after a refused salvage a strict open must return the same TornMidLog, got {:?}", other.map(|(_, r)| r)),
    };

    open_wal::fuzzing::scan_probe_reset();
    open_wal::fuzzing::salvage_probe_reset();
    let res = Wal::options()
        .salvage(Salvage {
            segment: Lsn(base),
            offset: x,
            acknowledged_floor: Lsn(floor),
        })
        .open(dir, cfg);
    assert!(
        open_wal::fuzzing::scan_probe_peak() <= open_wal::fuzzing::scan_bound(cfg.max_record_size),
        "forward scan exceeded bound (salvaging open)"
    );
    let units = open_wal::fuzzing::salvage_probe_peak();
    assert!(
        units <= open_wal::fuzzing::SALVAGE_BUDGET + 1,
        "coverage scan charged {units} units, budget {}",
        open_wal::fuzzing::SALVAGE_BUDGET
    );

    match res {
        // (i) accepted.
        Ok((wal, report)) => {
            assert!(floor <= k, "G-floor: salvage accepted below the floor {floor} (durable {k})");
            assert_eq!(report.durable_lsn.0, k, "G5: a salvage must end the log at e - 1");
            assert_eq!(report.oldest_lsn, Lsn(base));
            let TailState::Salvaged {
                segment_base,
                offset,
                first_dropped,
                last_valid_dropped,
                valid_dropped,
                evidence_seq,
            } = report.tail_state
            else {
                panic!("G8: an accepted salvage must report Salvaged, got {:?}", report.tail_state);
            };
            assert_eq!((segment_base, offset, first_dropped), (Lsn(base), x, Lsn(e)), "G8: Salvaged fields");
            assert_eq!(evidence_seq, 0, "the first evidence file of a directory is number 0");

            // G12 / G4, the safety property: no fully intact record of a later
            // batch than e's existed after the damage in the image we built.
            if clean {
                assert!(
                    later.is_empty(),
                    "G12/G4: salvage ACCEPTED at offset {x} (e = {e}) although record(s) {:?} \
                     (LSN base + i) are fully intact after the damage and belong to a later \
                     commit batch than e's: acknowledged data was cut",
                    later
                );
                // Every intact record after the damage was removed and counted.
                assert_eq!(valid_dropped, after.len() as u64, "Salvaged.valid_dropped");
                let last = after.iter().map(|&i| base + i as u64).max().unwrap_or(k);
                assert_eq!(last_valid_dropped, Lsn(last), "Salvaged.last_valid_dropped");
            }

            // G5: the replay is the byte-identical dense prefix base..=e-1.
            check_dense_prefix(&replay(&wal), base, k, built.origs);

            // G6: the evidence file holds exactly the tail as this open found it.
            let seg_name = format!("{base:020}.wal");
            let ev_name = format!("{seg_name}.salvaged.{x:020}.0");
            let now = snapshot(dir);
            let evidence = now.get(&ev_name).unwrap_or_else(|| {
                panic!("G6: no evidence file {ev_name} after an accepted salvage; directory: {:?}", now.keys().collect::<Vec<_>>())
            });
            assert!(
                evidence[..] == img[x as usize..],
                "G6: the evidence file differs from the pre-salvage tail [{x}, {})",
                img.len()
            );
            let mut names: Vec<&str> = now.keys().map(String::as_str).collect();
            names.sort_unstable();
            let mut want = vec!["LOCK", seg_name.as_str(), ev_name.as_str()];
            want.sort_unstable();
            assert_eq!(names, want, "an accepted salvage left unexpected files");
            // G5 / G7: [0, X) unchanged, [X, segment_size) zero.
            let seg_now = &now[&seg_name];
            assert_eq!(seg_now.len() as u64, cfg.segment_size, "the active segment is not segment_size long");
            assert!(seg_now[..x as usize] == img[..x as usize], "G5: [0, X) of the active segment changed");
            assert!(seg_now[x as usize..].iter().all(|&b| b == 0), "G7: [X, segment_size) is not zero");

            // G9: the next open without options is Clean with the same durable_lsn.
            drop(wal);
            let (wal2, report2) = Wal::open(dir, cfg).expect("G9: reopen after a salvage");
            assert_eq!(report2.durable_lsn, report.durable_lsn, "G9: durable changed on reopen");
            assert_eq!(report2.oldest_lsn, report.oldest_lsn, "G9: oldest changed on reopen");
            assert_eq!(report2.tail_state, TailState::Clean, "G9: reopen after a salvage not Clean");
            check_dense_prefix(&replay(&wal2), base, k, built.origs);
            assert!(
                fs::read(dir.join(&ev_name)).ok().as_deref() == Some(&img[x as usize..]),
                "the evidence file changed on the reopen"
            );
        }
        // (ii) refused by the coverage scan: no trace, and the reason is true.
        Err(WalError::SalvageRefused { segment, offset, reason }) => {
            assert_eq!((segment, offset), (Lsn(base), x), "SalvageRefused coordinates");
            let now = snapshot(dir);
            assert!(before == now, "C6: a refused salvage changed the directory: {:?} -> {:?}", before.keys().collect::<Vec<_>>(), now.keys().collect::<Vec<_>>());
            match reason {
                SalvageRefusal::AcknowledgedDataFollows { lsn, offset: at } => {
                    // From the bytes: a CRC-valid frame with that LSN really
                    // sits there, after the damage, and its index puts the
                    // start of its batch above e.
                    let f = frames.iter().find(|f| f.off == at && f.lsn == lsn.0).unwrap_or_else(|| {
                        panic!("AcknowledgedDataFollows names LSN {lsn:?} at offset {at}, where the image holds no such valid frame")
                    });
                    assert!(at > x, "AcknowledgedDataFollows names an offset not after the damage");
                    assert!(later_batch(f), "AcknowledgedDataFollows names {f:?}, which is not of a later batch than e = {e}");
                    if clean {
                        // The record the target knows: intact, of a later batch
                        // than e's in the layout, and the first such record.
                        let i = rec_at(at).expect("clean: every valid frame is an intact record");
                        assert_eq!(lsn.0, base + i as u64);
                        assert_eq!(
                            later.first(),
                            Some(&i),
                            "AcknowledgedDataFollows names record {i}; the intact later-batch records are {later:?}"
                        );
                    }
                }
                SalvageRefusal::NoBatchInformation { lsn, offset: at } => {
                    let f = frames.iter().find(|f| f.off == at && f.lsn == lsn.0).unwrap_or_else(|| {
                        panic!("NoBatchInformation names LSN {lsn:?} at offset {at}, where the image holds no such valid frame")
                    });
                    assert!(at > x && no_info(f), "NoBatchInformation names {f:?}, whose index is usable (e = {e})");
                    // Every record the target built carries an exact index.
                    assert!(!clean, "NoBatchInformation for an image whose only valid frames are indexed records: {f:?}");
                }
                SalvageRefusal::TooDamaged => {
                    // Nine charged units; the probe saw the ninth.
                    assert_eq!(units, open_wal::fuzzing::SALVAGE_BUDGET + 1, "TooDamaged without the ninth unit");
                }
                other => panic!("unknown SalvageRefusal {other:?}"),
            }
            if clean && later.is_empty() {
                assert!(
                    matches!(reason, SalvageRefusal::TooDamaged),
                    "salvage refused with {reason:?} although every intact record after the damage \
                     belongs to e's batch (after = {after:?})"
                );
            }
            reopen_strict_is_same();
            assert!(before == snapshot(dir), "the strict open after a refusal changed the directory");
        }
        // (iii) accepted by the scan, refused by the floor: no trace.
        Err(WalError::BelowAcknowledgedFloor { floor: f, recovered, tail_state }) => {
            assert_eq!(f, Lsn(floor), "BelowAcknowledgedFloor.floor");
            assert_eq!(recovered, Lsn(k), "BelowAcknowledgedFloor.recovered must be e - 1");
            assert!(floor > k, "BelowAcknowledgedFloor although the floor {floor} is not above e - 1 = {k}");
            assert!(
                matches!(tail_state, TailState::Salvaged { segment_base, offset, first_dropped, evidence_seq: 0, .. }
                    if (segment_base, offset, first_dropped) == (Lsn(base), x, Lsn(e))),
                "BelowAcknowledgedFloor on a cut must carry the Salvaged report, got {tail_state:?}"
            );
            // The scan had accepted: the safety property holds here too.
            if clean {
                assert!(later.is_empty(), "G12/G4: the scan accepted (then the floor refused) with intact later-batch records {later:?}");
            }
            let now = snapshot(dir);
            assert!(before == now, "C6: a floor refusal changed the directory");
            reopen_strict_is_same();
        }
        Err(other) => panic!("a salvage request at the diagnosed coordinates returned {other:?}"),
    }
}

/// Apply `mutation` to record `m` (at absolute `off`, `framed` bytes, `plen`
/// payload) within the segment `bytes`.
fn apply_mutation(bytes: &mut [u8], mutation: Mutation, off: usize, framed: usize, plen: usize, sel: u32) {
    let sel = sel as usize;
    match mutation {
        Mutation::FlipCrc => {
            bytes[off + (sel % 4)] ^= 0xFF;
        }
        Mutation::FlipBody => {
            // Any CRC-covered byte [4, framed).
            bytes[off + 4 + (sel % (framed - 4))] ^= 0xFF;
        }
        Mutation::ZeroRecType => {
            bytes[off + REC_TYPE_OFF] = 0;
        }
        Mutation::ExtendLength => {
            let new_len = (plen as u32).wrapping_add(8);
            bytes[off + 4..off + 8].copy_from_slice(&new_len.to_le_bytes());
        }
        Mutation::TamperPadding => {
            let pad = framed - RECORD_HEADER_SIZE - plen;
            if pad > 0 {
                bytes[off + RECORD_HEADER_SIZE + plen + (sel % pad)] ^= 0xFF;
            } else {
                bytes[off + 4 + (sel % (framed - 4))] ^= 0xFF;
            }
        }
        Mutation::ReservedRecType => {
            bytes[off + REC_TYPE_OFF] = 2; // reserved type
            let crc = open_wal::crc32c(&bytes[off + 4..off + framed]);
            bytes[off..off + 4].copy_from_slice(&crc.to_le_bytes());
        }
        // Needs its own layout (a run ending at u64::MAX); never routed here.
        Mutation::DuplicateMaxLsn => unreachable!("handled by dup_max_case"),
    }
}

/// v7.1 `DuplicateMaxLsn`: build a dense run whose last record is LSN
/// `u64::MAX`. Control: that run alone opens `Ok`, clean, `durable == MAX`, and
/// `append` is `LsnExhausted` (not poisoned). Then add a second CRC-valid
/// `u64::MAX` record: `open` MUST be fatal `Corruption` at its offset — never
/// `Ok` (the pre-v7.1 bug accepted it), never `TornMidLog`/a torn tail.
fn dup_max_case(s: &Scenario, cfg: WalConfig) {
    let seg = cfg.segment_size as usize;
    let payload_cap = (cfg.max_record_size as usize).min(64);
    let mut plens: Vec<usize> = s.payloads.iter().take(6).map(|p| p.len().min(payload_cap)).collect();
    if plens.is_empty() {
        plens.push(0);
    }
    let dup_plen = plens[(s.byte_sel as usize) % plens.len()];
    // Keep header + run + duplicate within one segment.
    while !plens.is_empty()
        && HEADER_SIZE + plens.iter().map(|&l| framed_size(l)).sum::<usize>() + framed_size(dup_plen) > seg
    {
        plens.pop();
    }
    if plens.is_empty() {
        return;
    }
    let k = plens.len() as u64;
    let base = u64::MAX - (k - 1); // records base..=u64::MAX
    let payload = |i: usize, l: usize| -> Vec<u8> {
        s.payloads.get(i).map_or_else(Vec::new, |p| p[..l.min(p.len())].to_vec())
    };

    let mut bytes = open_wal::fuzzing::segment_header_bytes(base);
    let mut origs = Vec::new();
    for (i, &l) in plens.iter().enumerate() {
        let p = payload(i, l);
        open_wal::fuzzing::encode_record_indexed_into(
            &mut bytes,
            base + i as u64,
            batch_layout(6, u16::from(s.batch_cuts))[i].0,
            &p,
        );
        origs.push(p);
    }
    let dup_off = bytes.len();

    // ---- control: the at-capacity run alone is clean ----
    let dir = match tempfile::tempdir() {
        Ok(d) => d,
        Err(_) => return,
    };
    let path = dir.path().join(format!("{base:020}.wal"));
    let mut control = bytes.clone();
    control.extend(std::iter::repeat(0u8).take(s.trailing_zeros as usize));
    if fs::write(&path, &control).is_err() {
        return;
    }
    {
        let (mut wal, report) = Wal::open(dir.path(), cfg).expect("at-capacity run must open");
        assert_eq!(report.durable_lsn, Lsn(u64::MAX), "control: durable must be MAX");
        // The file is written short (header + run + `trailing_zeros` zeros, not
        // padded to `segment_size`). Fewer than 20 trailing zeros is the zero
        // region physically cut short ⇒ a torn tail exactly at the end of the
        // run (§14.4f); 20+ zeros is an all-zero sentinel ⇒ clean.
        match report.tail_state {
            TailState::Clean => {}
            TailState::TruncatedAt { offset, .. } => {
                assert!((s.trailing_zeros as usize) < 20, "control: truncated despite a full zero header");
                assert_eq!(offset, dup_off as u64, "control: torn tail must be at the end of the run");
            }
            // Only zeros (or nothing) follow the run in the control (kickoff N).
            TailState::StaleBytesCleared { .. } => {
                panic!("control: stale bytes reported after a run followed only by zeros")
            }
            // No request is passed on this path.
            TailState::Salvaged { .. } => {
                panic!("control: a salvage reported without a request")
            }
        }
        // Dense, byte-identical base..=u64::MAX (no `durable + 1` arithmetic).
        let got = replay(&wal);
        assert_eq!(got.len(), origs.len(), "control: replay length");
        for (i, (lsn, payload)) in got.iter().enumerate() {
            assert_eq!(*lsn, base + i as u64, "control: D2 not dense at {i}");
            assert_eq!(payload, &origs[i], "control: D6 bytes differ at {lsn}");
        }
        assert!(
            // Empty payload: RecordTooLarge is checked first, and the fuzzer can
            // pick max_record_size == 0.
            matches!(wal.append(b""), Err(WalError::LsnExhausted)),
            "control: append at MAX must be LsnExhausted"
        );
        assert!(wal.commit().is_ok(), "control: LsnExhausted must not poison");
    }

    // ---- the duplicate: fatal Corruption at its offset ----
    let dup_payload = payload((s.byte_sel as usize) % plens.len(), dup_plen);
    open_wal::fuzzing::encode_record_into(&mut bytes, u64::MAX, &dup_payload);
    bytes.extend(std::iter::repeat(0u8).take(s.trailing_zeros as usize));
    if fs::write(&path, &bytes).is_err() {
        return;
    }
    open_wal::fuzzing::scan_probe_reset();
    let res = Wal::open(dir.path(), cfg);
    assert!(
        open_wal::fuzzing::scan_probe_peak() <= open_wal::fuzzing::scan_bound(cfg.max_record_size),
        "forward scan exceeded bound"
    );
    match res {
        Err(WalError::Corruption { segment, offset, .. }) => {
            assert_eq!(segment, Lsn(base));
            assert_eq!(offset, dup_off as u64, "duplicate MAX: wrong corruption offset");
        }
        Ok((_, r)) => panic!("D2/D6: duplicate u64::MAX record accepted (durable {})", r.durable_lsn.0),
        Err(e) => panic!("duplicate u64::MAX must be Corruption, got {e:?}"),
    }
}

/// Replay the whole surviving log into `(lsn, payload)` pairs.
fn replay(wal: &Wal) -> Vec<(u64, Vec<u8>)> {
    let mut r = match wal.reader_from(Lsn(0)) {
        Ok(r) => r,
        Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    while let Some(item) = r.next() {
        match item {
            Ok((lsn, payload)) => out.push((lsn.0, payload.to_vec())),
            Err(_) => break,
        }
    }
    out
}

/// Assert the replay is a dense run `base..=durable` and byte-identical to the
/// records we built (`origs[lsn - base]`).
fn check_dense_prefix(replay: &[(u64, Vec<u8>)], base: u64, durable: u64, origs: &[Vec<u8>]) {
    if durable + 1 == base {
        assert!(replay.is_empty(), "empty suffix expected but replay non-empty");
        return;
    }
    let expected_len = (durable - base + 1) as usize;
    assert_eq!(replay.len(), expected_len, "replay length != dense suffix length");
    for (i, (lsn, payload)) in replay.iter().enumerate() {
        assert_eq!(*lsn, base + i as u64, "D2: replay not dense at index {i}");
        assert_eq!(
            payload,
            &origs[i],
            "D6/D10: replayed record {lsn} not byte-identical to the built record"
        );
    }
}
