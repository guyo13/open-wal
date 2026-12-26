//! F1 — recovery-parser fuzz (§14.5, the highest-priority M9 fuzz target).
//!
//! Feeds arbitrary bytes as a **directory of segment files** to the recovery
//! parser and asserts it always terminates with `Ok(suffix)` or a clean `Err`,
//! never panicking, reading out of bounds, looping forever, or allocating
//! unboundedly — and that the bounded forward scan stays within its bound
//! (`scan_bound`). This is the executed proof of **D11** (bounded recovery
//! parsing for *any* input bytes).
//!
//! ## Primary surface: the real public `Wal::open`
//!
//! The directory-level mode is primary by design. The generator emits a *set* of
//! `*.wal` files with fuzzer-controlled filenames and `base_lsn`s — out-of-order,
//! duplicate, gapped, `base_lsn = 0`, malformed filenames — some with valid
//! headers + dense record bodies, some pure garbage. It then drives the real
//! `Wal::open`, so the whole production recovery state machine is in the blast
//! radius: filename parse → discovery → sort → header validation → the §8.4
//! incomplete-highest discard → cross-segment continuity → `recover_segment`.
//! The juicy D11/D2/contiguity bugs (empty-active, gap detection, duplicate /
//! out-of-order bases) live there, not in single-segment decoding. The
//! bounded-scan probe is reset before and asserted after the **production**
//! `open` call, so it measures production, not a harness copy.
//!
//! ## Kickoff Q2 (C14): a salvage request
//!
//! In three inputs of four with a non-zero `salvage_sel` the `open` carries a
//! [`Salvage`] request: with arbitrary coordinates, or with the coordinates of
//! the `TornMidLog` a first `open` of a **copy** of the directory returned.
//! That reference `open` passes no request and the effective floor (the larger
//! of the option's and the request's, which applies to every outcome). Then:
//!
//! - **G3.** Unless the reference result is `TornMidLog` at exactly the
//!   request's coordinates, the result with the request equals the reference
//!   result (error or report, replay, and the directory's files).
//! - At the diagnosed coordinates the outcome is `Ok` with
//!   `TailState::Salvaged` (evidence file equal to the old tail, every other
//!   file untouched, the reopen `Clean` with the same `durable_lsn`),
//!   `SalvageRefused` or `BelowAcknowledgedFloor`.
//! - **A refusal leaves no trace**: after `SalvageRefused` or
//!   `BelowAcknowledgedFloor` every file is byte-identical.
//! - The coverage scan's budget probe never exceeds `SALVAGE_BUDGET + 1`.
//!
//! ## Secondary: direct `recover_segment` probe
//!
//! Each `*.wal` file is then also driven through `recover_segment` in isolation
//! via the `fuzzing` module, which asserts the bounded-scan probe directly. The
//! re-exported helpers exist for this secondary mode only — the thing under test
//! is always the public `open` above.

#![no_main]

use std::fs;

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use open_wal::{Lsn, RecoveryReport, Salvage, TailState, Wal, WalConfig, WalError};

/// A handful of small segment sizes that force rolls / commit-time splits during
/// any future write, and keep recovery cheap to fuzz. Each leaves `>= 165` bytes
/// of `max_record_size` headroom (`segment_size - 91`), so a valid config always
/// exists.
const SEG_SIZES: [u64; 5] = [256, 512, 1024, 4096, 65536];

/// The fuzzer-decoded recovery scenario: a config selector plus a set of files to
/// materialize in the WAL directory.
#[derive(Arbitrary, Debug)]
struct Scenario {
    /// Selects the segment size from [`SEG_SIZES`].
    seg_sel: u8,
    /// Reduced (mod the valid range) to a `max_record_size` satisfying §5.3.
    max_sel: u32,
    /// Kickoff Q1-9: `floor` is passed to `open` as the acknowledged floor only
    /// when `floor_sel % 4 == 0`; otherwise the open has no floor (the common
    /// case, so the no-floor path keeps most of the coverage).
    floor_sel: u8,
    floor: u64,
    /// The files dropped into the directory before `Wal::open` runs.
    files: Vec<SegFile>,
    /// Whether to also run the secondary single-file `recover_segment` probe.
    probe_direct: bool,
    /// Kickoff Q2 (C14). `% 4 == 0`: no request (every input of the older
    /// corpus). `1`: a request with the arbitrary coordinates below. `2`, `3`:
    /// the coordinates of the `TornMidLog` a reference `open` of a copy of the
    /// directory returned (the arbitrary ones if it returned anything else).
    salvage_sel: u8,
    salvage_segment: u64,
    salvage_offset: u64,
    /// The request's floor is `salvage_floor` when `salvage_floor_sel % 4 == 0`,
    /// otherwise 0.
    salvage_floor_sel: u8,
    salvage_floor: u64,
}

/// One file to write into the WAL directory.
#[derive(Arbitrary, Debug)]
struct SegFile {
    name: Name,
    body: Body,
}

/// The file's name — a well-formed segment name for a chosen base, or arbitrary.
#[derive(Arbitrary, Debug)]
enum Name {
    /// A `{base:020}.wal` name (the production format) for this base.
    Wal(u64),
    /// An arbitrary name — may or may not parse as a segment name (the filename
    /// parser is itself an input surface).
    Raw(String),
}

/// The file's contents.
#[derive(Arbitrary, Debug)]
enum Body {
    /// Pure arbitrary bytes — the raw D11 surface (garbage header included).
    Raw(Vec<u8>),
    /// A valid header for `base` followed by a sequence of records (each
    /// optionally corrupted) and arbitrary trailing bytes. Exercises the real
    /// recovery state machine: dense runs, torn tails, mid-log corruption,
    /// sealed-vs-active classification, cross-segment continuity.
    Structured {
        base: u64,
        recs: Vec<Rec>,
        trailing: Vec<u8>,
    },
}

/// One record to encode into a structured body.
#[derive(Arbitrary, Debug)]
struct Rec {
    lsn: u64,
    payload: Vec<u8>,
    /// If set, flip a byte so the record is invalid (a candidate torn/corrupt
    /// boundary for the classifier).
    corrupt: bool,
}

/// Turn a (possibly arbitrary) name into a filesystem-safe single path component,
/// or `None` to skip it. Keeps `/`, NUL, `.`/`..` and over-long names out.
fn safe_name(name: &Name) -> Option<String> {
    match name {
        Name::Wal(base) => Some(format!("{base:020}.wal")),
        Name::Raw(s) => {
            if s.is_empty() || s.len() > 64 || s == "." || s == ".." {
                return None;
            }
            if s.bytes().any(|b| b == b'/' || b == 0) {
                return None;
            }
            Some(s.clone())
        }
    }
}

/// Build the on-disk bytes for a body under `cfg` (payloads clamped to
/// `max_record_size` so structured records are genuinely valid).
fn body_bytes(body: &Body, max_record_size: u32) -> Vec<u8> {
    match body {
        Body::Raw(bytes) => bytes.clone(),
        Body::Structured {
            base,
            recs,
            trailing,
        } => {
            let mut buf = open_wal::fuzzing::segment_header_bytes(*base);
            for r in recs {
                let clamp = (max_record_size as usize).min(r.payload.len());
                let start = buf.len();
                // Kickoff Q2: the record's `batch_index` (§5.3) follows its
                // first payload byte: 0 ("not recorded", also for an empty
                // payload) or 1..=4, so that the coverage scan of a salvage
                // meets records with and without a usable index.
                let index = r.payload[..clamp].first().map_or(0, |b| u16::from(b % 5));
                let framed = open_wal::fuzzing::encode_record_indexed_into(
                    &mut buf,
                    r.lsn,
                    index,
                    &r.payload[..clamp],
                );
                if r.corrupt && framed > 0 {
                    // Flip the CRC field of the just-written record ⇒ invalid.
                    buf[start] ^= 0xFF;
                }
            }
            buf.extend_from_slice(trailing);
            buf
        }
    }
}

/// Name → content of every file in `dir` (the fuzzer only ever writes files).
fn snapshot(dir: &std::path::Path) -> std::collections::BTreeMap<std::ffi::OsString, Vec<u8>> {
    let mut out = std::collections::BTreeMap::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            if let Ok(bytes) = fs::read(entry.path()) {
                out.insert(entry.file_name(), bytes);
            }
        }
    }
    out
}

/// The bounded forward-scan probe of the `open` that has just run.
fn assert_scan_bound(cfg: WalConfig) {
    let peak = open_wal::fuzzing::scan_probe_peak();
    assert!(
        peak <= open_wal::fuzzing::scan_bound(cfg.max_record_size),
        "Wal::open forward scan exceeded its bound: peak {peak} > {} (max_record_size {})",
        open_wal::fuzzing::scan_bound(cfg.max_record_size),
        cfg.max_record_size,
    );
}

/// The result of an `open` as a comparable value: the report, or the error's
/// `Debug` form (no error of `open` carries a path).
fn outcome_of(res: &Result<(Wal, RecoveryReport), WalError>) -> String {
    match res {
        Ok((_, report)) => format!("Ok({report:?})"),
        Err(e) => format!("Err({e:?})"),
    }
}

/// The whole replay of a handle (capped, as the read-path exercise below).
fn replay_of(wal: &Wal) -> Vec<(u64, Vec<u8>)> {
    let mut out = Vec::new();
    if let Ok(mut reader) = wal.reader_from(Lsn(0)) {
        while let Some(Ok((lsn, payload))) = reader.next() {
            out.push((lsn.0, payload.to_vec()));
            if out.len() > 100_000 {
                break;
            }
        }
    }
    out
}

fuzz_target!(|scenario: Scenario| {
    let seg = SEG_SIZES[(scenario.seg_sel as usize) % SEG_SIZES.len()];
    // Valid `max_record_size`: §5.3 requires `max + 91 <= seg`, so the range is
    // `[0, seg - 91]`. `seg >= 256` ⇒ the upper bound is `>= 165`.
    let max_hdr = (seg - 91) as u32;
    let max_record_size = scenario.max_sel % (max_hdr + 1);
    let cfg = WalConfig {
        segment_size: seg,
        max_record_size,
    };

    let dir = match tempfile::tempdir() {
        Ok(d) => d,
        Err(_) => return,
    };

    // Materialize the fuzzer's files.
    for f in &scenario.files {
        let Some(name) = safe_name(&f.name) else {
            continue;
        };
        let bytes = body_bytes(&f.body, max_record_size);
        let _ = fs::write(dir.path().join(name), &bytes);
    }

    // ---- Primary: drive the real public recovery path, instrumented. ----
    // Kickoff Q1-9: a fuzzer-chosen acknowledged floor (zero = none, in most
    // inputs). With a floor, snapshot the directory first: a refused open must
    // leave every file as it was.
    let option_floor = if scenario.floor_sel % 4 == 0 {
        scenario.floor
    } else {
        0
    };
    // Kickoff Q2 (C14): a fuzzer-chosen salvage request.
    let with_request = scenario.salvage_sel % 4 != 0;
    let request_floor = if with_request && scenario.salvage_floor_sel % 4 == 0 {
        scenario.salvage_floor
    } else {
        0
    };
    // The effective floor of this open: the larger of the two (it applies to
    // every outcome, also when the request has no effect).
    let floor = option_floor.max(request_floor);

    // The reference: the same files in a second directory, opened with the
    // effective floor and no request.
    let reference = with_request.then(|| {
        let copy = tempfile::tempdir().expect("tempdir for the reference copy");
        for (name, bytes) in snapshot(dir.path()) {
            fs::write(copy.path().join(name), bytes).expect("copy a file");
        }
        open_wal::fuzzing::scan_probe_reset();
        let res = Wal::options()
            .acknowledged_floor(Lsn(floor))
            .open(copy.path(), cfg);
        assert_scan_bound(cfg);
        let outcome = outcome_of(&res);
        (copy, res, outcome)
    });
    let request = reference.as_ref().map(|(_, res, _)| {
        let diagnosed = match res {
            Err(WalError::TornMidLog { segment, offset }) if scenario.salvage_sel % 4 >= 2 => {
                Some((*segment, *offset))
            }
            _ => None,
        };
        let (segment, offset) =
            diagnosed.unwrap_or((Lsn(scenario.salvage_segment), scenario.salvage_offset));
        Salvage {
            segment,
            offset,
            acknowledged_floor: Lsn(request_floor),
        }
    });

    let before = (floor != 0 || with_request).then(|| snapshot(dir.path()));
    open_wal::fuzzing::scan_probe_reset();
    open_wal::fuzzing::salvage_probe_reset();
    let mut options = Wal::options().acknowledged_floor(Lsn(option_floor));
    if let Some(request) = request {
        options = options.salvage(request);
    }
    let res = options.open(dir.path(), cfg);
    assert_scan_bound(cfg);
    let units = open_wal::fuzzing::salvage_probe_peak();
    assert!(
        units <= open_wal::fuzzing::SALVAGE_BUDGET + 1,
        "coverage scan charged {units} units, budget {}",
        open_wal::fuzzing::SALVAGE_BUDGET
    );
    assert!(
        with_request || units == 0,
        "G1: an open without a request ran the coverage scan"
    );

    // A refused open wrote nothing: every file is byte-identical. The one
    // thing it may have added is an (empty) `LOCK`.
    let assert_no_trace = |what: &str| {
        let before = before.as_ref().expect("snapshot taken whenever a floor or a request is set");
        let mut after = snapshot(dir.path());
        if !before.contains_key(std::ffi::OsStr::new("LOCK")) {
            if let Some(lock) = after.remove(std::ffi::OsStr::new("LOCK")) {
                assert!(lock.is_empty(), "a refused open wrote into LOCK");
            }
        }
        assert!(
            *before == after,
            "{what} changed the directory: before {:?}, after {:?}",
            before.keys().collect::<Vec<_>>(),
            after.keys().collect::<Vec<_>>(),
        );
    };

    match &res {
        Ok((_, report)) => assert!(
            report.durable_lsn >= Lsn(floor),
            "G-floor: open returned Ok with durable_lsn {:?} below the acknowledged floor {floor}",
            report.durable_lsn
        ),
        Err(WalError::BelowAcknowledgedFloor {
            floor: f,
            recovered,
            ..
        }) => {
            assert!(floor != 0, "BelowAcknowledgedFloor without a floor");
            assert!(
                *f == Lsn(floor) && *recovered < Lsn(floor),
                "BelowAcknowledgedFloor {{ floor: {f:?}, recovered: {recovered:?} }} for floor {floor}"
            );
            assert_no_trace("a refused open (floor)");
        }
        Err(WalError::SalvageRefused { .. }) => {
            assert!(with_request, "G1: SalvageRefused without a request");
            assert_no_trace("a refused salvage");
        }
        Err(_) => {}
    }

    // ---- Kickoff Q2 (C14): the request against the reference ----
    if let (Some(request), Some((copy, ref_res, ref_outcome))) = (request, reference.as_ref()) {
        let at_diagnosis = matches!(
            ref_res,
            Err(WalError::TornMidLog { segment, offset })
                if *segment == request.segment && *offset == request.offset
        );
        if at_diagnosis {
            let before = before.as_ref().expect("snapshot taken with a request");
            match &res {
                Ok((_, report)) => {
                    let TailState::Salvaged {
                        segment_base,
                        offset,
                        first_dropped,
                        evidence_seq,
                        ..
                    } = report.tail_state
                    else {
                        panic!(
                            "G8: Ok at the diagnosed coordinates must report Salvaged, got {:?}",
                            report.tail_state
                        );
                    };
                    assert_eq!((segment_base, offset), (request.segment, request.offset), "G8");
                    assert_eq!(
                        first_dropped.0,
                        report.durable_lsn.0.wrapping_add(1),
                        "G8: first_dropped must be durable_lsn + 1"
                    );
                    // G6: the evidence file is the active segment's old tail.
                    let seg_name = format!("{:020}.wal", request.segment.0);
                    let ev_name =
                        format!("{seg_name}.salvaged.{:020}.{evidence_seq}", request.offset);
                    let after = snapshot(dir.path());
                    let old = &before[std::ffi::OsStr::new(&seg_name)];
                    let tail_end = (old.len() as u64).min(seg) as usize;
                    let tail = &old[(request.offset as usize).min(tail_end)..tail_end];
                    assert!(
                        !before.contains_key(std::ffi::OsStr::new(&ev_name)),
                        "the evidence file {ev_name} replaced an existing file"
                    );
                    assert!(
                        after.get(std::ffi::OsStr::new(&ev_name)).map(Vec::as_slice) == Some(tail),
                        "G6: evidence file {ev_name} missing or not the pre-salvage tail"
                    );
                    // G5 / D12: every other file is untouched (the incomplete
                    // highest file may have been set aside by rename, §8.4).
                    for (name, bytes) in before {
                        if name == std::ffi::OsStr::new(&seg_name)
                            || name.to_str() == Some(&format!("{seg_name}.salvaging"))
                        {
                            continue;
                        }
                        let mut aside = name.clone();
                        aside.push(".discarded");
                        assert!(
                            after.get(name) == Some(bytes)
                                || (!after.contains_key(name) && after.get(&aside) == Some(bytes)),
                            "G5/D12: a salvage changed the file {name:?}"
                        );
                    }
                    let now = &after[std::ffi::OsStr::new(&seg_name)];
                    let x = request.offset as usize;
                    assert!(now[..x] == old[..x], "G5: [0, X) of the active segment changed");
                    // A fuzzer-written file can be longer than `segment_size`: the
                    // cut zeroes `[X, segment_size)` and leaves what lies beyond it
                    // (outside the segment) as it was.
                    let end = (now.len() as u64).min(seg) as usize;
                    assert!(now[x..end].iter().all(|&b| b == 0), "G7: [X, segment_size) not zero");
                    assert!(
                        now.len() >= old.len() && now[end..] == old[end.min(old.len())..],
                        "bytes beyond segment_size changed"
                    );
                }
                Err(WalError::SalvageRefused { segment, offset, .. }) => {
                    assert_eq!((*segment, *offset), (request.segment, request.offset));
                }
                Err(WalError::BelowAcknowledgedFloor { tail_state, .. }) => assert!(
                    matches!(tail_state, TailState::Salvaged { .. }),
                    "BelowAcknowledgedFloor at the diagnosed coordinates must carry the                      Salvaged report (the scan accepted), got {tail_state:?}"
                ),
                Err(other) => panic!(
                    "a request at the diagnosed TornMidLog returned {other:?} (expected Ok,                      SalvageRefused or BelowAcknowledgedFloor)"
                ),
            }
        } else {
            // G3: the request has no effect.
            let outcome = outcome_of(&res);
            assert_eq!(
                outcome, *ref_outcome,
                "G3: a request at ({:?}, {}) that names no diagnosed TornMidLog changed the                  result of open",
                request.segment, request.offset
            );
            // The same files, with the same content where they existed before
            // (a file `open` created carries a timestamp: names only).
            let before = before.as_ref().expect("snapshot taken with a request");
            let (a, b) = (snapshot(dir.path()), snapshot(copy.path()));
            assert!(
                a.keys().eq(b.keys()),
                "G3: the request changed which files open left: {:?} vs {:?}",
                a.keys().collect::<Vec<_>>(),
                b.keys().collect::<Vec<_>>()
            );
            for (name, bytes) in &a {
                // An incomplete create that this open set aside (§8.4) and
                // replaced by a cold start is a NEW file under an old name: its
                // header carries a timestamp, so it is compared by name only,
                // and the set-aside copy is compared in its place.
                let mut aside = name.clone();
                aside.push(".discarded");
                let recreated = a.contains_key(&aside) && !before.contains_key(&aside);
                if before.contains_key(name) && name != std::ffi::OsStr::new("LOCK") && !recreated {
                    assert!(b[name] == *bytes, "G3: the request changed the bytes of {name:?}");
                }
            }
            if let (Ok((wal, _)), Ok((ref_wal, _))) = (&res, ref_res) {
                assert!(replay_of(wal) == replay_of(ref_wal), "G3: the request changed the replay");
            }
        }
    }

    // On success with a cut: the reopen is clean with the same durable_lsn (G9).
    let res = match res {
        Ok((wal, report)) if matches!(report.tail_state, TailState::Salvaged { .. }) => {
            assert!(with_request, "G1: Salvaged without a request");
            drop(wal);
            let (wal2, report2) = Wal::open(dir.path(), cfg).expect("G9: reopen after a salvage");
            assert_eq!(report2.durable_lsn, report.durable_lsn, "G9: durable_lsn changed");
            assert_eq!(report2.oldest_lsn, report.oldest_lsn, "G9: oldest_lsn changed");
            assert_eq!(report2.tail_state, TailState::Clean, "G9: reopen not Clean");
            Ok((wal2, report2))
        }
        other => other,
    };
    drop(reference);

    if let Ok((wal, _report)) = res {
        // Exercise the read path too: replay the recovered suffix. A gap / clean
        // end is fine; only a panic / OOB is a bug. The dense surviving suffix is
        // finite, but cap defensively so a hypothetical loop is caught as a
        // timeout, not an OOM.
        if let Ok(mut reader) = wal.reader_from(Lsn(0)) {
            let mut seen = 0u64;
            while let Some(item) = reader.next() {
                if item.is_err() {
                    break;
                }
                seen += 1;
                if seen > 10_000_000 {
                    break;
                }
            }
        }
    }

    // ---- Secondary: direct single-file `recover_segment` probe. ----
    if scenario.probe_direct {
        let Ok(entries) = fs::read_dir(dir.path()) else {
            return;
        };
        let mut wal_files: Vec<(u64, std::path::PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Some(digits) = name.strip_suffix(".wal") {
                if digits.len() == 20 {
                    if let Ok(base) = digits.parse::<u64>() {
                        wal_files.push((base, entry.path()));
                    }
                }
            }
        }
        wal_files.sort_unstable();
        let last = wal_files.len().saturating_sub(1);
        for (i, (base, path)) in wal_files.iter().enumerate() {
            // Read-write: on a clean end of the active segment recovery zeroes
            // the tail (§8.2.1), which a read-only descriptor would refuse with
            // `Io`, hiding that whole path from this probe.
            if let Ok(file) = fs::OpenOptions::new().read(true).write(true).open(path) {
                // Asserts the bounded-scan probe internally; both Ok and a clean
                // Err are acceptable (D11).
                let _ = open_wal::fuzzing::recover_segment_probe(
                    &file,
                    *base,
                    i == last,
                    cfg.segment_size,
                    cfg.max_record_size,
                );
            }
        }
    }
});