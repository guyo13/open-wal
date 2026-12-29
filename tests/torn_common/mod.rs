//! Shared by `tests/torn_fabricated.rs` (per-PR, no FUSE) and
//! `tests/lazyfs_torn.rs` (LazyFS `torn-op` / `torn-seq`): kickoff M, audit
//! findings F2 / F3 / F4 (`docs/research/crash_consistency_audit.md`).
//!
//! Three things live here, and none of them calls production parse code:
//!
//! 1. A record **encoder** and an independent **dump analyzer** that re-derive
//!    the on-disk format from spec §5.2 / §5.3 (only the `crc32c` primitive is
//!    shared with the crate). The analyzer says, for a raw segment image, where
//!    the dense valid run ends (`x`), what sits at `x` (an all-zero header or an
//!    invalid one), and where the first CRC-valid *stale* record lies beyond
//!    `x`, relative to the §8.2 step 5 scan bound. That is the anti-vacuity
//!    check of kickoff M1: the intended state is asserted from the bytes
//!    **before** recovery runs.
//! 2. The payload scheme: `payload(generation, lsn, len)`. Generation 0 is the
//!    timeline before the crash, generation 1 the timeline after it.
//! 3. [`verify_m4`], the assertions of kickoff M4 (as amended by the round-1
//!    review of PR #68: an all-zero-tail assertion from the image, and a second
//!    pass that never reopens), returning an [`Outcome`] instead of panicking
//!    so that each caller applies its own treatment (a manifest verdict on
//!    LazyFS, a tagged `should_panic` in the fabricated tests).

#![allow(dead_code)]

use std::path::Path;

use open_wal::{Lsn, TailState, Wal, WalConfig};

pub const SEG_HEADER: u64 = 64;
pub const REC_HEADER: usize = 20;

/// Framed size of a record with a `payload_len`-byte payload (§5.3).
pub fn framed(payload_len: usize) -> u64 {
    ((REC_HEADER as u64 + payload_len as u64) + 7) & !7
}

/// The forward-scan bound of §8.2 step 5, restated from the spec text.
pub fn scan_bound(max_record_size: u32) -> u64 {
    u64::from(max_record_size) + 28
}

/// Payload of record `lsn` in timeline `generation`: the LSN, the generation,
/// then a fill byte that differs between generations. Never all-zero.
pub fn payload(generation: u8, lsn: u64, len: usize) -> Vec<u8> {
    let fill = if generation == 0 { 0xA1 } else { 0xE1 } ^ ((lsn % 13) as u8);
    let mut p = vec![fill; len];
    let head = lsn.to_le_bytes();
    let n = len.min(8);
    p[..n].copy_from_slice(&head[..n]);
    if len > 8 {
        p[8] = generation + 1;
    }
    p
}

/// Encode one record as the spec lays it out (§5.3). Independent of
/// `open_wal::record`; the tests check it against bytes a real `Wal` wrote.
///
/// `batch_index` is the `u16` at record offset 18 (§5.3, v7.3): `0` for "not
/// recorded" (a record planted by hand whose index does not matter), otherwise
/// the record's 1-based position in its commit batch, saturated at 65535
/// ([`batch_index_of`]).
pub fn encode(lsn: u64, batch_index: u16, payload: &[u8]) -> Vec<u8> {
    let framed = framed(payload.len()) as usize;
    let mut b = vec![0u8; framed];
    b[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    b[8..16].copy_from_slice(&lsn.to_le_bytes());
    b[16] = 1;
    b[18..20].copy_from_slice(&batch_index.to_le_bytes());
    b[REC_HEADER..REC_HEADER + payload.len()].copy_from_slice(payload);
    let crc = crc32c::crc32c(&b[4..]);
    b[0..4].copy_from_slice(&crc.to_le_bytes());
    b
}

/// The `batch_index` (§5.3) a writer gives record `lsn`, restated from the
/// spec: its 1-based position in its commit batch, saturated at 65535.
/// `batch_starts` is the batch layout: the first LSN appended after each
/// `open` or successful non-empty `commit`, in any order. The batch of `lsn`
/// starts at the greatest of them that is `<= lsn`; a split across segments
/// does not start a batch.
pub fn batch_index_of(lsn: u64, batch_starts: &[u64]) -> u16 {
    let first = batch_starts
        .iter()
        .copied()
        .filter(|&s| s <= lsn)
        .max()
        .unwrap_or_else(|| panic!("no batch of the layout {batch_starts:?} holds LSN {lsn}"));
    (lsn - first + 1).min(65535) as u16
}

/// The framed bytes of generation-0 records `from..=to`, back to back, with
/// the batch indexes of the layout `batch_starts` (see [`batch_index_of`]).
pub fn encode_run(from: u64, to: u64, payload_len: usize, batch_starts: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    for lsn in from..=to {
        out.extend_from_slice(&encode(
            lsn,
            batch_index_of(lsn, batch_starts),
            &payload(0, lsn, payload_len),
        ));
    }
    out
}

// --- dump analyzer -----------------------------------------------------------

enum Slot {
    /// All-zero 20-byte header (the end-of-records sentinel, §8.2 step 1), or
    /// fewer than 20 bytes left in the segment.
    Zero,
    Valid {
        lsn: u64,
        framed: u64,
    },
    Invalid,
}

fn slot(img: &[u8], off: u64, max_record_size: u32) -> Slot {
    let off = off as usize;
    if img.len() < off + REC_HEADER {
        return Slot::Zero;
    }
    let h = &img[off..off + REC_HEADER];
    if h.iter().all(|&b| b == 0) {
        return Slot::Zero;
    }
    let len = u32::from_le_bytes(h[4..8].try_into().unwrap());
    if len > max_record_size || h[16] != 1 {
        return Slot::Invalid;
    }
    let fr = framed(len as usize) as usize;
    if off + fr > img.len() {
        return Slot::Invalid;
    }
    let stored = u32::from_le_bytes(h[0..4].try_into().unwrap());
    if crc32c::crc32c(&img[off + 4..off + fr]) != stored {
        return Slot::Invalid;
    }
    Slot::Valid {
        lsn: u64::from_le_bytes(h[8..16].try_into().unwrap()),
        framed: fr as u64,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AtX {
    /// An all-zero record header: recovery reads this as the end of records.
    ZeroHeader,
    /// Non-zero bytes that are not the expected record: a torn record.
    Torn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stale {
    pub offset: u64,
    pub lsn: u64,
    /// Number of CRC-valid records chained from `offset`.
    pub chain: u64,
    /// `offset - (x + 8)`: what the forward scan would have to cover.
    pub distance: u64,
    pub within_scan_bound: bool,
}

/// What a segment image holds beyond its dense valid run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Zero header at `x`, no CRC-valid record anywhere after it.
    CleanNoStale,
    /// Torn record at `x`, no CRC-valid record anywhere after it.
    TornTail,
    /// **F2's state:** zero header at `x`, CRC-valid stale records after it.
    F2,
    /// **F3's state:** torn record at `x`, and a CRC-valid record with
    /// `lsn >= expected` inside the scan bound.
    F3,
    /// Torn record at `x`, CRC-valid stale records only beyond the scan bound:
    /// a correct truncation.
    LongHole,
}

#[derive(Debug, Clone)]
pub struct Dump {
    /// Last LSN of the dense valid run from offset 64 (0 if none).
    pub run_last: u64,
    /// Offset just past the run: where recovery's scan stops.
    pub x: u64,
    pub at_x: AtX,
    /// First CRC-valid record at an 8-aligned offset `> x` whose LSN is
    /// `>= run_last + 1` (the forward scan's own condition).
    pub stale: Option<Stale>,
    pub state: State,
    /// Non-zero byte ranges `[start, end)`, gaps shorter than 64 bytes merged.
    pub nonzero: Vec<(u64, u64)>,
}

impl Dump {
    pub fn describe(&self) -> String {
        let at = match self.at_x {
            AtX::ZeroHeader => "zero-header",
            AtX::Torn => "torn-record",
        };
        let stale = match self.stale {
            None => "no-stale-record".to_string(),
            Some(s) => format!(
                "first-stale@{}(lsn {},chain {},distance {} {} scan-bound)",
                s.offset,
                s.lsn,
                s.chain,
                s.distance,
                if s.within_scan_bound {
                    "within"
                } else {
                    "beyond"
                }
            ),
        };
        format!(
            "{:?}[run=1..={} x={} {at} {stale}]",
            self.state, self.run_last, self.x
        )
    }

    pub fn nonzero_text(&self) -> String {
        self.nonzero
            .iter()
            .map(|(a, b)| format!("[{a},{b})"))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// Analyze a raw image of the segment based at LSN 1. Also checks that every
/// record of the valid run carries its generation-0 payload when
/// `payload_len` is given (nothing acknowledged was altered on disk).
pub fn analyze(
    img: &[u8],
    max_record_size: u32,
    payload_len: Option<usize>,
) -> Result<Dump, String> {
    if img.len() < SEG_HEADER as usize || &img[0..8] != b"WAL\0SEG1" {
        return Err("segment header missing or damaged".into());
    }
    let mut x = SEG_HEADER;
    let mut expected = 1u64;
    let at_x;
    loop {
        match slot(img, x, max_record_size) {
            Slot::Valid { lsn, framed } if lsn == expected => {
                if let Some(len) = payload_len {
                    // `slot` checked that `framed` bytes fit in the image; only
                    // when the frame has the expected size is the payload slice
                    // known to be inside it.
                    let start = x as usize + REC_HEADER;
                    if framed != self::framed(len)
                        || img[start..start + len] != payload(0, lsn, len)[..]
                    {
                        return Err(format!(
                            "record {lsn} at offset {x} is CRC-valid but is not the generation-0 record"
                        ));
                    }
                }
                x += framed;
                expected += 1;
            }
            Slot::Zero => {
                at_x = AtX::ZeroHeader;
                break;
            }
            _ => {
                at_x = AtX::Torn;
                break;
            }
        }
    }
    let run_last = expected - 1;

    let mut stale = None;
    let mut p = x + 8;
    while (p as usize) + REC_HEADER <= img.len() {
        if let Slot::Valid { lsn, framed } = slot(img, p, max_record_size) {
            if lsn >= expected {
                let mut chain = 1;
                let (mut q, mut want) = (p + framed, lsn + 1);
                while let Slot::Valid { lsn: l, framed: f } = slot(img, q, max_record_size) {
                    if l != want {
                        break;
                    }
                    chain += 1;
                    q += f;
                    want += 1;
                }
                let distance = p - (x + 8);
                stale = Some(Stale {
                    offset: p,
                    lsn,
                    chain,
                    distance,
                    within_scan_bound: distance <= scan_bound(max_record_size),
                });
                break;
            }
        }
        p += 8;
    }

    let state = match (at_x, stale) {
        (AtX::ZeroHeader, None) => State::CleanNoStale,
        (AtX::ZeroHeader, Some(_)) => State::F2,
        (AtX::Torn, None) => State::TornTail,
        (AtX::Torn, Some(s)) if s.within_scan_bound => State::F3,
        (AtX::Torn, Some(_)) => State::LongHole,
    };

    let mut nonzero: Vec<(u64, u64)> = Vec::new();
    let mut i = 0usize;
    while i < img.len() {
        if img[i] == 0 {
            i += 1;
            continue;
        }
        let start = i;
        while i < img.len() && img[i] != 0 {
            i += 1;
        }
        match nonzero.last_mut() {
            Some(last) if (start as u64) - last.1 < 64 => last.1 = i as u64,
            _ => nonzero.push((start as u64, i as u64)),
        }
    }

    Ok(Dump {
        run_last,
        x,
        at_x,
        stale,
        state,
        nonzero,
    })
}

// --- kickoff M4: the assertions ----------------------------------------------

/// What the workload did before the crash, and where its torn batch ended.
#[derive(Debug, Clone, Copy)]
pub struct Plan {
    pub cfg: WalConfig,
    pub payload_len: usize,
    /// Last LSN whose `commit` returned `Ok` (the ledger's last ack).
    pub acked: u64,
    /// Last LSN the workload appended (the end of the torn batch).
    pub appended: u64,
}

impl Plan {
    /// Offset just past record `lsn` (one segment based at 1, uniform frames).
    pub fn offset_after(&self, lsn: u64) -> u64 {
        SEG_HEADER + lsn * framed(self.payload_len)
    }
}

#[derive(Debug)]
pub enum Outcome {
    /// The recovering `open` failed. D9 for every case except the F3
    /// characterization, where it is the observed result.
    OpenErr(String),
    /// An M4 assertion failed and it is **not** the audit-F2 signature below.
    Fail(String),
    /// Audit finding F2 (D10 / D6), and nothing else. One of:
    /// - after a recovering `open` that reported a **clean** tail, the active
    ///   segment still holds non-zero bytes beyond the write offset;
    /// - after `commit` returned `Ok(n)`, the reader surfaced a record above
    ///   `n` whose bytes are **the old timeline's record** for that LSN;
    /// - a reopen reported a `durable_lsn` above the last commit.
    F2 { at_lsn: u64, detail: String },
    /// All assertions hold, in both passes.
    Pass { new_commits: u64 },
}

#[derive(Debug)]
pub struct Verified {
    /// `durable_lsn` and tail state of the recovering `open`, if it succeeded.
    pub recovered: Option<(u64, TailState)>,
    pub outcome: Outcome,
}

/// Why a replay stopped short of "dense and byte-identical".
#[derive(Debug)]
enum ReplayErr {
    /// The reader returned `Some(Err(_))`, or could not be created.
    Reader(String),
    /// A record came out under an LSN other than the next one.
    NotDense { got: u64, expected: u64 },
    /// Record `lsn` does not carry the bytes appended under that LSN.
    /// `other_timeline`: it carries, byte for byte, the *other* generation's
    /// payload for that LSN.
    WrongBytes { lsn: u64, other_timeline: bool },
}

impl ReplayErr {
    fn text(&self) -> String {
        match self {
            ReplayErr::Reader(e) => format!("reader error: {e}"),
            ReplayErr::NotDense { got, expected } => {
                format!("replay not dense: got {got}, expected {expected} (D2)")
            }
            ReplayErr::WrongBytes {
                lsn,
                other_timeline: true,
            } => format!("record {lsn} is the other timeline's record (D6)"),
            ReplayErr::WrongBytes { lsn, .. } => {
                format!("record {lsn} is not what was appended under that LSN (D6)")
            }
        }
    }
}

/// Replay from 0. `Ok(last)` if the stream is dense from 1 and every record is
/// byte-identical to what was appended under its LSN: generation 0 up to
/// `old_upto`, generation 1 above it.
fn replay(wal: &Wal, plan: &Plan, old_upto: u64) -> Result<u64, ReplayErr> {
    let mut r = wal
        .reader_from(Lsn(0))
        .map_err(|e| ReplayErr::Reader(format!("reader_from(0): {e:?}")))?;
    let mut expected = 1u64;
    while let Some(item) = r.next() {
        let (lsn, bytes) =
            item.map_err(|e| ReplayErr::Reader(format!("at record {expected}: {e:?}")))?;
        if lsn != Lsn(expected) {
            return Err(ReplayErr::NotDense {
                got: lsn.0,
                expected,
            });
        }
        let generation = u8::from(expected > old_upto);
        if bytes != payload(generation, expected, plan.payload_len).as_slice() {
            return Err(ReplayErr::WrongBytes {
                lsn: expected,
                other_timeline: bytes
                    == payload(1 - generation, expected, plan.payload_len).as_slice(),
            });
        }
        expected += 1;
    }
    Ok(expected - 1)
}

/// First non-zero byte of the segment based at 1 at or after `from`, if any.
fn first_nonzero_from(dir: &Path, from: u64) -> Result<Option<u64>, String> {
    let img = std::fs::read(dir.join("00000000000000000001.wal"))
        .map_err(|e| format!("cannot read the segment image: {e}"))?;
    Ok(img
        .iter()
        .enumerate()
        .skip(from as usize)
        .find(|&(_, &b)| b != 0)
        .map(|(i, _)| i as u64))
}

enum Step4 {
    /// Wrote up to this LSN with nothing running ahead.
    Clean(u64),
    F2 {
        at_lsn: u64,
        detail: String,
    },
    Fail(String),
}

/// Kickoff M4 step 4 (and step 5) on an open handle: commit generation-1 records **one at
/// a time** until the write offset has passed the end of the torn batch. After
/// each commit the live `reader_from(0)` must end at the LSN just committed.
/// With `reopen_each`, the handle is then dropped and reopened and the reopen
/// must report exactly that `durable_lsn`; without, the handle stays open to
/// the end (so recovery never gets a second look at the tail) and there is one
/// reopen after the last commit.
fn step4(dir: &Path, plan: &Plan, mut wal: Wal, r0: u64, reopen_each: bool) -> Step4 {
    let pass = if reopen_each {
        "reopen-per-commit pass"
    } else {
        "no-reopen pass"
    };
    let end_of_torn_batch = plan.offset_after(plan.appended);
    let reopen = |lsn: u64| -> Result<(Wal, u64), String> {
        Wal::open(dir, plan.cfg)
            .map(|(w, rep)| (w, rep.durable_lsn.0))
            .map_err(|e| format!("{pass}: reopen after commit {lsn}: {e:?}"))
    };
    let mut lsn = r0;
    while plan.offset_after(lsn) <= end_of_torn_batch {
        lsn += 1;
        match wal.append(&payload(1, lsn, plan.payload_len)) {
            Ok(l) if l == Lsn(lsn) => {}
            other => return Step4::Fail(format!("{pass}: append of new record {lsn}: {other:?}")),
        }
        match wal.commit() {
            Ok(w) if w == Lsn(lsn) => {}
            other => return Step4::Fail(format!("{pass}: commit of new record {lsn}: {other:?}")),
        }
        match replay(&wal, plan, r0) {
            Ok(last) if last == lsn => {}
            Ok(last) => {
                return Step4::Fail(format!(
                    "{pass}: after commit {lsn} the live reader ends at {last}"
                ));
            }
            // Resurrection, and only this: the reader went past the LSN just
            // committed and what it surfaced there is the OLD timeline's record
            // for that LSN, byte for byte.
            Err(ReplayErr::WrongBytes {
                lsn: bad,
                other_timeline: true,
            }) if bad > lsn => {
                drop(wal);
                let reopened = match reopen(lsn) {
                    Ok((_, d)) => d.to_string(),
                    Err(e) => format!("Err({e})"),
                };
                return Step4::F2 {
                    at_lsn: lsn,
                    detail: format!(
                        "{pass}: commit returned Ok({lsn}); the live reader went on to record {bad}, which is the old timeline's record, never committed in this one; a reopen reports durable_lsn {reopened}"
                    ),
                };
            }
            // Anything else the reader does wrong is some other defect.
            Err(e) => return Step4::Fail(format!("{pass}: after commit {lsn}: {}", e.text())),
        }
        if reopen_each {
            drop(wal);
            let (w, d) = match reopen(lsn) {
                Ok(v) => v,
                Err(e) => return Step4::Fail(e),
            };
            wal = w;
            if d < lsn {
                return Step4::Fail(format!(
                    "{pass}: reopen after commit {lsn} reports durable_lsn {d} (D1)"
                ));
            }
            if d > lsn {
                return Step4::F2 {
                    at_lsn: lsn,
                    detail: format!(
                        "{pass}: commit returned Ok({lsn}); a reopen reports durable_lsn {d}"
                    ),
                };
            }
        }
    }
    let last = lsn;

    // The reopen(s) after the last commit, and step 5: a second reopen reports
    // the same state (D7).
    drop(wal);
    for round in 1..=2 {
        let (w, rep) = match Wal::open(dir, plan.cfg) {
            Ok(v) => v,
            Err(e) => return Step4::Fail(format!("{pass}: final reopen {round}: {e:?}")),
        };
        let d = rep.durable_lsn.0;
        if d > last {
            return Step4::F2 {
                at_lsn: last,
                detail: format!(
                    "{pass}: the last commit returned Ok({last}); a reopen reports durable_lsn {d}"
                ),
            };
        }
        if d < last || rep.tail_state != TailState::Clean {
            return Step4::Fail(format!(
                "{pass}: final reopen {round} reports durable_lsn {d} tail {:?}, expected {last} Clean (D1/D7)",
                rep.tail_state
            ));
        }
        match replay(&w, plan, r0) {
            Ok(l) if l == last => {}
            Ok(l) => {
                return Step4::Fail(format!(
                    "{pass}: final reopen {round}: replay ends at {l}, expected {last} (D7)"
                ));
            }
            Err(e) => {
                return Step4::Fail(format!("{pass}: final reopen {round}: {}", e.text()));
            }
        }
    }
    Step4::Clean(last)
}

/// Kickoff M4 on the directory as the crash left it, as amended by the
/// round-1 review of PR #68.
///
/// 1. `open` succeeds (D9).
/// 2. `acked <= durable_lsn <= appended` (D1, D3).
/// 3. Replay is dense, byte-identical and ends at `durable_lsn` (D2, D6).
/// 4. **From the image: `[write_offset, EOF)` is all zero after the
///    recovering `open`** (D4 / D10: nothing stale is left behind). Checked
///    once, before any further `open` can touch the tail. (Added by the review.)
/// 5. No resurrection (D10; the kickoff's step 4), in **two passes** from the
///    same crashed state: one reopens after every commit, one keeps the handle
///    open and reopens once at the end. The second pass exists because every
///    reopen re-runs recovery: a recovery that cleans only a window ahead of
///    the write offset would be given a fresh window before each commit and
///    would never be seen to fail.
/// 6. A second reopen reports the same state (D7; the kickoff's step 5), in
///    each pass.
///
/// `scratch` must not exist or be empty; it receives a copy of the crashed
/// log for the second pass, taken **before** the first `open`.
pub fn verify_m4(dir: &Path, scratch: &Path, plan: &Plan) -> Verified {
    let setup_fail = |m: String| Verified {
        recovered: None,
        outcome: Outcome::Fail(m),
    };
    // The second pass's copy of the crashed state (segment files only: `LOCK`
    // is recreated by `open`).
    if let Err(e) = std::fs::create_dir_all(scratch) {
        return setup_fail(format!("cannot create {}: {e}", scratch.display()));
    }
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) => return setup_fail(format!("cannot list {}: {e}", dir.display())),
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        if name.to_string_lossy().ends_with(".wal") {
            if let Err(e) = std::fs::copy(entry.path(), scratch.join(&name)) {
                return setup_fail(format!("cannot copy {name:?} for the second pass: {e}"));
            }
        }
    }

    // 1. open succeeds (D9).
    let (wal, report) = match Wal::open(dir, plan.cfg) {
        Ok(v) => v,
        Err(e) => {
            return Verified {
                recovered: None,
                outcome: Outcome::OpenErr(format!("{e:?}")),
            };
        }
    };
    let r0 = report.durable_lsn.0;
    let recovered = Some((r0, report.tail_state));
    let fail = |m: String| Verified {
        recovered,
        outcome: Outcome::Fail(m),
    };

    // 2. acked <= durable <= appended (D1, D3).
    if r0 < plan.acked {
        return fail(format!(
            "durable_lsn {r0} is below the last acknowledged LSN {} (D1/D3)",
            plan.acked
        ));
    }
    if r0 > plan.appended {
        return fail(format!(
            "durable_lsn {r0} is above the last appended LSN {}",
            plan.appended
        ));
    }

    // 3. Replay is dense, in order, byte-identical, and ends at durable_lsn.
    match replay(&wal, plan, r0) {
        Ok(last) if last == r0 => {}
        Ok(last) => {
            return fail(format!(
                "after recovery the reader ends at {last} but durable_lsn is {r0}"
            ));
        }
        Err(e) => return fail(format!("after recovery: {}", e.text())),
    }

    // 4. Nothing is left beyond the write offset.
    let write_offset = plan.offset_after(r0);
    let residue = match first_nonzero_from(dir, write_offset) {
        Ok(r) => r,
        Err(e) => return fail(e),
    };
    if let (Some(at), TailState::TruncatedAt { .. }) = (residue, report.tail_state) {
        // Not the F2 path: recovery saw the torn tail and did not zero to EOF.
        return fail(format!(
            "recovery reported {:?} but [{write_offset}, EOF) is not all zero: first non-zero byte at {at} (D4/D10, §8.2.1)",
            report.tail_state
        ));
    }
    let residue_note = residue.map(|at| {
        format!(
            "the recovering open reported durable_lsn {r0} with a Clean tail and left non-zero bytes beyond the write offset {write_offset} (first at {at})"
        )
    });

    // 5 + 6, pass A: reopen after every commit.
    let pass_a = step4(dir, plan, wal, r0, true);

    // 5 + 6, pass B: the same crashed state, no reopen until the end.
    let pass_b = match Wal::open(scratch, plan.cfg) {
        Err(e) => Step4::Fail(format!("no-reopen pass: open of the copy failed: {e:?}")),
        Ok((w, rep)) if (rep.durable_lsn.0, rep.tail_state) != (r0, report.tail_state) => {
            drop(w);
            Step4::Fail(format!(
                "no-reopen pass: the copy recovered to durable_lsn {} tail {:?}, the original to {r0} {:?} (D7)",
                rep.durable_lsn.0, rep.tail_state, report.tail_state
            ))
        }
        Ok((w, _)) => step4(scratch, plan, w, r0, false),
    };

    // A failure that is not F2 wins: it must never hide behind the F2 tag.
    let mut f2: Vec<(u64, String)> = Vec::new();
    let mut last = r0;
    for pass in [pass_a, pass_b] {
        match pass {
            Step4::Fail(m) => return fail(m),
            Step4::F2 { at_lsn, detail } => f2.push((at_lsn, detail)),
            Step4::Clean(l) => last = l,
        }
    }
    if let Some(note) = residue_note {
        f2.insert(0, (r0, note));
    }
    if f2.is_empty() {
        return Verified {
            recovered,
            outcome: Outcome::Pass {
                new_commits: last - r0,
            },
        };
    }
    // Report the first LSN at which a reader or a reopen ran ahead, if any did.
    let at_lsn = f2
        .iter()
        .map(|f| f.0)
        .filter(|&l| l > r0)
        .min()
        .unwrap_or(r0);
    Verified {
        recovered,
        outcome: Outcome::F2 {
            at_lsn,
            detail: f2.into_iter().map(|f| f.1).collect::<Vec<_>>().join(" | "),
        },
    }
}

/// The variant name of a `WalError` rendered with `{:?}` (`TornMidLog { .. }`
/// ⇒ `TornMidLog`): the observed class of an `open` failure.
pub fn error_class(debug: &str) -> &str {
    debug
        .split(|c: char| !c.is_ascii_alphanumeric())
        .next()
        .unwrap_or("")
}
