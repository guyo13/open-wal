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
//! 3. [`verify_m4`], the five assertions of kickoff M4, returning an
//!    [`Outcome`] instead of panicking so that each caller applies its own
//!    treatment (a manifest verdict on LazyFS, a tagged `should_panic` in the
//!    fabricated tests).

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
pub fn encode(lsn: u64, payload: &[u8]) -> Vec<u8> {
    let framed = framed(payload.len()) as usize;
    let mut b = vec![0u8; framed];
    b[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    b[8..16].copy_from_slice(&lsn.to_le_bytes());
    b[16] = 1;
    b[REC_HEADER..REC_HEADER + payload.len()].copy_from_slice(payload);
    let crc = crc32c::crc32c(&b[4..]);
    b[0..4].copy_from_slice(&crc.to_le_bytes());
    b
}

/// The framed bytes of generation-0 records `from..=to`, back to back.
pub fn encode_run(from: u64, to: u64, payload_len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for lsn in from..=to {
        out.extend_from_slice(&encode(lsn, &payload(0, lsn, payload_len)));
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
                    let p = &img[x as usize + REC_HEADER..x as usize + REC_HEADER + len];
                    if framed != self::framed(len) || p != payload(0, lsn, len).as_slice() {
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
    /// An M4 assertion other than "no resurrection" failed.
    Fail(String),
    /// M4 step 4 failed: the reader or `durable_lsn` ran ahead of what was
    /// committed in the new timeline (D10 / D6). Audit finding F2.
    F2 { at_lsn: u64, detail: String },
    /// All five assertions hold.
    Pass { new_commits: u64 },
}

#[derive(Debug)]
pub struct Verified {
    /// `durable_lsn` and tail state of the recovering `open`, if it succeeded.
    pub recovered: Option<(u64, TailState)>,
    pub outcome: Outcome,
}

/// Replay from 0. `Ok(last)` if the stream is dense from 1 and every record is
/// byte-identical to what was appended under its LSN: generation 0 up to
/// `old_upto`, generation 1 above it. `Err((lsn, why))` names the first LSN at
/// which that fails.
fn replay(wal: &Wal, plan: &Plan, old_upto: u64) -> Result<u64, (u64, String)> {
    let mut r = wal
        .reader_from(Lsn(0))
        .map_err(|e| (0, format!("reader_from(0): {e:?}")))?;
    let mut expected = 1u64;
    while let Some(item) = r.next() {
        let (lsn, bytes) =
            item.map_err(|e| (expected, format!("reader error at {expected}: {e:?}")))?;
        if lsn != Lsn(expected) {
            return Err((
                expected,
                format!("replay not dense: got {lsn:?}, expected {expected} (D2)"),
            ));
        }
        let generation = u8::from(expected > old_upto);
        if bytes != payload(generation, expected, plan.payload_len).as_slice() {
            let other = payload(1 - generation, expected, plan.payload_len);
            return Err((
                expected,
                format!(
                    "record {expected} is not what was appended under that LSN{} (D6)",
                    if bytes == other.as_slice() {
                        " (it is the other timeline's record)"
                    } else {
                        ""
                    }
                ),
            ));
        }
        expected += 1;
    }
    Ok(expected - 1)
}

/// Kickoff M4, steps 1–5, on the directory as the crash left it.
///
/// Step 4 commits generation-1 records **one at a time** until the write
/// offset has passed `plan.offset_after(plan.appended)`, the end of the torn
/// batch, checking after each that the live reader ends at the LSN just
/// committed and that a reopen reports exactly that `durable_lsn`.
pub fn verify_m4(dir: &Path, plan: &Plan) -> Verified {
    // 1. open succeeds (D9).
    let (mut wal, report) = match Wal::open(dir, plan.cfg) {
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

    // 3. Replay is dense, in order, byte-identical, and ends at durable_lsn (D2, D6).
    match replay(&wal, plan, r0) {
        Ok(last) if last == r0 => {}
        Ok(last) => {
            return fail(format!(
                "after recovery the reader ends at {last} but durable_lsn is {r0}"
            ));
        }
        Err((_, m)) => return fail(format!("after recovery: {m}")),
    }

    // 4. No resurrection (D10): new records one at a time.
    let end_of_torn_batch = plan.offset_after(plan.appended);
    let mut lsn = r0;
    while plan.offset_after(lsn) <= end_of_torn_batch {
        lsn += 1;
        match wal.append(&payload(1, lsn, plan.payload_len)) {
            Ok(l) if l == Lsn(lsn) => {}
            other => return fail(format!("append of new record {lsn}: {other:?}")),
        }
        match wal.commit() {
            Ok(w) if w == Lsn(lsn) => {}
            other => return fail(format!("commit of new record {lsn}: {other:?}")),
        }
        // Live reader must end at the LSN just committed.
        let live = match replay(&wal, plan, r0) {
            Ok(last) => last,
            // The reader yielded a record above the LSN just committed (an old
            // timeline's record sits there, so the payload comparison stops
            // it): that is the resurrection.
            Err((bad, _)) if bad > lsn => {
                drop(wal);
                let reopened = Wal::open(dir, plan.cfg)
                    .map(|(_, r)| format!("{}", r.durable_lsn.0))
                    .unwrap_or_else(|e| format!("Err({e:?})"));
                return Verified {
                    recovered,
                    outcome: Outcome::F2 {
                        at_lsn: lsn,
                        detail: format!(
                            "commit returned Ok({lsn}); the live reader went on to record {bad}, never committed in this timeline; a reopen reports durable_lsn {reopened}"
                        ),
                    },
                };
            }
            // A failure at or below the committed LSN is some other bug.
            Err((_, m)) => return fail(format!("after commit {lsn}: {m}")),
        };
        if live < lsn {
            return fail(format!(
                "after commit {lsn} the live reader ends at {live} (D1)"
            ));
        }
        let live_note = (live > lsn).then(|| format!("the live reader ends at {live}"));

        // Reopen: durable_lsn must equal the LSN just committed.
        drop(wal);
        let (w, rep) = match Wal::open(dir, plan.cfg) {
            Ok(v) => v,
            Err(e) => return fail(format!("reopen after commit {lsn}: {e:?}")),
        };
        wal = w;
        let d = rep.durable_lsn.0;
        if d < lsn {
            return fail(format!(
                "reopen after commit {lsn} reports durable_lsn {d} (D1)"
            ));
        }
        if d > lsn || live_note.is_some() {
            return Verified {
                recovered,
                outcome: Outcome::F2 {
                    at_lsn: lsn,
                    detail: format!(
                        "commit returned Ok({lsn}); {}a reopen reports durable_lsn {d}",
                        live_note.map(|n| format!("{n}; ")).unwrap_or_default()
                    ),
                },
            };
        }
    }
    let last = lsn;

    // 5. A second reopen reports the same state (D7).
    drop(wal);
    for round in 1..=2 {
        let (w, rep) = match Wal::open(dir, plan.cfg) {
            Ok(v) => v,
            Err(e) => return fail(format!("reopen {round} (D7): {e:?}")),
        };
        if rep.durable_lsn != Lsn(last) || rep.tail_state != TailState::Clean {
            return fail(format!(
                "reopen {round} reports durable_lsn {} tail {:?}, expected {last} Clean (D7)",
                rep.durable_lsn.0, rep.tail_state
            ));
        }
        match replay(&w, plan, r0) {
            Ok(l) if l == last => {}
            other => return fail(format!("reopen {round} replay: {other:?} (D7)")),
        }
    }

    Verified {
        recovered,
        outcome: Outcome::Pass {
            new_commits: last - r0,
        },
    }
}
