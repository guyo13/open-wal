//! Kickoff Q2 Part C — the salvage of one diagnosed `TornMidLog` (audit F3;
//! spec §8.2 step 5a, §8.1.1, §8.2.1; v7.3). Fabricated states, no mount.
//!
//! C1 (the F3 state), the fabricated twins of C3 and C4, C6 (refusals leave no
//! trace), C7 (unchanged errors), C8 (the verdict table), C9 (verdict
//! property), C10 (embedded frames), C11 (long holes), C12 (the budget), C13
//! (`u64::MAX`), C15 (evidence details), C16 (the request's floor without
//! effect).
//!
//! Most logs are written as raw images with the spec encoder of
//! `tests/torn_common` (so a test chooses every record's `batch_index`); C1,
//! C9, M7 and the saturation cases use the real writer. Offsets are computed
//! by the tests from spec §5.3, never read from the crate.

mod torn_common;

use std::collections::BTreeMap;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use proptest::prelude::*;

use open_wal::{Lsn, RecoveryReport, Salvage, SalvageRefusal, TailState, Wal, WalConfig, WalError};
use torn_common::{Outcome, Plan, SEG_HEADER, encode, framed, payload, verify_m4};

const SEG: u64 = 4 * 64 * 1024;
/// The default configuration: 1000-byte payloads frame to 1024 bytes.
const CFG: WalConfig = WalConfig {
    segment_size: SEG,
    max_record_size: 1024,
};
const P: usize = 1000;
const MAX: u64 = u64::MAX;

fn cfg(max_record_size: u32) -> WalConfig {
    WalConfig {
        segment_size: SEG,
        max_record_size,
    }
}

// --- building logs -----------------------------------------------------------

#[derive(Debug, Clone)]
struct Rec {
    lsn: u64,
    idx: u16,
    payload: Vec<u8>,
}

/// Dense records from `base`, laid out as commit batches of the given sizes,
/// each record carrying the index a writer gives it. Uniform payload length.
fn batches(base: u64, sizes: &[u64], len: usize) -> Vec<Rec> {
    let mut out = Vec::new();
    let mut lsn = base;
    for &n in sizes {
        for i in 0..n {
            out.push(Rec {
                lsn,
                idx: (i + 1).min(65_535) as u16,
                payload: payload(0, lsn, len),
            });
            lsn = lsn.wrapping_add(1);
        }
    }
    out
}

/// A fabricated single-segment log.
struct Fab {
    dir: PathBuf,
    cfg: WalConfig,
    base: u64,
    recs: Vec<Rec>,
    /// Offset of each record, and (last element) the end of records.
    offs: Vec<u64>,
}

impl Fab {
    /// Offset of the record with this LSN.
    fn off(&self, lsn: u64) -> u64 {
        self.offs[(lsn - self.base) as usize]
    }
    fn end(&self) -> u64 {
        *self.offs.last().unwrap()
    }
    fn seg(&self) -> PathBuf {
        seg_path(&self.dir, self.base)
    }
    fn flip(&self, off: u64) {
        let f = rw(&self.seg());
        let mut b = [0u8; 1];
        f.read_exact_at(&mut b, off).unwrap();
        b[0] ^= 0xFF;
        f.write_all_at(&b, off).unwrap();
    }
    /// Flip one payload byte of record `lsn` (its first; the header's LSN byte
    /// for an empty payload): the record becomes invalid, its header stays
    /// non-zero.
    fn damage(&self, lsn: u64) {
        let r = &self.recs[(lsn - self.base) as usize];
        self.flip(self.off(lsn) + if r.payload.is_empty() { 8 } else { 20 });
    }
    fn zero(&self, from: u64, to: u64) {
        self.fill(from, to, 0);
    }
    fn fill(&self, from: u64, to: u64, byte: u8) {
        rw(&self.seg())
            .write_all_at(&vec![byte; (to - from) as usize], from)
            .unwrap();
    }
    fn image(&self) -> Vec<u8> {
        std::fs::read(self.seg()).unwrap()
    }
    /// The payloads of records `base..=upto`, as a replay must return them.
    fn prefix(&self, upto: u64) -> Vec<(u64, Vec<u8>)> {
        self.recs
            .iter()
            .filter(|r| r.lsn <= upto)
            .map(|r| (r.lsn, r.payload.clone()))
            .collect()
    }
}

fn rw(path: &Path) -> std::fs::File {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap()
}

fn seg_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.wal"))
}

/// Create the segment based at `base` with the real writer (a cold start with
/// a seed: header, pre-allocation), then lay `recs` down from offset 64 with
/// the spec encoder.
fn fab(dir: &Path, cfg: WalConfig, base: u64, recs: Vec<Rec>) -> Fab {
    std::fs::create_dir_all(dir).unwrap();
    drop(Wal::options().seed(Lsn(base)).open(dir, cfg).unwrap());
    let f = rw(&seg_path(dir, base));
    let mut offs = Vec::new();
    let mut off = SEG_HEADER;
    for r in &recs {
        let b = encode(r.lsn, r.idx, &r.payload);
        assert!(off + b.len() as u64 <= cfg.segment_size, "fixture overflow");
        f.write_all_at(&b, off).unwrap();
        offs.push(off);
        off += b.len() as u64;
    }
    offs.push(off);
    Fab {
        dir: dir.to_path_buf(),
        cfg,
        base,
        recs,
        offs,
    }
}

// --- observing ---------------------------------------------------------------

/// Every file of the directory, by name.
fn snap(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                std::fs::read(e.path()).unwrap(),
            )
        })
        .collect()
}

fn names(dir: &Path) -> Vec<String> {
    snap(dir).into_keys().collect()
}

fn replay(wal: &Wal) -> Vec<(u64, Vec<u8>)> {
    let mut out = Vec::new();
    let mut r = wal.reader_from(Lsn(0)).unwrap();
    while let Some(item) = r.next() {
        let (lsn, p) = item.unwrap();
        out.push((lsn.0, p.to_vec()));
    }
    out
}

/// A strict `open` must fail with `TornMidLog`; its coordinates.
fn strict(dir: &Path, cfg: WalConfig) -> (Lsn, u64) {
    match Wal::open(dir, cfg) {
        Err(WalError::TornMidLog { segment, offset }) => (segment, offset),
        Ok((_, rep)) => panic!("fixture: a strict open must fail with TornMidLog, got Ok({rep:?})"),
        Err(e) => panic!("fixture: a strict open must fail with TornMidLog, got {e:?}"),
    }
}

fn request(at: (Lsn, u64), floor: u64) -> Salvage {
    Salvage {
        segment: at.0,
        offset: at.1,
        acknowledged_floor: Lsn(floor),
    }
}

fn open_with(dir: &Path, cfg: WalConfig, req: Salvage) -> Result<(Wal, RecoveryReport), WalError> {
    Wal::options().salvage(req).open(dir, cfg)
}

fn evidence_name(base: u64, x: u64, n: u32) -> String {
    format!("{base:020}.wal.salvaged.{x:020}.{n}")
}

/// The request built from the strict error is **refused**: returns the error,
/// after asserting that the refusal left no trace (C6: every file's bytes and
/// the listing are as before) and that a strict `open` still returns the same
/// `TornMidLog`.
fn refused(dir: &Path, cfg: WalConfig, floor: u64, what: &str) -> WalError {
    let at = strict(dir, cfg);
    let before = snap(dir);
    let err = match open_with(dir, cfg, request(at, floor)) {
        Err(e) => e,
        Ok((_, rep)) => panic!("{what}: the salvage must be refused, got Ok({rep:?})"),
    };
    let after = snap(dir);
    assert_eq!(
        after.keys().collect::<Vec<_>>(),
        before.keys().collect::<Vec<_>>(),
        "{what}: a refused salvage must leave the directory listing as it was \
         (no evidence file, no .salvaging file)"
    );
    for (name, bytes) in &before {
        assert!(
            after[name] == *bytes,
            "{what}: a refused salvage must write nothing: {name} changed"
        );
    }
    assert_eq!(
        strict(dir, cfg),
        at,
        "{what}: after a refused salvage a strict open returns the same TornMidLog"
    );
    err
}

/// As [`refused`], and the error must be `SalvageRefused` at the request's
/// coordinates; returns the reason.
fn refusal(dir: &Path, cfg: WalConfig, what: &str) -> SalvageRefusal {
    let at = strict(dir, cfg);
    match refused(dir, cfg, 0, what) {
        WalError::SalvageRefused {
            segment,
            offset,
            reason,
        } => {
            assert_eq!((segment, offset), at, "{what}: the error names the request");
            reason
        }
        e => panic!("{what}: expected SalvageRefused, got {e:?}"),
    }
}

/// What an accepted salvage reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cut {
    durable: u64,
    x: u64,
    first_dropped: u64,
    last_valid_dropped: u64,
    valid_dropped: u64,
    evidence_seq: u32,
}

/// The request built from the strict error is **accepted** (floor as given).
/// Asserts G5 to G9 from the bytes:
/// - the report is `Salvaged` at the request's coordinates, `first_dropped =
///   durable_lsn + 1` (G8);
/// - the evidence file with the reported number holds exactly the old
///   `[X, min(file length, segment_size))`, and no `.salvaging` file is left;
/// - `[0, X)` of the active segment and every other pre-existing file are
///   unchanged (G5, D12); `[X, segment_size)` is zero (G7);
/// - the next `open`, with no options, reports `Clean` and the same
///   `durable_lsn` (G9).
///
/// Returns the report's fields and the live handle of that last `open`.
fn accepted(dir: &Path, cfg: WalConfig, floor: u64, what: &str) -> (Cut, Wal) {
    let at = strict(dir, cfg);
    let (base, x) = (at.0.0, at.1);
    let before = snap(dir);
    let seg_name = format!("{base:020}.wal");
    let old = before[&seg_name].clone();

    let (wal, rep) = match open_with(dir, cfg, request(at, floor)) {
        Ok(v) => v,
        Err(e) => panic!("{what}: the salvage must be accepted, got {e:?}"),
    };
    let TailState::Salvaged {
        segment_base,
        offset,
        first_dropped,
        last_valid_dropped,
        valid_dropped,
        evidence_seq,
    } = rep.tail_state
    else {
        panic!(
            "{what}: a salvage is reported as TailState::Salvaged, never as {:?} (G8)",
            rep.tail_state
        );
    };
    assert_eq!((segment_base, offset), at, "{what}: Salvaged names the cut");
    assert_eq!(
        first_dropped.0,
        rep.durable_lsn.0.wrapping_add(1),
        "{what}: first_dropped = durable_lsn + 1 (G8)"
    );
    drop(wal);

    let after = snap(dir);
    let ev_name = evidence_name(base, x, evidence_seq);
    let end = (old.len() as u64).min(cfg.segment_size) as usize;
    assert!(
        after.contains_key(&ev_name),
        "{what}: the evidence file {ev_name} must exist; directory: {:?}",
        after.keys().collect::<Vec<_>>()
    );
    assert!(
        after[&ev_name] == old[x as usize..end],
        "{what}: the evidence file must hold exactly the tail [X, end) as the open found it \
         ({} bytes expected, {} found)",
        end - x as usize,
        after[&ev_name].len()
    );
    assert!(
        !after.keys().any(|n| n.ends_with(".salvaging")),
        "{what}: no .salvaging file may be left after a salvage"
    );
    let img = &after[&seg_name];
    assert_eq!(img.len() as u64, cfg.segment_size, "{what}: segment length");
    assert!(
        img[..x as usize] == old[..x as usize],
        "{what}: [0, X) of the active segment must be unchanged (G5)"
    );
    assert_eq!(
        img[x as usize..].iter().position(|&b| b != 0),
        None,
        "{what}: [X, segment_size) must be all zero after the salvage (G7, D10)"
    );
    for (name, bytes) in &before {
        if *name != seg_name {
            assert!(
                after.get(name) == Some(bytes),
                "{what}: {name} must be unchanged by a salvage (D12)"
            );
        }
    }

    let (wal, rep2) = Wal::open(dir, cfg).unwrap();
    assert_eq!(
        (rep2.durable_lsn, rep2.tail_state),
        (rep.durable_lsn, TailState::Clean),
        "{what}: the next open reports Clean and the same durable_lsn (G9, D7)"
    );
    (
        Cut {
            durable: rep.durable_lsn.0,
            x,
            first_dropped: first_dropped.0,
            last_valid_dropped: last_valid_dropped.0,
            valid_dropped,
            evidence_seq,
        },
        wal,
    )
}

fn tmp() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

// --- C1: the F3 state ----------------------------------------------------------

/// Records 1..=3 committed; the batch 4..=150 written by a real `commit`
/// (standing in for "`pwrite` done, `fdatasync` not returned"); the block
/// `[4096, 8192)` did not persist. The audit's F3 state, as
/// `tests/torn_fabricated.rs::f3_middle_block_of_unacked_batch_lost_characterization`
/// builds it, on a `4 x 64 KiB` segment and with a batch long enough to reach
/// into the third 64 KiB chunk (so a cut that zeroes only a window shows).
fn f3_state(dir: &Path) -> (Plan, WalConfig) {
    let cfg = cfg(8192);
    let (mut wal, _) = Wal::open(dir, cfg).unwrap();
    for lsn in 1..=3 {
        wal.append(&payload(0, lsn, P)).unwrap();
    }
    assert_eq!(wal.commit().unwrap(), Lsn(3));
    for lsn in 4..=150 {
        wal.append(&payload(0, lsn, P)).unwrap();
    }
    wal.commit().unwrap();
    drop(wal);
    rw(&seg_path(dir, 1))
        .write_all_at(&[0u8; 4096], 4096)
        .unwrap();
    (
        Plan {
            cfg,
            payload_len: P,
            acked: 3,
            appended: 150,
        },
        cfg,
    )
}

#[test]
fn c1_the_f3_state_is_salvaged_and_nothing_old_comes_back() {
    let d = tmp();
    let dir = d.path().join("wal");
    std::fs::create_dir_all(&dir).unwrap();
    let (plan, cfg) = f3_state(&dir);

    assert_eq!(strict(&dir, cfg), (Lsn(1), 3136));
    let (cut, wal) = accepted(&dir, cfg, 3, "C1");
    assert_eq!(
        cut,
        Cut {
            durable: 3,
            x: 3136,
            first_dropped: 4,
            // Records 9..=150 persisted whole; 4..=8 were damaged.
            last_valid_dropped: 150,
            valid_dropped: 142,
            evidence_seq: 0,
        }
    );
    assert_eq!(
        replay(&wal),
        (1..=3).map(|l| (l, payload(0, l, P))).collect::<Vec<_>>(),
        "C1: the reader returns exactly oldest_lsn..=durable_lsn, byte-identical (G5, D6)"
    );
    drop(wal);

    // All of kickoff M4 on the salvaged log: new records of the old sizes in
    // two passes (reopen after every commit; never reopen), no old payload, no
    // resurrection, a zero tail from the image (G7, D10).
    let v = verify_m4(&dir, &d.path().join("copy"), &plan);
    match v.outcome {
        Outcome::Pass { new_commits } => assert!(new_commits >= 10),
        other => panic!("C1: verify_m4 on the salvaged log: {other:?}"),
    }
    assert_eq!(v.recovered, Some((3, TailState::Clean)));
}

// --- C3 twins: shapes of a torn last write --------------------------------------

/// 3 acknowledged, then one batch 4..=20 of 1000-byte records.
fn torn_last_batch(dir: &Path) -> Fab {
    fab(dir, cfg(8192), 1, batches(1, &[3, 17], P))
}

#[test]
fn c3_two_lost_blocks_in_the_last_write_are_salvaged() {
    let d = tmp();
    let f = torn_last_batch(d.path());
    f.zero(4096, 8192);
    f.zero(12288, 16384);
    let (cut, wal) = accepted(&f.dir, f.cfg, 3, "C3 (two lost blocks)");
    // Records 4..=8 and 12..=16 overlap a lost block.
    assert_eq!(
        (
            cut.durable,
            cut.x,
            cut.valid_dropped,
            cut.last_valid_dropped
        ),
        (3, f.off(4), 7, 20)
    );
    assert_eq!(replay(&wal), f.prefix(3));
}

#[test]
fn c3_torn_record_is_the_first_of_its_batch_with_a_partly_persisted_header() {
    let d = tmp();
    let f = torn_last_batch(d.path());
    // The first 8 bytes of record 4's header (CRC and length) persisted; the
    // rest of the record did not. Records 5..=20 are whole.
    f.zero(f.off(4) + 8, f.off(5));
    let (cut, wal) = accepted(&f.dir, f.cfg, 3, "C3 (first of its batch)");
    assert_eq!(
        (
            cut.durable,
            cut.x,
            cut.valid_dropped,
            cut.last_valid_dropped
        ),
        (3, f.off(4), 16, 20)
    );
    assert_eq!(replay(&wal), f.prefix(3));
}

/// M10 / C3 / C11: damage in the last write, then a hole far longer than the
/// scan bound, then more of the same write. `max_record_size` 1024: the scan
/// bound is 1052 bytes, the hole 12 KiB.
fn long_hole_in_last_write(dir: &Path) -> Fab {
    let f = fab(dir, CFG, 1, batches(1, &[3, 27], P));
    f.damage(4);
    f.zero(f.off(8), f.off(20));
    f
}

#[test]
fn c3_c11_m10_a_hole_longer_than_the_scan_bound_inside_the_last_write_is_salvaged() {
    let d = tmp();
    let f = long_hole_in_last_write(d.path());
    assert!(f.off(20) - f.off(8) > 10 * (u64::from(f.cfg.max_record_size) + 28));
    let (cut, wal) = accepted(&f.dir, f.cfg, 3, "M10");
    // Intact after the damage: 5, 6, 7 and 20..=30.
    assert_eq!(
        (cut.durable, cut.valid_dropped, cut.last_valid_dropped),
        (3, 14, 30)
    );
    assert_eq!(replay(&wal), f.prefix(3));
}

// --- C4 twins: a crash inside the salvage -----------------------------------------

/// Run one salvage on a copy of `f`'s directory and return the evidence file
/// it wrote (number 0), i.e. the state "evidence durable".
fn evidence_of_first_attempt(f: &Fab, scratch: &Path) -> (String, Vec<u8>) {
    std::fs::create_dir_all(scratch).unwrap();
    std::fs::copy(f.seg(), seg_path(scratch, f.base)).unwrap();
    let at = strict(scratch, f.cfg);
    drop(open_with(scratch, f.cfg, request(at, 0)).unwrap());
    let name = evidence_name(f.base, at.1, 0);
    let bytes = std::fs::read(scratch.join(&name)).unwrap();
    (name, bytes)
}

#[test]
fn c4_crash_after_the_evidence_and_before_any_zero_is_salvaged_again() {
    let d = tmp();
    let f = torn_last_batch(&d.path().join("wal"));
    f.zero(4096, 8192);
    let pre = f.image();
    let x = f.off(4);
    let (ev0, bytes0) = evidence_of_first_attempt(&f, &d.path().join("scratch"));
    assert!(
        bytes0 == pre[x as usize..],
        "fixture: evidence 0 is the tail"
    );
    // The crash state: the evidence file is durable, the segment untouched.
    std::fs::write(f.dir.join(&ev0), &bytes0).unwrap();

    assert_eq!(
        strict(&f.dir, f.cfg),
        (Lsn(1), x),
        "G10: the same TornMidLog"
    );
    let (cut, _wal) = accepted(&f.dir, f.cfg, 3, "C4 (nothing zeroed)");
    assert_eq!(
        (cut.durable, cut.evidence_seq),
        (3, 1),
        "a retry writes n + 1"
    );
    let s = snap(&f.dir);
    assert!(
        s[&ev0] == pre[x as usize..],
        "G10: the lowest-numbered evidence file equals the pre-salvage tail"
    );
    assert!(s[&evidence_name(1, x, 1)] == pre[x as usize..]);
}

#[test]
fn c4_crash_with_a_later_part_zeroed_leaves_the_same_tornmidlog() {
    let d = tmp();
    let f = torn_last_batch(&d.path().join("wal"));
    f.zero(4096, 8192);
    let pre = f.image();
    let x = f.off(4);
    let (ev0, bytes0) = evidence_of_first_attempt(&f, &d.path().join("scratch"));
    std::fs::write(f.dir.join(&ev0), &bytes0).unwrap();
    // The crash state: zeros persisted from offset 9400 on (inside record 10);
    // record 9 at 8256 is still whole.
    f.zero(9400, SEG);

    assert_eq!(
        strict(&f.dir, f.cfg),
        (Lsn(1), x),
        "G10: the same TornMidLog"
    );
    let (cut, _wal) = accepted(&f.dir, f.cfg, 3, "C4 (a later part zeroed)");
    assert_eq!(
        (cut.durable, cut.evidence_seq, cut.valid_dropped),
        (3, 1, 1)
    );
    let s = snap(&f.dir);
    let ev1 = &s[&evidence_name(1, x, 1)];
    let original = &pre[x as usize..];
    assert!(
        s[&ev0] == *original,
        "G10: evidence 0 is the pre-salvage tail"
    );
    assert!(
        ev1 != original,
        "the second evidence file is not the original tail: it holds the tail as the \
         second attempt found it"
    );
    assert_eq!(ev1.len(), original.len());
    assert!(
        ev1.iter().zip(original).all(|(a, b)| a == b || *a == 0),
        "G10: a later evidence file equals the pre-salvage tail except where it is zero"
    );
}

#[test]
fn c4_crash_with_only_the_first_512_zero_bytes_persisted_is_stale_bytes_cleared() {
    let d = tmp();
    let f = torn_last_batch(&d.path().join("wal"));
    f.zero(4096, 8192);
    let x = f.off(4);
    let (ev0, bytes0) = evidence_of_first_attempt(&f, &d.path().join("scratch"));
    std::fs::write(f.dir.join(&ev0), &bytes0).unwrap();
    f.zero(x, x + 512);

    // G10: a strict open returns Ok with durable_lsn = e − 1.
    let (wal, rep) = Wal::open(&f.dir, f.cfg).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(3));
    assert!(
        matches!(rep.tail_state, TailState::StaleBytesCleared { offset, .. } if offset == x),
        "{:?}",
        rep.tail_state
    );
    assert_eq!(replay(&wal), f.prefix(3));
    drop(wal);
    assert!(
        snap(&f.dir)[&ev0] == bytes0,
        "the evidence file is untouched"
    );
}

// --- C8: the verdict table ------------------------------------------------------

/// M2: four acknowledged commits of five, one byte flipped in record 5. The
/// witness is record 6, the first of the next batch.
fn m2(len: usize, max_record_size: u32) {
    let d = tmp();
    let f = fab(
        d.path(),
        cfg(max_record_size),
        1,
        batches(1, &[5, 5, 5, 5], len),
    );
    f.damage(5);
    let what = format!("M2 ({len}-byte payloads)");
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(1), f.off(5)));
    assert_eq!(
        refusal(&f.dir, f.cfg, &what),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(6),
            offset: f.off(6)
        },
        "{what}: a record of a later batch follows the damage"
    );
}

#[test]
fn c8_m2_damage_with_a_later_batch_after_it_is_refused() {
    m2(P, 1024);
}

#[test]
fn c8_m2_with_empty_payloads_the_real_witness_still_refuses() {
    // The smallest frame (24 bytes): the witness sits exactly at the upper
    // plausibility bound `e + (p − X) / 24`.
    m2(0, 1024);
}

#[test]
fn c8_m2_with_max_record_size_payloads_the_real_witness_still_refuses() {
    // The largest frame: the witness sits exactly at the lower plausibility
    // bound `e + ceil((p − X) / F)`.
    m2(1024, 1024);
}

#[test]
fn c8_m1_m5_torn_last_write_is_accepted() {
    // M1: one acknowledged record, the batch 2..=11, a 4096-byte block lost.
    let d = tmp();
    let f = fab(d.path(), cfg(8192), 1, batches(1, &[1, 10], P));
    f.zero(4096, 8192);
    let (cut, wal) = accepted(&f.dir, f.cfg, 1, "M1");
    // Records 2 and 3 persisted whole and are kept; 4..=8 are damaged.
    assert_eq!(
        (
            cut.durable,
            cut.x,
            cut.valid_dropped,
            cut.last_valid_dropped
        ),
        (3, f.off(4), 3, 11)
    );
    assert_eq!(replay(&wal), f.prefix(3));
    // M5 (two holes in the last write) is
    // `c3_two_lost_blocks_in_the_last_write_are_salvaged`.
}

#[test]
fn c8_m3_acknowledged_then_damaged_last_batch_needs_the_floor() {
    // Four acknowledged commits of five; one byte flipped in record 17, in the
    // last commit (16..=20). The WAL cannot tell this from a torn last write.
    let build = |dir: &Path| {
        let f = fab(dir, CFG, 1, batches(1, &[5, 5, 5, 5], P));
        f.damage(17);
        f
    };
    // With the true floor (20 acknowledged) it is refused, before any write.
    let d = tmp();
    let f = build(d.path());
    let at = strict(&f.dir, f.cfg);
    assert_eq!(at, (Lsn(1), f.off(17)));
    match refused(&f.dir, f.cfg, 20, "M3, true floor") {
        WalError::BelowAcknowledgedFloor {
            floor,
            recovered,
            tail_state,
        } => {
            assert_eq!((floor, recovered), (Lsn(20), Lsn(16)));
            assert_eq!(
                tail_state,
                TailState::Salvaged {
                    segment_base: Lsn(1),
                    offset: f.off(17),
                    first_dropped: Lsn(17),
                    last_valid_dropped: Lsn(20),
                    valid_dropped: 3,
                    evidence_seq: 0,
                },
                "the refusal reports the cut that would have been made, with the \
                 evidence number it would have used"
            );
        }
        e => panic!("M3, true floor: expected BelowAcknowledgedFloor, got {e:?}"),
    }
    // One below the cut's durable_lsn + 1 is the boundary: floor 16 passes.
    let (cut, _) = accepted(&f.dir, f.cfg, 16, "M3, floor = e - 1");
    assert_eq!(cut.durable, 16);

    // With floor 0 it is accepted: the limit that remains.
    let d = tmp();
    let f = build(d.path());
    let (cut, wal) = accepted(&f.dir, f.cfg, 0, "M3, floor 0");
    assert_eq!(
        (cut.durable, cut.valid_dropped, cut.last_valid_dropped),
        (16, 3, 20)
    );
    assert_eq!(replay(&wal), f.prefix(16));
}

#[test]
fn c8_m4_a_hole_across_a_batch_boundary_is_refused() {
    // Commits of five; one zeroed range from inside record 8 (commit 2) to the
    // end of record 12 (commit 3). Record 13 survives: batch_first = 11 > 8.
    let d = tmp();
    let f = fab(d.path(), cfg(8192), 1, batches(1, &[5, 5, 5], P));
    f.zero(f.off(8) + 500, f.off(13));
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(1), f.off(8)));
    assert_eq!(
        refusal(&f.dir, f.cfg, "M4"),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(13),
            offset: f.off(13)
        }
    );
}

#[test]
fn c8_m6_a_log_without_indexes_is_refused() {
    // A torn last write whose records carry index 0 (written before the index
    // existed): no information, no salvage.
    let d = tmp();
    let mut recs = batches(1, &[3, 17], P);
    for r in &mut recs {
        r.idx = 0;
    }
    let f = fab(d.path(), cfg(8192), 1, recs);
    f.zero(4096, 8192);
    assert_eq!(
        refusal(&f.dir, f.cfg, "M6"),
        SalvageRefusal::NoBatchInformation {
            lsn: Lsn(9),
            offset: f.off(9)
        }
    );
}

#[test]
fn c8_m7_a_batch_reported_by_a_reopen_is_witnessed_by_the_next_batch() {
    // Real writer: a batch, a reopen, a new batch; then damage in the first.
    let d = tmp();
    let dir = d.path();
    let (mut wal, _) = Wal::open(dir, CFG).unwrap();
    for lsn in 1..=3 {
        wal.append(&payload(0, lsn, P)).unwrap();
    }
    wal.commit().unwrap();
    drop(wal);
    let (mut wal, _) = Wal::open(dir, CFG).unwrap();
    for lsn in 4..=6 {
        wal.append(&payload(0, lsn, P)).unwrap();
    }
    wal.commit().unwrap();
    drop(wal);
    let off = |lsn: u64| SEG_HEADER + (lsn - 1) * framed(P);
    let f = rw(&seg_path(dir, 1));
    f.write_all_at(&[0xFF; 4], off(2) + 40).unwrap();
    assert_eq!(strict(dir, CFG), (Lsn(1), off(2)));
    assert_eq!(
        refusal(dir, CFG, "M7"),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(4),
            offset: off(4)
        },
        "record 3 is of the damaged batch; record 4 opens the batch written after the reopen"
    );
}

#[test]
fn c8_damage_in_the_last_record_of_a_batch_with_exactly_one_later_batch_is_refused() {
    // batch_first of the witness is e + 1, the smallest value that refuses.
    let d = tmp();
    let f = fab(d.path(), CFG, 1, batches(1, &[5, 3], P));
    f.damage(5);
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(1), f.off(5)));
    assert_eq!(
        refusal(&f.dir, f.cfg, "last record of a batch, one later batch"),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(6),
            offset: f.off(6)
        }
    );
}

#[test]
fn c8_the_torn_record_is_the_first_of_its_batch_is_accepted() {
    // batch_first of every later record is e itself, the largest value that
    // accepts.
    let d = tmp();
    let f = fab(d.path(), CFG, 1, batches(1, &[5, 4], P));
    f.damage(6);
    let (cut, wal) = accepted(&f.dir, f.cfg, 5, "first of its batch");
    assert_eq!(
        (cut.durable, cut.valid_dropped, cut.last_valid_dropped),
        (5, 3, 9)
    );
    assert_eq!(replay(&wal), f.prefix(5));
}

#[test]
fn c8_double_damage_every_later_batch_destroyed_needs_the_floor() {
    // Critique C1: 20 acknowledged (four commits of five); one byte flipped in
    // record 7; commits 3 and 4 zeroed to the end. No record of a later batch
    // is left to witness. Only the floor refuses this.
    let build = |dir: &Path| {
        let f = fab(dir, CFG, 1, batches(1, &[5, 5, 5, 5], P));
        f.damage(7);
        f.zero(f.off(11), SEG);
        f
    };
    let d = tmp();
    let f = build(d.path());
    match refused(&f.dir, f.cfg, 20, "double damage, true floor") {
        WalError::BelowAcknowledgedFloor {
            floor, recovered, ..
        } => assert_eq!((floor, recovered), (Lsn(20), Lsn(6))),
        e => panic!("double damage, true floor: expected BelowAcknowledgedFloor, got {e:?}"),
    }
    let d = tmp();
    let f = build(d.path());
    let (cut, wal) = accepted(&f.dir, f.cfg, 0, "double damage, floor 0");
    assert_eq!(
        (cut.durable, cut.valid_dropped, cut.last_valid_dropped),
        (6, 3, 10)
    );
    assert_eq!(replay(&wal), f.prefix(6));
}

#[test]
fn c8_a_later_batch_record_exactly_where_the_walk_stops_is_judged() {
    // Batch A = 1..=3 (record 2 damaged). Right after record 3, as the last
    // record of the segment, a valid record with LSN 5 and index 1: the walk
    // from record 3 stops there (5 is not the next LSN), and the scan must
    // resume at that offset, not 8 bytes past it.
    let d = tmp();
    let mut recs = batches(1, &[3], P);
    recs.push(Rec {
        lsn: 5,
        idx: 1,
        payload: payload(0, 5, P),
    });
    let dir = d.path();
    drop(Wal::open(dir, CFG).unwrap());
    let f = rw(&seg_path(dir, 1));
    let mut off = SEG_HEADER;
    let mut offs = Vec::new();
    for r in &recs {
        let b = encode(r.lsn, r.idx, &r.payload);
        f.write_all_at(&b, off).unwrap();
        offs.push(off);
        off += b.len() as u64;
    }
    f.write_all_at(&[0xFF], offs[1] + 20).unwrap();
    assert_eq!(strict(dir, CFG), (Lsn(1), offs[1]));
    assert_eq!(
        refusal(dir, CFG, "witness exactly at the walk's stop"),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(5),
            offset: offs[3]
        }
    );
}

// --- a witness the WAL holds itself: a roll had started ---------------------------

/// Five acknowledged records, then the batch 6..=10 in the F3 state (record 7
/// damaged, 8..=10 intact). By the batch indexes alone this is a torn last
/// write and is accepted.
fn f3_before_a_roll(dir: &Path) -> Fab {
    let f = fab(dir, CFG, 1, batches(1, &[5, 5], P));
    f.damage(7);
    f
}

fn roll_had_started(incomplete: &[u8], what: &str) {
    // Control: without the incomplete file the state is salvaged.
    let d = tmp();
    let f = f3_before_a_roll(d.path());
    let (cut, _) = accepted(&f.dir, f.cfg, 5, &format!("{what}: control"));
    assert_eq!((cut.durable, cut.valid_dropped), (6, 3));

    // The same state next to an incomplete segment file at base 11: the
    // residue of a crash inside the roll that follows record 10. `commit`
    // rolls only after it has synced what it wrote into the segment it seals,
    // so records 6..=10 had been synced: the damage is to durable data.
    let d = tmp();
    let f = f3_before_a_roll(d.path());
    let next = seg_path(&f.dir, 11);
    std::fs::write(&next, incomplete).unwrap();
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(1), f.off(7)));
    assert!(
        next.exists(),
        "a failed open leaves the incomplete file under its own name"
    );
    for floor in [5, 0] {
        // `refused` asserts: no file renamed, created or changed (the
        // incomplete file is not set aside), and the same strict TornMidLog.
        match refused(&f.dir, f.cfg, floor, what) {
            WalError::SalvageRefused {
                segment,
                offset,
                reason,
            } => {
                assert_eq!((segment, offset), (Lsn(1), f.off(7)));
                assert_eq!(
                    reason,
                    SalvageRefusal::RollHadStarted { base: Lsn(11) },
                    "{what}, floor {floor}: an incomplete segment file above the named \
                     segment proves its records had been synced"
                );
            }
            e => panic!(
                "{what}, floor {floor}: a salvage next to an incomplete higher segment file \
                 must be refused with RollHadStarted, got {e:?}"
            ),
        }
    }
    // The true floor refuses it too, by the same reason (the refusal precedes
    // the floor check).
    assert!(matches!(
        refused(&f.dir, f.cfg, 10, what),
        WalError::SalvageRefused {
            reason: SalvageRefusal::RollHadStarted { .. },
            ..
        }
    ));
}

#[test]
fn a_salvage_next_to_a_size_0_higher_segment_file_is_refused() {
    roll_had_started(&[], "roll had started (size-0 file)");
}

#[test]
fn a_salvage_next_to_an_all_zero_higher_segment_file_is_refused() {
    roll_had_started(&vec![0u8; SEG as usize], "roll had started (all-zero file)");
}

#[test]
fn a_salvage_next_to_a_zero_body_higher_segment_file_with_a_bad_header_is_refused() {
    // After `fallocate`, with a torn header write: 64 non-validating bytes,
    // then zeros.
    let mut file = vec![0u8; SEG as usize];
    file[..8].copy_from_slice(b"WAL\0SEG1");
    file[12] = 11;
    roll_had_started(&file, "roll had started (torn header)");
}

// --- saturation -----------------------------------------------------------------

const SAT_CFG: WalConfig = WalConfig {
    segment_size: 2 * 1024 * 1024,
    max_record_size: 64,
};

/// A log of commit batches of empty records, written by the real writer.
fn empty_record_log(dir: &Path, batches: &[u64]) {
    let (mut wal, _) = Wal::open(dir, SAT_CFG).unwrap();
    for &n in batches {
        for _ in 0..n {
            wal.append(b"").unwrap();
        }
        wal.commit().unwrap();
    }
}

/// Offset of record `lsn` in a log of empty records (24-byte frames).
fn empty_off(lsn: u64) -> u64 {
    SEG_HEADER + (lsn - 1) * 24
}

#[test]
fn saturated_index_that_does_not_decide_is_no_batch_information() {
    // A torn batch of 70,000 records damaged at its 10th. Records 11..=65544
    // decide ("same batch": exact indexes, then saturated ones whose
    // `lsn − 65534 <= 10`). Record 65545 does not: its index only says
    // batch_first <= 11.
    let d = tmp();
    empty_record_log(d.path(), &[70_000]);
    rw(&seg_path(d.path(), 1))
        .write_all_at(&[0xFF], empty_off(10) + 8)
        .unwrap();
    assert_eq!(strict(d.path(), SAT_CFG), (Lsn(1), empty_off(10)));
    assert_eq!(
        refusal(d.path(), SAT_CFG, "70,000-record batch damaged at its 10th"),
        SalvageRefusal::NoBatchInformation {
            lsn: Lsn(65_545),
            offset: empty_off(65_545)
        },
        "a saturated index is a bound, not a value: it must not be read as batch_first = 11"
    );
}

#[test]
fn saturated_records_of_a_later_batch_never_read_as_the_same_batch() {
    // Batch A = 1..=5, batch B = 6..=70005, both acknowledged. Record 3 is
    // damaged, and everything from record 6 up to the last exactly-indexed
    // record of B (LSN 65539) is zeroed: the only records of B left carry the
    // saturated index. They are of a later batch and must refuse.
    let d = tmp();
    empty_record_log(d.path(), &[5, 70_000]);
    let f = rw(&seg_path(d.path(), 1));
    f.write_all_at(&[0xFF], empty_off(3) + 8).unwrap();
    let hole = (empty_off(6), empty_off(65_540));
    f.write_all_at(&vec![0u8; (hole.1 - hole.0) as usize], hole.0)
        .unwrap();
    assert_eq!(strict(d.path(), SAT_CFG), (Lsn(1), empty_off(3)));
    assert_eq!(
        refusal(d.path(), SAT_CFG, "saturated records of a later batch"),
        SalvageRefusal::NoBatchInformation {
            lsn: Lsn(65_540),
            offset: empty_off(65_540)
        }
    );
}

// --- C10: frames embedded in the damaged record's payload -----------------------

/// A payload of `len` bytes that holds, at payload offset `at`, a CRC-valid
/// frame (`lsn`, `idx`, 16-byte payload: 40 bytes framed).
fn payload_with_frame(len: usize, at: usize, lsn: u64, idx: u16) -> Vec<u8> {
    let mut p = vec![0x77u8; len];
    let frame = encode(lsn, idx, &[0x42; 16]);
    p[at..at + frame.len()].copy_from_slice(&frame);
    p
}

/// Batch A = 1..=2 and, if `later`, a later acknowledged batch B = 3..=5.
/// Record 2's payload embeds a frame at file offset `X + 96` (8-aligned, as a
/// scan sees it), and record 2 is damaged before that frame.
fn embedded(dir: &Path, sizes: &[u64], emb_lsn: u64, emb_idx: u16) -> Fab {
    let mut recs = batches(1, sizes, P);
    recs[1].payload = payload_with_frame(P, 76, emb_lsn, emb_idx);
    let f = fab(dir, CFG, 1, recs);
    f.flip(f.off(2) + 24);
    f
}

#[test]
fn c10a_m8_an_embedded_frame_claiming_the_same_batch_does_not_hide_the_real_witness() {
    // The embedded frame: LSN 5 (plausible at X + 96: 3 <= 5 <= 6), index 4,
    // so batch_first = 2 = e: "same batch". The real records 3..=5 of a later
    // batch follow. The scan's LSN bounds must not move to 5 after it.
    let d = tmp();
    let f = embedded(d.path(), &[2, 3], 5, 4);
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(1), f.off(2)));
    assert_eq!(
        refusal(&f.dir, f.cfg, "C10 (a)"),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(3),
            offset: f.off(3)
        },
        "the real witness (record 3, first of the later batch) must be found"
    );
}

#[test]
fn c10b_an_embedded_frame_with_a_far_lsn_does_not_refuse_a_torn_last_batch() {
    // One acknowledged record; the torn last batch 2..=4. Record 2's payload
    // embeds a frame with LSN 900 and index 1. It is not plausible at its
    // offset, so it is bytes, not a record of a later batch.
    let d = tmp();
    let mut recs = batches(1, &[1, 3], P);
    recs[1].payload = payload_with_frame(P, 76, 900, 1);
    let f = fab(d.path(), CFG, 1, recs);
    f.flip(f.off(2) + 24);
    let (cut, wal) = accepted(&f.dir, f.cfg, 1, "C10 (b)");
    assert_eq!(
        (cut.durable, cut.valid_dropped, cut.last_valid_dropped),
        (1, 2, 4)
    );
    assert_eq!(replay(&wal), f.prefix(1));
}

#[test]
fn c10c_an_embedded_frame_with_lsn_max_does_not_refuse_a_torn_last_batch() {
    let d = tmp();
    let mut recs = batches(1, &[1, 3], P);
    recs[1].payload = payload_with_frame(P, 76, MAX, 1);
    let f = fab(d.path(), CFG, 1, recs);
    f.flip(f.off(2) + 24);
    let (cut, _) = accepted(&f.dir, f.cfg, 1, "C10 (c)");
    assert_eq!((cut.durable, cut.valid_dropped), (1, 2));
}

#[test]
fn c10d_an_embedded_frame_with_a_plausible_lsn_and_index_1_refuses() {
    // The documented limit, in the safe direction: a frame inside the damaged
    // record's payload whose LSN is plausible at its offset and whose index
    // says "first of a later batch" cannot be told from a real record.
    let d = tmp();
    let f = embedded(d.path(), &[2], 4, 1);
    // (No valid record follows record 2 but the embedded frame: it is also
    // what makes the default fail with TornMidLog.)
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(1), f.off(2)));
    assert_eq!(
        refusal(&f.dir, f.cfg, "C10 (d)"),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(4),
            offset: f.off(2) + 96
        }
    );
}

// --- C11: long holes --------------------------------------------------------------

/// M9: three acknowledged commits (1..=5, 6..=15, 16..=25). One byte flipped in
/// record 2; all of commit 2 and the head of commit 3 lost as one range far
/// longer than the scan bound (1052 bytes); records 19..=25 intact.
fn m9(dir: &Path) -> Fab {
    let f = fab(dir, CFG, 1, batches(1, &[5, 10, 10], P));
    f.damage(2);
    f.zero(f.off(6), f.off(19));
    f
}

#[test]
fn c11_m9_a_witness_beyond_a_long_zero_hole_is_found() {
    let d = tmp();
    let f = m9(d.path());
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(1), f.off(2)));
    assert_eq!(
        refusal(&f.dir, f.cfg, "M9"),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(19),
            offset: f.off(19)
        },
        "zeros prove nothing about what follows them: the scan runs to the end of the segment"
    );
}

#[test]
fn c11_m9_a_witness_beyond_a_torn_fragment_and_a_long_hole_is_found() {
    // As M9, with 2 KiB of non-zero garbage at the hole's edge: two windows
    // without a hit, then zeros, then the witness.
    let d = tmp();
    let f = m9(d.path());
    f.fill(f.off(6), f.off(6) + 2048, 0xEE);
    assert_eq!(
        refusal(&f.dir, f.cfg, "M9 with a torn fragment"),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(19),
            offset: f.off(19)
        },
        "a window without a hit ends nothing"
    );
}

// --- C12: the budget ---------------------------------------------------------------

/// `max_record_size` 100: a window tries the 17 offsets `y, y + 8, …, y + 128`
/// and, without a hit, resumes at `y + 136`.
const BUDGET_CFG: WalConfig = WalConfig {
    segment_size: SEG,
    max_record_size: 100,
};

/// One acknowledged record, then one batch. `stretches` damaged stretches,
/// each followed by a valid record of the same batch:
/// - `late_hit`: a stretch is one damaged 112-byte record, so the window that
///   starts in it finds the next record 112 bytes on (a hit, not at `y`);
/// - otherwise (after the first, which is always a late hit: the default's
///   forward scan found it): a stretch is a damaged 112-byte record and a
///   damaged 24-byte record, 136 bytes, so the window finds **nothing** and
///   the next one starts exactly on the valid record that follows.
fn stretches(dir: &Path, stretches: usize, late_hit: bool) -> Fab {
    // Payload lengths: 92 -> 112 framed, 0 -> 24 framed.
    let mut lens: Vec<usize> = vec![92]; // record 1, acknowledged
    let mut damaged: Vec<usize> = Vec::new(); // indexes into `lens`
    for s in 0..stretches {
        damaged.push(lens.len());
        lens.push(92);
        if !late_hit && s > 0 {
            damaged.push(lens.len());
            lens.push(0);
        }
        lens.push(92); // the valid same-batch record after the stretch
    }
    let recs: Vec<Rec> = lens
        .iter()
        .enumerate()
        .map(|(i, &len)| {
            let lsn = i as u64 + 1;
            Rec {
                lsn,
                idx: if i == 0 { 1 } else { i as u16 },
                payload: payload(0, lsn, len),
            }
        })
        .collect();
    let f = fab(dir, BUDGET_CFG, 1, recs);
    for i in damaged {
        f.damage(i as u64 + 1);
    }
    f
}

#[test]
fn c12_nine_stretches_without_a_hit_are_too_damaged_and_eight_are_accepted() {
    let d = tmp();
    let f = stretches(d.path(), 9, false);
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(1), f.off(2)));
    assert_eq!(
        refusal(&f.dir, f.cfg, "C12: 9 stretches"),
        SalvageRefusal::TooDamaged
    );
    let d = tmp();
    let f = stretches(d.path(), 8, false);
    let (cut, _) = accepted(&f.dir, f.cfg, 1, "C12: 8 stretches");
    assert_eq!((cut.durable, cut.valid_dropped), (1, 8));
}

#[test]
fn c12_nine_stretches_each_followed_by_a_late_hit_are_too_damaged_and_eight_are_accepted() {
    let d = tmp();
    let f = stretches(d.path(), 9, true);
    assert_eq!(
        refusal(&f.dir, f.cfg, "C12: 9 stretches, late hits"),
        SalvageRefusal::TooDamaged
    );
    let d = tmp();
    let f = stretches(d.path(), 8, true);
    let (cut, _) = accepted(&f.dir, f.cfg, 1, "C12: 8 stretches, late hits");
    assert_eq!((cut.durable, cut.valid_dropped), (1, 8));
}

// --- C13: u64::MAX -------------------------------------------------------------------

#[test]
fn c13_s5_a_cut_below_max_reopens_the_lsn_space_without_a_duplicate() {
    // Seed MAX − 3; four records in one batch; damage in MAX − 1.
    let d = tmp();
    let f = fab(d.path(), CFG, MAX - 3, batches(MAX - 3, &[4], P));
    f.damage(MAX - 1);
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(MAX - 3), f.off(MAX - 1)));
    let (cut, mut wal) = accepted(&f.dir, f.cfg, MAX - 2, "S5");
    assert_eq!(
        (cut.durable, cut.valid_dropped, cut.last_valid_dropped),
        (MAX - 2, 1, MAX)
    );
    assert_eq!(wal.append(b"new MAX - 1").unwrap(), Lsn(MAX - 1));
    assert_eq!(wal.append(b"new MAX").unwrap(), Lsn(MAX));
    assert!(matches!(wal.append(b"x"), Err(WalError::LsnExhausted)));
    assert_eq!(wal.commit().unwrap(), Lsn(MAX));
    drop(wal);
    let (wal, rep) = Wal::open(&f.dir, f.cfg).unwrap();
    assert_eq!(
        (rep.durable_lsn, rep.tail_state),
        (Lsn(MAX), TailState::Clean)
    );
    let got = replay(&wal);
    assert_eq!(got.len(), 4);
    assert_eq!(
        got[3],
        (MAX, b"new MAX".to_vec()),
        "the old MAX record is gone"
    );
    assert_eq!(got[2], (MAX - 1, b"new MAX - 1".to_vec()));
}

#[test]
fn c13_a_max_record_of_a_later_batch_is_judged_before_the_walk_ends() {
    // Batch 1 = MAX − 3 ..= MAX − 1, batch 2 = the single record MAX. Damage in
    // MAX − 1. The walk has no LSN after MAX to go on to; the record must be
    // judged all the same.
    let d = tmp();
    let f = fab(d.path(), CFG, MAX - 3, batches(MAX - 3, &[3, 1], P));
    f.damage(MAX - 1);
    assert_eq!(strict(&f.dir, f.cfg), (Lsn(MAX - 3), f.off(MAX - 1)));
    assert_eq!(
        refusal(&f.dir, f.cfg, "C13 (MAX of a later batch)"),
        SalvageRefusal::AcknowledgedDataFollows {
            lsn: Lsn(MAX),
            offset: f.off(MAX)
        }
    );
}

// --- C7: unchanged errors -------------------------------------------------------------

/// `open` with and without `req` must return the same thing, and an error must
/// leave the directory unchanged in both.
fn same_with_and_without(dir: &Path, cfg: WalConfig, req: Salvage, what: &str) -> String {
    let show = |r: Result<(Wal, RecoveryReport), WalError>| match r {
        Ok((wal, rep)) => format!("Ok({rep:?}, {} records)", replay(&wal).len()),
        Err(e) => format!("Err({e:?})"),
    };
    // Work on two copies: a successful open writes (the tail zeroing).
    let root = dir.parent().unwrap();
    let (a, b) = (
        root.join(format!("{what}-a")),
        root.join(format!("{what}-b")),
    );
    for c in [&a, &b] {
        std::fs::create_dir_all(c).unwrap();
        for (name, bytes) in snap(dir) {
            std::fs::write(c.join(name), bytes).unwrap();
        }
    }
    let before = snap(&a);
    let without = show(Wal::open(&a, cfg));
    let with = show(open_with(&b, cfg, req));
    assert_eq!(
        with, without,
        "{what}: a salvage request that does not name this state must not change open's result (G3)"
    );
    if with.starts_with("Err") {
        let after = snap(&b);
        assert!(
            after == before || {
                // `LOCK` may have been created by the open.
                let mut x = after.clone();
                x.remove("LOCK");
                let mut y = before.clone();
                y.remove("LOCK");
                x == y
            },
            "{what}: a failed open with a request must leave the directory unchanged"
        );
    } else {
        assert!(
            !snap(&b).keys().any(|n| n.contains(".salvag")),
            "{what}: no evidence file without a cut"
        );
    }
    with
}

/// A three-segment log (small segments), all acknowledged, written by the
/// real writer. Returns the segment bases.
fn three_segments(dir: &Path) -> (WalConfig, Vec<u64>) {
    let cfg = WalConfig {
        segment_size: 4096,
        max_record_size: 1024,
    };
    let (mut wal, _) = Wal::open(dir, cfg).unwrap();
    for lsn in 1..=9u64 {
        wal.append(&payload(0, lsn, P)).unwrap();
        wal.commit().unwrap();
    }
    drop(wal);
    let mut bases: Vec<u64> = names(dir)
        .iter()
        .filter(|n| n.len() == 24 && n.ends_with(".wal"))
        .map(|n| n[..20].parse().unwrap())
        .collect();
    bases.sort_unstable();
    assert_eq!(bases, vec![1, 4, 7], "fixture: three records per segment");
    (cfg, bases)
}

#[test]
fn c7_damage_in_a_sealed_segment_stays_corruption_whatever_the_request() {
    let d = tmp();
    let dir = d.path().join("wal");
    let (cfg, _) = three_segments(&dir);
    // Record 5: the second record of the sealed segment based at 4.
    let x = SEG_HEADER + framed(P);
    rw(&seg_path(&dir, 4))
        .write_all_at(&[0xFF; 3], x + 30)
        .unwrap();
    let want = match Wal::open(&dir, cfg) {
        Err(WalError::Corruption {
            segment, offset, ..
        }) => (segment, offset),
        other => panic!("fixture: {:?}", other.map(|(_, r)| r)),
    };
    assert_eq!(want, (Lsn(4), x));
    // The request an operator would build from that error, and others.
    for (i, req) in [
        request(want, 0),
        request((Lsn(7), x), 0),
        request((Lsn(1), x), 0),
    ]
    .into_iter()
    .enumerate()
    {
        let got = same_with_and_without(&dir, cfg, req, &format!("sealed-{i}"));
        assert!(got.starts_with("Err(Corruption"), "G11: {got}");
    }
}

#[test]
fn c7_data_after_max_stays_corruption_whatever_the_request() {
    // A run ending at MAX, then a damaged stretch and a valid record: after a
    // MAX record there is no forward scan and no salvage (G11).
    let d = tmp();
    let dir = d.path().join("wal");
    let mut recs = batches(MAX - 1, &[2], P);
    recs.push(Rec {
        lsn: MAX,
        idx: 3,
        payload: payload(0, 7, P),
    });
    recs.push(Rec {
        lsn: MAX,
        idx: 4,
        payload: payload(0, 8, P),
    });
    let f = fab(&dir, CFG, MAX - 1, recs);
    let x = f.offs[2];
    f.flip(x + 20);
    let got = same_with_and_without(&dir, CFG, request((Lsn(MAX - 1), x), 0), "after-max");
    assert!(got.starts_with("Err(Corruption"), "G11: {got}");
}

#[test]
fn c7_bad_header_and_contiguity_gap_are_returned_as_without_a_request() {
    let d = tmp();
    let dir = d.path().join("hdr");
    let (cfg, _) = three_segments(&dir);
    rw(&seg_path(&dir, 4)).write_all_at(&[0u8; 8], 0).unwrap();
    let got = same_with_and_without(&dir, cfg, request((Lsn(7), 64), 0), "bad-header");
    assert!(got.starts_with("Err(BadSegmentHeader"), "{got}");

    let dir = d.path().join("gap");
    let (cfg, _) = three_segments(&dir);
    std::fs::remove_file(seg_path(&dir, 4)).unwrap();
    let got = same_with_and_without(&dir, cfg, request((Lsn(7), 64), 0), "gap");
    assert!(got.starts_with("Err(ContiguityViolation"), "{got}");
}

#[test]
fn c7_a_tornmidlog_at_other_coordinates_is_returned_unchanged() {
    let d = tmp();
    let dir = d.path().join("wal");
    let f = torn_last_batch(&dir);
    f.zero(4096, 8192);
    let (seg, x) = strict(&dir, f.cfg);
    for (what, req) in [
        ("other-offset-below", request((seg, x - 1024), 0)),
        ("other-offset-above", request((seg, x + 8), 0)),
        ("other-offset-hit", request((seg, 8256), 0)),
        ("other-base", request((Lsn(seg.0 + 1), x), 0)),
        ("other-base-zero", request((Lsn(0), x), 0)),
    ] {
        let got = same_with_and_without(&dir, f.cfg, req, what);
        assert_eq!(
            got,
            format!("Err(TornMidLog {{ segment: {seg:?}, offset: {x} }})"),
            "{what}"
        );
    }
    // The same damage in the active segment of a three-segment log, with a
    // request that names the right offset in a sealed segment's base.
    let dir = d.path().join("multi");
    let (cfg, _) = three_segments(&dir);
    let x = SEG_HEADER + framed(P);
    rw(&seg_path(&dir, 7))
        .write_all_at(&[0xFF; 3], x + 30)
        .unwrap();
    assert_eq!(strict(&dir, cfg), (Lsn(7), x));
    let got = same_with_and_without(&dir, cfg, request((Lsn(4), x), 0), "sealed-base");
    assert!(got.starts_with("Err(TornMidLog { segment: Lsn(7)"), "{got}");
}

#[test]
fn c7_a_log_that_recovers_without_reaching_the_named_damage_returns_its_ordinary_result() {
    let d = tmp();
    // Clean.
    let dir = d.path().join("clean");
    let f = fab(&dir, CFG, 1, batches(1, &[5], P));
    let got = same_with_and_without(&dir, CFG, request((Lsn(1), f.off(3)), 5), "clean");
    assert!(
        got.contains("tail_state: Clean") && got.contains("5 records"),
        "{got}"
    );
    // A torn tail exactly at the requested coordinates is still a torn tail.
    let dir = d.path().join("torn");
    let f = fab(&dir, CFG, 1, batches(1, &[5], P));
    f.damage(5);
    let got = same_with_and_without(&dir, CFG, request((Lsn(1), f.off(5)), 4), "torn-tail");
    assert!(
        got.contains("TruncatedAt") && got.contains("4 records"),
        "{got}"
    );
}

// --- C16: the request's floor applies to every outcome --------------------------------

#[test]
fn c16_the_requests_floor_applies_when_the_request_has_no_effect() {
    let d = tmp();
    let dir = d.path().join("clean");
    let f = fab(&dir, CFG, 1, batches(1, &[5], P));
    let before = snap(&dir);
    // Coordinates that match nothing; floor above durable_lsn.
    match open_with(&dir, CFG, request((Lsn(1), f.off(3)), 6)) {
        Err(WalError::BelowAcknowledgedFloor {
            floor,
            recovered,
            tail_state,
        }) => assert_eq!(
            (floor, recovered, tail_state),
            (Lsn(6), Lsn(5), TailState::Clean)
        ),
        other => panic!(
            "C16: a clean log below the request's floor must be refused, got {:?}",
            other.map(|(_, r)| r)
        ),
    }
    assert!(snap(&dir) == before, "C16: refused, nothing written");
    // At the floor it opens.
    let (_, rep) = open_with(&dir, CFG, request((Lsn(1), f.off(3)), 5)).unwrap();
    assert_eq!(
        (rep.durable_lsn, rep.tail_state),
        (Lsn(5), TailState::Clean)
    );

    // The larger of the two floors is the effective one, in both orders.
    let r = Wal::options()
        .acknowledged_floor(Lsn(9))
        .salvage(request((Lsn(1), 64), 2))
        .open(&dir, CFG);
    assert!(
        matches!(
            r,
            Err(WalError::BelowAcknowledgedFloor { floor: Lsn(9), .. })
        ),
        "the option's floor is not lowered by the request's"
    );
    let r = Wal::options()
        .acknowledged_floor(Lsn(2))
        .salvage(request((Lsn(1), 64), 9))
        .open(&dir, CFG);
    assert!(matches!(
        r,
        Err(WalError::BelowAcknowledgedFloor { floor: Lsn(9), .. })
    ));
}

#[test]
fn c16_the_requests_floor_applies_on_a_cold_start() {
    let d = tmp();
    // An existing empty directory.
    let dir = d.path().join("empty");
    std::fs::create_dir_all(&dir).unwrap();
    match open_with(&dir, CFG, request((Lsn(1), 64), 1)) {
        Err(WalError::BelowAcknowledgedFloor {
            floor, recovered, ..
        }) => assert_eq!((floor, recovered), (Lsn(1), Lsn(0))),
        other => panic!("C16 (cold start): got {:?}", other.map(|(_, r)| r)),
    }
    assert!(
        !names(&dir).iter().any(|n| n.ends_with(".wal")),
        "C16 (cold start): no segment may be created by a refused open"
    );
    // A missing directory is not created.
    let missing = d.path().join("missing");
    assert!(matches!(
        open_with(&missing, CFG, request((Lsn(1), 64), 1)),
        Err(WalError::BelowAcknowledgedFloor { .. })
    ));
    assert!(!missing.exists());
    // Floor 0: an ordinary cold start.
    let (_, rep) = open_with(&missing, CFG, request((Lsn(1), 64), 0)).unwrap();
    assert_eq!(rep.durable_lsn, Lsn(0));
}

// --- C15: evidence details ----------------------------------------------------------

#[test]
fn c15_a_gap_in_the_evidence_numbers_is_filled_and_older_files_are_kept() {
    let d = tmp();
    let f = torn_last_batch(d.path());
    f.zero(4096, 8192);
    let x = f.off(4);
    // Names that do not count: other coordinates, a non-canonical number.
    for (name, bytes) in [
        (evidence_name(1, x, 0), &b"zero"[..]),
        (evidence_name(1, x, 2), &b"two"[..]),
        (evidence_name(1, x + 8, 1), &b"other offset"[..]),
        (evidence_name(4, x, 1), &b"other base"[..]),
        (
            format!("{}01", evidence_name(1, x, 0).trim_end_matches('0')),
            &b"not canonical"[..],
        ),
    ] {
        std::fs::write(f.dir.join(name), bytes).unwrap();
    }
    let (cut, _wal) = accepted(&f.dir, f.cfg, 3, "C15 (gap)");
    assert_eq!(cut.evidence_seq, 1, "the smallest free number is used");
    // `accepted` checked that every pre-existing file is unchanged.
    let s = snap(&f.dir);
    assert_eq!(s[&evidence_name(1, x, 0)], b"zero");
    assert_eq!(s[&evidence_name(1, x, 2)], b"two");
}

#[test]
fn c15_a_leftover_salvaging_file_is_truncated() {
    let d = tmp();
    let f = torn_last_batch(d.path());
    f.zero(4096, 8192);
    // Longer than the tail, so a file that was not truncated shows.
    std::fs::write(
        f.dir.join("00000000000000000001.wal.salvaging"),
        vec![0xABu8; SEG as usize + 4096],
    )
    .unwrap();
    // `accepted` asserts the evidence file is exactly the tail and that no
    // `.salvaging` file is left. The leftover is the one file a salvage may
    // replace, so it is removed from the "unchanged" comparison by renaming
    // expectations: check by hand.
    let at = strict(&f.dir, f.cfg);
    let old = f.image();
    let (_, rep) = open_with(&f.dir, f.cfg, request(at, 0)).unwrap();
    assert!(matches!(
        rep.tail_state,
        TailState::Salvaged {
            evidence_seq: 0,
            ..
        }
    ));
    let s = snap(&f.dir);
    assert!(!s.keys().any(|n| n.ends_with(".salvaging")));
    assert!(s[&evidence_name(1, at.1, 0)] == old[at.1 as usize..]);
}

#[test]
fn c15_a_physically_short_active_segment_is_copied_to_its_end_then_zero_extended() {
    let d = tmp();
    let f = torn_last_batch(d.path());
    f.zero(4096, 8192);
    // The file ends inside record 15, far below segment_size.
    let short = f.off(15) + 300;
    rw(&f.seg()).set_len(short).unwrap();
    let old = f.image();
    assert_eq!(old.len() as u64, short);
    let (cut, _wal) = accepted(&f.dir, f.cfg, 3, "C15 (short segment)");
    // `accepted` checked: evidence = old[X..short], segment back at
    // segment_size and zero from X.
    assert_eq!(
        snap(&f.dir)[&evidence_name(1, cut.x, 0)].len() as u64,
        short - cut.x
    );
    // Records 9..=14 are whole; 15 is cut by the end of the file.
    assert_eq!((cut.valid_dropped, cut.last_valid_dropped), (6, 14));
}

#[test]
fn c15_the_evidence_copy_of_a_tail_longer_than_one_chunk_is_complete() {
    // The tail is `segment_size − X` = more than three 64 KiB chunks, with
    // records in the second and third chunk.
    let d = tmp();
    let f = fab(d.path(), CFG, 1, batches(1, &[3, 200], P));
    f.damage(4);
    assert!(f.end() > 3 * 64 * 1024);
    let old = f.image();
    let (cut, _wal) = accepted(&f.dir, f.cfg, 3, "C15 (long tail)");
    let ev = &snap(&f.dir)[&evidence_name(1, cut.x, 0)];
    assert_eq!(ev.len() as u64, SEG - cut.x);
    for chunk in 1..4usize {
        let at = chunk * 64 * 1024 + 512;
        assert!(
            ev[at..at + 1024] == old[cut.x as usize + at..cut.x as usize + at + 1024]
                && ev[at..at + 1024].iter().any(|&b| b != 0),
            "chunk {chunk} of the evidence copy"
        );
    }
    assert_eq!(cut.valid_dropped, 199);
}

#[test]
fn c15_checkpoint_rolls_and_reopens_never_touch_an_evidence_file() {
    let d = tmp();
    let cfg = WalConfig {
        segment_size: 8192,
        max_record_size: 1024,
    };
    let f = fab(d.path(), cfg, 1, batches(1, &[2, 4], P));
    f.damage(3);
    let (cut, mut wal) = accepted(&f.dir, cfg, 2, "C15 (lifecycle)");
    let ev_name = evidence_name(1, cut.x, 0);
    let ev = snap(&f.dir)[&ev_name].clone();
    assert_eq!(ev.len() as u64, 8192 - cut.x);
    // Roll several times, then checkpoint away the salvaged segment.
    for lsn in 3..=40u64 {
        assert_eq!(wal.append(&payload(1, lsn, P)).unwrap(), Lsn(lsn));
        wal.commit().unwrap();
    }
    assert!(names(&f.dir).iter().filter(|n| n.ends_with(".wal")).count() >= 4);
    wal.checkpoint(Lsn(30)).unwrap();
    assert!(
        !seg_path(&f.dir, 1).exists(),
        "the salvaged segment was checkpointed"
    );
    assert!(
        snap(&f.dir)[&ev_name] == ev,
        "checkpoint and rolls leave the evidence file alone"
    );
    drop(wal);
    let (wal, rep) = Wal::open(&f.dir, cfg).unwrap();
    assert_eq!(
        (rep.durable_lsn, rep.tail_state),
        (Lsn(40), TailState::Clean)
    );
    assert!(rep.oldest_lsn > Lsn(1));
    drop(wal);
    assert!(
        snap(&f.dir)[&ev_name] == ev,
        "a reopen leaves the evidence file alone"
    );
}

// --- C9: the verdict property ---------------------------------------------------------

const C9_CFG: WalConfig = WalConfig {
    segment_size: 64 * 1024,
    max_record_size: 256,
};

#[derive(Debug, Clone)]
struct C9Case {
    /// Payload lengths per batch.
    batches: Vec<Vec<usize>>,
    /// Start of the damaged range, as a fraction of the record area.
    start: u16,
    len: u16,
    zero: bool,
    /// Aim the damage at the last batch (half of the cases; otherwise the
    /// accepted arm is reached too rarely to count on).
    in_last: bool,
}

fn c9_case() -> impl Strategy<Value = C9Case> {
    (
        prop::collection::vec(prop::collection::vec(0usize..=256, 1..7), 2..7),
        any::<u16>(),
        1u16..500,
        any::<bool>(),
        any::<bool>(),
    )
        .prop_map(|(batches, start, len, zero, in_last)| C9Case {
            batches,
            start,
            len,
            zero,
            in_last,
        })
}

/// Which arm of the property a case exercised.
#[derive(Debug, PartialEq, Eq)]
enum Arm {
    NotTornMidLog,
    LastBatchAccepted,
    LaterBatchRefused,
    Other,
}

fn c9_run(case: &C9Case) -> Result<Arm, TestCaseError> {
    let d = tmp();
    let dir = d.path();
    // The real writer lays the log down; the model keeps offsets and batches.
    let (mut wal, _) = Wal::open(dir, C9_CFG).unwrap();
    // (offset, end, batch number, payload)
    let mut model: Vec<(u64, u64, usize, Vec<u8>)> = Vec::new();
    let mut off = SEG_HEADER;
    for (b, lens) in case.batches.iter().enumerate() {
        for &len in lens {
            let lsn = model.len() as u64 + 1;
            let p = payload(0, lsn, len);
            wal.append(&p).unwrap();
            model.push((off, off + framed(len), b, p));
            off += framed(len);
        }
        wal.commit().unwrap();
    }
    drop(wal);
    let end = off;
    let last_batch = case.batches.len() - 1;

    // One damaged range inside the record area.
    let area = if case.in_last {
        model.iter().find(|r| r.2 == last_batch).unwrap().0
    } else {
        SEG_HEADER
    };
    let from = area + u64::from(case.start) % (end - area);
    let to = (from + u64::from(case.len)).min(end);
    let f = rw(&seg_path(dir, 1));
    let mut bytes = vec![0u8; (to - from) as usize];
    if !case.zero {
        f.read_exact_at(&mut bytes, from).unwrap();
        for (i, b) in bytes.iter_mut().enumerate() {
            *b ^= 0x80 | (i as u8 & 0x3F) | 1;
        }
    }
    let pristine = std::fs::read(seg_path(dir, 1)).unwrap();
    f.write_all_at(&bytes, from).unwrap();
    let damaged = std::fs::read(seg_path(dir, 1)).unwrap();
    // The records whose bytes really changed (a zeroed range can fall on
    // padding, which is zero already).
    let changed = |r: &(u64, u64, usize, Vec<u8>)| {
        pristine[r.0 as usize..r.1 as usize] != damaged[r.0 as usize..r.1 as usize]
    };

    let (seg, x) = match Wal::open(dir, C9_CFG) {
        Err(WalError::TornMidLog { segment, offset }) => (segment, offset),
        _ => return Ok(Arm::NotTornMidLog),
    };
    // The first record the damage touches is where recovery stops.
    let e = model.iter().position(changed).unwrap();
    prop_assert_eq!(x, model[e].0, "TornMidLog names the first damaged record");
    let confined_to_last = model[e].2 == last_batch;
    // A whole record of a later batch after the damage.
    let later_survivor = model
        .iter()
        .skip(e)
        .any(|r| r.2 > model[e].2 && !changed(r));

    let res = open_with(dir, C9_CFG, request((seg, x), 0));
    if confined_to_last {
        let (wal, rep) = match res {
            Ok(v) => v,
            Err(err) => {
                return Err(TestCaseError::fail(format!(
                    "damage confined to the last batch must be accepted, got {err:?}"
                )));
            }
        };
        prop_assert_eq!(
            rep.durable_lsn.0,
            e as u64,
            "the result is the model's prefix"
        );
        let salvaged = matches!(rep.tail_state, TailState::Salvaged { .. });
        prop_assert!(salvaged);
        let want: Vec<(u64, Vec<u8>)> = model[..e]
            .iter()
            .enumerate()
            .map(|(i, r)| (i as u64 + 1, r.3.clone()))
            .collect();
        prop_assert_eq!(replay(&wal), want);
        Ok(Arm::LastBatchAccepted)
    } else if later_survivor {
        match res {
            Err(WalError::SalvageRefused {
                reason: SalvageRefusal::AcknowledgedDataFollows { lsn, offset },
                ..
            }) => {
                let w = &model[lsn.0 as usize - 1];
                prop_assert_eq!(offset, w.0);
                prop_assert!(w.2 > model[e].2, "the witness is of a later batch");
            }
            other => {
                return Err(TestCaseError::fail(format!(
                    "a whole record of a later batch survives after the damage: the salvage \
                     must be refused with AcknowledgedDataFollows, got {:?}",
                    other.map(|(_, r)| r)
                )));
            }
        }
        Ok(Arm::LaterBatchRefused)
    } else {
        Ok(Arm::Other)
    }
}

#[test]
fn c9_verdict_property() {
    let cases: u32 = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(600);
    let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let counts = std::cell::RefCell::new((0u32, 0u32, 0u32));
    runner
        .run(&c9_case(), |case| {
            let arm = c9_run(&case)?;
            let mut c = counts.borrow_mut();
            match arm {
                Arm::LastBatchAccepted => c.0 += 1,
                Arm::LaterBatchRefused => c.1 += 1,
                _ => c.2 += 1,
            }
            Ok(())
        })
        .unwrap();
    let (accepted, refused, other) = *counts.borrow();
    println!("C9: {accepted} accepted, {refused} refused, {other} other, of {cases}");
    assert!(
        accepted * 40 >= cases && refused * 40 >= cases,
        "C9 is vacuous: of {cases} cases only {accepted} reached the accepted arm and \
         {refused} the refused arm"
    );
}
