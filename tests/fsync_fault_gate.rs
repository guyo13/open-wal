//! §12 fsync-failure poison gate — M8 / §14.8 H3 (state-machine half).
//!
//! These exercise the §12 *poison state machine* on real storage by making the
//! WAL's commit data sync (libc `fdatasync`) return EIO via an `LD_PRELOAD` shim
//! (`tests/fault/eio_preload.c`). They assert that a failed `fdatasync`:
//!   - surfaces `FsyncFailed` (or `Io` for the roll's segment-create sync);
//!   - does **not** advance `durable_lsn` past the last successfully-synced
//!     segment (the split-batch partial-advance — D-/§12);
//!   - **poisons** the handle, so every subsequent `append`/`commit` is `Poisoned`.
//!
//! SCOPE — this is an APPLICATION-LOGIC test, NOT a durability test, and NOT a
//! substitute for the §14.8 H3 dm-flakey / power-pull gold path. The shim returns
//! a *fake* EIO with the data still in cache; it proves "we poison on EIO", not
//! "we correctly treat the data as already-gone" (the fsyncgate property only real
//! hardware / dm-flakey validates). It also only intercepts the libc `fdatasync`
//! symbol — the WAL's directory fsync uses rustix raw syscalls and is not
//! interceptable here (so the dir-fsync poison path and §14.4d stay dm-flakey-only,
//! OPEN-pending-owner-hardware). See `docs/m8-runbook.md`.
//!
//! `#[ignore]` by default — they require the shim preloaded and two env vars, set
//! by the harness. Run them with:
//! ```text
//! scripts/m8/fsync-fault.sh        # builds the shim + runs this suite
//! ```
//! Running them WITHOUT the shim is not a vacuous pass: the anti-vacuous guard
//! (`assert_injection_fired`) fails loudly because no EIO was injected.
//!
//! Env (set by the harness):
//!   - `WAL_FAULT_ARM`   — arm-file path; write `K` to let the next `K` fdatasync
//!     calls pass then fail the `(K+1)`th with EIO (one-shot).
//!   - `WAL_FAULT_COUNT` — counter-file path the shim bumps on each injected EIO.

use std::path::{Path, PathBuf};

use open_wal::{Lsn, ReaderPos, Wal, WalConfig, WalError};

/// The independent record encoder (spec §5.3, no production code) used to
/// prove from a file image that a failed commit left valid records behind.
mod torn_common;

fn arm_path() -> PathBuf {
    PathBuf::from(env("WAL_FAULT_ARM"))
}

fn count_path() -> PathBuf {
    PathBuf::from(env("WAL_FAULT_COUNT"))
}

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| {
        panic!("{name} must be set; run this gate via scripts/m8/fsync-fault.sh (not bare `cargo test`)")
    })
}

/// Clear any stale arm and zero the injection counter. Called at the start of
/// each test; with `--test-threads=1` the shared arm/count files are race-free.
fn reset() {
    let _ = std::fs::remove_file(arm_path());
    std::fs::write(count_path(), b"0\n").unwrap();
}

/// Arm the shim to let `k` fdatasync calls pass, then fail the next with EIO.
fn arm(k: u64) {
    std::fs::write(arm_path(), format!("{k}\n")).unwrap();
}

/// Number of EIOs the shim has injected since the last `reset`.
fn injection_count() -> u64 {
    std::fs::read_to_string(count_path())
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

/// The anti-vacuous guard: prove the shim actually fired. A zero count means
/// interception silently failed (e.g. the gate was run without `LD_PRELOAD`) and
/// the test verified NOTHING — that must be a loud failure, never a pass.
fn assert_injection_fired(expected_at_least: u64) {
    let got = injection_count();
    assert!(
        got >= expected_at_least,
        "ANTI-VACUOUS GUARD: the EIO shim injected {got} faults (expected >= {expected_at_least}). \
         The fsync-failure was never actually injected, so this test verified nothing. \
         Run via scripts/m8/fsync-fault.sh so LD_PRELOAD={{eio_preload.so}} is set."
    );
}

/// `EIO` as [`std::io::Error::raw_os_error`] reports it — what the shim sets.
const EIO: i32 = rustix::io::Errno::IO.raw_os_error();

/// O1a (audit F11): `FsyncFailed` carries the OS error of the failed sync. The
/// shim fails the sync with `EIO`, so that — not a fabricated error — is what
/// the variant must hold and what `source()` must return.
fn assert_carries_eio(e: &WalError, what: &str) {
    let WalError::FsyncFailed(io) = e else {
        panic!("{what}: expected FsyncFailed, got {e:?}");
    };
    assert_eq!(
        io.raw_os_error(),
        Some(EIO),
        "{what}: FsyncFailed must carry the errno of the failed sync (EIO), got {io:?}"
    );
    let source = std::error::Error::source(e)
        .and_then(|s| s.downcast_ref::<std::io::Error>())
        .unwrap_or_else(|| panic!("{what}: FsyncFailed must expose the OS error as source()"));
    assert_eq!(source.raw_os_error(), Some(EIO), "{what}: source()");
}

fn tmp_wal_dir(tag: &str) -> PathBuf {
    // H3 is a logic test of the §12 state machine, so the WAL dir does not need
    // durable storage — std temp (ext4 here) is fine. Unique per test/pid.
    let dir = std::env::temp_dir().join(format!("wal-m8-h3-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Single-segment commit whose data `fdatasync` fails ⇒ `FsyncFailed`, no
/// durable advance, handle poisoned (§12).
#[test]
#[ignore = "requires the eio_preload shim via scripts/m8/fsync-fault.sh"]
fn single_segment_fsync_failure_poisons() {
    reset();
    let dir = tmp_wal_dir("single");
    let cfg = WalConfig {
        segment_size: 4096,
        max_record_size: 256,
    };
    let (mut wal, _) = Wal::open(&dir, cfg).unwrap();
    wal.append(b"only-record").unwrap();

    // Arm AFTER open (so the cold-start segment-create sync already passed), to
    // fail the very next fdatasync — the commit's record data sync.
    arm(0);
    let r = wal.commit();

    assert!(
        matches!(r, Err(WalError::FsyncFailed(_))),
        "expected FsyncFailed, got {r:?}"
    );
    assert_carries_eio(r.as_ref().unwrap_err(), "single-segment commit");
    assert_eq!(wal.durable_lsn(), Lsn(0), "durable_lsn must not advance");
    assert!(matches!(wal.append(b"x"), Err(WalError::Poisoned)));
    assert!(matches!(wal.commit(), Err(WalError::Poisoned)));
    assert_injection_fired(1);
}

/// Split-batch: a single commit spans two segments; the **second segment's record
/// `fdatasync` fails** while the first already synced. Asserts the §14.8 H3
/// wording: `durable_lsn` rests at the **first segment's max** (partial advance —
/// not 0, not the full batch), then the handle is poisoned.
///
/// Config: `segment_size = 112` ⇒ 48 usable bytes after the 64-byte header = exactly
/// one 32-byte framed record (20 header + 9 payload + 3 pad). Two records ⇒ the
/// commit writes record 1 to segment 1, rolls, writes record 2 to segment 2. The
/// fdatasync sequence is: (1) seg1 record sync, (2) seg2 create sync, (3) seg2
/// record sync. Arming `K = 2` passes (1) and (2) and fails (3).
#[test]
#[ignore = "requires the eio_preload shim via scripts/m8/fsync-fault.sh"]
fn split_batch_second_segment_fsync_failure_rests_at_seg1_max() {
    reset();
    let dir = tmp_wal_dir("split");
    let cfg = WalConfig {
        segment_size: 112,
        max_record_size: 21,
    };
    let (mut wal, _) = Wal::open(&dir, cfg).unwrap();
    assert_eq!(wal.append(b"rec-00001").unwrap(), Lsn(1)); // 9-byte payload ⇒ 32 framed
    assert_eq!(wal.append(b"rec-00002").unwrap(), Lsn(2));

    arm(2); // pass seg1-record-sync + seg2-create-sync, fail seg2-record-sync
    let r = wal.commit();

    assert!(
        matches!(r, Err(WalError::FsyncFailed(_))),
        "expected FsyncFailed at seg2 record sync, got {r:?}"
    );
    assert_carries_eio(r.as_ref().unwrap_err(), "split commit, second segment");
    assert_eq!(
        wal.durable_lsn(),
        Lsn(1),
        "durable_lsn must rest at seg1's max (partial advance), not 0 and not 2"
    );
    assert!(matches!(wal.append(b"x"), Err(WalError::Poisoned)));
    assert!(matches!(wal.commit(), Err(WalError::Poisoned)));
    assert_injection_fired(1);
}

/// Split-batch variant: the **roll's segment-create `fdatasync` fails** (the sync
/// that makes the new segment's header + pre-allocated zeros durable). The first
/// segment is already durable, so `durable_lsn` again rests at seg1's max; the
/// create error surfaces as `Io` and the handle is poisoned (§12). Same config as
/// above; arming `K = 1` passes (1) seg1 record sync and fails (2) seg2 create sync.
#[test]
#[ignore = "requires the eio_preload shim via scripts/m8/fsync-fault.sh"]
fn split_batch_roll_create_fsync_failure_rests_at_seg1_max() {
    reset();
    let dir = tmp_wal_dir("roll");
    let cfg = WalConfig {
        segment_size: 112,
        max_record_size: 21,
    };
    let (mut wal, _) = Wal::open(&dir, cfg).unwrap();
    wal.append(b"rec-00001").unwrap();
    wal.append(b"rec-00002").unwrap();

    arm(1); // pass seg1-record-sync, fail seg2-create-sync (during roll)
    let r = wal.commit();

    assert!(
        matches!(r, Err(WalError::Io(_))),
        "expected Io from the failed segment-create sync, got {r:?}"
    );
    assert_eq!(
        wal.durable_lsn(),
        Lsn(1),
        "durable_lsn must rest at seg1's max even when the roll's create sync fails"
    );
    assert!(matches!(wal.append(b"x"), Err(WalError::Poisoned)));
    assert!(matches!(wal.commit(), Err(WalError::Poisoned)));
    assert_injection_fired(1);
}

/// **K3 — a failing sync at `open`** (§8.1 step 5, §12). When `open` recovers an
/// existing log it syncs every retained segment before it reports `durable_lsn`;
/// a failure of any of those syncs must fail the `open` with `FsyncFailed` — it
/// must never be swallowed — and, as no handle exists, must leave the directory
/// lock released.
///
/// The log has three segments (one record each, same config as the split-batch
/// tests). A clean reopen issues no other libc `fdatasync` before the recovered
/// log's syncs, which go in ascending segment order, so `arm(k)` fails the sync
/// of segment `k + 1`: `k = 0, 1` are the two sealed segments, `k = 2` the active
/// one.
///
/// NOT covered: a failing **directory** fsync at open. It is a raw syscall
/// (rustix), which this libc shim cannot intercept — same boundary as the roll's
/// directory fsync above.
#[test]
#[ignore = "requires the eio_preload shim via scripts/m8/fsync-fault.sh"]
fn open_sync_failure_fails_open_and_releases_the_lock() {
    reset();
    let dir = tmp_wal_dir("open-sync");
    let cfg = WalConfig {
        segment_size: 112,
        max_record_size: 21,
    };
    {
        let (mut wal, _) = Wal::open(&dir, cfg).unwrap();
        for i in 1..=3u64 {
            assert_eq!(
                wal.append(format!("rec-{i:05}").as_bytes()).unwrap(),
                Lsn(i)
            );
        }
        assert_eq!(wal.commit().unwrap(), Lsn(3));
    }
    let segments = std::fs::read_dir(&dir)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".wal")
        })
        .count();
    assert_eq!(segments, 3, "fixture: one record per segment");

    for k in 0..3u64 {
        reset();
        arm(k); // pass the syncs of segments 1..=k, fail segment k + 1's
        let r = Wal::open(&dir, cfg);
        assert!(
            matches!(r, Err(WalError::FsyncFailed(_))),
            "arm({k}): open must fail with FsyncFailed when the sync of segment {} fails, got {:?}",
            k + 1,
            r.as_ref().map(|(_, report)| report.durable_lsn)
        );
        // `k = 0, 1` fail a sealed segment's sync, `k = 2` the active one's:
        // the two sites of `sync_recovered_log`.
        if let Err(e) = &r {
            assert_carries_eio(e, &format!("arm({k}): open"));
        }
        drop(r);
        assert_eq!(
            injection_count(),
            1,
            "arm({k}): the shim must have injected exactly one EIO"
        );

        // The failed open held the directory lock; it must be gone. The shim is
        // one-shot, so this open's syncs pass.
        match Wal::open(&dir, cfg) {
            Ok((wal, report)) => {
                assert_eq!(report.durable_lsn, Lsn(3));
                assert_eq!(wal.durable_lsn(), Lsn(3));
            }
            Err(WalError::Locked) => {
                panic!("arm({k}): the failed open left the directory lock held")
            }
            Err(e) => panic!("arm({k}): the un-armed open after a failed one failed: {e:?}"),
        }
        assert_eq!(
            injection_count(),
            1,
            "arm({k}): one-shot — no further EIO expected"
        );
    }
    assert_injection_fired(1);
}

// ---------------------------------------------------------------------------
// Audit F5 (§15.2): the reader stops at `durable_lsn`. A failed commit leaves
// CRC-valid records in the files that were written and never made durable; no
// reader on that (poisoned) handle may yield them. O2a / O2b of kickoff O; the
// shim-free half (O2c) is `tests/reader_durable_bound.rs`.
// ---------------------------------------------------------------------------

/// 40-byte payloads frame to 64 bytes.
const F5_LEN: usize = 40;
const F5_FRAMED: usize = 64;

fn f5_payload(lsn: u64) -> Vec<u8> {
    torn_common::payload(0, lsn, F5_LEN)
}

fn seg_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.wal"))
}

/// Anti-vacuity: the image of segment `base` holds exactly the records
/// `from..=to` at byte offset `offset`, as the independent encoder builds them
/// (header, LSN, payload, padding and CRC all equal ⇒ each is CRC-valid).
fn assert_records_on_file(
    dir: &Path,
    base: u64,
    offset: usize,
    from: u64,
    to: u64,
    batch_first: u64,
    what: &str,
) {
    let img = std::fs::read(seg_path(dir, base))
        .unwrap_or_else(|e| panic!("{what}: segment {base} is missing: {e}"));
    let want = torn_common::encode_run(from, to, F5_LEN, &[batch_first]);
    assert_eq!(want.len(), (to - from + 1) as usize * F5_FRAMED);
    assert!(
        img.len() >= offset + want.len() && img[offset..offset + want.len()] == want[..],
        "{what}: PRECONDITION — segment {base} must hold the valid records {from}..={to} at \
         offset {offset} (written by the failed commit); otherwise this test verifies nothing"
    );
}

/// Drain a reader into `(lsn, payload)` pairs and return its final `position()`.
fn drain(mut r: open_wal::Reader<'_>, what: &str) -> (Vec<(u64, Vec<u8>)>, Option<ReaderPos>) {
    let mut out = Vec::new();
    while let Some(item) = r.next() {
        let (lsn, p) = item.unwrap_or_else(|e| panic!("{what}: reader error {e:?}"));
        out.push((lsn.0, p.to_vec()));
    }
    // A second call stays at the end.
    assert!(r.next().is_none(), "{what}: the stream stays ended");
    (out, r.position())
}

fn f5_records(from: u64, to: u64) -> Vec<(u64, Vec<u8>)> {
    (from..=to).map(|l| (l, f5_payload(l))).collect()
}

/// **O2a.** Three records committed; a position taken at the end of the log;
/// three more appended; the commit's only sync fails. Records 4–6 are in the
/// file and valid. On the same handle: `reader_from` yields exactly 1–3,
/// `reader_at(pos)` (rule 4: the record at the position carries its LSN) yields
/// nothing, and neither reader is resumable afterwards.
#[test]
#[ignore = "requires the eio_preload shim via scripts/m8/fsync-fault.sh"]
fn o2a_reader_stops_at_durable_after_a_failed_commit() {
    reset();
    let dir = tmp_wal_dir("f5-single");
    let cfg = WalConfig {
        segment_size: 4096,
        max_record_size: 256,
    };
    let (mut wal, _) = Wal::open(&dir, cfg).unwrap();
    for l in 1..=3u64 {
        assert_eq!(wal.append(&f5_payload(l)).unwrap(), Lsn(l));
    }
    assert_eq!(wal.commit().unwrap(), Lsn(3));

    // The end-of-log position of the healthy handle.
    let (got, pos) = drain(wal.reader_from(Lsn(0)).unwrap(), "before the failure");
    assert_eq!(got, f5_records(1, 3));
    let pos = pos.expect("a clean end of log has a position");
    assert_eq!(pos.next_lsn(), Lsn(4));

    for l in 4..=6u64 {
        assert_eq!(wal.append(&f5_payload(l)).unwrap(), Lsn(l));
    }
    arm(0); // fail the commit's record sync
    let r = wal.commit();
    assert!(
        matches!(r, Err(WalError::FsyncFailed(_))),
        "expected FsyncFailed, got {r:?}"
    );
    assert_injection_fired(1);
    assert_eq!(wal.durable_lsn(), Lsn(3), "durable_lsn must not advance");
    assert_eq!(wal.last_lsn(), Lsn(6));

    // Records 1–3 end at 64 + 3 × 64; 4–6 follow, written and not durable.
    assert_records_on_file(&dir, 1, 64 + 3 * F5_FRAMED, 4, 6, 4, "O2a");

    let (got, end) = drain(wal.reader_from(Lsn(0)).unwrap(), "reader_from(0)");
    assert_eq!(
        got,
        f5_records(1, 3),
        "O2a: reader_from must yield exactly the durable records 1..=3; records above \
         durable_lsn are written but not durable and must never be yielded (§15.2)"
    );
    assert_eq!(
        end, None,
        "O2a: a reader that stopped at the durable bound is not resumable"
    );

    let (got, end) = drain(wal.reader_from(Lsn(4)).unwrap(), "reader_from(4)");
    assert_eq!(got, vec![], "O2a: reader_from(durable + 1) yields nothing");
    assert_eq!(end, None, "O2a: reader_from(durable + 1) is not resumable");

    let at = wal.reader_at(pos).expect(
        "reader_at accepts the genuine end position (rule 4: the record there carries LSN 4)",
    );
    let (got, end) = drain(at, "reader_at(end position)");
    assert_eq!(
        got,
        vec![],
        "O2a: reader_at at the pre-failure end position must yield nothing: record 4 is \
         above durable_lsn (§15.2)"
    );
    assert_eq!(
        end, None,
        "O2a: reader_at stopped at the durable bound, so it is not resumable"
    );
    assert_eq!(wal.durable_lsn(), Lsn(3));
}

/// 160-byte segments hold exactly three 32-byte frames (9-byte payloads).
fn f5_small_cfg() -> WalConfig {
    WalConfig {
        segment_size: 160,
        max_record_size: 21,
    }
}

fn small_payload(lsn: u64) -> Vec<u8> {
    torn_common::payload(0, lsn, 9)
}

fn small_records(from: u64, to: u64) -> Vec<(u64, Vec<u8>)> {
    (from..=to).map(|l| (l, small_payload(l))).collect()
}

fn assert_small_records_on_file(
    dir: &Path,
    base: u64,
    offset: usize,
    from: u64,
    to: u64,
    batch_first: u64,
    what: &str,
) {
    let img = std::fs::read(seg_path(dir, base))
        .unwrap_or_else(|e| panic!("{what}: segment {base} is missing: {e}"));
    let want = torn_common::encode_run(from, to, 9, &[batch_first]);
    assert_eq!(want.len(), (to - from + 1) as usize * 32);
    assert!(
        img.len() >= offset + want.len() && img[offset..offset + want.len()] == want[..],
        "{what}: PRECONDITION — segment {base} must hold the valid records {from}..={to} at \
         offset {offset}; otherwise this test verifies nothing"
    );
}

/// **O2b.** The first segment is full (records 1–3) and a position is taken at
/// its end. The next commit rolls: it creates the second segment (base 4),
/// writes records 4–5 there, and **the second segment's record sync fails**.
/// `durable_lsn` stays 3. The reader yields exactly the first segment's records
/// and no record of the second segment — it does open that segment and read its
/// first record, which is how it meets the bound. `reader_at(pos)` yields
/// nothing: after the roll the position's `next_lsn` (4) is the new segment's
/// base, so it is built by `reader_at`'s rule 2 (`Reader::new`), the path O2a's
/// position does not reach.
#[test]
#[ignore = "requires the eio_preload shim via scripts/m8/fsync-fault.sh"]
fn o2b_reader_yields_nothing_of_a_second_segment_whose_sync_failed() {
    reset();
    let dir = tmp_wal_dir("f5-roll");
    let cfg = f5_small_cfg();
    let (mut wal, _) = Wal::open(&dir, cfg).unwrap();
    for l in 1..=3u64 {
        assert_eq!(wal.append(&small_payload(l)).unwrap(), Lsn(l));
    }
    assert_eq!(wal.commit().unwrap(), Lsn(3));
    assert!(!seg_path(&dir, 4).exists(), "fixture: one full segment");

    let (got, pos) = drain(wal.reader_from(Lsn(0)).unwrap(), "before the failure");
    assert_eq!(got, small_records(1, 3));
    let pos = pos.expect("the end of the first segment is a clean end of log");
    assert_eq!(pos.next_lsn(), Lsn(4));

    for l in 4..=5u64 {
        assert_eq!(wal.append(&small_payload(l)).unwrap(), Lsn(l));
    }
    // Syncs of this commit: (1) the new segment's create sync, (2) its record
    // sync. Pass (1), fail (2).
    arm(1);
    let r = wal.commit();
    assert!(
        matches!(r, Err(WalError::FsyncFailed(_))),
        "expected FsyncFailed at the second segment's record sync, got {r:?}"
    );
    assert_injection_fired(1);
    assert_eq!(wal.durable_lsn(), Lsn(3));

    assert_small_records_on_file(&dir, 4, 64, 4, 5, 4, "O2b");

    let (got, end) = drain(wal.reader_from(Lsn(0)).unwrap(), "reader_from(0)");
    assert_eq!(
        got,
        small_records(1, 3),
        "O2b: the reader must yield exactly the first segment's records and none of the \
         second segment, whose sync failed (§15.2)"
    );
    assert_eq!(
        end, None,
        "O2b: stopped at the durable bound ⇒ not resumable"
    );

    let at = wal
        .reader_at(pos)
        .expect("reader_at accepts the position (rule 2: next_lsn is the new segment's base)");
    let (got, end) = drain(at, "reader_at(end of first segment)");
    assert_eq!(
        got,
        vec![],
        "O2b: reader_at at the end of the first segment (rule 2 after the roll) must yield \
         nothing of the second segment (§15.2)"
    );
    assert_eq!(end, None, "O2b: reader_at stopped at the durable bound");
}

/// O2b, a batch that really splits (not in the kickoff's list; see the PR): the
/// first segment takes record 3 of the batch and syncs — `durable_lsn` advances
/// to 3 although `commit` returns an error — then the second segment's record
/// sync fails. Readers yield through 3, the first segment's last record, and
/// nothing of the second segment. The position taken before the commit names
/// record 3 inside the first segment (rule 4).
#[test]
#[ignore = "requires the eio_preload shim via scripts/m8/fsync-fault.sh"]
fn o2b_split_batch_reader_stops_at_the_first_segments_last_record() {
    reset();
    let dir = tmp_wal_dir("f5-split");
    let cfg = f5_small_cfg();
    let (mut wal, _) = Wal::open(&dir, cfg).unwrap();
    for l in 1..=2u64 {
        assert_eq!(wal.append(&small_payload(l)).unwrap(), Lsn(l));
    }
    assert_eq!(wal.commit().unwrap(), Lsn(2));
    let (got, pos) = drain(wal.reader_from(Lsn(0)).unwrap(), "before the failure");
    assert_eq!(got, small_records(1, 2));
    let pos = pos.expect("clean end of log");
    assert_eq!(pos.next_lsn(), Lsn(3));

    for l in 3..=5u64 {
        assert_eq!(wal.append(&small_payload(l)).unwrap(), Lsn(l));
    }
    // (1) first segment's record sync, (2) second segment's create sync,
    // (3) second segment's record sync: fail (3).
    arm(2);
    let r = wal.commit();
    assert!(
        matches!(r, Err(WalError::FsyncFailed(_))),
        "expected FsyncFailed at the second segment's record sync, got {r:?}"
    );
    assert_injection_fired(1);
    assert_eq!(
        wal.durable_lsn(),
        Lsn(3),
        "the first segment's part of the batch was synced"
    );
    assert_small_records_on_file(&dir, 4, 64, 4, 5, 3, "O2b (split)");

    let (got, end) = drain(wal.reader_from(Lsn(0)).unwrap(), "reader_from(0)");
    assert_eq!(
        got,
        small_records(1, 3),
        "O2b (split): exactly through the first segment's last record"
    );
    assert_eq!(end, None);

    let (got, end) = drain(wal.reader_at(pos).unwrap(), "reader_at(pos)");
    assert_eq!(
        got,
        small_records(3, 3),
        "O2b (split): reader_at resumes with the record that did become durable, and stops"
    );
    assert_eq!(end, None);
}
