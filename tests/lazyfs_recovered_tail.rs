//! LazyFS power-loss gate — **K1: `open` makes a recovered log durable before it
//! reports `durable_lsn`** (§8.1 step 5, §14.4b; D1, D3).
//!
//! Recovery *reads* a log; what it reads may never have reached stable storage
//! (records written by a process that died before its `fdatasync` returned, a
//! backup copied in with plain writes, a segment sealed by an empty-prefix roll).
//! The rule under test: when `open` recovers an existing log it syncs **every
//! retained segment** and fsyncs the directory before it returns, so nothing it
//! reports as durable can be lost by a later power loss.
//!
//! Each test puts bytes on the LazyFS mount that are **in the page cache only**
//! (written through a plain handle, never synced), lets `open` recover them, then
//! drops LazyFS's cache (`clear-cache` = power loss) and checks that what `open`
//! reported is still there.
//!
//! Fabrication uses only the public API (the gate script builds without the
//! `fuzzing` feature): the full record set is written by a real `Wal` in a scratch
//! directory **off** LazyFS, and the bytes of the extra records are copied from
//! that segment to the same offsets of the LazyFS segment. Records carry nothing
//! but their LSN, payload and CRC, so the scratch bytes are exactly what the
//! LazyFS writer would have written; each test asserts that on the committed
//! prefix before relying on it.
//!
//! Same environment contract as `tests/lazyfs_gate.rs` (`#[ignore]` by default;
//! driven by `LAZYFS_MNT` / `LAZYFS_FIFO` / `LAZYFS_LOG`; single-threaded because
//! `clear-cache` is global to the mount):
//! ```text
//! scripts/lazyfs-gate.sh all
//! # or, against a running mount:
//! LAZYFS_MNT=… LAZYFS_FIFO=… LAZYFS_LOG=… \
//!   cargo test --test lazyfs_recovered_tail -- --ignored --test-threads=1
//! ```

use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use open_wal::{Lsn, TailState, Wal, WalConfig};

const SEGMENT_SIZE: u64 = 4096;
const HEADER: u64 = 64;
/// A 200-byte payload frames to 224 bytes (20-byte record header + payload,
/// padded to 8), and 18 of them fill a 4096-byte segment exactly (64 + 18 × 224).
const PAYLOAD: usize = 200;
const FRAMED: u64 = 224;
const PER_SEGMENT: u64 = 18;

fn config() -> WalConfig {
    WalConfig {
        segment_size: SEGMENT_SIZE,
        max_record_size: 256,
    }
}

/// The payload of record `lsn`: deterministic, distinct per LSN.
fn payload(lsn: u64) -> Vec<u8> {
    let mut p = vec![(lsn % 251) as u8; PAYLOAD];
    p[..8].copy_from_slice(&lsn.to_le_bytes());
    p
}

fn env(name: &str) -> String {
    std::env::var(name)
        .unwrap_or_else(|_| panic!("{name} must be set to run the LazyFS gate (see module docs)"))
}

fn fresh_wal_dir(tag: &str) -> PathBuf {
    let mnt = env("LAZYFS_MNT");
    let dir = Path::new(&mnt).join(format!("wal-k1-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn seg(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.wal"))
}

fn cleared_count(log: &str) -> usize {
    std::fs::read_to_string(log)
        .map(|s| s.matches("cache is cleared").count())
        .unwrap_or(0)
}

/// Power loss: `lazyfs::clear-cache`, then wait for LazyFS to log completion.
/// (Same protocol as `tests/lazyfs_gate.rs::clear_cache` — non-blocking FIFO
/// open so a dead daemon fails loudly instead of hanging.)
fn clear_cache() {
    let fifo = env("LAZYFS_FIFO");
    let log = env("LAZYFS_LOG");
    let before = cleared_count(&log);

    let start = Instant::now();
    let mut f = loop {
        match OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo)
        {
            Ok(f) => break f,
            Err(e)
                if e.raw_os_error() == Some(libc::ENXIO)
                    && start.elapsed() < Duration::from_secs(5) =>
            {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => panic!("cannot open LazyFS faults FIFO {fifo} (daemon down?): {e}"),
        }
    };
    // One `write(2)` for the command and its newline, spelled out so that it
    // does not depend on how `writeln!` expands (LazyFS drops the last byte of
    // whatever one `read` returns).
    f.write_all(b"lazyfs::clear-cache\n").unwrap();
    f.flush().unwrap();
    drop(f);

    let barrier = Instant::now();
    while cleared_count(&log) <= before {
        if barrier.elapsed() > Duration::from_secs(30) {
            panic!("clear-cache did not complete within 30s (LAZYFS_LOG barrier)");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Append and commit records `from..=to` as one batch; returns the watermark.
fn commit_range(wal: &mut Wal, from: u64, to: u64) -> Lsn {
    for lsn in from..=to {
        assert_eq!(wal.append(&payload(lsn)).unwrap(), Lsn(lsn));
    }
    wal.commit().unwrap()
}

/// A real log holding records `1..=n` (`n` = the last of `batch_ends`),
/// written by a `Wal` in a scratch directory that is **not** on LazyFS, with
/// one `commit` ending at each of `batch_ends`. The source of fabricated bytes.
///
/// The batch layout is part of the bytes since the batch index (§5.3, v7.3):
/// a caller that copies records into another log passes the layout that log's
/// writer used, followed by the batch the dead writer was writing.
fn scratch_log(batch_ends: &[u64]) -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(tmp.path(), config()).unwrap();
    let mut from = 1;
    for &to in batch_ends {
        assert_eq!(commit_range(&mut wal, from, to), Lsn(to));
        from = to + 1;
    }
    drop(wal);
    tmp
}

/// Offset of record `lsn` inside the segment based at `base`.
fn offset_of(base: u64, lsn: u64) -> u64 {
    assert!(lsn >= base && lsn < base + PER_SEGMENT);
    HEADER + (lsn - base) * FRAMED
}

fn read_span(path: &Path, offset: u64, len: u64) -> Vec<u8> {
    let f = std::fs::File::open(path).unwrap();
    let mut buf = vec![0u8; len as usize];
    f.read_exact_at(&mut buf, offset).unwrap();
    buf
}

/// Copy the framed bytes of records `from..=to` (all inside the segment based at
/// `base`) from the scratch log into the LazyFS log's segment, at the same
/// offsets, through a plain write handle with **no sync** — exactly the state a
/// writer leaves when it dies after `pwrite` and before `fdatasync` returns.
///
/// Asserts first that the records already committed on LazyFS are byte-identical
/// to the scratch log's, so the copied bytes are what the LazyFS writer would
/// have written next.
fn fabricate_unsynced(scratch: &Path, dir: &Path, base: u64, from: u64, to: u64) {
    let committed = (from - base) * FRAMED;
    assert_eq!(
        read_span(&seg(dir, base), HEADER, committed),
        read_span(&seg(scratch, base), HEADER, committed),
        "fabrication assumption broken: the scratch log's committed prefix differs"
    );
    let at = offset_of(base, from);
    let bytes = read_span(&seg(scratch, base), at, (to - from + 1) * FRAMED);
    let f = OpenOptions::new().write(true).open(seg(dir, base)).unwrap();
    f.write_all_at(&bytes, at).unwrap();
    // No sync. The handle is dropped here, before any `clear-cache`.
}

/// Replay everything and assert a dense, byte-identical `1..=to`.
fn assert_replays(wal: &Wal, to: u64) {
    let mut r = wal.reader_from(Lsn(0)).unwrap();
    let mut expected = 1u64;
    while let Some(item) = r.next() {
        let (lsn, bytes) = item.unwrap();
        assert_eq!(lsn, Lsn(expected), "replay must be dense from 1");
        assert_eq!(
            bytes,
            payload(expected).as_slice(),
            "record {expected} differs"
        );
        expected += 1;
    }
    assert_eq!(expected - 1, to, "replay must reach {to}");
}

/// Open after a power loss; a failure names the error (the K1b negative control
/// on a build without the rule fails here with `ContiguityViolation`).
fn open_after_power_loss(dir: &Path) -> (Wal, open_wal::RecoveryReport) {
    Wal::open(dir, config()).unwrap_or_else(|e| panic!("open after power loss failed: {e:?} ({e})"))
}

/// Steps 1–3 of the reproduced sequence: two committed batches of six
/// (`durable = 12`), then records 13–18 written but never synced.
fn twelve_committed_six_unsynced(tag: &str) -> PathBuf {
    let dir = fresh_wal_dir(tag);
    {
        let (mut wal, _) = Wal::open(&dir, config()).unwrap();
        assert_eq!(commit_range(&mut wal, 1, 6), Lsn(6));
        assert_eq!(commit_range(&mut wal, 7, 12), Lsn(12));
    }
    let scratch = scratch_log(&[6, 12, 18]);
    fabricate_unsynced(scratch.path(), &dir, 1, 13, 18);
    dir
}

/// **K1a** — one segment: 12 committed, 13–18 in the page cache only. `open`
/// reports 18, so 18 must survive a power loss.
#[test]
#[ignore = "requires a running LazyFS mount"]
fn k1a_recovered_unsynced_tail_survives_power_loss() {
    let dir = twelve_committed_six_unsynced("a");
    {
        let (_wal, report) = Wal::open(&dir, config()).unwrap();
        assert_eq!(
            report.durable_lsn,
            Lsn(18),
            "recovery reads the unsynced tail"
        );
        assert_eq!(report.tail_state, TailState::Clean);
    }
    clear_cache();
    let (wal, report) = open_after_power_loss(&dir);
    assert_eq!(
        report.durable_lsn,
        Lsn(18),
        "open reported durable_lsn = 18 before the power loss; records 13..=18 were lost (D1/D3)"
    );
    assert_replays(&wal, 18);
}

/// **K1b** — the reproduced six-step sequence. After the reopen reports 18, one
/// commit of five records finds a full segment, rolls with an **empty prefix**
/// (segment 1 is sealed with no sync of its own) and returns `Ok(23)`. A power
/// loss must leave a dense `1..=23`.
#[test]
#[ignore = "requires a running LazyFS mount"]
fn k1b_empty_prefix_roll_after_recovered_tail_survives_power_loss() {
    let dir = twelve_committed_six_unsynced("b");
    {
        let (mut wal, report) = Wal::open(&dir, config()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(18));
        assert_eq!(commit_range(&mut wal, 19, 23), Lsn(23));
        // Anti-vacuity: the commit really rolled with an empty prefix — segment 1
        // was full, so the batch starts a new segment based at 19.
        assert!(
            seg(&dir, 19).exists(),
            "the commit did not roll to a segment at 19"
        );
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 3); // LOCK + 2 segments
    }
    clear_cache();
    let (wal, report) = open_after_power_loss(&dir);
    assert_eq!(
        report.durable_lsn,
        Lsn(23),
        "commit returned Ok(23) before the power loss (D1)"
    );
    assert_eq!(report.oldest_lsn, Lsn(1));
    assert_replays(&wal, 23);
}

/// **K1c** — two segments at reopen: segment 1 full and synced, segment 2 partly
/// committed (19–24) with 25–30 in the page cache only. The **active** segment
/// is not the first one.
#[test]
#[ignore = "requires a running LazyFS mount"]
fn k1c_unsynced_tail_in_second_segment_survives_power_loss() {
    let dir = fresh_wal_dir("c");
    {
        let (mut wal, _) = Wal::open(&dir, config()).unwrap();
        assert_eq!(commit_range(&mut wal, 1, 18), Lsn(18));
        assert_eq!(commit_range(&mut wal, 19, 24), Lsn(24));
        assert!(seg(&dir, 19).exists());
    }
    let scratch = scratch_log(&[18, 24, 30]);
    fabricate_unsynced(scratch.path(), &dir, 19, 25, 30);
    {
        let (_wal, report) = Wal::open(&dir, config()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(30));
        assert_eq!(report.segments_scanned, 2);
    }
    clear_cache();
    let (wal, report) = open_after_power_loss(&dir);
    assert_eq!(
        report.durable_lsn,
        Lsn(30),
        "open reported durable_lsn = 30 before the power loss; records 25..=30 were lost (D1/D3)"
    );
    assert_replays(&wal, 30);
}

/// **K1d** — a restore (§15.6): a whole two-segment log copied onto the mount
/// with plain writes and no sync, so the **sealed** segment is in the page cache
/// only too. `open` is what makes the copy durable.
#[test]
#[ignore = "requires a running LazyFS mount"]
fn k1d_restored_unsynced_log_survives_power_loss() {
    let scratch = scratch_log(&[30]);
    let dir = fresh_wal_dir("d");
    for base in [1u64, 19] {
        let bytes = std::fs::read(seg(scratch.path(), base)).unwrap();
        assert_eq!(bytes.len() as u64, SEGMENT_SIZE);
        std::fs::write(seg(&dir, base), &bytes).unwrap(); // plain write, no sync
    }
    {
        let (_wal, report) = Wal::open(&dir, config()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(30));
        assert_eq!(report.segments_scanned, 2);
    }
    clear_cache();
    let (wal, report) = open_after_power_loss(&dir);
    assert_eq!(
        (report.oldest_lsn, report.durable_lsn),
        (Lsn(1), Lsn(30)),
        "open reported the restored log durable (1..=30) before the power loss (D1/D3)"
    );
    assert_replays(&wal, 30);
}
