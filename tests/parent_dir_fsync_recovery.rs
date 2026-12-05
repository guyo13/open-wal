//! §8.4.1 rule 3 — the parent fsync of a **recovering** `open`, and its two
//! tolerated failures. Companion to `tests/parent_dir_fsync.rs` (F1, F3).
//!
//! - **L2 (unopenable parent on the recovery branch, restore shape):** a log
//!   *copied* into a directory under a parent that cannot be opened, never
//!   cold-started there, opens. Needs a non-root process (root bypasses
//!   directory permissions) — under root it prints a loud "NOT EXERCISED" and
//!   proves nothing.
//! - **L3 (`EINVAL` from the parent fsync is tolerated, Linux only):** the
//!   directory is addressed as `/proc/self/fd/<fd>`, whose lexical parent opens
//!   but refuses a directory fsync with `EINVAL`; (a) a cold start and (b) a
//!   reopen through that path both succeed.
//!
//! These tests cannot see whether an fsync was issued: that is L1, the two
//! strace scripts `scripts/m8/parent-dirfsync-presence.sh` and
//! `scripts/m8/open-sync-presence.sh`.
//!
//! Why a file of its own: `parent_dir_fsync.rs` spawns child processes, and a
//! forked child holds a copy of every open `LOCK` descriptor until it execs. A
//! test that drops a `Wal` and reopens the directory inside that window sees
//! `WalError::Locked`. Nothing in this file spawns a process.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use open_wal::{Lsn, Wal, WalConfig};

fn cfg() -> WalConfig {
    WalConfig {
        segment_size: 64 * 1024,
        max_record_size: 4096,
    }
}

/// Restores a directory's mode on drop so the tempdir can be cleaned up even
/// when an assertion fails.
struct RestoreMode<'a>(&'a Path);
impl Drop for RestoreMode<'_> {
    fn drop(&mut self) {
        let _ = std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o700));
    }
}

/// Make `parent` writable + searchable but **not readable** (`0o300`), so it
/// cannot be opened and therefore cannot be fsynced. Returns `false` (after a
/// loud note) when this process can open it anyway — i.e. it runs as root /
/// with `CAP_DAC_OVERRIDE`.
fn make_unopenable(parent: &Path) -> bool {
    std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o300)).unwrap();
    if std::fs::File::open(parent).is_ok() {
        eprintln!(
            "\n*** L2 NOT EXERCISED: this process can open a mode-0300 directory \
             (running as root / CAP_DAC_OVERRIDE). The unopenable-parent tolerance \
             of §8.4.1 on the recovery branch is UNVERIFIED by this run — re-run as \
             a non-root user. ***\n"
        );
        return false;
    }
    true
}

/// Replay everything from LSN 1 and return the LSNs seen.
fn replay_lsns(wal: &Wal) -> Vec<Lsn> {
    let mut reader = wal.reader_from(Lsn(1)).expect("reader");
    let mut got = Vec::new();
    while let Some(record) = reader.next() {
        got.push(record.expect("record").0);
    }
    got
}

/// Cold-start a log in `dir`, commit records 1..=3 and close it.
fn write_three(dir: &Path) {
    let (mut wal, _) = Wal::open(dir, cfg()).expect("cold start");
    for i in 1..=3u64 {
        wal.append(format!("rec-{i}").as_bytes()).expect("append");
    }
    assert_eq!(wal.commit().expect("commit"), Lsn(3));
}

/// L2 — the restore shape (§15.6): the log is cold-started somewhere else and
/// its segment files are **copied** into a directory whose parent cannot be
/// opened. That directory is never cold-started, so only the recovery branch of
/// `open` runs there; it pre-existed, so the unopenable parent is tolerated.
#[test]
fn l2_log_copied_under_an_unopenable_parent_opens() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("source");
    write_three(&source);

    let parent = tmp.path().join("parent");
    let dir = parent.join("wal");
    std::fs::create_dir_all(&dir).unwrap();
    let mut copied = 0;
    for entry in std::fs::read_dir(&source).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if name.to_string_lossy().ends_with(".wal") {
            std::fs::copy(entry.path(), dir.join(&name)).unwrap();
            copied += 1;
        }
    }
    assert_eq!(copied, 1, "fixture: expected exactly one segment to copy");

    let _restore = RestoreMode(&parent);
    if !make_unopenable(&parent) {
        return;
    }
    // First open of the restored directory: recovery, never a cold start.
    let (mut wal, report) = match Wal::open(&dir, cfg()) {
        Ok(opened) => opened,
        Err(e) => panic!(
            "open of a log copied under an unopenable parent failed: {e:?} — a \
             recovered directory pre-existed, so PermissionDenied on opening its \
             parent must be tolerated"
        ),
    };
    assert_eq!(report.durable_lsn, Lsn(3));
    assert_eq!(report.oldest_lsn, Lsn(1));
    assert_eq!(replay_lsns(&wal), vec![Lsn(1), Lsn(2), Lsn(3)]);
    assert_eq!(wal.append(b"rec-4").expect("append"), Lsn(4));
    assert_eq!(wal.commit().expect("commit"), Lsn(4));
    drop(wal);
    let (wal, report) = Wal::open(&dir, cfg()).expect("second open of the restored log");
    assert_eq!(report.durable_lsn, Lsn(4));
    assert_eq!(replay_lsns(&wal).len(), 4);
}

/// L3 support (Linux): `dir` opened and addressed as `/proc/self/fd/<fd>`. The
/// lexical parent of that path, `/proc/self/fd`, can be opened, and procfs has
/// no directory fsync, so its fsync returns `EINVAL`. Returns the held
/// descriptor and the path, after checking that premise with the test's own
/// fsync — if the kernel answers anything else the test proves nothing and
/// fails loudly.
#[cfg(target_os = "linux")]
fn through_proc_self_fd(dir: &Path) -> (std::fs::File, std::path::PathBuf) {
    use std::os::fd::AsRawFd;

    let einval = rustix::io::Errno::INVAL.raw_os_error();
    let result = std::fs::File::open("/proc/self/fd").and_then(|d| d.sync_all());
    match &result {
        Err(e) if e.raw_os_error() == Some(einval) => {}
        other => panic!(
            "\n*** L3 NOT EXERCISED: fsync of /proc/self/fd returned {other:?}, not \
             EINVAL. The EINVAL tolerance of §8.4.1 is UNVERIFIED by this run. ***\n"
        ),
    }
    let held = std::fs::File::open(dir).expect("open the WAL directory");
    let path = std::path::PathBuf::from(format!("/proc/self/fd/{}", held.as_raw_fd()));
    assert!(path.is_dir(), "{path:?} does not resolve to the directory");
    (held, path)
}

/// Commit one more record by the real path and reopen by the real path.
#[cfg(target_os = "linux")]
fn commit_and_reopen_by_real_path(dir: &Path, durable: u64) {
    let (mut wal, report) = Wal::open(dir, cfg()).expect("open by the real path");
    assert_eq!(report.durable_lsn, Lsn(durable));
    assert_eq!(wal.append(b"more").expect("append"), Lsn(durable + 1));
    assert_eq!(wal.commit().expect("commit"), Lsn(durable + 1));
    drop(wal);
    let (wal, report) = Wal::open(dir, cfg()).expect("reopen by the real path");
    assert_eq!(report.durable_lsn, Lsn(durable + 1));
    assert_eq!(replay_lsns(&wal).len() as u64, durable + 1);
}

/// L3 (a) — a pre-existing empty directory **cold-starts** through a path whose
/// parent refuses a directory fsync with `EINVAL`: `open` succeeds.
#[cfg(target_os = "linux")]
#[test]
fn l3a_cold_start_tolerates_einval_from_the_parent_fsync() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("wal");
    std::fs::create_dir(&dir).unwrap();
    {
        let (_held, proc_path) = through_proc_self_fd(&dir);
        let (mut wal, report) = match Wal::open(&proc_path, cfg()) {
            Ok(opened) => opened,
            Err(e) => panic!(
                "cold start through {proc_path:?} failed: {e:?} — EINVAL from the \
                 fsync of dir's parent must be tolerated (§8.4.1)"
            ),
        };
        assert_eq!(report.durable_lsn, Lsn(0));
        for i in 1..=3u64 {
            assert_eq!(wal.append(b"rec").expect("append"), Lsn(i));
        }
        assert_eq!(wal.commit().expect("commit"), Lsn(3));
    }
    assert!(dir.join("00000000000000000001.wal").is_file());
    commit_and_reopen_by_real_path(&dir, 3);
}

/// L3 (b) — a log cold-started by its real path **reopens** (recovery branch)
/// through a path whose parent refuses a directory fsync with `EINVAL`: `open`
/// succeeds.
#[cfg(target_os = "linux")]
#[test]
fn l3b_reopen_tolerates_einval_from_the_parent_fsync() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("wal");
    std::fs::create_dir(&dir).unwrap();
    write_three(&dir);
    {
        let (_held, proc_path) = through_proc_self_fd(&dir);
        let (wal, report) = match Wal::open(&proc_path, cfg()) {
            Ok(opened) => opened,
            Err(e) => panic!(
                "reopen through {proc_path:?} failed: {e:?} — EINVAL from the fsync \
                 of dir's parent must be tolerated on the recovery branch (§8.4.1)"
            ),
        };
        assert_eq!(report.durable_lsn, Lsn(3));
        assert_eq!(replay_lsns(&wal), vec![Lsn(1), Lsn(2), Lsn(3)]);
    }
    commit_and_reopen_by_real_path(&dir, 3);
}
