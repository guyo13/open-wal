//! §8.4.1 F1, the bare-relative-name case: `Wal::open("wal")` and
//! `Wal::open("x/y")` resolve against the current directory, create what is
//! missing, and the log lands there.
//!
//! The test binary's own current directory must not change, so the spawner
//! re-executes this binary (`--exact f1_bare_relative_child`) in a child with
//! its own cwd.
//!
//! **Why this is a file of its own (issue #70).** `Command` forks, and until
//! the child execs it holds a copy of every descriptor open in the parent,
//! `LOCK` files of other tests' WALs included (`flock` locks belong to the open
//! file description, which the copy shares). A test that dropped a `Wal` and
//! reopened the directory inside that window saw `WalError::Locked`. These two
//! tests were moved here, bodies unchanged, from `tests/parent_dir_fsync.rs`,
//! so that the spawner is the only test in its binary that can hold a `LOCK`:
//! the child stub is a no-op in the parent process.

use std::path::Path;
use std::process::Command;

use open_wal::{Lsn, Wal, WalConfig};

const CHILD_ENV: &str = "OPEN_WAL_PARENT_DIR_CHILD";

fn cfg() -> WalConfig {
    WalConfig {
        segment_size: 64 * 1024,
        max_record_size: 4096,
    }
}

/// Open (cold start), write three records, commit, close; reopen and replay.
fn write_reopen_replay(dir: &Path) {
    {
        let (mut wal, report) = Wal::open(dir, cfg()).expect("first open (cold start)");
        assert_eq!(report.durable_lsn, Lsn(0));
        for i in 1..=3u64 {
            let lsn = wal.append(format!("rec-{i}").as_bytes()).expect("append");
            assert_eq!(lsn, Lsn(i));
        }
        assert_eq!(wal.commit().expect("commit"), Lsn(3));
    }
    let (wal, report) = Wal::open(dir, cfg()).expect("reopen");
    assert_eq!(report.durable_lsn, Lsn(3));
    assert_eq!(report.oldest_lsn, Lsn(1));
    let mut reader = wal.reader_from(Lsn(1)).expect("reader");
    let mut got: Vec<(Lsn, Vec<u8>)> = Vec::new();
    while let Some(record) = reader.next() {
        let (lsn, payload) = record.expect("record");
        got.push((lsn, payload.to_vec()));
    }
    let want: Vec<(Lsn, Vec<u8>)> = (1..=3u64)
        .map(|i| (Lsn(i), format!("rec-{i}").into_bytes()))
        .collect();
    assert_eq!(got, want);
}

/// Child half of the bare-relative-name test: a no-op unless re-executed by
/// [`f1_bare_relative_directory_name`] with `CHILD_ENV` set and the current
/// directory pointed at a scratch directory (so the test binary's own cwd is
/// never changed).
#[test]
fn f1_bare_relative_child() {
    let Ok(name) = std::env::var(CHILD_ENV) else {
        return;
    };
    assert!(Path::new(&name).is_relative());
    write_reopen_replay(Path::new(&name));
}

#[test]
fn f1_bare_relative_directory_name() {
    let tmp = tempfile::tempdir().unwrap();
    for name in ["wal", "x/y"] {
        let exe = std::env::current_exe().expect("current test binary");
        let out = Command::new(exe)
            .args(["--exact", "f1_bare_relative_child", "--test-threads=1"])
            .env(CHILD_ENV, name)
            .current_dir(tmp.path())
            .output()
            .expect("spawn child");
        assert!(
            out.status.success(),
            "child failed for relative dir {name:?}:\n{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        // The child ran the real test (not zero tests) and the log landed under
        // the child's cwd, i.e. the relative name was resolved there.
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "child did not run the test for {name:?}"
        );
        assert!(
            tmp.path()
                .join(name)
                .join("00000000000000000001.wal")
                .is_file()
        );
    }
}
