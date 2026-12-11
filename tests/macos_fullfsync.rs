//! macOS `F_FULLFSYNC` check — M8 / §14.8 H4 (macOS-tier execution).
//!
//! On macOS/APFS a plain `fsync` does NOT flush the drive's write cache; durability
//! REQUIRES `fcntl(fd, F_FULLFSYNC)` (§8.3). The WAL routes every durable sync
//! through `segment::sync_data_fully`, which is `fcntl_fullfsync` on macOS and
//! `File::sync_data` elsewhere. These tests assert the macOS durable path actually
//! issues `F_FULLFSYNC`.
//!
//! Since audit F8 the **directory** syncs (`wal::fsync_dir_file`) issue
//! `F_FULLFSYNC` on macOS too; `o4_…` exercises every such path and the
//! `dtruss` test requires the call on a `.wal` descriptor and, separately, on a
//! directory descriptor.
//!
//! This whole file is `#[cfg(target_os = "macos")]`, so it is a no-op on Linux
//! (the §14.8 production gate is Linux-only; macOS is the dev/correctness tier).
//! It therefore does NOT compile-check on a Linux CI host — it is exercised on
//! macOS dev/CI. The authoritative manual check is the `dtruss` trace in
//! `docs/m8-runbook.md` (H4); the `#[ignore]`d test below automates it where
//! `dtruss` is permitted (root + a workload it can attach to).
//!
//! Tier: OPEN-pending-macOS (cannot run on the Linux sandbox this was built in).
#![cfg(target_os = "macos")]

use std::process::Command;

use open_wal::{Lsn, Wal, WalConfig};

fn cfg() -> WalConfig {
    WalConfig {
        segment_size: 1 << 20,
        max_record_size: 4096,
    }
}

/// Smoke test (non-ignored, runs in plain macOS CI): a commit on macOS goes
/// through the durable path and recovers. This does not by itself prove
/// `F_FULLFSYNC` was issued (return values are indistinguishable from `fsync`);
/// the `dtruss` test below is the syscall-level proof.
#[test]
fn commit_is_durable_on_macos() {
    let dir = std::env::temp_dir().join(format!("wal-h4-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    {
        let (mut wal, _) = Wal::open(&dir, cfg()).unwrap();
        wal.append(b"durable-on-macos").unwrap();
        assert_eq!(wal.commit().unwrap(), Lsn(1));
    }
    // Reopen ⇒ recovery must surface the committed record (the sync persisted it).
    let (wal, report) = Wal::open(&dir, cfg()).unwrap();
    assert_eq!(report.durable_lsn, Lsn(1));
    let mut r = wal.reader_from(Lsn(0)).unwrap();
    let (lsn, payload) = r.next().unwrap().unwrap();
    assert_eq!(lsn, Lsn(1));
    assert_eq!(payload, b"durable-on-macos");
    let _ = std::fs::remove_dir_all(&dir);
}

/// **O4 (audit F8)** — every path that syncs a directory, on macOS. Since F8 the
/// directory syncs are `fcntl(F_FULLFSYNC)` on a directory descriptor (which is
/// read-only), where they were plain `fsync`. This test goes through each of
/// them and requires them to succeed:
/// - the creation walk of a fresh **nested** directory (each level's parent);
/// - the cold start (the directory, then its parent);
/// - a commit that **rolls** (the directory, after the new segment is created);
/// - `checkpoint` (the directory, after the unlinks);
/// - a **reopen** (the directory in §8.1 step 5, then its parent);
/// - the §8.4 set-aside of an incomplete highest file (the directory, after the
///   rename).
///
/// Like the smoke test above, it cannot tell `F_FULLFSYNC` from `fsync` by
/// itself; what it proves is that `F_FULLFSYNC` is **accepted** on a directory
/// descriptor on this file system, on every path. The syscall-level proof is
/// the `dtruss` test below.
#[test]
fn o4_every_directory_sync_path_succeeds_on_macos() {
    let root = std::env::temp_dir().join(format!("wal-h4-o4-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    // Two levels that do not exist yet: `open` creates both and syncs the
    // parent of each.
    let dir = root.join("a").join("wal");
    // 4 KiB segments, 1000-byte records (1024 framed): three per segment.
    let small = WalConfig {
        segment_size: 4096,
        max_record_size: 1024,
    };
    let payload = |l: u64| vec![l as u8; 1000];

    {
        let (mut wal, report) = Wal::open(&dir, small).expect("cold start in a fresh nested dir");
        assert_eq!(report.durable_lsn, Lsn(0));
        for l in 1..=8u64 {
            assert_eq!(wal.append(&payload(l)).unwrap(), Lsn(l));
        }
        // One commit across two rolls (3 + 3 + 2 records).
        assert_eq!(wal.commit().expect("commit across a roll"), Lsn(8));
        assert!(dir.join("00000000000000000004.wal").is_file());
        assert!(dir.join("00000000000000000007.wal").is_file());

        wal.checkpoint(Lsn(3)).expect("checkpoint");
        assert_eq!(wal.oldest_lsn(), Lsn(4));
        assert!(!dir.join("00000000000000000001.wal").exists());
    }

    // Reopen: §8.1 step 5's directory sync and the parent sync.
    {
        let (wal, report) = Wal::open(&dir, small).expect("reopen");
        assert_eq!((report.oldest_lsn, report.durable_lsn), (Lsn(4), Lsn(8)));
        let mut r = wal.reader_from(Lsn(0)).unwrap();
        let mut next = 4u64;
        while let Some(item) = r.next() {
            let (lsn, p) = item.unwrap();
            assert_eq!(lsn, Lsn(next));
            assert_eq!(p, &payload(next)[..]);
            next += 1;
        }
        assert_eq!(next, 9);
    }

    // The §8.4 set-aside path: a zero-length highest file is renamed and the
    // directory synced.
    std::fs::File::create(dir.join("00000000000000000009.wal")).unwrap();
    {
        let (_, report) = Wal::open(&dir, small).expect("reopen with an incomplete highest file");
        assert_eq!(report.durable_lsn, Lsn(8));
        assert!(dir.join("00000000000000000009.wal.discarded").is_file());
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Syscall-trace proof (`#[ignore]`, **owner-run**): run a WAL cold start +
/// commit under `dtruss` and assert the trace shows an `F_FULLFSYNC` fcntl
///
/// 1. on the descriptor of a **`.wal` file** — the data sync, and
/// 2. on the descriptor of a **directory** — the directory sync (audit F8).
///
/// Both are required, separately. (Before F8 this test passed on *any*
/// `F_FULLFSYNC` line; with directory syncs also issuing it, that would still
/// pass if the data sync regressed to a plain `fsync`.)
///
/// To tell the two apart the trace must include the `open` calls, so `dtruss`
/// runs **without** `-t fcntl` and the test maps each descriptor to the path it
/// was opened on. Requires `dtruss` (root; on SIP-enabled macOS you may need
/// `csrutil` adjustments). Run via:
/// ```text
/// cargo build --bin power_pull_workload
/// sudo cargo test --test macos_fullfsync -- --ignored --nocapture
/// ```
/// Nobody can run this from the Linux sandbox it was written in, or in CI. The
/// descriptor-to-path mapping was written from `dtruss`'s documented output
/// format (`open("path\0", flags, mode)\t\t = fd errno`) and has **not** been
/// executed; if it finds no `open` lines it says so rather than passing.
#[test]
#[ignore = "macOS-only; needs dtruss (root). See docs/m8-runbook.md H4."]
fn durable_path_issues_full_fsync_under_dtruss() {
    // The workload binary that performs a commit (writes 8 records, stdout sink).
    let bin = option_env!("CARGO_BIN_EXE_power_pull_workload")
        .unwrap_or("target/debug/power_pull_workload");
    let dir = std::env::temp_dir().join(format!("wal-h4-dtruss-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // All syscalls (no `-t`): the `open*` lines are needed to know what each
    // descriptor is. NOTE: on a SIP-enabled host dtruss does NOT symbolize the
    // fcntl command — it prints the raw numeric command (e.g.
    // `fcntl(0x4, 0x33, 0x0) = 0`), where `0x33` == 51 == F_FULLFSYNC
    // (`<sys/fcntl.h>`). Both spellings are accepted.
    let out = Command::new("dtruss")
        .arg(bin)
        .arg(&dir)
        .args(["stdout", "8", "8", "64"])
        .output()
        .expect("spawn dtruss (is it installed? are you root?)");

    // dtruss writes the trace to stderr.
    let trace = String::from_utf8_lossy(&out.stderr);
    let found = classify_full_fsyncs(&trace);
    assert!(
        found.opens_seen > 0,
        "the dtruss trace holds no parsable open(…) = fd line, so no descriptor can be \
         attributed to a path and this proof cannot be made. Trace:\n{trace}"
    );
    assert!(
        found.on_wal_file > 0,
        "expected an F_FULLFSYNC fcntl on the descriptor of a `.wal` file — the macOS DATA \
         sync must issue F_FULLFSYNC (cmd 0x33), not a plain fsync (§8.3). Found: {found:?}. \
         Trace:\n{trace}"
    );
    assert!(
        found.on_directory > 0,
        "expected an F_FULLFSYNC fcntl on the descriptor of a DIRECTORY — the macOS \
         directory sync must issue F_FULLFSYNC too (§8.3, audit F8). Found: {found:?}. \
         Trace:\n{trace}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// What the `F_FULLFSYNC` calls of a trace were issued on.
#[derive(Debug, Default, PartialEq, Eq)]
struct FullFsyncs {
    /// `open*` lines that parsed to a path and a descriptor.
    opens_seen: usize,
    /// `F_FULLFSYNC` on a descriptor opened on a path ending in `.wal`.
    on_wal_file: usize,
    /// `F_FULLFSYNC` on a descriptor opened on a path that is a directory.
    on_directory: usize,
    /// `F_FULLFSYNC` on a descriptor the trace does not explain.
    on_unknown: usize,
}

/// Walk a dtruss trace in order, tracking `fd → path` from the `open*` lines
/// (and forgetting a descriptor at `close`), and classify every `F_FULLFSYNC`
/// fcntl by the path its descriptor was opened on. A path counts as a directory
/// if it is one on disk now (the test's directories still exist when this runs).
fn classify_full_fsyncs(trace: &str) -> FullFsyncs {
    let mut fds: std::collections::HashMap<u64, String> = std::collections::HashMap::new();
    let mut out = FullFsyncs::default();
    for line in trace.lines() {
        if let Some((path, fd)) = parse_open(line) {
            out.opens_seen += 1;
            fds.insert(fd, path);
        } else if let Some(fd) = parse_close(line) {
            fds.remove(&fd);
        } else if let Some(fd) = full_fsync_fd(line) {
            match fds.get(&fd) {
                Some(p) if p.ends_with(".wal") => out.on_wal_file += 1,
                Some(p) if std::path::Path::new(p).is_dir() => out.on_directory += 1,
                _ => out.on_unknown += 1,
            }
        }
    }
    out
}

/// The syscall name and the text between its parentheses' start and the end of
/// the line, e.g. `("open", "\"/tmp/x\\0\", 0x0, 0x0)\t\t = 3 0")`. dtruss may
/// prefix a line with PID/TID or timing columns, so the name is the last
/// whitespace-separated token before the first `(`.
fn split_call(line: &str) -> Option<(&str, &str)> {
    let (head, rest) = line.split_once('(')?;
    let name = head.split_whitespace().last()?;
    Some((name, rest))
}

/// The integer after the last `= ` of a dtruss line (`… = 3 0` ⇒ 3; a failed
/// call prints `-1`), or `None`.
fn return_value(rest: &str) -> Option<i64> {
    let (_, tail) = rest.rsplit_once("= ")?;
    let tok = tail.split_whitespace().next()?;
    match tok.strip_prefix("0x").or_else(|| tok.strip_prefix("0X")) {
        Some(hex) => i64::from_str_radix(hex, 16).ok(),
        None => tok.parse::<i64>().ok(),
    }
}

/// `open("path\0", …) = fd …` / `open_nocancel(…)` / `openat(dirfd, "path\0", …)`
/// / `openat_nocancel(…)` ⇒ `(path, fd)` for a successful open.
fn parse_open(line: &str) -> Option<(String, u64)> {
    let (name, rest) = split_call(line)?;
    if !matches!(
        name,
        "open" | "open_nocancel" | "openat" | "openat_nocancel" | "open_extended"
    ) {
        return None;
    }
    // The path is the first double-quoted argument.
    let start = rest.find('"')? + 1;
    let len = rest[start..].find('"')?;
    let path = rest[start..start + len].trim_end_matches("\\0").to_string();
    let fd = return_value(&rest[start + len..])?;
    if fd < 0 {
        return None;
    }
    Some((path, fd as u64))
}

/// `close(0x4) = 0 0` / `close_nocancel(…)` ⇒ the descriptor.
fn parse_close(line: &str) -> Option<u64> {
    let (name, rest) = split_call(line)?;
    if !matches!(name, "close" | "close_nocancel") {
        return None;
    }
    parse_c_int(rest.split([',', ')']).next()?)
}

/// The descriptor of an `fcntl(fd, F_FULLFSYNC, …)` line, in either spelling of
/// the command (symbolic, or the raw number dtruss prints under SIP).
fn full_fsync_fd(line: &str) -> Option<u64> {
    let (name, rest) = split_call(line)?;
    if !matches!(name, "fcntl" | "fcntl_nocancel") {
        return None;
    }
    let args = rest.split(')').next()?;
    let mut fields = args.split(',').map(str::trim);
    let fd = parse_c_int(fields.next()?)?;
    let cmd = fields.next()?;
    (cmd == "F_FULLFSYNC" || parse_c_int(cmd) == Some(F_FULLFSYNC_CMD)).then_some(fd)
}

/// The trace parser itself, on text in dtruss's format: it must attribute each
/// `F_FULLFSYNC` to the right kind of descriptor, and must NOT be satisfied by
/// a directory-only or a file-only trace. (Runs in plain macOS CI; it checks
/// the parser, not the WAL.)
#[test]
fn dtruss_trace_classifier_tells_files_from_directories() {
    let dir = std::env::temp_dir();
    let d = dir.to_string_lossy();
    let wal = format!("{d}/00000000000000000001.wal");
    let both = format!(
        "SYSCALL(args) \t\t = return\n\
         open(\"{wal}\\0\", 0xA02, 0x1B6)\t\t = 4 0\n\
         fcntl(0x4, 0x33, 0x0)\t\t = 0 0\n\
         open(\"{d}\\0\", 0x1000000, 0x0)\t\t = 5 0\n\
         fcntl(0x5, 0x33, 0x0)\t\t = 0 0\n\
         close(0x5)\t\t = 0 0\n\
         open(\"/nonexistent-h4/x\\0\", 0x0, 0x0)\t\t = -1 Err#2\n\
         fcntl(0x5, F_FULLFSYNC, 0x0)\t\t = 0 0\n\
         fcntl(0x4, 0x2, 0x1)\t\t = 0 0\n"
    );
    assert_eq!(
        classify_full_fsyncs(&both),
        FullFsyncs {
            opens_seen: 2,
            on_wal_file: 1,
            on_directory: 1,
            on_unknown: 1, // fd 5 after its close
        }
    );
    let dir_only =
        format!("open(\"{d}\\0\", 0x1000000, 0x0)\t\t = 5 0\nfcntl(0x5, 0x33, 0x0)\t\t = 0 0\n");
    let got = classify_full_fsyncs(&dir_only);
    assert_eq!((got.on_wal_file, got.on_directory), (0, 1));
    let file_only =
        format!("open(\"{wal}\\0\", 0xA02, 0x1B6)\t\t = 4 0\nfcntl(0x4, 0x33, 0x0)\t\t = 0 0\n");
    let got = classify_full_fsyncs(&file_only);
    assert_eq!((got.on_wal_file, got.on_directory), (1, 0));
}

/// macOS `fcntl` command number for `F_FULLFSYNC` (`<sys/fcntl.h>`).
const F_FULLFSYNC_CMD: u64 = 51; // 0x33

/// Parse a hex (`0x..`) or decimal integer as dtruss prints it.
fn parse_c_int(s: &str) -> Option<u64> {
    let s = s.trim();
    match s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        Some(hex) => u64::from_str_radix(hex, 16).ok(),
        None => s.parse::<u64>().ok(),
    }
}
