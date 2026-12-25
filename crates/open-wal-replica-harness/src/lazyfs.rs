//! LazyFS for RM7b (kickoff J): `clear-cache` as a power cut, its log
//! barrier, and the once-per-run precondition (N11).
//!
//! `clear-cache` is global to the mount and reverts every file to its last
//! synced content. Torn writes are not modelled.

use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// A running LazyFS mount (`scripts/lazyfs-gate.sh mount` / `env`).
#[derive(Clone, Debug)]
pub struct LazyFs {
    /// The FUSE mount directory.
    pub mnt: PathBuf,
    /// The faults FIFO.
    pub fifo: PathBuf,
    /// LazyFS's log file (the completion barrier).
    pub log: PathBuf,
}

impl LazyFs {
    /// From `LAZYFS_MNT`, `LAZYFS_FIFO` and `LAZYFS_LOG`; `None` if one is
    /// not set.
    #[must_use]
    pub fn from_env() -> Option<LazyFs> {
        let v = |n: &str| std::env::var_os(n).map(PathBuf::from);
        Some(LazyFs {
            mnt: v("LAZYFS_MNT")?,
            fifo: v("LAZYFS_FIFO")?,
            log: v("LAZYFS_LOG")?,
        })
    }

    fn cleared(&self) -> usize {
        std::fs::read_to_string(&self.log)
            .map(|s| s.matches("cache is cleared").count())
            .unwrap_or(0)
    }

    /// `lazyfs::clear-cache`, then wait until the log shows one more
    /// completed clear (the barrier). `Err` when the FIFO has no reader or
    /// the barrier did not advance.
    pub fn clear_cache(&self) -> Result<(), String> {
        let before = self.cleared();
        let start = Instant::now();
        // Non-blocking: a blocking open of a FIFO without a reader (a dead
        // LazyFS) would hang forever.
        let mut f = loop {
            match OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&self.fifo)
            {
                Ok(f) => break f,
                Err(e)
                    if e.raw_os_error() == Some(libc::ENXIO)
                        && start.elapsed() < Duration::from_secs(5) =>
                {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(e) => {
                    return Err(format!(
                        "cannot open the LazyFS faults FIFO {} (daemon down?): {e}",
                        self.fifo.display()
                    ));
                }
            }
        };
        // One write(2) for the command and its newline: LazyFS drops the last
        // byte of whatever one read returns.
        f.write_all(b"lazyfs::clear-cache\n")
            .map_err(|e| format!("write to the LazyFS FIFO: {e}"))?;
        drop(f);
        let end = Instant::now() + Duration::from_secs(30);
        while self.cleared() <= before {
            if Instant::now() >= end {
                return Err("clear-cache: the LazyFS log barrier did not advance in 30 s".into());
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(())
    }

    /// Whether `path` is on this mount, from `/proc/self/mountinfo`: the
    /// longest mount point that is a prefix of `path` is `mnt` and its file
    /// system type starts with `fuse`.
    #[must_use]
    pub fn holds(&self, path: &Path) -> bool {
        on_fuse_mount(&self.mnt, path)
    }

    /// The precondition, once per LazyFS run (N11): `dir` is on the FUSE
    /// mount; a write without `fdatasync` is gone after `clear-cache`; a
    /// synced write survives. `Err` is a HARNESS-ERROR for every LazyFS cell.
    pub fn precondition(&self, dir: &Path) -> Result<(), String> {
        if !self.holds(dir) {
            return Err(format!(
                "LazyFS precondition: {} is not on the FUSE mount {}",
                dir.display(),
                self.mnt.display()
            ));
        }
        std::fs::create_dir_all(dir).map_err(|e| format!("precondition: mkdir: {e}"))?;
        let (synced, unsynced) = (dir.join("pre.synced"), dir.join("pre.unsynced"));
        let w = |p: &Path, sync: bool| -> std::io::Result<()> {
            let mut f = std::fs::File::create(p)?;
            f.write_all(b"0123456789abcdef")?;
            if sync {
                f.sync_data()?;
            }
            Ok(())
        };
        w(&synced, true).map_err(|e| format!("precondition: write: {e}"))?;
        w(&unsynced, false).map_err(|e| format!("precondition: write: {e}"))?;
        self.clear_cache()?;
        let len = |p: &Path| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
        let (s, u) = (len(&synced), len(&unsynced));
        let _ = std::fs::remove_file(&synced);
        let _ = std::fs::remove_file(&unsynced);
        if s != 16 {
            return Err(format!(
                "LazyFS precondition: a synced write did not survive clear-cache (length {s})"
            ));
        }
        if u != 0 {
            return Err(format!(
                "LazyFS precondition: a write without fdatasync survived clear-cache (length {u}): this mount does not model power loss"
            ));
        }
        Ok(())
    }
}

/// Whether the mount that holds `path` is the FUSE mount at `mnt`.
#[must_use]
pub fn on_fuse_mount(mnt: &Path, path: &Path) -> bool {
    let Ok(info) = std::fs::read_to_string("/proc/self/mountinfo") else {
        return false;
    };
    // The path may not exist yet: resolve its nearest existing ancestor.
    let mut p = path.to_path_buf();
    let real = loop {
        if let Ok(c) = p.canonicalize() {
            break c;
        }
        if !p.pop() {
            return false;
        }
    };
    let Ok(mnt) = mnt.canonicalize() else {
        return false;
    };
    let mut best: Option<(PathBuf, bool)> = None;
    for line in info.lines() {
        // "<id> <parent> <maj:min> <root> <mount point> <opts> ... - <fstype> ..."
        let f: Vec<&str> = line.split(' ').collect();
        let Some(sep) = f.iter().position(|x| *x == "-") else {
            continue;
        };
        let (Some(point), Some(fstype)) = (f.get(4), f.get(sep + 1)) else {
            continue;
        };
        let point = PathBuf::from(point);
        if real.starts_with(&point)
            && best
                .as_ref()
                .is_none_or(|(b, _)| point.as_os_str().len() >= b.as_os_str().len())
        {
            best = Some((point, fstype.starts_with("fuse")));
        }
    }
    matches!(best, Some((point, true)) if point == mnt)
}
