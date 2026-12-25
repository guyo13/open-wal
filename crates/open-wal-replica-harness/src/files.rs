//! The harness's text files: the primary's ledger, the nodes' status files and
//! the per-link proxy files. All are append-only lines, written with one
//! `write` per line; every reader tolerates one torn final line.
//!
//! - **Ledger** (primary, fsynced): `START <incarnation> <recovered durable>`,
//!   `BATCH <incarnation> <first_lsn> <last_lsn>`.
//! - **Status** and **proxy** files: `<kind> key=value key=value …`.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Open `path` for appending, creating it if missing. A torn final line (no
/// trailing newline: the previous writer died inside its `write`) is cut off
/// first, so a torn line can never end up in the middle of the file. When
/// `durable`, a newly created file's parent directory is fsynced.
pub fn open_append(path: &Path, durable: bool) -> io::Result<File> {
    let existed = path.exists();
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf)?;
    let keep = buf.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
    if keep != buf.len() {
        f.set_len(keep as u64)?;
        if durable {
            f.sync_all()?;
        }
    }
    f.seek(SeekFrom::End(0))?;
    if durable && !existed {
        f.sync_all()?;
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        File::open(parent)?.sync_all()?;
    }
    Ok(f)
}

/// Every complete line of `path` (a final line without a newline is dropped).
pub fn read_lines(path: &Path) -> io::Result<Vec<String>> {
    let mut buf = Vec::new();
    File::open(path)?.read_to_end(&mut buf)?;
    let keep = buf.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
    Ok(String::from_utf8_lossy(&buf[..keep])
        .lines()
        .map(str::to_owned)
        .collect())
}

/// Incremental reader of an append-only line file: each [`poll`](Tail::poll)
/// returns the complete lines added since the previous one. A missing file is
/// an empty file.
#[derive(Debug)]
pub struct Tail {
    path: PathBuf,
    pos: u64,
}

impl Tail {
    /// Start at the beginning of `path`.
    #[must_use]
    pub fn new(path: &Path) -> Tail {
        Tail {
            path: path.to_owned(),
            pos: 0,
        }
    }

    /// The complete lines appended since the last call.
    pub fn poll(&mut self) -> Vec<String> {
        let Ok(mut f) = File::open(&self.path) else {
            return Vec::new();
        };
        if f.seek(SeekFrom::Start(self.pos)).is_err() {
            return Vec::new();
        }
        let mut buf = Vec::new();
        if f.read_to_end(&mut buf).is_err() {
            return Vec::new();
        }
        let keep = buf.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
        self.pos += keep as u64;
        String::from_utf8_lossy(&buf[..keep])
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

/// One `<kind> key=value …` line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Line {
    /// The first token.
    pub kind: String,
    /// The `key=value` tokens.
    pub kv: BTreeMap<String, String>,
}

impl Line {
    /// Parse a line; `None` if it is empty or a token is not `key=value`.
    #[must_use]
    pub fn parse(s: &str) -> Option<Line> {
        let mut it = s.split_ascii_whitespace();
        let kind = it.next()?.to_owned();
        if kind.contains('=') {
            return None;
        }
        let mut kv = BTreeMap::new();
        for tok in it {
            let (k, v) = tok.split_once('=')?;
            kv.insert(k.to_owned(), v.to_owned());
        }
        Some(Line { kind, kv })
    }

    /// The value of `key`.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.kv.get(key).map(String::as_str)
    }

    /// The value of `key` as a `u64`.
    #[must_use]
    pub fn u64(&self, key: &str) -> Option<u64> {
        self.get(key)?.parse().ok()
    }
}

/// Append one line (a single `write`).
pub fn append_line(f: &mut File, line: &str) -> io::Result<()> {
    let mut s = String::with_capacity(line.len() + 1);
    s.push_str(line);
    s.push('\n');
    f.write_all(s.as_bytes())
}

/// One ledger line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LedgerLine {
    /// `START <incarnation> <recovered durable_lsn>`.
    Start {
        /// The incarnation.
        inc: u64,
        /// `durable_lsn` after recovery, before the first append.
        durable: u64,
    },
    /// `BATCH <incarnation> <first_lsn> <last_lsn>`, written after
    /// `commit() → Ok`.
    Batch {
        /// The incarnation.
        inc: u64,
        /// First LSN of the batch.
        first: u64,
        /// Last LSN of the batch.
        last: u64,
    },
}

/// Parse a ledger. `Err` names the first malformed line.
pub fn read_ledger(path: &Path) -> io::Result<Result<Vec<LedgerLine>, String>> {
    let mut out = Vec::new();
    for (i, l) in read_lines(path)?.iter().enumerate() {
        let t: Vec<&str> = l.split_ascii_whitespace().collect();
        let n = |s: &str| s.parse::<u64>().ok();
        let parsed = match t.as_slice() {
            ["START", a, b] => n(a)
                .zip(n(b))
                .map(|(inc, durable)| LedgerLine::Start { inc, durable }),
            ["BATCH", a, b, c] => n(a)
                .zip(n(b))
                .zip(n(c))
                .map(|((inc, first), last)| LedgerLine::Batch { inc, first, last }),
            _ => None,
        };
        match parsed {
            Some(p) => out.push(p),
            None => return Ok(Err(format!("ledger line {}: malformed: '{l}'", i + 1))),
        }
    }
    Ok(Ok(out))
}

/// One replica's state in a primary status line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaView {
    /// `ReplicaStatus`, as its `Debug` name.
    pub status: String,
    /// The primary's `replica_acked_lsn`.
    pub acked: u64,
    /// The primary's `catch_up_events`.
    pub cue: u64,
}

/// One `status` line of the primary. **For phase detection and coverage only,
/// never an oracle.**
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrimaryStatus {
    /// Wall-clock milliseconds when the line was written.
    pub t: u64,
    /// The incarnation that wrote it.
    pub inc: u64,
    /// `wal.durable_lsn()`.
    pub durable: u64,
    /// `wal.oldest_lsn()`.
    pub oldest: u64,
    /// Checkpoint calls made by this incarnation.
    pub checkpoints: u64,
    /// Per replica, by index.
    pub replicas: Vec<ReplicaView>,
}

impl PrimaryStatus {
    /// Parse a `status` line of the primary.
    #[must_use]
    pub fn from_line(l: &Line) -> Option<PrimaryStatus> {
        if l.kind != "status" {
            return None;
        }
        let mut replicas = Vec::new();
        for i in 0.. {
            let Some(status) = l.get(&format!("r{i}.status")) else {
                break;
            };
            replicas.push(ReplicaView {
                status: status.to_owned(),
                acked: l.u64(&format!("r{i}.acked"))?,
                cue: l.u64(&format!("r{i}.cue"))?,
            });
        }
        Some(PrimaryStatus {
            t: l.u64("t")?,
            inc: l.u64("inc")?,
            durable: l.u64("durable")?,
            oldest: l.u64("oldest")?,
            checkpoints: l.u64("checkpoints")?,
            replicas,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("rm7a-files-{}-{name}", std::process::id()));
        let _ = std::fs::remove_file(&d);
        d
    }

    #[test]
    fn torn_final_line_is_dropped_by_readers_and_cut_by_writers() {
        let p = tmp("torn");
        std::fs::write(&p, "START 1 0\nBATCH 1 1 8\nBATCH 1 9 1").unwrap();
        assert_eq!(read_lines(&p).unwrap().len(), 2);
        let mut t = Tail::new(&p);
        assert_eq!(t.poll().len(), 2);
        assert!(t.poll().is_empty());
        let mut f = open_append(&p, true).unwrap();
        append_line(&mut f, "START 2 8").unwrap();
        assert_eq!(
            read_ledger(&p).unwrap().unwrap(),
            vec![
                LedgerLine::Start { inc: 1, durable: 0 },
                LedgerLine::Batch {
                    inc: 1,
                    first: 1,
                    last: 8
                },
                LedgerLine::Start { inc: 2, durable: 8 },
            ]
        );
        assert_eq!(t.poll(), vec!["START 2 8".to_owned()]);
        std::fs::remove_file(&p).unwrap();
    }

    #[test]
    fn status_line_round_trip() {
        let l = Line::parse(
            "status t=5 inc=2 durable=40 oldest=1 checkpoints=3 r0.status=Streaming r0.acked=38 r0.cue=1 r1.status=CatchingUp r1.acked=7 r1.cue=4",
        )
        .unwrap();
        let s = PrimaryStatus::from_line(&l).unwrap();
        assert_eq!(s.replicas.len(), 2);
        assert_eq!(s.replicas[1].status, "CatchingUp");
        assert_eq!(s.replicas[1].cue, 4);
        assert!(Line::parse("status t").is_none());
    }
}
