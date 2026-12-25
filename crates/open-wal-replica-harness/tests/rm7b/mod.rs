//! Shared by the RM7b test binaries (kickoff J): the cell configuration, the
//! shim, the layout and small checks on the driver's observations.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use open_wal::WalConfig;
use open_wal_replica_harness::driver::{Cluster, ClusterConfig, Event, Step, Stop};
use open_wal_replica_harness::files::{LedgerLine, read_ledger};
use open_wal_replica_harness::layout::{Layout, Split, segment_name};
use open_wal_replica_harness::shim::{self, Marker};

/// Small segments: a few 8-record batches fill one.
pub const WAL: WalConfig = WalConfig {
    segment_size: 4096,
    max_record_size: 256,
};
/// Records per primary batch.
pub const BATCH: u64 = 8;

/// The run directory for `name`: `target/tmp/rm7b/<name>`.
pub fn root(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("rm7b")
        .join(name)
}

/// The base seed: `RM7B_SEED`, or 5 (the seed the layout was authored with:
/// its first split is not an empty-prefix roll).
pub fn base_seed() -> u64 {
    std::env::var("RM7B_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5)
}

/// The compiled shim. No `cc` is a HARNESS-ERROR.
pub fn shim_so() -> Step<PathBuf> {
    shim::build(&root("shim")).map_err(Stop::Harness)
}

/// The standard RM7b cluster: the small WAL, 8-record batches, no
/// checkpoints.
pub fn cfg(name: &str, seed: u64) -> ClusterConfig {
    let mut c = ClusterConfig::standard(name, &root(name), seed);
    c.wal = WAL;
    c.primary.batch_records = BATCH;
    c.primary.checkpoint_every = 0;
    c
}

/// The layout of an incarnation-1 log of `seed` and its first split batch.
/// An empty-prefix roll (or no second segment) is INCONCLUSIVE at run time.
pub fn layout(name: &str, seed: u64) -> Step<(Layout, Split)> {
    let l = Layout::compute(&root(&format!("{name}.layout")), seed, WAL, BATCH, 16)
        .map_err(Stop::Harness)?;
    match l.first_split() {
        Some(s) => Ok((l, s)),
        None => Err(Stop::Inconclusive(format!(
            "seed {seed}: the first roll is an empty-prefix roll or there is none (bases {:?}); pick another seed",
            l.bases
        ))),
    }
}

/// The name of the first segment of a fresh log.
pub fn first_segment() -> String {
    segment_name(1)
}

/// FAIL unless `cond`.
pub fn require(cond: bool, what: impl FnOnce() -> String) -> Step<()> {
    if cond {
        Ok(())
    } else {
        Err(Stop::Fail(what()))
    }
}

/// The marker must name `mode`, `file` and the per-file `count`.
pub fn check_marker(m: &Marker, mode: &str, file: &str, count: u64) -> Step<()> {
    if m.mode == mode && m.file == file && m.count == count {
        Ok(())
    } else {
        Err(Stop::Harness(format!(
            "the shim fired at the wrong place: {m:?}, expected mode={mode} file={file} count={count}"
        )))
    }
}

/// The last batch the primary announced (`committing first= last=`).
pub fn last_announced(c: &mut Cluster) -> Step<(u64, u64)> {
    c.refresh();
    c.events
        .iter()
        .rev()
        .find_map(|e| match e {
            Event::Committing { first, last } => Some((*first, *last)),
            _ => None,
        })
        .ok_or_else(|| Stop::Inconclusive("no batch was announced".into()))
}

/// The highest `HELLO.d` / `ACK` / heartbeat value in any proxy file so far
/// (after a refresh of every link).
pub fn highest_wire_value(c: &mut Cluster) -> u64 {
    let mut top = 0;
    for i in 0..c.cfg.replicas.len() {
        c.refresh_link(i);
        for l in &c.link_lines[i] {
            let v = match l.kind.as_str() {
                "hello" => l.u64("d"),
                "ack" | "hb" => l.u64("v"),
                _ => None,
            };
            top = top.max(v.unwrap_or(0));
        }
    }
    top
}

/// Whether the ledger holds a `BATCH` line starting at `first`.
pub fn ledgered(c: &Cluster, first: u64) -> Step<bool> {
    let l = read_ledger(&c.path("primary.ledger"))
        .map_err(|e| Stop::Harness(format!("ledger: {e}")))?
        .map_err(Stop::Harness)?;
    Ok(l
        .iter()
        .any(|x| matches!(x, LedgerLine::Batch { first: f, .. } if *f == first)))
}

/// Whether `file` contains `needle`.
pub fn log_contains(file: &Path, needle: &str) -> bool {
    std::fs::read_to_string(file).is_ok_and(|s| s.contains(needle))
}

/// A deadline for something a healthy node does at once.
pub const SOON: Duration = Duration::from_secs(10);

/// The highest `ACK` value on link `i` so far.
pub fn highest_ack(c: &mut Cluster, i: usize) -> Option<u64> {
    c.refresh_link(i);
    c.link_lines[i]
        .iter()
        .filter(|l| l.kind == "ack")
        .filter_map(|l| l.u64("v"))
        .max()
}

/// Close the poison window on link `i`: drain the link; if the window since
/// `poison_armed` shows that the primary closed the session before any
/// `ERR(Poisoned)`, the cell is INCONCLUSIVE (the error had nowhere to go)
/// and `poison_done` is not written; otherwise write `poison_done` and let
/// the validator's rule 7 count.
pub fn poison_done(c: &mut Cluster, i: usize) -> Step<()> {
    c.proxies[i].drain(Duration::from_secs(5));
    c.refresh_link(i);
    let lines = &c.link_lines[i];
    let from = lines
        .iter()
        .rposition(|l| l.kind == "poison_armed")
        .ok_or_else(|| Stop::Harness("no poison_armed line".into()))?;
    let window = &lines[from..];
    let err = window
        .iter()
        .position(|l| l.kind == "err" && l.get("code") == Some("Poisoned"));
    let primary_closed = window
        .iter()
        .position(|l| l.kind == "close" && l.get("side") == Some("primary"));
    if let Some(p) = primary_closed {
        if err.is_none_or(|e| p < e) {
            return Err(Stop::Inconclusive(
                "the primary closed the session before the replica's ERR(Poisoned)".into(),
            ));
        }
    }
    c.link_marker(i, "poison_done")
}
