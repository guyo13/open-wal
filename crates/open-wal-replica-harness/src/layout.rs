//! Segment layout **by execution** (kickoff J): which batch splits, and at
//! which LSN, is found by writing the same payloads with the same batch size
//! and `WalConfig` through a real `Wal` in a scratch directory and listing
//! the segment file names. The WAL's fit rule is not re-implemented here.
//!
//! The layout depends on the incarnation history (payloads are a function of
//! the incarnation): this module covers a log written by incarnation 1 only,
//! which is what a shim-armed node on a fresh directory writes.

use std::path::Path;

use open_wal::{Wal, WalConfig};

use crate::payload;

/// The layout of the first records of an incarnation-1 log.
#[derive(Clone, Debug)]
pub struct Layout {
    /// The segment base LSNs, ascending (`bases[0] == 1`).
    pub bases: Vec<u64>,
    /// Records per batch.
    pub batch: u64,
}

/// The file name of the segment whose base LSN is `base`.
#[must_use]
pub fn segment_name(base: u64) -> String {
    format!("{base:020}.wal")
}

/// The base LSNs of the `.wal` files in `dir`, ascending.
pub fn bases_in(dir: &Path) -> std::io::Result<Vec<u64>> {
    let mut v = Vec::new();
    for e in std::fs::read_dir(dir)? {
        let n = e?.file_name().to_string_lossy().into_owned();
        if let Some(b) = n.strip_suffix(".wal").and_then(|s| s.parse::<u64>().ok()) {
            v.push(b);
        }
    }
    v.sort_unstable();
    Ok(v)
}

/// The names of the files in `dir` that end in `suffix`, sorted.
#[must_use]
pub fn files_with_suffix(dir: &Path, suffix: &str) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.ends_with(suffix))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

impl Layout {
    /// Write `batches` batches of `batch` records of `(seed, incarnation 1)`
    /// through a real `Wal` in `scratch` (replaced) and read the layout.
    pub fn compute(
        scratch: &Path,
        seed: u64,
        cfg: WalConfig,
        batch: u64,
        batches: u64,
    ) -> Result<Layout, String> {
        let _ = std::fs::remove_dir_all(scratch);
        let (mut wal, _) = Wal::open(scratch, cfg).map_err(|e| format!("layout: open: {e}"))?;
        let mut buf = Vec::new();
        for lsn in 1..=batch * batches {
            payload::fill(seed, 1, lsn, cfg.max_record_size, &mut buf);
            wal.append(&buf)
                .map_err(|e| format!("layout: append: {e}"))?;
            if lsn % batch == 0 {
                wal.commit().map_err(|e| format!("layout: commit: {e}"))?;
            }
        }
        drop(wal);
        let bases = bases_in(scratch).map_err(|e| format!("layout: list: {e}"))?;
        let _ = std::fs::remove_dir_all(scratch);
        if bases.first() != Some(&1) {
            return Err(format!("layout: unexpected bases {bases:?}"));
        }
        Ok(Layout { bases, batch })
    }

    /// The batch (`first..=last`) that contains `lsn`.
    #[must_use]
    pub fn batch_of(&self, lsn: u64) -> (u64, u64) {
        let first = (lsn - 1) / self.batch * self.batch + 1;
        (first, first + self.batch - 1)
    }

    /// The first batch that splits across the first two segments: with the
    /// second base `B`, the batch `first..=last` with `first < B <= last`.
    /// `None` when there is no second segment or when `first == B` (an
    /// empty-prefix roll: pick another seed).
    #[must_use]
    pub fn first_split(&self) -> Option<Split> {
        let b = *self.bases.get(1)?;
        let (first, last) = self.batch_of(b);
        (first < b).then_some(Split {
            first,
            last,
            base: b,
            split_lsn: b - 1,
            // Commits before the splitting one, each one data sync on the
            // first segment after its creation sync.
            commits_before: (first - 1) / self.batch,
        })
    }
}

/// A batch that splits across two segments.
#[derive(Clone, Copy, Debug)]
pub struct Split {
    /// First LSN of the batch.
    pub first: u64,
    /// Last LSN of the batch.
    pub last: u64,
    /// Base LSN of the new segment (`first < base <= last`).
    pub base: u64,
    /// The last LSN that fits the old segment (`base - 1`).
    pub split_lsn: u64,
    /// Whole batches committed before this one.
    pub commits_before: u64,
}

impl Split {
    /// The shim target of the new segment's first **data** sync.
    #[must_use]
    pub fn data_target(&self) -> String {
        format!("path:{}:2", segment_name(self.base))
    }

    /// The shim target of the new segment's **creation** sync.
    #[must_use]
    pub fn creation_target(&self) -> String {
        format!("path:{}:1", segment_name(self.base))
    }
}
