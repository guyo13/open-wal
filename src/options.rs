//! `OpenOptions` — the open-time builder (v7 §6).
//!
//! Open-time choices that are not steady-state configuration live here rather
//! than on [`WalConfig`]: today the cold-start **seed**, the acknowledged **floor**
//! (v7.3) and the [`DurabilityObserver`]. They are independent optional dimensions (a replica
//! seeded from a snapshot may also host downstream consumers off its observer),
//! so they compose as a method chain instead of a cross-product of `open_*`
//! functions. Future open-time options go here, never as new positional openers.
//!
//! [`Wal::open`] and [`Wal::open_with`] remain as conveniences:
//! `open(d, c)` ≡ `Wal::options().open(d, c)` and
//! `open_with(d, c, o)` ≡ `Wal::options().observer(o).open(d, c)`.

use std::path::Path;

use crate::error::Result;
use crate::observer::{DurabilityObserver, NullObserver};
use crate::wal::{RecoveryReport, Wal};
use crate::{Lsn, WalConfig};

/// Builder for opening a [`Wal`] with non-default open-time options (v7 §6).
///
/// Start from [`Wal::options`], chain [`seed`](OpenOptions::seed),
/// [`observer`](OpenOptions::observer) and/or
/// [`acknowledged_floor`](OpenOptions::acknowledged_floor) in any order, and
/// finish with [`open`](OpenOptions::open):
///
/// ```no_run
/// # use open_wal::{Lsn, Wal, WalConfig};
/// # fn main() -> Result<(), open_wal::WalError> {
/// // A replica seeded from a snapshot at LSN 1000 is born at base 1001.
/// let (wal, report) = Wal::options()
///     .seed(Lsn(1001))
///     .open(std::path::Path::new("/var/lib/app/replica-wal"), WalConfig::default())?;
/// assert_eq!(report.oldest_lsn, wal.oldest_lsn());
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
#[must_use = "an OpenOptions does nothing until `.open(dir, config)` is called"]
pub struct OpenOptions<O: DurabilityObserver = NullObserver> {
    seed: Lsn,
    observer: O,
    /// `Lsn(0)` = no floor.
    floor: Lsn,
    /// A one-shot salvage request (v7.3); `None` = strict.
    salvage: Option<Salvage>,
}

/// A request to repair one diagnosed
/// [`TornMidLog`](crate::WalError::TornMidLog) (§8.2 step 5a; v7.3). Build it
/// from the error a strict `open` has **just** returned and from a floor read
/// at that moment. **Do not store it.**
///
/// Pass it to [`OpenOptions::salvage`]. The request changes the outcome of
/// `open` only when recovery reaches `TornMidLog` in the active segment at
/// exactly `(segment, offset)`; in every other state `open` behaves as without
/// it (its floor still applies).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Salvage {
    /// `segment` of the `WalError::TornMidLog`.
    pub segment: Lsn,
    /// `offset` of that error.
    pub offset: u64,
    /// As [`OpenOptions::acknowledged_floor`]. Mandatory here. `Lsn(0)` states
    /// that the caller knows of no acknowledged record.
    pub acknowledged_floor: Lsn,
}

impl Wal<NullObserver> {
    /// Start an [`OpenOptions`] builder from the defaults: seed `Lsn(1)`, the
    /// no-op [`NullObserver`] and no acknowledged floor — i.e. exactly what
    /// [`Wal::open`] does.
    pub fn options() -> OpenOptions<NullObserver> {
        OpenOptions {
            seed: Lsn::FIRST,
            observer: NullObserver,
            floor: Lsn::NONE,
            salvage: None,
        }
    }
}

impl<O: DurabilityObserver> OpenOptions<O> {
    /// Cold-start seed: the first LSN of a **fresh** log (§8.4, §11).
    ///
    /// Honored only when [`open`](OpenOptions::open) finds no log in the
    /// directory: the first segment is created with `base_lsn = initial_lsn`, so
    /// `oldest_lsn == initial_lsn`, `durable_lsn == initial_lsn − 1`, and the
    /// first `append` yields `initial_lsn`. If the directory already holds a log
    /// the seed is **ignored** and normal recovery runs — the on-disk log is
    /// authoritative. Do not use it as an assertion: a seeded log that later
    /// checkpoints legitimately has `oldest_lsn > initial_lsn`.
    ///
    /// Used by replicas seeded from a snapshot at LSN `N` (pass `N + 1`). Must be
    /// `≥ Lsn(1)`; `open` rejects `Lsn(0)` with
    /// [`InvalidConfig`](crate::WalError::InvalidConfig).
    pub fn seed(mut self, initial_lsn: Lsn) -> Self {
        self.seed = initial_lsn;
        self
    }

    /// Attach a [`DurabilityObserver`], replacing any previously set one (this
    /// changes the builder's — and the resulting `Wal`'s — observer type).
    pub fn observer<P: DurabilityObserver>(self, observer: P) -> OpenOptions<P> {
        OpenOptions {
            seed: self.seed,
            observer,
            floor: self.floor,
            salvage: self.salvage,
        }
    }

    /// The highest LSN the caller knows was acknowledged: returned by `commit`,
    /// reported as `durable_lsn` by an earlier `open`, or passed to
    /// [`DurabilityObserver::on_durable`]. `Lsn(0)` (the default) means no
    /// floor. Calling it twice keeps the last value.
    ///
    /// With a floor, [`open`](OpenOptions::open) runs all of recovery's reads
    /// and checks first, and if the `durable_lsn` it would report is **below**
    /// the floor it returns
    /// [`BelowAcknowledgedFloor`](crate::WalError::BelowAcknowledgedFloor)
    /// **before it writes anything**: no directory or segment is created, no
    /// incomplete segment file is renamed, the active segment's tail is not
    /// zeroed, nothing is synced (it may have created `LOCK` in an existing
    /// directory). Without the floor the caller can compare only after `open`
    /// has already cleared the tail (§8.2.1).
    ///
    /// Why it exists: recovery cannot know what was acknowledged. A zeroed
    /// block inside acknowledged data can look exactly like a torn tail or
    /// like stale bytes after a clean end, and recovery then ends the log
    /// below records the caller was told were durable. The caller often does
    /// know a lower bound (a replica's durable LSN, a durable snapshot's LSN, a
    /// downstream cursor).
    ///
    /// Limits:
    /// - The WAL **cannot check the floor**. An LSN returned by `append` is
    ///   *not* acknowledged and must never be used; a floor that is too high
    ///   makes `open` refuse a healthy log.
    /// - Every other error `open` finds while reading (`TornMidLog`,
    ///   `Corruption`, `BadSegmentHeader`, `ContiguityViolation`, `Locked`,
    ///   `InvalidConfig`) is returned as without a floor and takes precedence.
    /// - The floor is compared with `durable_lsn` only. A floor below
    ///   `oldest_lsn` passes.
    /// - On a cold start the value compared is `seed − 1`.
    /// - The comparison reads what `read` returns, like the rest of recovery
    ///   (§8.1 step 1a narrows, and does not close, the page-cache gap).
    /// - A deliberate restore of an older copy needs the floor lowered or
    ///   removed.
    /// - `acknowledged_floor(Lsn(u64::MAX))` is a dry run: unless the log
    ///   really ends at `u64::MAX`, `open` reports what recovery would do (the
    ///   error's `recovered` and `tail_state`) and changes nothing.
    ///
    /// ```no_run
    /// # use open_wal::{Lsn, Wal, WalConfig, WalError};
    /// # fn main() -> Result<(), WalError> {
    /// # let dir = std::path::Path::new("/var/lib/app/wal");
    /// # let replica_durable_lsn = Lsn(41);
    /// match Wal::options()
    ///     .acknowledged_floor(replica_durable_lsn)
    ///     .open(dir, WalConfig::default())
    /// {
    ///     Ok((_wal, _report)) => { /* durable_lsn >= the floor */ }
    ///     Err(WalError::BelowAcknowledgedFloor { floor, recovered, tail_state }) => {
    ///         // Acknowledged records are missing. Nothing was written: keep
    ///         // the directory as evidence and recover from another copy.
    ///         eprintln!("log ends at {recovered}, acknowledged {floor}: {tail_state:?}");
    ///     }
    ///     Err(e) => return Err(e),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn acknowledged_floor(mut self, lsn: Lsn) -> Self {
        self.floor = lsn;
        self
    }

    /// Repair one diagnosed [`TornMidLog`](crate::WalError::TornMidLog): the
    /// opt-in exception to "mid-log corruption is fatal" (D5; §8.2 step 5a,
    /// v7.3). Calling it twice keeps the last request.
    ///
    /// A strict `open` fails with `TornMidLog { segment, offset }` when it finds
    /// an invalid record followed by valid ones in the active segment. Two
    /// histories give those bytes: an **unacknowledged** commit batch that
    /// persisted with a middle part missing (harmless to cut), and damage to
    /// an **acknowledged** record (never to be cut). With this request `open`
    /// reads the rest of the segment and cuts the log at `offset` **only if**
    /// every intact record after the damage belongs to the commit batch that
    /// contains the damaged record (each record carries its position in its
    /// batch, §5.3) and the result stays at or above the request's floor.
    ///
    /// What an accepted request does, in this order: copies
    /// `[offset, segment_size)` of the active segment to
    /// `<segment>.wal.salvaged.<offset>.<n>` in the WAL directory, syncs that
    /// file and the directory; zeroes `[offset, segment_size)`; syncs the log
    /// (§8.1 step 5). It reports [`TailState::Salvaged`](crate::TailState::Salvaged)
    /// and `durable_lsn` = the last record before the damage.
    ///
    /// A refused request returns
    /// [`SalvageRefused`](crate::WalError::SalvageRefused) (or
    /// [`BelowAcknowledgedFloor`](crate::WalError::BelowAcknowledgedFloor))
    /// and has written nothing.
    ///
    /// **Limits. Read them before using this.**
    /// - It can remove acknowledged records in two cases the WAL cannot see:
    ///   the damaged batch was the last one written and had been acknowledged
    ///   (or reported by an earlier `open`); or every later batch was destroyed
    ///   completely. **Only the floor refuses these.** A floor of `Lsn(0)`
    ///   accepts them.
    /// - The coordinates do not identify one incident. After a salvage at
    ///   `offset` the next record starts there, and later damage to that record
    ///   gives the same coordinates: a stored request would apply again, with
    ///   its old floor.
    /// - A batch of more than 65,534 records can be refused
    ///   (`NoBatchInformation`); so is every log written before the batch
    ///   index existed. There is no fallback mode.
    /// - A torn write with more than about 8 lost blocks is refused
    ///   (`TooDamaged`).
    /// - If the directory also holds an incomplete segment file above the
    ///   damaged segment (a crash inside a roll), the request is refused
    ///   (`RollHadStarted`): the roll proves the damaged record had been
    ///   synced.
    /// - A payload built to contain a record frame whose `length` runs over
    ///   the records that follow it can hide them from the scan. The evidence
    ///   file still holds everything.
    /// - With replicas, the floor must be at least the highest durable LSN of
    ///   any replica, read with the receivers stopped.
    /// - Evidence files are as large as the tail, are not part of a backup
    ///   set, and are the operator's to delete.
    ///
    /// ```no_run
    /// # use open_wal::{Lsn, Salvage, Wal, WalConfig, WalError};
    /// # fn main() -> Result<(), WalError> {
    /// # let dir = std::path::Path::new("/var/lib/app/wal");
    /// # let cfg = WalConfig::default();
    /// # fn highest_lsn_known_acknowledged() -> Lsn { Lsn(0) }
    /// let (wal, report) = match Wal::open(dir, cfg) {
    ///     Err(WalError::TornMidLog { segment, offset }) => {
    ///         // An operator decision, taken now, with the highest LSN known
    ///         // to be acknowledged (replicas, snapshot, downstream cursors).
    ///         let request = Salvage {
    ///             segment,
    ///             offset,
    ///             acknowledged_floor: highest_lsn_known_acknowledged(),
    ///         };
    ///         Wal::options().salvage(request).open(dir, cfg)?
    ///     }
    ///     other => other?,
    /// };
    /// # let _ = (wal, report);
    /// # Ok(())
    /// # }
    /// ```
    pub fn salvage(mut self, request: Salvage) -> Self {
        self.salvage = Some(request);
        self
    }

    /// Open or create the WAL in `dir`, running full recovery (§8), exactly as
    /// [`Wal::open_with`] does — plus the [`seed`](OpenOptions::seed) for a cold
    /// start and the [`acknowledged_floor`](OpenOptions::acknowledged_floor)
    /// check. Validates `config` (§5.3) and the seed (`≥ Lsn(1)`), returning
    /// [`InvalidConfig`](crate::WalError::InvalidConfig) otherwise.
    pub fn open(self, dir: &Path, config: WalConfig) -> Result<(Wal<O>, RecoveryReport)> {
        Wal::open_seeded(
            dir,
            config,
            self.observer,
            self.seed,
            self.floor,
            self.salvage,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Obs;
    impl DurabilityObserver for Obs {
        fn on_durable(&mut self, _durable_lsn: Lsn) {}
    }

    /// The floor (like the seed) survives `.observer(..)`, in any order, and a
    /// second call replaces the first.
    #[test]
    fn q1_floor_is_kept_by_observer_and_seed_in_any_order() {
        let a = Wal::options()
            .acknowledged_floor(Lsn(7))
            .seed(Lsn(9))
            .observer(Obs);
        assert_eq!((a.floor, a.seed), (Lsn(7), Lsn(9)));
        let b = Wal::options()
            .observer(Obs)
            .seed(Lsn(9))
            .acknowledged_floor(Lsn(7));
        assert_eq!((b.floor, b.seed), (Lsn(7), Lsn(9)));
        let c = Wal::options()
            .seed(Lsn(9))
            .acknowledged_floor(Lsn(7))
            .observer(Obs)
            .observer(NullObserver);
        assert_eq!((c.floor, c.seed), (Lsn(7), Lsn(9)));
        let d = Wal::options()
            .acknowledged_floor(Lsn(7))
            .acknowledged_floor(Lsn(3));
        assert_eq!(d.floor, Lsn(3), "the last value wins");
        assert_eq!(Wal::options().floor, Lsn::NONE, "the default is no floor");
    }
}
