//! The single-writer `Wal` handle — open, append, commit, replay, checkpoint.
//!
//! **Scope through M5:** `append` is pure memory (§7.1); `commit` writes the
//! staged batch and `fdatasync`s it, splitting across segments on whole-record
//! boundaries and rolling as needed (§7.2–7.4); `open` cold-starts an empty
//! directory or runs full multi-segment recovery (§8 — torn-tail truncation +
//! durable zeroing, fatal mid-log corruption, cross-segment continuity); and
//! `checkpoint` reclaims space by deleting whole sealed segments fully
//! superseded by `up_to`, oldest-first + dir-fsync, advancing `oldest_lsn` (§9).
//! The active segment is never deleted and survivors stay a contiguous suffix at
//! every crash point (D8/D9).

use std::cell::Cell;
use std::fs::{File, OpenOptions};
use std::io;
use std::marker::PhantomData;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::error::{Result, WalError};
use crate::observer::{DurabilityObserver, NullObserver};
use crate::options::Salvage;
use crate::reader::{Reader, ReaderPos};
use crate::record::BATCH_INDEX_SATURATED;
use crate::recovery;
use crate::segment::{self, HEADER_SIZE, ScanOutcome};
use crate::{Lsn, WalConfig};

/// Outcome of recovery, returned by [`Wal::open`] (§6).
#[derive(Debug, Clone, Copy)]
pub struct RecoveryReport {
    /// `P`: base LSN of the oldest surviving segment (1 until the first
    /// checkpoint).
    pub oldest_lsn: Lsn,
    /// `k`: highest recovered durable LSN (`oldest_lsn - 1` if the suffix is
    /// empty).
    pub durable_lsn: Lsn,
    /// Whether the tail was clean or a torn tail was truncated.
    pub tail_state: TailState,
    /// Number of segment files inspected during recovery.
    pub segments_scanned: usize,
}

/// State of the active segment's tail after recovery (§6).
///
/// Whatever the variant, a recovering `open` has zeroed the active segment from
/// the end of records to the end of the segment and synced it before it
/// returned (§8.2.1, §8.1 step 5).
///
/// Inside [`WalError::BelowAcknowledgedFloor`] the same value says what an
/// `open` without the floor **would** report: nothing was truncated or cleared
/// (§8.1.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TailState {
    /// The tail ended cleanly (sentinel / end of records) and nothing non-zero
    /// followed it; no truncation.
    Clean,
    /// A torn tail was detected, truncated, and durably zeroed at this offset of
    /// the active segment (§8.2.1).
    TruncatedAt {
        /// `base_lsn` of the active segment that was truncated.
        segment_base: Lsn,
        /// Byte offset within that segment at which the tail was truncated.
        offset: u64,
    },
    /// The records ended cleanly, but non-zero bytes were found after the end of
    /// records in the active segment and were durably zeroed (§8.2.1).
    ///
    /// Nothing at or below the reported `durable_lsn` was removed. Known causes:
    /// the storage lost or reordered writes of an unacknowledged batch; an
    /// earlier recovery's zeroing was interrupted; the directory was restored
    /// from a copy taken while the writer was running. The same bytes can also
    /// come from a zeroed block **inside acknowledged data** — the format cannot
    /// tell these apart, the records after the hole are erased, and this report
    /// is the only trace. Compare `durable_lsn` with what you were acknowledged.
    StaleBytesCleared {
        /// `base_lsn` of the active segment.
        segment_base: Lsn,
        /// Offset of the end of records (where zeroing started).
        offset: u64,
        /// Offset of the first non-zero byte found.
        first_stale: u64,
    },
    /// A diagnosed `TornMidLog` was repaired at the caller's request
    /// ([`Salvage`](crate::Salvage); §8.2 step 5a, v7.3): the active segment
    /// was cut at `offset`. `[offset, segment_size)` was first copied to an
    /// evidence file (`<base>.wal.salvaged.<offset>.<evidence_seq>` in the WAL
    /// directory, synced and renamed into place before the first zero was
    /// written), then zeroed.
    ///
    /// Every intact record that was removed belonged to the commit batch that
    /// contains `first_dropped`, and no intact record of a later batch followed
    /// the damage. **The WAL cannot know whether that batch had been
    /// acknowledged**; only the request's floor speaks to that.
    Salvaged {
        /// `base_lsn` of the active segment that was cut.
        segment_base: Lsn,
        /// The cut point `X`. `[offset, segment_size)` was copied aside, then
        /// zeroed.
        offset: u64,
        /// Lowest LSN removed; equals the reported `durable_lsn + 1`.
        first_dropped: Lsn,
        /// Highest LSN of an intact record that was removed;
        /// `first_dropped - 1` if none.
        last_valid_dropped: Lsn,
        /// Number of intact records removed. Damaged ones cannot be counted.
        valid_dropped: u64,
        /// `n` in the evidence file's name.
        evidence_seq: u32,
    },
}

/// Single-writer, append-only write-ahead log handle.
///
/// `Send` but **not `Sync`** (§6.2): the write methods take `&mut self`, and the
/// `PhantomData<Cell<()>>` marker makes sharing the handle across threads a
/// compile error, so concurrent writers cannot exist. Generic over a
/// [`DurabilityObserver`]; the default [`NullObserver`] compiles away.
pub struct Wal<O: DurabilityObserver = NullObserver> {
    /// Held open for the handle's lifetime so the exclusive `flock` is retained;
    /// dropping the `Wal` releases the lock.
    _lock: File,
    /// The WAL directory, retained so a [`Reader`] can open sealed segments by
    /// path and `commit` can create new ones on roll.
    dir: PathBuf,
    /// Sorted (ascending) `base_lsn`s of all live segments, oldest first; the
    /// last is the active segment. Updated on every roll. Lets a [`Reader`]
    /// replay across segments (§8.1).
    segments: Vec<Lsn>,
    /// The active (highest-`base_lsn`) segment. Its base is `*segments.last()`.
    active: File,
    /// Offset of the next byte to write in the active segment.
    write_offset: u64,
    oldest_lsn: Lsn,
    last_lsn: Lsn,
    durable_lsn: Lsn,
    segment_size: u64,
    max_record_size: u32,
    /// Reusable encode buffer for the current uncommitted batch (§7.1).
    staging: Vec<u8>,
    /// Number of records in `staging`: the records appended since `open` or
    /// since the last `commit` that returned `Ok` (§7.1, v7.3). The next
    /// record's `batch_index` (§5.3) is this plus one, saturated at 65535.
    /// Relative to the commit batch, never to a segment: a split (§7.3) does
    /// not touch it.
    batch_count: u32,
    observer: O,
    /// Set after a durability failure; all subsequent ops return `Poisoned`
    /// (§12).
    poisoned: bool,
    /// Makes `Wal` `!Sync` (single-writer enforcement, §6.2).
    _not_sync: PhantomData<Cell<()>>,
}

/// The recovered (or cold-started) writer state, produced by
/// [`Wal::cold_start`]/[`Wal::recover_all`] and consumed by [`Wal::open_with`].
struct Recovered {
    /// The active (highest-`base_lsn`) segment, open read/write for appends.
    active: File,
    /// Offset of the next byte to write in the active segment.
    write_offset: u64,
    /// Highest durable LSN (active segment's `base_lsn - 1` for an empty active
    /// segment).
    last_lsn: Lsn,
    /// `P`: base LSN of the oldest surviving segment.
    oldest_lsn: Lsn,
    /// All live segments' bases, sorted ascending (last is the active segment).
    segments: Vec<Lsn>,
    /// Tail state of the active segment after recovery.
    tail_state: TailState,
}

impl Wal<NullObserver> {
    /// Open or create a WAL in `dir` with the default no-op observer.
    pub fn open(dir: &Path, config: WalConfig) -> Result<(Wal<NullObserver>, RecoveryReport)> {
        Wal::open_with(dir, config, NullObserver)
    }
}

impl<O: DurabilityObserver> Wal<O> {
    /// Open or create a WAL in `dir`, running recovery, with an explicit
    /// `observer` (§6). Acquires an exclusive advisory lock on the directory;
    /// fails with [`Locked`](WalError::Locked) if already held.
    ///
    /// Runs full recovery (§8): it cold-starts an empty directory (creating
    /// `…0001.wal`) or discovers every `*.wal` segment, sorts them by `base_lsn`,
    /// validates each header, sets aside an incomplete highest-base file left
    /// by a crash mid-create (§8.4: renamed to `<name>.wal.discarded`, never
    /// unlinked, and only when everything after its header is zero), recovers each segment's record run (§8.2 —
    /// torn-tail truncation + durable zeroing on the active segment, fatal mid-log
    /// corruption), and verifies cross-segment LSN continuity (§8.1).
    ///
    /// When it recovers an existing log it then syncs every retained segment and
    /// fsyncs the directory **before** it reports `durable_lsn` (§8.1 step 5):
    /// `open` never reports as durable anything it has not made durable. If one
    /// of those syncs fails, `open` returns [`FsyncFailed`](WalError::FsyncFailed)
    /// (or [`Io`](WalError::Io) for the directory) and no handle exists.
    ///
    /// Every successful open — cold start or recovery — then fsyncs the
    /// directory's **parent** as its last sync, so the directory's own entry is
    /// durable (§8.4.1). That fsync is skipped silently when the directory
    /// pre-existed and its parent cannot be opened (`PermissionDenied`), or when
    /// the parent's file system has no directory fsync (`EINVAL`); any other
    /// failure is [`Io`](WalError::Io).
    pub fn open_with(
        dir: &Path,
        config: WalConfig,
        observer: O,
    ) -> Result<(Wal<O>, RecoveryReport)> {
        Self::open_seeded(dir, config, observer, Lsn::FIRST, Lsn::NONE, None)
    }

    /// The shared open path behind [`open`](Wal::open), [`open_with`](Wal::open_with)
    /// and [`OpenOptions::open`](crate::OpenOptions::open) (v7 §6). `seed` is the
    /// cold-start origin (§8.4): honored **only** when the directory holds no log
    /// (including one emptied by the §8.4 incomplete-create discard), ignored when
    /// recovering an existing log — the on-disk log is authoritative. `open` /
    /// `open_with` pass `Lsn::FIRST`, preserving the v6 behavior exactly.
    ///
    /// `floor` is the acknowledged floor (v7.3; `Lsn::NONE` = none, which is
    /// what `open` / `open_with` pass). The order of §8.1.1 is **decide first,
    /// write second**:
    ///
    /// 1. config and seed validation;
    /// 2. the pre-check for a missing directory under an unsatisfiable floor;
    /// 3. directory creation (§8.4.1), `LOCK`, `flock`;
    /// 4. the **read phase** — discovery, the §8.4 examination of the highest
    ///    file (decision only: [`discard_incomplete_highest`](Self::discard_incomplete_highest)),
    ///    then [`scan_all`](Self::scan_all). Every error found here is returned
    ///    as without a floor and takes precedence over it;
    /// 5. the **floor check** ([`check_floor`]);
    /// 6. the **write phase** — the pending §8.4 rename and its directory
    ///    fsync ([`set_aside`]); then the cold start, or the zero write over
    ///    the active segment's tail followed by §8.1 step 5; then §8.4.1's
    ///    parent fsync.
    ///
    /// Nothing before step 6 issues a `mkdir` (bar step 3), rename, unlink,
    /// `pwrite` or sync.
    pub(crate) fn open_seeded(
        dir: &Path,
        config: WalConfig,
        observer: O,
        seed: Lsn,
        floor: Lsn,
        salvage: Option<Salvage>,
    ) -> Result<(Wal<O>, RecoveryReport)> {
        // v7.3 (§8.2 step 5a): the effective floor of this `open` is the larger
        // of the option's and the salvage request's. It applies to **every**
        // outcome below — the pre-check, a cold start, an ordinary recovery and
        // a cut — also when the request turns out to have no effect.
        let floor = match salvage {
            Some(request) => floor.max(request.acknowledged_floor),
            None => floor,
        };
        let salvage_at = salvage.map(|request| recovery::SalvageAt {
            segment: request.segment,
            offset: request.offset,
        });

        // §5.3 precondition, additive form (no `segment_size - 91` underflow).
        if u64::from(config.max_record_size) + 91 > config.segment_size {
            return Err(WalError::InvalidConfig);
        }
        // v7 §11: `Lsn(0)` is the reserved "none" sentinel, never a record LSN, so
        // it can never be a segment base (header decode rejects it too).
        if seed.is_none() {
            return Err(WalError::InvalidConfig);
        }

        // Pre-check (v7.3, §8.1.1 step 2). A missing directory can only become a
        // cold start, whose `durable_lsn` is `seed − 1`. If that is below the
        // floor, refuse before the directory (or any missing ancestor) is
        // created. Only `NotFound` counts: any other `metadata` result goes on
        // to the ordinary path, which checks the floor again at step 5. (The
        // empty path names the current directory, as it does for
        // `create_dir_durable`; it is never "missing".)
        if !dir.as_os_str().is_empty()
            && matches!(std::fs::metadata(dir), Err(e) if e.kind() == io::ErrorKind::NotFound)
        {
            check_floor(floor, Lsn(seed.0 - 1), TailState::Clean)?;
        }

        // §8.4.1 rule 1: create every missing level top-down, fsyncing each new
        // level's parent before going on. `dir_existed` drives the tolerated
        // unopenable-parent case of the parent fsync below.
        let dir_existed = !create_dir_durable(dir)?;

        // Exclusive writer lock for the handle's lifetime (§6.2).
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("LOCK"))?;
        match rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => {}
            // EWOULDBLOCK == EAGAIN on Linux/macOS; the lock is already held.
            Err(rustix::io::Errno::WOULDBLOCK) => {
                return Err(WalError::Locked);
            }
            Err(e) => return Err(WalError::Io(io::Error::from(e))),
        }

        // Discover segments: sorted by base_lsn, never trusting dir order (§8.6).
        let mut bases: Vec<u64> = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            if let Some(name) = entry.file_name().to_str() {
                if let Some(base) = segment::parse_base_lsn(name) {
                    bases.push(base);
                }
            }
        }
        bases.sort_unstable();

        // ---- Read phase (§8.1.1 step 4). Nothing below writes until the
        // floor check has passed. ----

        // §8.4: a highest-base file with an incomplete/absent header (crash mid
        // segment-create, before any record) is to be set aside; the prior
        // segment becomes active. May empty `bases` (a crashed cold start) ⇒
        // cold start. Decision only: the rename is `set_aside`, in the write
        // phase.
        let pending_discard = Self::discard_incomplete_highest(dir, &mut bases, config)?;

        let rec = if bases.is_empty() {
            // Floor check (§8.1.1 step 5): a cold start reports `seed − 1`.
            check_floor(floor, Lsn(seed.0 - 1), TailState::Clean)?;
            // ---- Write phase (§8.1.1 step 6). ----
            set_aside(dir, pending_discard.as_deref())?;
            Self::cold_start(dir, config.segment_size, seed)?
        } else {
            Self::recover_all(
                dir,
                &bases,
                config,
                floor,
                salvage_at,
                pending_discard.as_deref(),
            )?
        };

        // §8.4.1 rules 2 and 3: every successful `open` fsyncs `dir`'s parent
        // before it returns, as its last sync. After a cold start that is once
        // the first segment exists and `dir` is fsynced; after a recovery it is
        // once `recover_all` has synced every segment and fsynced `dir` (§8.1
        // step 5). The recovery case covers a directory whose own entry was
        // never made durable: one an earlier `open` cold-started before dying
        // short of this call, or a log copied in by a restore (§15.6). A
        // failure here returns `Io` with no handle; a torn-tail truncation that
        // recovery already made durable stays, which is harmless (D7).
        fsync_parent_of(dir, dir_existed)?;

        let durable_lsn = rec.last_lsn;
        let report = RecoveryReport {
            oldest_lsn: rec.oldest_lsn,
            durable_lsn,
            tail_state: rec.tail_state,
            segments_scanned: rec.segments.len(),
        };

        let wal = Wal {
            _lock: lock,
            dir: dir.to_path_buf(),
            segments: rec.segments,
            active: rec.active,
            write_offset: rec.write_offset,
            oldest_lsn: rec.oldest_lsn,
            last_lsn: rec.last_lsn,
            durable_lsn,
            segment_size: config.segment_size,
            max_record_size: config.max_record_size,
            staging: Vec::new(),
            batch_count: 0,
            observer,
            poisoned: false,
            _not_sync: PhantomData,
        };
        Ok((wal, report))
    }

    /// Cold start (§8.4): create `{seed:020}.wal` (`…0001.wal` by default), then
    /// fsync the directory so the new filename is durable (§7.4 step 5). A cold
    /// start at `seed = N` is structurally identical to the post-checkpoint state
    /// `P = N` that recovery already handles (v7 §8.4, §4 D2). `seed ≥ 1` is
    /// validated by the caller.
    fn cold_start(dir: &Path, segment_size: u64, seed: Lsn) -> Result<Recovered> {
        let active = segment::create(dir, seed, segment_size)?;
        fsync_dir(dir)?;
        // base `seed`, empty: write offset just past the header,
        // durable_lsn = seed − 1 (no underflow: seed ≥ 1).
        Ok(Recovered {
            active,
            write_offset: HEADER_SIZE,
            last_lsn: Lsn(seed.0 - 1),
            oldest_lsn: seed,
            segments: vec![seed],
            tail_state: TailState::Clean,
        })
    }

    /// §8.4: the highest-base file whose header does not validate is either
    /// the residue of a crash inside `segment::create` (an *incomplete create*)
    /// or a populated segment with a damaged header. The header is written and
    /// synced before any record, and `segment::create` leaves everything after
    /// the header zero, so the two are told apart by the **whole body**
    /// (audit F10), not by the first record slot:
    ///
    /// 1. size 0 ⇒ incomplete create (after `create_new`, before allocation);
    /// 2. size 1–63 ⇒ fatal [`BadSegmentHeader`](WalError::BadSegmentHeader): a
    ///    real segment physically truncated into its header (§14.4f);
    /// 3. size ≥ 64 ⇒ `[64, segment_size)` is read once
    ///    ([`segment::first_nonzero`]; bytes past a short file's end count as
    ///    zero, a file longer than `segment_size` is checked up to
    ///    `segment_size`): all zero ⇒ incomplete create; **any non-zero byte ⇒
    ///    fatal `BadSegmentHeader`** — the file may hold records, and `open`
    ///    never deletes or hides what may be data.
    ///
    /// **Decision only (read phase).** For an incomplete create this drops the
    /// base from `bases` (the prior segment becomes active; an emptied `bases`
    /// ⇒ cold start) and returns the file's name; it renames nothing. The
    /// caller applies the decision with [`set_aside`] in the write phase, after
    /// the rest of the read phase and the floor check have passed — so an
    /// `open` that fails or is refused leaves the file under its own name.
    ///
    /// An incomplete create is **never unlinked**. [`set_aside`] renames it to
    /// `<name>.wal.discarded` in the same directory (replacing an older file of
    /// that name) and fsyncs the directory. A `.discarded` name is not a
    /// segment name: discovery, recovery and `checkpoint` never touch it, and
    /// it is the operator's to delete.
    ///
    /// A bad header on a *non-highest* (sealed) segment is always fatal (§8.1
    /// step 2) and is handled later in [`recover_all`], not here.
    fn discard_incomplete_highest(
        dir: &Path,
        bases: &mut Vec<u64>,
        config: WalConfig,
    ) -> Result<Option<String>> {
        let Some(&highest) = bases.last() else {
            return Ok(None);
        };
        let base = Lsn(highest);
        let name = segment::filename_for(base);
        let path = dir.join(&name);
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        // §8.1 step 1a (audit F1): release the cached pages before the first
        // read, so the header and the verify read below see the device. After
        // a failed sync inside `segment::create` the cache can hold a valid
        // header that the device does not have.
        segment::drop_cached_pages(&file)?;

        let mut header = [0u8; HEADER_SIZE as usize];
        match file.read_exact_at(&mut header, 0) {
            Ok(()) => {
                // Header valid + matching its filename ⇒ a legitimate active
                // segment (possibly empty); leave it for `recover_all`. (Written
                // as `matches!` with a guard rather than a let-chain to stay on
                // the 1.85 MSRV.)
                if matches!(segment::decode_header(&header), Ok(parsed) if parsed.base_lsn == base)
                {
                    return Ok(None);
                }
                // Rule 3: a full 64-byte header that does not validate. An
                // incomplete create has nothing but zeros after it; a single
                // non-zero byte anywhere in the body means this may be a
                // populated segment whose header was damaged (§14.4e) — fatal,
                // and the file is left exactly as it is.
                if segment::first_nonzero(&file, HEADER_SIZE, config.segment_size)?.is_some() {
                    return Err(WalError::BadSegmentHeader);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                // Rules 1 and 2: fewer than 64 bytes on disk. `segment::create`
                // leaves the file at size 0 (after `create_new`, before
                // `fallocate`) and only ever jumps to `segment_size` thereafter
                // — so size 0 is a clean incomplete create, while 1..63 bytes
                // can only be a real segment physically truncated into its
                // header (§14.4f), which is fatal `BadSegmentHeader` (the
                // records below 64 are gone, so this is not a recoverable torn
                // tail).
                if file.metadata()?.len() != 0 {
                    return Err(WalError::BadSegmentHeader);
                }
            }
            Err(e) => return Err(WalError::Io(e)),
        }

        // Incomplete create: drop the base so the prior segment (if any) is
        // treated as active, and hand the name back for `set_aside`.
        bases.pop();
        Ok(Some(name))
    }

    /// Multi-segment recovery (§8.1.1 steps 4–6) of an existing log. `bases` is
    /// non-empty and sorted ascending; its last element is the active segment.
    ///
    /// 1. **Read phase:** [`scan_all`](Self::scan_all) — every header, the
    ///    continuity checks and every segment's record scan. Writes nothing.
    /// 2. **Floor check:** the `durable_lsn` about to be reported against the
    ///    caller's acknowledged floor ([`check_floor`]).
    /// 3. **Write phase**, in this order: the pending §8.4 rename and its
    ///    directory fsync ([`set_aside`]); the zero write over
    ///    `[write_offset, segment_size)` of the active segment (§8.2.1,
    ///    [`recovery::zero_tail`] — the active segment only, D12); §8.1 step 5
    ///    ([`sync_recovered_log`]).
    fn recover_all(
        dir: &Path,
        bases: &[u64],
        config: WalConfig,
        floor: Lsn,
        salvage: Option<recovery::SalvageAt>,
        pending_discard: Option<&str>,
    ) -> Result<Recovered> {
        // Read phase. With a salvage request, the active segment's scan may
        // return "cut at X" (`TailState::Salvaged`) or `SalvageRefused`
        // (§8.2 step 5a); it still writes nothing.
        let (active, mut seg) = Self::scan_all(dir, bases, config, salvage)?;

        // On a cut: the number the evidence file will carry (a directory
        // listing, still read-only), so that a floor refusal reports it too.
        let mut evidence = None;
        if let TailState::Salvaged {
            segment_base,
            offset,
            ref mut evidence_seq,
            ..
        } = seg.tail_state
        {
            // A witness the WAL itself holds (§8.2 step 5a): this `open` found
            // an incomplete segment file above the active segment. `commit`
            // creates the next segment only after it has synced every record
            // it wrote into the one it seals (§7.3), and an earlier `open`
            // synced what it accepted (§8.1 step 5). So every record of this
            // segment had been synced before that file was created, and the
            // damage is to durable data, whatever the batch indexes say.
            // Refused here: before the floor check, with nothing renamed
            // (the incomplete file keeps its name) and nothing written.
            if let Some(name) = pending_discard {
                return Err(WalError::SalvageRefused {
                    segment: segment_base,
                    offset,
                    reason: crate::error::SalvageRefusal::RollHadStarted {
                        base: Lsn(segment::parse_base_lsn(name).unwrap_or(0)),
                    },
                });
            }
            let free = next_evidence_seq(dir, segment_base, offset)?;
            // `None` (every `u32` taken) fails at step 6b, after the floor.
            *evidence_seq = free.unwrap_or(u32::MAX);
            evidence = Some((segment_base, offset, free));
        }

        // Floor check: nothing has been written yet.
        check_floor(floor, seg.max_lsn, seg.tail_state)?;

        // Write phase.
        set_aside(dir, pending_discard)?;

        // Step 6b (only on a cut): the bytes about to be erased are copied
        // aside, synced and renamed into place, and the directory is fsynced,
        // **before** the first zero is written to the active segment.
        if let Some((base, x, seq)) = evidence {
            let seq = seq.ok_or_else(|| {
                WalError::Io(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "no free evidence file number for this salvage",
                ))
            })?;
            write_evidence(dir, &active, base, x, seq, config.segment_size)?;
        }

        // §8.2.1 (D10): zero the active segment from the end of records to the
        // end of the segment — always, clean end and torn tail alike. Not
        // synced here: step 5 below issues the only sync of the active segment.
        recovery::zero_tail(&active, &seg, config.segment_size)?;

        // §8.1 step 5 (D1, D3, D10): the read phase only *read* the records,
        // and the zeros just written over the active segment's tail are not
        // synced (§8.2.1); nothing so far proves any of it, or the segments'
        // names, reached stable storage. Make them durable before any
        // `durable_lsn` is reported.
        sync_recovered_log(dir, bases, &active)?;

        Ok(Recovered {
            active,
            write_offset: seg.write_offset,
            last_lsn: seg.max_lsn,
            oldest_lsn: Lsn(bases[0]),
            segments: bases.iter().map(|&b| Lsn(b)).collect(),
            tail_state: seg.tail_state,
        })
    }

    /// The read phase of multi-segment recovery (§8.1.1 step 4): validate each
    /// header, scan each segment's record run (§8.2 — only the highest-base
    /// segment is `is_active`, so only it may carry a torn tail), and verify
    /// cross-segment LSN continuity. **Writes nothing** (the `fadvise` of §8.1
    /// step 1a is its only side effect).
    ///
    /// Returns the active segment's open file and its
    /// [`SegmentRecovery`](recovery::SegmentRecovery): the last valid LSN (the
    /// `durable_lsn` to report), the offset where records end, and the tail
    /// state `open` will report once the write phase has zeroed the tail.
    fn scan_all(
        dir: &Path,
        bases: &[u64],
        config: WalConfig,
        salvage: Option<recovery::SalvageAt>,
    ) -> Result<(File, recovery::SegmentRecovery)> {
        let last_idx = bases.len() - 1;

        let mut active: Option<(File, recovery::SegmentRecovery)> = None;
        // Max LSN of the previous (lower-base) segment, for the continuity check.
        // `None` until the first non-empty segment is seen.
        let mut prev_max: Option<Lsn> = None;

        for (i, &base_u64) in bases.iter().enumerate() {
            let base = Lsn(base_u64);
            let is_active = i == last_idx;

            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(dir.join(segment::filename_for(base)))?;
            // §8.1 step 1a (audit F1): release this segment's cached pages
            // before the first read or write on it, sealed and active alike,
            // so recovery reads what the device holds. (The highest file was
            // advised once already, by `discard_incomplete_highest`.) No sync
            // precedes this: step 5 issues the only one.
            segment::drop_cached_pages(&file)?;

            // Validate the header and confirm it matches its filename. A bad
            // header is fatal (§8.1 step 2): the header is written and synced at
            // creation, before any record, so it is never a torn tail. A header
            // physically truncated below 64 bytes (§14.4f) maps to
            // `BadSegmentHeader`, not a raw `UnexpectedEof`, keeping recovery
            // total (D11). (The highest-base incomplete-header case was already
            // dropped from `bases` by `discard_incomplete_highest`.)
            let mut header = [0u8; HEADER_SIZE as usize];
            match file.read_exact_at(&mut header, 0) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    return Err(WalError::BadSegmentHeader);
                }
                Err(e) => return Err(WalError::Io(e)),
            }
            let parsed = segment::decode_header(&header)?;
            if parsed.base_lsn != base {
                return Err(WalError::BadSegmentHeader);
            }

            // Cross-segment continuity (§8.1 step 3): this segment's base must
            // immediately follow the previous non-empty segment's max LSN.
            // (`is_some_and` rather than a let-chain to stay on the 1.85 MSRV.)
            // v7.1: a segment whose max is `u64::MAX` is at LSN capacity, so no
            // segment may follow it (`checked_next() == None ≠ Some(base)`).
            if prev_max.is_some_and(|pm| pm.checked_next() != Some(base)) {
                return Err(WalError::ContiguityViolation);
            }

            let seg = recovery::scan_segment(
                &file,
                base,
                is_active,
                config.segment_size,
                config.max_record_size,
                salvage,
            )?;

            if is_active {
                active = Some((file, seg));
            } else {
                // A sealed segment must contain ≥1 record: a roll only ever
                // occurs to write records that did not fit, so an empty sealed
                // segment is an internal gap (§8.1 step 3, fatal).
                if seg.max_lsn < base {
                    return Err(WalError::ContiguityViolation);
                }
                prev_max = Some(seg.max_lsn);
            }
        }

        Ok(active.expect("bases is non-empty ⇒ an active segment was set"))
    }

    /// Sequence + buffer a record (§7.1). Pure memory: no syscall, no allocation
    /// once the staging buffer is warm. The record is **not** durable until a
    /// later `commit` returns covering it.
    pub fn append(&mut self, payload: &[u8]) -> Result<Lsn> {
        if self.poisoned {
            return Err(WalError::Poisoned);
        }
        if payload.len() > self.max_record_size as usize {
            return Err(WalError::RecordTooLarge);
        }
        // v7.1 (§7.1): the LSN space is finite. At `last_lsn == u64::MAX` the log
        // is full — `LsnExhausted`, which is NOT a poison condition (§12): no
        // state is touched, prior appends still commit, reads still work.
        let lsn = self.last_lsn.checked_next().ok_or(WalError::LsnExhausted)?;
        // §5.3 (v7.3): the record's 1-based position in the staging buffer,
        // saturated at 65535. Every failing check is above this line, so a
        // failed `append` changes no index. Encoded with the record: one CRC.
        let batch_index = self.batch_count.min(u32::from(BATCH_INDEX_SATURATED) - 1) as u16 + 1;
        crate::record::encode_indexed_into(&mut self.staging, lsn, batch_index, payload);
        self.batch_count = self.batch_count.saturating_add(1);
        self.last_lsn = lsn;
        Ok(lsn)
    }

    /// Make all buffered records durable (§7.2), splitting across segments on
    /// whole-record boundaries when the batch does not fit the active segment
    /// (§7.3). Each segment touched gets its own `write` + `fdatasync`
    /// (`F_FULLFSYNC` on macOS) and advances `durable_lsn` to that segment's last
    /// LSN; the observer fires after each advance (§15.3).
    ///
    /// **`commit` is not atomic** (§4.1): on a multi-segment split a crash or an
    /// I/O failure between two segments' syncs leaves the first segment durable
    /// and the rest lost — a valid dense suffix (D9), never an internal gap. On
    /// any `write`/`fdatasync`/roll failure the handle is **poisoned** (§12);
    /// `durable_lsn` keeps whatever earlier segments achieved (monotonic, never
    /// regresses).
    pub fn commit(&mut self) -> Result<Lsn> {
        if self.poisoned {
            return Err(WalError::Poisoned);
        }
        if self.staging.is_empty() {
            return Ok(self.durable_lsn);
        }

        let total = self.staging.len();
        let mut pos = 0usize;

        // Commit-time whole-record split (§7.3). Loop until the staging buffer is
        // fully written; "seal + roll" counts as progress, so an empty prefix
        // cannot spin (termination guaranteed by the §5.3 `max_record_size` bound,
        // which makes any single record fit a fresh segment).
        while pos < total {
            // Step 1: the prefix of whole records that fits the active segment's
            // remaining space. MAY be empty (the next record does not fit).
            let remaining = self.segment_size - self.write_offset;
            let mut scan = pos;
            let mut prefix_last_lsn = Lsn::NONE;
            while scan < total {
                let (lsn, framed) = crate::record::peek(&self.staging[scan..]);
                if (scan - pos) as u64 + framed as u64 > remaining {
                    break;
                }
                prefix_last_lsn = lsn;
                scan += framed;
            }

            // Step 2: write + sync the non-empty prefix, advancing durable_lsn for
            // this segment. A single `write(2)` per segment at the tracked offset.
            if scan > pos {
                if let Err(e) = self
                    .active
                    .write_all_at(&self.staging[pos..scan], self.write_offset)
                {
                    self.poisoned = true;
                    return Err(WalError::Io(e));
                }
                if let Err(e) = segment::sync_data_fully(&self.active) {
                    self.poisoned = true;
                    return Err(WalError::FsyncFailed(e));
                }
                self.write_offset += (scan - pos) as u64;
                self.durable_lsn = prefix_last_lsn;
                self.observer.on_durable(self.durable_lsn);
                pos = scan;
            }

            // Step 3: records remain ⇒ seal the active segment (its remaining
            // bytes are the pre-allocated zero sentinel — no write needed, and it
            // is never touched again, D12) and roll to a new segment based at the
            // first not-yet-written record's LSN.
            if pos < total {
                let (new_base, _) = crate::record::peek(&self.staging[pos..]);
                self.roll(new_base)?;
            }
        }

        self.staging.clear();
        // The batch is written and synced: the next `append` starts a new one
        // (§5.3). Reset here and nowhere else — an empty `commit` returned
        // above, and a failed one poisoned the handle.
        self.batch_count = 0;
        Ok(self.durable_lsn)
    }

    /// Seal the active segment and roll to a fresh one based at `new_base` (§7.4).
    /// Creates + pre-allocates + header-writes + `fdatasync`s the new file, then
    /// `fsync`s the directory so the new filename is durable (the §14.4d gotcha).
    /// The just-sealed segment is immutable from here on (D12) — only checkpoint
    /// (M5) deletes it. Poisons the handle on any failure (§12).
    fn roll(&mut self, new_base: Lsn) -> Result<()> {
        let new = match segment::create(&self.dir, new_base, self.segment_size) {
            Ok(f) => f,
            Err(e) => {
                self.poisoned = true;
                return Err(e);
            }
        };
        // Make the new filename durable. The `inject_no_dir_fsync` feature is the
        // §14.4d negative control: a deliberately-buggy build that omits this
        // dir-fsync MUST fail recovery under a LazyFS `clear-cache` after a roll
        // (the rolled segment's filename was never made durable, so the
        // post-roll records vanish). It is a test-only feature — never enable it
        // in a real build.
        #[cfg(not(feature = "inject_no_dir_fsync"))]
        if let Err(e) = fsync_dir(&self.dir) {
            self.poisoned = true;
            return Err(e);
        }
        self.active = new;
        self.write_offset = HEADER_SIZE;
        self.segments.push(new_base);
        Ok(())
    }

    /// Highest durable LSN (§6).
    #[must_use]
    pub fn durable_lsn(&self) -> Lsn {
        self.durable_lsn
    }

    /// Highest assigned LSN, durable or still buffered (§6).
    #[must_use]
    pub fn last_lsn(&self) -> Lsn {
        self.last_lsn
    }

    /// Current retention floor `P`: the base LSN of the oldest surviving segment
    /// (v7 §6). Equals [`RecoveryReport::oldest_lsn`] at open and advances on
    /// [`checkpoint`](Wal::checkpoint). A [`reader_from`](Wal::reader_from) below
    /// it is a fatal gap (§15.4).
    #[must_use]
    pub fn oldest_lsn(&self) -> Lsn {
        self.oldest_lsn
    }

    /// A streaming replay [`Reader`] starting at `from` (§6).
    ///
    /// The reader never yields a record above [`durable_lsn`](Wal::durable_lsn)
    /// as it is when this is called (§15.2). That matters only on a handle
    /// whose last `commit` failed: the records it wrote and could not sync are
    /// in the files, and no reader on that handle yields them.
    ///
    /// `from == Lsn(0)` means "from the beginning". A `from` below the oldest
    /// available LSN is a fatal gap (§15.4) — the needed records were
    /// checkpointed away; never a silent skip.
    ///
    /// The reader starts in the segment **containing** `from` (the greatest
    /// `base_lsn ≤ from`, found by binary search over the sorted segment list —
    /// §8.5, v7), so the cost of positioning is one segment scan from that
    /// segment's start to `from`, not a scan of the whole retained log.
    pub fn reader_from(&self, from: Lsn) -> Result<Reader<'_>> {
        if from.0 != 0 && from < self.oldest_lsn {
            return Err(WalError::ContiguityViolation);
        }
        let effective_from = if from.0 == 0 { Lsn::FIRST } else { from };
        let start = containing_segment_idx(&self.segments, effective_from);
        // Open the containing segment for the reader. (Opening it here, before
        // any measured `Reader::next`, keeps the single-segment read hot path
        // zero-alloc; crossing a boundary later opens the next file lazily.)
        let first = File::open(self.dir.join(segment::filename_for(self.segments[start])))?;
        Ok(Reader::new(
            &self.dir,
            &self.segments,
            start,
            first,
            effective_from,
            self.segment_size,
            self.max_record_size,
            self.durable_lsn,
        ))
    }

    /// A streaming replay [`Reader`] that starts exactly at `pos` — a position
    /// previously returned by [`Reader::position`] on this log — **without
    /// scanning the segment prefix** (v7.2, §8.7). Costs one segment-file open
    /// plus one record read, where [`reader_from`](Wal::reader_from) reads and
    /// CRC-checks every record of the containing segment below `from`.
    ///
    /// For a genuine position it yields exactly what
    /// `reader_from(pos.next_lsn())` yields, and fails with
    /// [`ContiguityViolation`](WalError::ContiguityViolation) exactly when that
    /// would (the records were checkpointed away, §15.4). A position stays valid
    /// across `append`, `commit`, roll and `checkpoint` on the same handle. After
    /// closing and reopening the directory, discard every position whose
    /// `next_lsn()` is above the recovered `durable_lsn + 1`.
    ///
    /// Like [`reader_from`](Wal::reader_from), the reader never yields a record
    /// above the current `durable_lsn` (§15.2).
    ///
    /// Any other value (e.g. one from a different log) yields
    /// [`InvalidPosition`](WalError::InvalidPosition) or a dense (possibly
    /// empty) run of CRC-valid records starting at `next_lsn` — never a panic,
    /// never unbounded I/O.
    /// `InvalidPosition` does not poison the handle.
    pub fn reader_at(&self, pos: ReaderPos) -> Result<Reader<'_>> {
        let next = pos.next_lsn;

        // Rule 1 (§8.7): below the retention floor is the same fatal gap as
        // `reader_from` (§15.4), whatever the rest of the position says.
        if next < self.oldest_lsn {
            return Err(WalError::ContiguityViolation);
        }

        // Rule 2, the segment-base rule: `next_lsn` is the base of live segment
        // `j` ⇒ start at that segment's first record, exactly as
        // `reader_from(base_j)` does (which scans no prefix). `segment_base` and
        // `offset` are ignored, which is what keeps a sealed-segment-end position
        // valid after `checkpoint` deletes the segment it names.
        if let Ok(j) = self.segments.binary_search(&next) {
            let first = File::open(self.dir.join(segment::filename_for(next)))?;
            return Ok(Reader::new(
                &self.dir,
                &self.segments,
                j,
                first,
                next,
                self.segment_size,
                self.max_record_size,
                self.durable_lsn,
            ));
        }

        // Rule 3: structural checks.
        let Ok(i) = self.segments.binary_search(&pos.segment_base) else {
            return Err(WalError::InvalidPosition);
        };
        if pos.offset < HEADER_SIZE || pos.offset > self.segment_size || pos.offset % 8 != 0 {
            return Err(WalError::InvalidPosition);
        }
        // The equal cases were taken by rule 2.
        if next <= pos.segment_base || self.segments.get(i + 1).is_some_and(|&b| next >= b) {
            return Err(WalError::InvalidPosition);
        }

        // Rule 4: one bounded read at `offset` (the reader's own scanner).
        let file = File::open(self.dir.join(segment::filename_for(pos.segment_base)))?;
        let mut buf = Vec::new();
        let ok = match segment::read_record_at(
            &file,
            pos.offset,
            self.segment_size,
            self.max_record_size,
            &mut buf,
        )? {
            ScanOutcome::Record { lsn, .. } => lsn == next,
            // A genuine end of log: the active segment, past everything durable.
            // On a non-poisoned handle the file holds exactly the records
            // `≤ durable_lsn` (staged records are not in it).
            ScanOutcome::CleanEnd => i + 1 == self.segments.len() && next > self.durable_lsn,
            ScanOutcome::Invalid => false,
        };
        if !ok {
            return Err(WalError::InvalidPosition);
        }
        Ok(Reader::new_at(
            &self.dir,
            &self.segments,
            i,
            file,
            pos,
            next,
            self.segment_size,
            self.max_record_size,
            self.durable_lsn,
            buf,
        ))
    }

    /// Delete whole sealed segments fully superseded by `up_to`, reclaiming space
    /// (§9). A segment covering `[b, b')` (`b'` = the next segment's base) is
    /// deletable iff `b' − 1 ≤ up_to`; the **active segment is never deleted**.
    ///
    /// Deletion is **oldest-first**, then a single directory `fsync` makes the
    /// unlinks durable. Because only a prefix is ever removed, survivors remain a
    /// contiguous suffix at *every* crash point (D8/D9): a crash before the
    /// dir-fsync recovers via the §4 D2 "missing prefix accepted silently" path to
    /// the same suffix. Checkpoint only unlinks whole files — it never rewrites or
    /// compacts — and advances `oldest_lsn (P)`.
    ///
    /// **Caller rule (§9):** pass only `up_to ≤ your latest durable *snapshot*
    /// LSN`, never `durable_lsn` — recovery is "latest durable snapshot + replay of
    /// the log after it", so deleting the log past your snapshot silently caps
    /// recovery. The WAL trusts the caller and cannot verify this (the inverse of
    /// D8). Any unlink/fsync failure **poisons** the handle (§12).
    pub fn checkpoint(&mut self, up_to: Lsn) -> Result<()> {
        if self.poisoned {
            return Err(WalError::Poisoned);
        }

        let n = deletable_prefix_len(&self.segments, up_to);
        if n == 0 {
            // Nothing fully superseded (or only the active segment remains).
            return Ok(());
        }

        // Unlink oldest-first. A `NotFound` is tolerated so a checkpoint re-run
        // after a crash that already removed a file (but not yet its dir-fsync) is
        // idempotent (D7) rather than fatal.
        for &base in &self.segments[..n] {
            match std::fs::remove_file(self.dir.join(segment::filename_for(base))) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => {
                    self.poisoned = true;
                    return Err(WalError::Io(e));
                }
            }
        }

        // One dir-fsync makes the unlinks durable (§9); a failure poisons (§12).
        if let Err(e) = fsync_dir(&self.dir) {
            self.poisoned = true;
            return Err(e);
        }

        // In-memory state is advanced only *after* the deletions are durable, so a
        // crash before the dir-fsync recovers to the same contiguous suffix.
        self.segments.drain(..n);
        self.oldest_lsn = *self
            .segments
            .first()
            .expect("the active segment is never deleted ⇒ ≥1 segment remains");
        Ok(())
    }
}

/// Count of oldest **sealed** segments fully superseded by `up_to` and therefore
/// deletable (§9). Segment `i` covers `[bases[i], bases[i+1])`, so it is deletable
/// iff `bases[i+1] − 1 ≤ up_to`. The active segment (`bases.last()`) is never
/// deletable, so the result is always `< bases.len()` and `checkpoint` always
/// leaves ≥1 segment. `bases` is sorted ascending (the writer's invariant).
fn deletable_prefix_len(bases: &[Lsn], up_to: Lsn) -> usize {
    if bases.is_empty() {
        return 0;
    }
    // The candidate `b'` boundaries are `bases[1..]` (the active segment, index 0
    // of this tail's owner, is never its own `b'`; slicing from 1 also excludes the
    // last segment as a deletable). Since `bases` is strictly increasing, the
    // predicate `b − 1 ≤ up_to` is monotone over that tail, so `partition_point`
    // binary-searches the cut in O(log N). `b.0 − 1` cannot underflow: a valid base
    // is ≥ 1 (`Lsn(0)` is the reserved sentinel, rejected at header decode).
    bases[1..].partition_point(|&b| b.0 - 1 <= up_to.0)
}

/// Index of the segment containing `from` (§8.5, v7): the greatest `bases[i] ≤
/// from`. Segment `i` covers `[bases[i], bases[i+1])` (dense, contiguous —
/// validated by recovery), so that segment holds `from` if it exists at all. A
/// `from` below `bases[0]` (only reachable for "from the beginning" on a log
/// whose floor is above 1) maps to the oldest segment; a `from` past the last
/// assigned LSN maps to the active segment (the reader then yields nothing).
/// `bases` is sorted ascending and non-empty (the writer's invariant).
fn containing_segment_idx(bases: &[Lsn], from: Lsn) -> usize {
    bases.partition_point(|&b| b <= from).saturating_sub(1)
}

/// §8.1 step 5 — **`open` never reports a `durable_lsn` that covers anything it
/// has not made durable** (D1, D3). Called once recovery has accepted every
/// segment of an existing log, before `open` returns:
/// 1. `sync_data_fully` on **every retained segment**, sealed and active, in
///    ascending base order — including an active segment that holds no record;
/// 2. one `fsync` of the WAL directory, so every retained segment's name is
///    durable.
///
/// Why it is needed: recovery accepts whatever it can *read*, and a read is
/// served from the page cache. Records written by a process that died before
/// its `fdatasync` returned, a log copied in by a restore (§15.6), a segment a
/// crashed `roll` created but never fsynced the directory for, and a segment an
/// empty-prefix roll sealed all look clean and may be on no stable storage.
///
/// Unconditional by design. The sync of the active segment is also the **only**
/// sync of the zeros recovery wrote over its tail (§8.2.1: recovery zeroes
/// `[X, segment_size)` on every recovering `open` and does not sync it itself),
/// so it must come after `recovery::zero_tail`. A sync changes no byte, so D7
/// (idempotent recovery) and D12 (sealed-segment immutability) are unaffected.
///
/// Errors: a data-sync failure is [`WalError::FsyncFailed`]; failing to reopen a
/// sealed segment for its sync, or to open or fsync the directory, is
/// [`WalError::Io`]. No handle exists yet, so nothing is
/// poisoned and the caller's directory lock is released as `open` returns. After
/// such a failure the durability of what was being synced is undetermined (§12).
///
/// `bases` is non-empty and sorted ascending; `active` is the already-open file
/// of its last element.
fn sync_recovered_log(dir: &Path, bases: &[u64], active: &File) -> Result<()> {
    let (_, sealed) = bases.split_last().expect("bases is non-empty");
    for &base in sealed {
        // Opened the way recovery opened it a moment ago (read + write), so this
        // adds no new way to fail and `F_FULLFSYNC` gets a writable descriptor.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.join(segment::filename_for(Lsn(base))))?;
        segment::sync_data_fully(&file).map_err(WalError::FsyncFailed)?;
    }
    segment::sync_data_fully(active).map_err(WalError::FsyncFailed)?;
    fsync_dir(dir)
}

/// The acknowledged-floor check (v7.3, §8.1.1 step 5): `k` is the `durable_lsn`
/// this `open` is about to report and `tail_state` the tail state it is about
/// to report. `floor == Lsn(0)` is "no floor" and can never fail (`k ≥ 0`).
///
/// Called after the whole read phase and before the first write, so a refusal
/// leaves the directory as it was.
fn check_floor(floor: Lsn, k: Lsn, tail_state: TailState) -> Result<()> {
    if k < floor {
        return Err(WalError::BelowAcknowledgedFloor {
            floor,
            recovered: k,
            tail_state,
        });
    }
    Ok(())
}

/// Apply the decision of [`Wal::discard_incomplete_highest`] (§8.4): rename
/// the incomplete create `name` to `<name>.discarded` — a name segment
/// discovery does not match — and make the rename durable (dir-fsync). The
/// first write of the write phase. `rename` replaces an older `.discarded` file
/// of the same name; if that name is a directory it fails and `open` returns
/// `Io`. `None` ⇒ nothing to do, no syscall.
fn set_aside(dir: &Path, name: Option<&str>) -> Result<()> {
    let Some(name) = name else {
        return Ok(());
    };
    std::fs::rename(dir.join(name), dir.join(discarded_name(name)))?;
    fsync_dir(dir)
}

/// The file an in-progress salvage copies the tail into (§8.4): the segment's
/// file name plus `.salvaging`. Created or truncated by each attempt; a
/// leftover one is otherwise ignored. Not a segment name.
fn salvaging_name(base: Lsn) -> String {
    format!("{}.salvaging", segment::filename_for(base))
}

/// The prefix of an evidence file's final name for the cut `(base, x)`
/// (§8.4): `<base, 20 digits>.wal.salvaged.<x, 20 digits>.`, followed by `n`.
fn evidence_prefix(base: Lsn, x: u64) -> String {
    format!("{}.salvaged.{x:020}.", segment::filename_for(base))
}

/// The smallest `n` for which `<evidence_prefix><n>` does not exist in `dir`,
/// or `None` if every `u32` is taken. Read-only (one directory listing); the
/// result does not depend on the listing's order (§8.6). Only a name whose
/// suffix is exactly the decimal form of a `u32` counts.
fn next_evidence_seq(dir: &Path, base: Lsn, x: u64) -> Result<Option<u32>> {
    let prefix = evidence_prefix(base, x);
    let mut taken: Vec<u32> = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(suffix) = name.to_str().and_then(|n| n.strip_prefix(&prefix)) else {
            continue;
        };
        if let Ok(n) = suffix.parse::<u32>() {
            if n.to_string() == suffix {
                taken.push(n);
            }
        }
    }
    taken.sort_unstable();
    let mut free = Some(0u32);
    for n in taken {
        match free {
            Some(f) if n == f => free = f.checked_add(1),
            _ => break,
        }
    }
    Ok(free)
}

/// Step 6b of a salvaging `open` (§8.1.1, §8.2.1): preserve what the cut is
/// about to erase. Copies `[x, min(file length, segment_size))` of the active
/// segment into `<base>.wal.salvaging` (created or truncated), syncs its data
/// with the call §8.1 step 5 uses, renames it to
/// `<base>.wal.salvaged.<x>.<seq>` and fsyncs the directory. Any failure is
/// [`WalError::Io`]; the active segment has not been written.
///
/// One bounded buffer; nothing proportional to the segment is allocated.
fn write_evidence(
    dir: &Path,
    active: &File,
    base: Lsn,
    x: u64,
    seq: u32,
    segment_size: u64,
) -> Result<()> {
    use std::io::Write;
    const CHUNK: usize = 64 * 1024;

    let tmp = dir.join(salvaging_name(base));
    let mut out = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)?;
    let end = active.metadata()?.len().min(segment_size);
    let mut buf = vec![0u8; CHUNK];
    let mut off = x;
    while off < end {
        let want = std::cmp::min(CHUNK as u64, end - off) as usize;
        let n = match active.read_at(&mut buf[..want], off) {
            Ok(0) => break, // the file shrank under us: copy what is there
            Ok(n) => n,
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(WalError::Io(e)),
        };
        out.write_all(&buf[..n])?;
        off += n as u64;
    }
    segment::sync_data_fully(&out)?;
    drop(out);
    std::fs::rename(&tmp, dir.join(format!("{}{seq}", evidence_prefix(base, x))))?;
    fsync_dir(dir)
}

/// The name an incomplete create is set aside under (§8.4): the segment's own
/// file name plus `.discarded`. Not a `{20 digits}.wal` name, so
/// [`segment::parse_base_lsn`] rejects it and nothing in this crate reads,
/// writes or deletes it again.
fn discarded_name(segment_file_name: &str) -> String {
    format!("{segment_file_name}.discarded")
}

/// `fsync` a directory so a newly-created filename within it is durable (§7.4).
/// Strict: every error is returned (roll, checkpoint, discard, cold start,
/// recovery and the creation walk all go through here).
fn fsync_dir(dir: &Path) -> Result<()> {
    let dir_file = File::open(dir)?;
    fsync_dir_file(&dir_file)
}

/// The fsync half of [`fsync_dir`], on an already-open directory. Split out so
/// the parent fsync of `open` (§8.4.1) can tell "the parent cannot be opened"
/// apart from "the fsync failed" while issuing the very same call.
///
/// On macOS this is `fcntl(F_FULLFSYNC)` — the call [`segment::sync_data_fully`]
/// uses — because a plain `fsync` does not flush the drive cache there (§8.3,
/// audit F8). Everywhere else it is `fsync`, unchanged.
#[cfg(not(target_os = "macos"))]
fn fsync_dir_file(dir_file: &File) -> Result<()> {
    rustix::fs::fsync(dir_file).map_err(io::Error::from)?;
    Ok(())
}

/// See the non-macOS variant above.
#[cfg(target_os = "macos")]
fn fsync_dir_file(dir_file: &File) -> Result<()> {
    rustix::fs::fcntl_fullfsync(dir_file).map_err(io::Error::from)?;
    Ok(())
}

/// The directory that holds `path`'s own entry (§8.4.1 rule 4), or `None` for
/// the filesystem root, which has no parent. Lexical: the parent of a bare
/// relative name is `.`; a path with no final name (`.`, `a/..`, the empty
/// path) is held by `<path>/..`.
pub(crate) fn parent_dir_of(path: &Path) -> Option<PathBuf> {
    match path.parent() {
        Some(p) if path.file_name().is_some() => Some(if p.as_os_str().is_empty() {
            PathBuf::from(".")
        } else {
            p.to_path_buf()
        }),
        // `/` (or a bare prefix): nothing above it.
        None if path.has_root() => None,
        // `.`, `..`, `a/..`, ``: no final name component to take a parent of.
        _ => Some(path.join("..")),
    }
}

/// §8.4.1 rule 1: the durable replacement for `create_dir_all`. Creates each
/// missing level of `dir` top-down and fsyncs **that level's parent** before
/// creating the next, so the new name is durable before anything is put inside
/// it. Returns `true` iff this call created `dir` itself. Any failure —
/// including a parent that cannot be opened for the fsync — is an error: no
/// tolerance applies to a level this call created.
fn create_dir_durable(dir: &Path) -> Result<bool> {
    if dir.as_os_str().is_empty() {
        return Ok(false);
    }
    match std::fs::create_dir(dir) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // A missing ancestor: create it (durably) first, then this level.
            match dir.parent() {
                Some(p) if !p.as_os_str().is_empty() => {
                    create_dir_durable(p)?;
                }
                _ => return Err(WalError::Io(e)),
            }
            match std::fs::create_dir(dir) {
                Ok(()) => {}
                // Lost a race with another creator: not a level this call made.
                Err(_) if dir.is_dir() => return Ok(false),
                Err(e) => return Err(WalError::Io(e)),
            }
        }
        // Already there (the steady state): nothing created, nothing to fsync.
        Err(_) if dir.is_dir() => return Ok(false),
        Err(e) => return Err(WalError::Io(e)),
    }
    if let Some(parent) = parent_dir_of(dir) {
        fsync_dir(&parent)?;
    }
    Ok(true)
}

/// §8.4.1 rules 2 and 3: fsync the parent of `dir`, the last sync of every
/// successful `open` (cold start or recovery). Two failures are tolerated, and
/// only here:
///
/// - `dir` already existed when this `open` started (`dir_existed`) and its
///   parent cannot be **opened** (`PermissionDenied`): a pre-provisioned
///   directory under a parent the process cannot read is the deployment's
///   responsibility. A recovered directory always pre-existed.
/// - the `fsync` of the opened parent returns exactly `EINVAL`: the parent's
///   file system has no directory fsync (squashfs, erofs, procfs, sysfs), so
///   nothing more can be done. The skip is silent.
///
/// Every other failure is returned as [`WalError::Io`].
fn fsync_parent_of(dir: &Path, dir_existed: bool) -> Result<()> {
    let Some(parent) = parent_dir_of(dir) else {
        return Ok(());
    };
    let parent_file = match File::open(&parent) {
        Ok(f) => f,
        Err(e) if dir_existed && e.kind() == io::ErrorKind::PermissionDenied => return Ok(()),
        Err(e) => return Err(WalError::Io(e)),
    };
    match fsync_dir_file(&parent_file) {
        Err(WalError::Io(e)) if e.raw_os_error() == Some(EINVAL) => Ok(()),
        other => other,
    }
}

/// `EINVAL` as [`io::Error::raw_os_error`] reports it.
const EINVAL: i32 = rustix::io::Errno::INVAL.raw_os_error();

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record;

    fn cfg() -> WalConfig {
        // Small but single-segment: holds the modest batches these tests use.
        WalConfig {
            segment_size: 64 * 1024,
            max_record_size: 4096,
        }
    }

    /// A tiny segment that forces rolls and commit-time splits: 512-byte
    /// segments (448 usable after the 64-byte header), 256-byte max record.
    fn tiny_cfg() -> WalConfig {
        WalConfig {
            segment_size: 512,
            max_record_size: 256,
        }
    }

    fn tmp() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    /// Fabricate a segment at `base` holding `payloads` as dense records starting
    /// at `base` (empty ⇒ a header-only segment), bypassing `Wal` so multi-segment
    /// layouts can be built for recovery tests. Uses `cfg()`'s `segment_size`.
    fn fab_segment(dir: &Path, base: Lsn, payloads: &[&[u8]]) {
        let f = segment::create(dir, base, cfg().segment_size).unwrap();
        let mut offset = HEADER_SIZE;
        let mut lsn = base;
        let mut buf = Vec::new();
        for p in payloads {
            buf.clear();
            let framed = record::encode_into(&mut buf, lsn, p);
            f.write_all_at(&buf, offset).unwrap();
            offset += framed as u64;
            lsn = lsn.next();
        }
        f.sync_data().unwrap();
    }

    /// Clobber the first 8 header bytes (the magic) of the segment at `base`,
    /// durably — simulating a torn/incomplete create or header corruption.
    fn clobber_header(dir: &Path, base: Lsn) {
        let f = OpenOptions::new()
            .write(true)
            .open(dir.join(segment::filename_for(base)))
            .unwrap();
        f.write_all_at(&[0xFFu8; 8], 0).unwrap();
        f.sync_data().unwrap();
    }

    #[test]
    fn open_rejects_config_violating_section_5_3() {
        let dir = tmp();
        let bad = WalConfig {
            segment_size: 100,
            max_record_size: 100, // 100 + 91 > 100
        };
        assert!(matches!(
            Wal::open(dir.path(), bad),
            Err(WalError::InvalidConfig)
        ));

        // Degenerate sub-91 segments: the subtractive `segment_size - 91` form
        // would underflow/wrap and bypass the check entirely; the additive form
        // (`max_record_size + 91 > segment_size`) must still reject them.
        for tiny in [
            WalConfig {
                segment_size: 90,
                max_record_size: 0,
            },
            WalConfig {
                segment_size: 0,
                max_record_size: 0,
            },
        ] {
            assert!(matches!(
                Wal::open(dir.path(), tiny),
                Err(WalError::InvalidConfig)
            ));
        }
    }

    #[test]
    fn cold_start_creates_first_segment() {
        let dir = tmp();
        let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(report.oldest_lsn, Lsn(1));
        assert_eq!(report.durable_lsn, Lsn(0));
        assert_eq!(report.tail_state, TailState::Clean);
        assert_eq!(wal.last_lsn(), Lsn(0));
        assert!(dir.path().join("00000000000000000001.wal").exists());
    }

    #[test]
    fn lsn_assignment_is_monotone_dense_from_one() {
        let dir = tmp();
        let (mut wal, _) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(wal.append(b"a").unwrap(), Lsn(1));
        assert_eq!(wal.append(b"b").unwrap(), Lsn(2));
        assert_eq!(wal.append(b"c").unwrap(), Lsn(3));
        assert_eq!(wal.last_lsn(), Lsn(3));
        assert_eq!(wal.durable_lsn(), Lsn(0)); // not yet committed
    }

    #[test]
    fn append_rejects_oversized_payload() {
        let dir = tmp();
        let (mut wal, _) = Wal::open(dir.path(), cfg()).unwrap();
        let too_big = vec![0u8; cfg().max_record_size as usize + 1];
        assert!(matches!(
            wal.append(&too_big),
            Err(WalError::RecordTooLarge)
        ));
        // A max-sized payload is accepted.
        let max = vec![0u8; cfg().max_record_size as usize];
        assert!(wal.append(&max).is_ok());
    }

    #[test]
    fn max_sized_record_fits_segment_and_round_trips() {
        // §14.1: a max-sized record (max = segment - 91) fits and round-trips.
        let dir = tmp();
        let c = WalConfig {
            segment_size: 8 * 1024,
            max_record_size: 8 * 1024 - 91,
        };
        let (mut wal, _) = Wal::open(dir.path(), c).unwrap();
        let payload = vec![0xABu8; c.max_record_size as usize];
        wal.append(&payload).unwrap();
        assert_eq!(wal.commit().unwrap(), Lsn(1));

        let mut reader = wal.reader_from(Lsn(1)).unwrap();
        let (lsn, got) = reader.next().unwrap().unwrap();
        assert_eq!(lsn, Lsn(1));
        assert_eq!(got, &payload[..]);
        assert!(reader.next().is_none());
    }

    #[test]
    fn commit_then_read_back() {
        let dir = tmp();
        let (mut wal, _) = Wal::open(dir.path(), cfg()).unwrap();
        wal.append(b"hello").unwrap();
        wal.append(b"world").unwrap();
        assert_eq!(wal.commit().unwrap(), Lsn(2));
        assert_eq!(wal.durable_lsn(), Lsn(2));

        let mut reader = wal.reader_from(Lsn(1)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), (Lsn(1), &b"hello"[..]));
        assert_eq!(reader.next().unwrap().unwrap(), (Lsn(2), &b"world"[..]));
        assert!(reader.next().is_none());
    }

    #[test]
    fn empty_commit_is_a_noop() {
        let dir = tmp();
        let (mut wal, _) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(wal.commit().unwrap(), Lsn(0));
    }

    #[test]
    fn reopen_recovers_committed_records() {
        let dir = tmp();
        {
            let (mut wal, _) = Wal::open(dir.path(), cfg()).unwrap();
            wal.append(b"one").unwrap();
            wal.append(b"two").unwrap();
            wal.commit().unwrap();
        }
        let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(2));
        assert_eq!(report.oldest_lsn, Lsn(1));
        assert_eq!(wal.last_lsn(), Lsn(2));

        let mut reader = wal.reader_from(Lsn(1)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), (Lsn(1), &b"one"[..]));
        assert_eq!(reader.next().unwrap().unwrap(), (Lsn(2), &b"two"[..]));
        assert!(reader.next().is_none());
    }

    #[test]
    fn append_after_reopen_resumes_write_offset() {
        // Exercises the resume `write_offset` that reopen_single accumulates:
        // writing after a reopen must neither overwrite the last record nor
        // leave a hole. Replay across the boundary must be dense.
        let dir = tmp();
        {
            let (mut wal, _) = Wal::open(dir.path(), cfg()).unwrap();
            wal.append(b"a").unwrap();
            wal.append(b"b").unwrap();
            wal.append(b"c").unwrap();
            wal.commit().unwrap();
        }
        {
            let (mut wal, report) = Wal::open(dir.path(), cfg()).unwrap();
            assert_eq!(report.durable_lsn, Lsn(3));
            assert_eq!(wal.append(b"d").unwrap(), Lsn(4));
            assert_eq!(wal.append(b"e").unwrap(), Lsn(5));
            assert_eq!(wal.commit().unwrap(), Lsn(5));
        }
        let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(5));
        let mut reader = wal.reader_from(Lsn(0)).unwrap();
        let expected: [&[u8]; 5] = [b"a", b"b", b"c", b"d", b"e"];
        for (i, want) in expected.iter().enumerate() {
            let (lsn, got) = reader.next().unwrap().unwrap();
            assert_eq!(lsn, Lsn(i as u64 + 1));
            assert_eq!(got, *want);
        }
        assert!(reader.next().is_none());
    }

    #[test]
    fn commit_splits_batch_across_segments_on_whole_records() {
        // §7.3 / P4: a batch larger than the active segment splits on whole-record
        // boundaries; `durable_lsn` advances per segment; replay reconstructs the
        // dense sequence with no record spanning a boundary (D2/D6). Each framed
        // record is 20 + 200 + pad(4) = 224 bytes, so two fit per 512-byte segment
        // (64 + 448) and the third forces a roll.
        let dir = tmp();
        let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        let payload = vec![0xCDu8; 200];
        for _ in 0..5 {
            wal.append(&payload).unwrap();
        }
        assert_eq!(wal.commit().unwrap(), Lsn(5));
        assert_eq!(wal.durable_lsn(), Lsn(5));
        // 5 records, 2 per segment ⇒ segments based at 1, 3, 5.
        assert_eq!(wal.segments, vec![Lsn(1), Lsn(3), Lsn(5)]);
        for b in [1u64, 3, 5] {
            assert!(
                dir.path().join(segment::filename_for(Lsn(b))).exists(),
                "segment {b} should exist"
            );
        }
        let mut r = wal.reader_from(Lsn(0)).unwrap();
        for i in 1..=5 {
            let (lsn, got) = r.next().unwrap().unwrap();
            assert_eq!(lsn, Lsn(i));
            assert_eq!(got, &payload[..]);
        }
        assert!(r.next().is_none());
    }

    #[test]
    fn commit_split_advances_durable_lsn_per_segment() {
        // §7.2/§15.3: the observer fires once per synced segment, with a strictly
        // monotone watermark — the achieved durable LSN of each segment in turn.
        use crate::observer::DurabilityObserver;
        struct Rec(std::rc::Rc<std::cell::RefCell<Vec<u64>>>);
        impl DurabilityObserver for Rec {
            fn on_durable(&mut self, lsn: Lsn) {
                self.0.borrow_mut().push(lsn.0);
            }
        }
        let dir = tmp();
        let seen = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let (mut wal, _) = Wal::open_with(dir.path(), tiny_cfg(), Rec(seen.clone())).unwrap();
        for _ in 0..5 {
            wal.append(&[0u8; 200]).unwrap();
        }
        assert_eq!(wal.commit().unwrap(), Lsn(5));
        // Three segments synced in order ⇒ watermarks 2, 4, 5 (monotone).
        assert_eq!(*seen.borrow(), vec![2, 4, 5]);
    }

    #[test]
    fn commit_handles_empty_prefix_seal_and_roll() {
        // §7.3 empty-prefix: when the active segment's remaining space cannot hold
        // even the next whole record, seal it as-is (its pre-allocated zeros are
        // the §5.4 sentinel) and roll — counts as progress, no spin, no split.
        let dir = tmp();
        let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        // First commit: one 200-byte record (framed 224) ⇒ write_offset = 288.
        wal.append(&[0u8; 200]).unwrap();
        assert_eq!(wal.commit().unwrap(), Lsn(1));
        // Remaining = 512 - 288 = 224. A 256-byte record frames to 280 > 224, so
        // the prefix is empty ⇒ seal + roll; it then fits the fresh segment.
        wal.append(&[1u8; 256]).unwrap();
        assert_eq!(wal.commit().unwrap(), Lsn(2));
        assert_eq!(wal.segments, vec![Lsn(1), Lsn(2)]);
        // r2 decodes whole from the new segment.
        let mut r = wal.reader_from(Lsn(2)).unwrap();
        let (lsn, got) = r.next().unwrap().unwrap();
        assert_eq!(lsn, Lsn(2));
        assert_eq!(got.len(), 256);
        assert!(r.next().is_none());
    }

    #[test]
    fn append_after_reopen_resumes_across_a_roll() {
        // A reopened multi-segment log keeps appending into the active segment and
        // rolls again as needed; replay stays dense across close/reopen (D2/D6).
        let dir = tmp();
        let payload = vec![7u8; 200];
        {
            let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
            for _ in 0..3 {
                wal.append(&payload).unwrap();
            }
            assert_eq!(wal.commit().unwrap(), Lsn(3)); // segs 1, 3
        }
        {
            let (mut wal, report) = Wal::open(dir.path(), tiny_cfg()).unwrap();
            assert_eq!(report.durable_lsn, Lsn(3));
            for _ in 0..2 {
                wal.append(&payload).unwrap();
            }
            assert_eq!(wal.commit().unwrap(), Lsn(5)); // rolls to seg 5
        }
        let (wal, report) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(5));
        assert_eq!(wal.segments, vec![Lsn(1), Lsn(3), Lsn(5)]);
        let mut r = wal.reader_from(Lsn(0)).unwrap();
        for i in 1..=5 {
            assert_eq!(r.next().unwrap().unwrap().0, Lsn(i));
        }
        assert!(r.next().is_none());
    }

    #[test]
    fn recover_multi_segment_clean_roundtrip() {
        // §8.1: a fabricated 2-segment log reopens, validates continuity, and
        // replays the dense sequence across the boundary (D2/D6).
        let dir = tmp();
        fab_segment(dir.path(), Lsn(1), &[b"a", b"b"]); // lsn 1,2
        fab_segment(dir.path(), Lsn(3), &[b"c"]); // lsn 3
        let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(report.oldest_lsn, Lsn(1));
        assert_eq!(report.durable_lsn, Lsn(3));
        assert_eq!(report.segments_scanned, 2);
        let mut r = wal.reader_from(Lsn(0)).unwrap();
        assert_eq!(r.next().unwrap().unwrap(), (Lsn(1), &b"a"[..]));
        assert_eq!(r.next().unwrap().unwrap(), (Lsn(2), &b"b"[..]));
        assert_eq!(r.next().unwrap().unwrap(), (Lsn(3), &b"c"[..]));
        assert!(r.next().is_none());
    }

    #[test]
    fn recover_is_idempotent_across_repeated_open() {
        // D7: reopening a multi-segment log repeatedly is stable.
        let dir = tmp();
        fab_segment(dir.path(), Lsn(1), &[b"a", b"b"]);
        fab_segment(dir.path(), Lsn(3), &[b"c", b"d"]);
        for _ in 0..3 {
            let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
            assert_eq!(report.oldest_lsn, Lsn(1));
            assert_eq!(report.durable_lsn, Lsn(4));
            assert_eq!(wal.segments, vec![Lsn(1), Lsn(3)]);
        }
    }

    #[test]
    fn recover_cross_segment_gap_is_contiguity_violation() {
        // §8.1 step 3 (D2): a gap between a sealed segment's max LSN and the next
        // segment's base is fatal, never a silent internal gap.
        let dir = tmp();
        fab_segment(dir.path(), Lsn(1), &[b"a", b"b"]); // max 2
        fab_segment(dir.path(), Lsn(5), &[b"c"]); // base 5 ≠ 3
        assert!(matches!(
            Wal::open(dir.path(), cfg()),
            Err(WalError::ContiguityViolation)
        ));
    }

    #[test]
    fn recover_empty_sealed_segment_is_contiguity_violation() {
        // §8.1 step 3: a sealed (non-highest) segment must hold ≥1 record; an
        // empty one is a fatal internal gap.
        let dir = tmp();
        fab_segment(dir.path(), Lsn(1), &[b"a"]); // max 1
        fab_segment(dir.path(), Lsn(2), &[]); // empty SEALED
        fab_segment(dir.path(), Lsn(3), &[b"c"]); // highest ⇒ seg 2 is sealed
        assert!(matches!(
            Wal::open(dir.path(), cfg()),
            Err(WalError::ContiguityViolation)
        ));
    }

    #[test]
    fn recover_empty_active_segment_yields_base_minus_one() {
        // §8.4: an empty active segment (crash right after a roll) is valid;
        // durable_lsn = base − 1 (the prior segment's max).
        let dir = tmp();
        fab_segment(dir.path(), Lsn(1), &[b"a", b"b"]); // max 2
        fab_segment(dir.path(), Lsn(3), &[]); // empty ACTIVE
        let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(report.oldest_lsn, Lsn(1));
        assert_eq!(report.durable_lsn, Lsn(2)); // base 3 − 1
        assert_eq!(report.tail_state, TailState::Clean);
        assert_eq!(wal.segments, vec![Lsn(1), Lsn(3)]);
        // Replay returns only the prior segment's records.
        let mut r = wal.reader_from(Lsn(0)).unwrap();
        assert_eq!(r.next().unwrap().unwrap().0, Lsn(1));
        assert_eq!(r.next().unwrap().unwrap().0, Lsn(2));
        assert!(r.next().is_none());
    }

    #[test]
    fn recover_discards_incomplete_highest_base_file() {
        // §8.4: a highest-base file with a corrupt/incomplete header and NO
        // records (crash mid segment-create) is discarded; the prior segment
        // becomes active.
        let dir = tmp();
        fab_segment(dir.path(), Lsn(1), &[b"a", b"b"]);
        // A freshly-created seg 3 (pre-allocated zeros, no record) with a trashed
        // header — the torn-create signature.
        segment::create(dir.path(), Lsn(3), cfg().segment_size).unwrap();
        clobber_header(dir.path(), Lsn(3));
        let original = std::fs::read(dir.path().join(segment::filename_for(Lsn(3)))).unwrap();
        let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(2));
        assert_eq!(wal.segments, vec![Lsn(1)]);
        assert!(
            !dir.path().join(segment::filename_for(Lsn(3))).exists(),
            "the incomplete highest-base file must be unlinked"
        );
        // Audit F10: gone under its segment name because it was renamed aside,
        // not unlinked — the bytes are still there.
        assert_eq!(
            std::fs::read(discarded_path(dir.path(), Lsn(3))).unwrap(),
            original,
            "the incomplete create must be kept as <name>.wal.discarded with its bytes"
        );
    }

    #[test]
    fn recover_incomplete_sole_segment_cold_starts() {
        // §8.4: a crashed cold start (sole base-1 file, incomplete header, no
        // records) is discarded and recovery cold-starts a fresh empty log.
        let dir = tmp();
        segment::create(dir.path(), Lsn(1), cfg().segment_size).unwrap();
        clobber_header(dir.path(), Lsn(1));
        let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(report.oldest_lsn, Lsn(1));
        assert_eq!(report.durable_lsn, Lsn(0));
        assert_eq!(wal.segments, vec![Lsn(1)]);
    }

    #[test]
    fn recover_corrupt_header_on_populated_highest_is_fatal() {
        // §14.4e: a populated highest segment with a corrupt header is NOT a torn
        // create — it is fatal corruption, not a discard.
        let dir = tmp();
        fab_segment(dir.path(), Lsn(1), &[b"a", b"b"]);
        fab_segment(dir.path(), Lsn(3), &[b"c"]); // has a real record
        clobber_header(dir.path(), Lsn(3));
        assert!(matches!(
            Wal::open(dir.path(), cfg()),
            Err(WalError::BadSegmentHeader)
        ));
    }

    #[test]
    fn recover_corrupt_header_on_sealed_segment_is_fatal() {
        // §8.1 step 2: a bad header on a sealed (non-highest) segment is always
        // fatal — no discard path.
        let dir = tmp();
        fab_segment(dir.path(), Lsn(1), &[b"a", b"b"]);
        fab_segment(dir.path(), Lsn(3), &[b"c"]);
        clobber_header(dir.path(), Lsn(1));
        assert!(matches!(
            Wal::open(dir.path(), cfg()),
            Err(WalError::BadSegmentHeader)
        ));
    }

    #[test]
    fn recover_missing_prefix_is_accepted_silently() {
        // §4 D2 / §8.1: a checkpointed-away prefix (P > 1) opens fine; oldest_lsn
        // is the lowest surviving base, and a reader from below it is a fatal gap.
        let dir = tmp();
        fab_segment(dir.path(), Lsn(5), &[b"e", b"f"]);
        let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(report.oldest_lsn, Lsn(5));
        assert_eq!(report.durable_lsn, Lsn(6));
        assert!(matches!(
            wal.reader_from(Lsn(4)),
            Err(WalError::ContiguityViolation)
        ));
        let mut r = wal.reader_from(Lsn(5)).unwrap();
        assert_eq!(r.next().unwrap().unwrap(), (Lsn(5), &b"e"[..]));
        assert_eq!(r.next().unwrap().unwrap(), (Lsn(6), &b"f"[..]));
        assert!(r.next().is_none());
    }

    #[test]
    fn second_open_is_locked() {
        let dir = tmp();
        let (_held, _) = Wal::open(dir.path(), cfg()).unwrap();
        assert!(matches!(
            Wal::open(dir.path(), cfg()),
            Err(WalError::Locked)
        ));
    }

    #[test]
    fn handle_is_send() {
        // §6.2: the write handle is `Send` (it may be moved to another thread) but
        // **not** `Sync` (it cannot be shared). This asserts the `Send` half at
        // compile time; the `!Sync` half is the `tests/ui/wal_not_sync.rs`
        // trybuild compile-fail proof (§14.6). Together they pin "Send but !Sync".
        fn assert_send<T: Send>() {}
        assert_send::<Wal<NullObserver>>();
    }

    #[test]
    fn reader_from_skips_earlier_records() {
        let dir = tmp();
        let (mut wal, _) = Wal::open(dir.path(), cfg()).unwrap();
        for i in 1..=5u8 {
            wal.append(&[i]).unwrap();
        }
        wal.commit().unwrap();
        let mut reader = wal.reader_from(Lsn(3)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), (Lsn(3), &[3u8][..]));
        assert_eq!(reader.next().unwrap().unwrap(), (Lsn(4), &[4u8][..]));
        assert_eq!(reader.next().unwrap().unwrap(), (Lsn(5), &[5u8][..]));
        assert!(reader.next().is_none());
    }

    // ----- M5: checkpoint / retention (§9) -----

    #[test]
    fn deletable_prefix_len_boundary_math() {
        // §14.1: exhaustive small-case boundary check of `b' − 1 ≤ up_to`.
        // Segments based at 1, 3, 6 (active = 6, never deletable). Their covering
        // ranges are [1,3), [3,6); the deletion boundaries are b'−1 = 2 and 5.
        let bases = [Lsn(1), Lsn(3), Lsn(6)];
        // up_to → expected number of deletable (oldest) segments.
        let cases: &[(u64, usize)] = &[
            (0, 0), // below everything
            (1, 0), // one below seg-1's boundary (b'−1 = 2)
            (2, 1), // exactly at seg-1's boundary ⇒ seg 1 deletable
            (3, 1), // between boundaries
            (4, 1), // one below seg-3's boundary (b'−1 = 5)
            (5, 2), // exactly at seg-3's boundary ⇒ segs 1 and 3 deletable
            (6, 2), // above the last sealed boundary; active (6) still kept
            (1000, 2),
        ];
        for &(up_to, want) in cases {
            assert_eq!(
                deletable_prefix_len(&bases, Lsn(up_to)),
                want,
                "up_to={up_to}"
            );
        }
        // The active segment is never counted: a single-segment log and an empty
        // list yield 0 for any up_to (no underflow, no over-delete).
        assert_eq!(deletable_prefix_len(&[Lsn(1)], Lsn(u64::MAX)), 0);
        assert_eq!(deletable_prefix_len(&[Lsn(42)], Lsn(u64::MAX)), 0);
        assert_eq!(deletable_prefix_len(&[], Lsn(u64::MAX)), 0);
    }

    /// Build a 3-segment log (bases 1, 3, 5) by committing five 200-byte records
    /// into tiny (512-byte) segments; returns the dir handle.
    fn three_segment_log(dir: &Path) -> Vec<Vec<u8>> {
        let (mut wal, _) = Wal::open(dir, tiny_cfg()).unwrap();
        let payloads: Vec<Vec<u8>> = (1..=5u8).map(|i| vec![i; 200]).collect();
        for p in &payloads {
            wal.append(p).unwrap();
        }
        assert_eq!(wal.commit().unwrap(), Lsn(5));
        assert_eq!(wal.segments, vec![Lsn(1), Lsn(3), Lsn(5)]);
        payloads
    }

    #[test]
    fn checkpoint_deletes_superseded_sealed_segments_oldest_first() {
        // §9: checkpoint(up_to) unlinks the fully-superseded oldest segments and
        // advances oldest_lsn; the active segment is kept.
        let dir = tmp();
        three_segment_log(dir.path());
        let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        // Seg 1 covers [1,3) ⇒ deletable at up_to ≥ 2. up_to = 2 deletes only it.
        wal.checkpoint(Lsn(2)).unwrap();
        assert_eq!(wal.segments, vec![Lsn(3), Lsn(5)]);
        assert_eq!(wal.oldest_lsn, Lsn(3));
        assert!(!dir.path().join(segment::filename_for(Lsn(1))).exists());
        assert!(dir.path().join(segment::filename_for(Lsn(3))).exists());
        assert!(dir.path().join(segment::filename_for(Lsn(5))).exists());
    }

    #[test]
    fn checkpoint_never_deletes_the_active_segment() {
        // §9: even an up_to far beyond durable keeps the active segment (it is the
        // only one without a known b'); nothing is over-deleted.
        let dir = tmp();
        three_segment_log(dir.path());
        let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        wal.checkpoint(Lsn(u64::MAX)).unwrap();
        assert_eq!(wal.segments, vec![Lsn(5)]); // only the active base 5 remains
        assert_eq!(wal.oldest_lsn, Lsn(5));
        assert_eq!(wal.durable_lsn(), Lsn(5)); // untouched
        assert_eq!(wal.last_lsn(), Lsn(5));
    }

    #[test]
    fn checkpoint_boundary_is_exact() {
        // D8: up_to one below a segment's b'−1 boundary keeps it; exactly at it
        // deletes it. Seg 1 = [1,3) ⇒ boundary b'−1 = 2.
        let dir = tmp();
        three_segment_log(dir.path());
        {
            let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
            wal.checkpoint(Lsn(1)).unwrap(); // one below ⇒ no deletion
            assert_eq!(wal.segments, vec![Lsn(1), Lsn(3), Lsn(5)]);
        }
        let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        wal.checkpoint(Lsn(2)).unwrap(); // exactly at ⇒ delete seg 1
        assert_eq!(wal.segments, vec![Lsn(3), Lsn(5)]);
    }

    #[test]
    fn checkpoint_then_reopen_recovers_dense_suffix() {
        // §14.2 P5 / D7,D8: after checkpoint the log reopens to a dense suffix from
        // the new oldest_lsn; retained records are byte-identical; a reader from
        // below the new P is a fatal gap (§15.4); none of the kept records is lost.
        let dir = tmp();
        let payloads = three_segment_log(dir.path());
        {
            let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
            wal.checkpoint(Lsn(2)).unwrap(); // drop seg 1 (lsns 1,2)
        }
        let (wal, report) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        assert_eq!(report.oldest_lsn, Lsn(3));
        assert_eq!(report.durable_lsn, Lsn(5));
        // Below the new P ⇒ fatal gap, never a silent skip.
        assert!(matches!(
            wal.reader_from(Lsn(2)),
            Err(WalError::ContiguityViolation)
        ));
        // Dense, byte-identical replay of the retained suffix [3, 5].
        let mut r = wal.reader_from(Lsn(0)).unwrap();
        for lsn in 3..=5u64 {
            let (got_lsn, got) = r.next().unwrap().unwrap();
            assert_eq!(got_lsn, Lsn(lsn));
            assert_eq!(got, &payloads[lsn as usize - 1][..]);
        }
        assert!(r.next().is_none());
    }

    #[test]
    fn checkpoint_is_idempotent_and_below_oldest_is_noop() {
        // D7: repeating the same checkpoint is a no-op; an up_to below the current
        // oldest deletes nothing.
        let dir = tmp();
        three_segment_log(dir.path());
        let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        wal.checkpoint(Lsn(2)).unwrap();
        assert_eq!(wal.segments, vec![Lsn(3), Lsn(5)]);
        wal.checkpoint(Lsn(2)).unwrap(); // same call again ⇒ unchanged
        assert_eq!(wal.segments, vec![Lsn(3), Lsn(5)]);
        wal.checkpoint(Lsn(0)).unwrap(); // below oldest ⇒ unchanged
        assert_eq!(wal.segments, vec![Lsn(3), Lsn(5)]);
    }

    #[test]
    fn checkpoint_can_still_append_and_roll_after() {
        // After reclaiming the prefix, appends continue into the active segment and
        // roll as usual; replay stays dense from the new oldest_lsn.
        let dir = tmp();
        three_segment_log(dir.path());
        let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        wal.checkpoint(Lsn(4)).unwrap(); // drop segs 1 and 3 ⇒ oldest = 5
        assert_eq!(wal.segments, vec![Lsn(5)]);
        for _ in 0..3 {
            wal.append(&[9u8; 200]).unwrap();
        }
        assert_eq!(wal.commit().unwrap(), Lsn(8)); // rolls past seg 5
        let mut r = wal.reader_from(Lsn(0)).unwrap();
        for lsn in 5..=8u64 {
            assert_eq!(r.next().unwrap().unwrap().0, Lsn(lsn));
        }
        assert!(r.next().is_none());
    }

    #[test]
    fn checkpoint_on_poisoned_handle_errors_and_deletes_nothing() {
        // §12: a poisoned handle refuses checkpoint and touches no files.
        let dir = tmp();
        three_segment_log(dir.path());
        let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        wal.poisoned = true;
        assert!(matches!(wal.checkpoint(Lsn(2)), Err(WalError::Poisoned)));
        assert!(dir.path().join(segment::filename_for(Lsn(1))).exists());
    }

    // ----- v7: OpenOptions seed, oldest_lsn(), containing-segment reader_from -----

    /// The `*.wal` filenames in `dir`, sorted.
    fn wal_files(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .filter(|n| n.ends_with(".wal"))
            .collect();
        v.sort();
        v
    }

    /// Replay everything from `from` as owned `(lsn, payload)` pairs.
    fn replay(wal: &Wal<impl DurabilityObserver>, from: Lsn) -> Vec<(u64, Vec<u8>)> {
        let mut r = wal.reader_from(from).unwrap();
        let mut out = Vec::new();
        while let Some(rec) = r.next() {
            let (lsn, p) = rec.unwrap();
            out.push((lsn.0, p.to_vec()));
        }
        out
    }

    #[test]
    fn v7_seed_zero_is_invalid_config() {
        // v7 §11: `Lsn(0)` is the reserved "none" sentinel — never a base.
        let dir = tmp();
        let path = dir.path().join("wal");
        assert!(matches!(
            Wal::options().seed(Lsn::NONE).open(&path, cfg()),
            Err(WalError::InvalidConfig)
        ));
        // Rejected before touching the filesystem: no directory, no segment.
        assert!(!path.exists());
        // Also rejected (not ignored) when a log already exists — validation is
        // unconditional, so a bad seed is never silently accepted.
        drop(Wal::open(dir.path(), cfg()).unwrap());
        assert!(matches!(
            Wal::options().seed(Lsn(0)).open(dir.path(), cfg()),
            Err(WalError::InvalidConfig)
        ));
    }

    #[test]
    fn v7_default_options_equal_open() {
        // `open(d,c)` ≡ `options().open(d,c)`; both cold-start at base 1.
        let a = tmp();
        let b = tmp();
        let (wa, ra) = Wal::open(a.path(), cfg()).unwrap();
        let (wb, rb) = Wal::options().open(b.path(), cfg()).unwrap();
        for (w, r) in [(&wa, ra), (&wb, rb)] {
            assert_eq!(r.oldest_lsn, Lsn(1));
            assert_eq!(r.durable_lsn, Lsn(0));
            assert_eq!(r.tail_state, TailState::Clean);
            assert_eq!(w.oldest_lsn(), Lsn(1));
            assert_eq!(w.segments, vec![Lsn(1)]);
        }
        assert_eq!(wal_files(a.path()), wal_files(b.path()));
        // An explicit seed of 1 is the same as the default.
        let c = tmp();
        let (_, rc) = Wal::options().seed(Lsn(1)).open(c.path(), cfg()).unwrap();
        assert_eq!((rc.oldest_lsn, rc.durable_lsn), (Lsn(1), Lsn(0)));
        assert_eq!(wal_files(c.path()), wal_files(a.path()));
    }

    #[test]
    fn v7_cold_start_at_seed() {
        // v7 §8.4: cold start at N ⇒ `{N:020}.wal`, oldest = N, durable = N − 1,
        // first append ⇒ N. Includes a large N (filenames are 20-digit padded).
        for n in [2u64, 1001, 1 << 40, u64::MAX / 2] {
            let dir = tmp();
            let (mut wal, report) = Wal::options().seed(Lsn(n)).open(dir.path(), cfg()).unwrap();
            assert_eq!(report.oldest_lsn, Lsn(n), "n={n}");
            assert_eq!(report.durable_lsn, Lsn(n - 1), "n={n}");
            assert_eq!(report.tail_state, TailState::Clean);
            assert_eq!(report.segments_scanned, 1);
            assert_eq!(wal.oldest_lsn(), Lsn(n));
            assert_eq!(wal.durable_lsn(), Lsn(n - 1));
            assert_eq!(wal.last_lsn(), Lsn(n - 1));
            assert_eq!(wal_files(dir.path()), vec![format!("{n:020}.wal")]);

            assert_eq!(wal.append(b"first").unwrap(), Lsn(n));
            assert_eq!(wal.append(b"second").unwrap(), Lsn(n + 1));
            assert_eq!(wal.commit().unwrap(), Lsn(n + 1));
            assert_eq!(
                replay(&wal, Lsn(0)),
                vec![(n, b"first".to_vec()), (n + 1, b"second".to_vec())]
            );
            drop(wal);

            // Reopen (plain `open`, seed 1): the log is authoritative.
            let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
            assert_eq!(report.oldest_lsn, Lsn(n));
            assert_eq!(report.durable_lsn, Lsn(n + 1));
            assert_eq!(wal.oldest_lsn(), Lsn(n));
            assert_eq!(replay(&wal, Lsn(n + 1)), vec![(n + 1, b"second".to_vec())]);
            // Below the seeded floor is a fatal gap (§15.4), never a silent skip.
            assert!(matches!(
                wal.reader_from(Lsn(n - 1)),
                Err(WalError::ContiguityViolation)
            ));
        }
    }

    #[test]
    fn v7_seed_is_ignored_for_an_existing_log() {
        // D7: recovery is authoritative; a different seed on reopen is ignored —
        // whether the existing log is empty or populated, seeded or not.
        let dir = tmp();
        let (mut wal, _) = Wal::options()
            .seed(Lsn(500))
            .open(dir.path(), cfg())
            .unwrap();
        drop(wal);
        // Empty seeded log, reopened with another seed: still based at 500.
        let (w, r) = Wal::options().seed(Lsn(7)).open(dir.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(500), Lsn(499)));
        wal = w;
        wal.append(b"x").unwrap();
        assert_eq!(wal.commit().unwrap(), Lsn(500));
        drop(wal);
        for other in [1u64, 499, 500, 501, 1 << 40] {
            let (wal, r) = Wal::options()
                .seed(Lsn(other))
                .open(dir.path(), cfg())
                .unwrap();
            assert_eq!(
                (r.oldest_lsn, r.durable_lsn),
                (Lsn(500), Lsn(500)),
                "seed={other}"
            );
            assert_eq!(wal.oldest_lsn(), Lsn(500));
            assert_eq!(wal_files(dir.path()), vec![format!("{:020}.wal", 500)]);
        }
        // And an unseeded (base-1) log ignores a seed too.
        let d2 = tmp();
        let (mut w, _) = Wal::open(d2.path(), cfg()).unwrap();
        w.append(b"a").unwrap();
        w.commit().unwrap();
        drop(w);
        let (_, r) = Wal::options().seed(Lsn(99)).open(d2.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(1), Lsn(1)));
    }

    #[test]
    fn v7_seeded_with_observer_fires_seeded_lsns() {
        // `options().seed(N).observer(o).open(..)` yields a `Wal<O>` whose
        // observer sees the seeded LSN space — including across a split/roll.
        #[derive(Default)]
        struct Rec(Vec<Lsn>);
        impl DurabilityObserver for Rec {
            fn on_durable(&mut self, lsn: Lsn) {
                self.0.push(lsn);
            }
        }
        let dir = tmp();
        let (mut wal, report): (Wal<Rec>, _) = Wal::options()
            .seed(Lsn(1000))
            .observer(Rec::default())
            .open(dir.path(), tiny_cfg())
            .unwrap();
        assert_eq!(report.durable_lsn, Lsn(999));
        wal.append(&[1u8; 200]).unwrap();
        assert_eq!(wal.commit().unwrap(), Lsn(1000));
        // Three more 200-byte records: 2 per tiny segment ⇒ a split + roll.
        for i in 2..=4u8 {
            wal.append(&[i; 200]).unwrap();
        }
        assert_eq!(wal.commit().unwrap(), Lsn(1003));
        assert_eq!(wal.observer.0, vec![Lsn(1000), Lsn(1001), Lsn(1003)]);
        assert_eq!(wal.segments, vec![Lsn(1000), Lsn(1002)]);

        // Builder order does not matter: observer then seed.
        let d2 = tmp();
        let (mut w2, _) = Wal::options()
            .observer(Rec::default())
            .seed(Lsn(77))
            .open(d2.path(), cfg())
            .unwrap();
        w2.append(b"y").unwrap();
        w2.commit().unwrap();
        assert_eq!(w2.observer.0, vec![Lsn(77)]);
    }

    #[test]
    fn v7_open_with_equals_options_observer() {
        // `open_with(d,c,o)` ≡ `options().observer(o).open(d,c)`: both base 1.
        let a = tmp();
        let b = tmp();
        let (_, ra) = Wal::open_with(a.path(), cfg(), NullObserver).unwrap();
        let (_, rb) = Wal::options()
            .observer(NullObserver)
            .open(b.path(), cfg())
            .unwrap();
        assert_eq!((ra.oldest_lsn, ra.durable_lsn), (Lsn(1), Lsn(0)));
        assert_eq!((rb.oldest_lsn, rb.durable_lsn), (Lsn(1), Lsn(0)));
        assert_eq!(wal_files(a.path()), wal_files(b.path()));
    }

    #[test]
    fn v7_oldest_lsn_tracks_report_and_checkpoint() {
        // `oldest_lsn()` equals `RecoveryReport::oldest_lsn` at open, is unmoved
        // by commits/rolls, and advances on `checkpoint` (only).
        let dir = tmp();
        three_segment_log(dir.path()); // bases 1, 3, 5
        let (mut wal, report) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        assert_eq!(wal.oldest_lsn(), report.oldest_lsn);
        assert_eq!(wal.oldest_lsn(), Lsn(1));
        wal.checkpoint(Lsn(1)).unwrap(); // nothing fully superseded
        assert_eq!(wal.oldest_lsn(), Lsn(1));
        wal.checkpoint(Lsn(2)).unwrap(); // seg 1 = [1,3) superseded
        assert_eq!(wal.oldest_lsn(), Lsn(3));
        wal.append(&[6u8; 200]).unwrap();
        wal.append(&[7u8; 200]).unwrap();
        wal.commit().unwrap(); // rolls to a new active segment
        assert_eq!(wal.oldest_lsn(), Lsn(3));
        wal.checkpoint(Lsn(6)).unwrap(); // segs 3 and 5 superseded
        assert_eq!(wal.oldest_lsn(), Lsn(7));
        assert_eq!(wal.oldest_lsn(), wal.segments[0]);
        drop(wal);
        let (wal, report) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        assert_eq!(report.oldest_lsn, Lsn(7));
        assert_eq!(wal.oldest_lsn(), report.oldest_lsn);

        // Seeded log: oldest_lsn() starts at the seed and advances past it.
        let d2 = tmp();
        let (mut w, r) = Wal::options()
            .seed(Lsn(40))
            .open(d2.path(), tiny_cfg())
            .unwrap();
        assert_eq!((w.oldest_lsn(), r.oldest_lsn), (Lsn(40), Lsn(40)));
        for i in 0..5u8 {
            w.append(&[i; 200]).unwrap();
        }
        assert_eq!(w.commit().unwrap(), Lsn(44)); // bases 40, 42, 44
        w.checkpoint(Lsn(43)).unwrap();
        assert_eq!(w.oldest_lsn(), Lsn(44));
    }

    #[test]
    fn v7_containing_segment_idx_math() {
        // §8.5: greatest base ≤ from; below the first base ⇒ 0; past the end ⇒
        // the active segment.
        let bases = [Lsn(1), Lsn(3), Lsn(6)];
        let cases: &[(u64, usize)] = &[
            (0, 0),
            (1, 0),
            (2, 0),
            (3, 1),
            (5, 1),
            (6, 2),
            (7, 2),
            (u64::MAX, 2),
        ];
        for &(from, want) in cases {
            assert_eq!(
                containing_segment_idx(&bases, Lsn(from)),
                want,
                "from={from}"
            );
        }
        assert_eq!(containing_segment_idx(&[Lsn(10)], Lsn(1)), 0);
        assert_eq!(containing_segment_idx(&[Lsn(10)], Lsn(10)), 0);
        assert_eq!(containing_segment_idx(&[Lsn(10), Lsn(20)], Lsn(9)), 0);
        assert_eq!(containing_segment_idx(&[Lsn(10), Lsn(20)], Lsn(19)), 0);
        assert_eq!(containing_segment_idx(&[Lsn(10), Lsn(20)], Lsn(20)), 1);
    }

    /// Assert `reader_from(from)` opens `want_base` and yields exactly the records
    /// `≥ from` of `all` (dense from `all[0].0`), in order (D6).
    fn assert_seek(
        wal: &Wal<impl DurabilityObserver>,
        all: &[(u64, Vec<u8>)],
        from: u64,
        want_base: Lsn,
    ) {
        let r = wal.reader_from(Lsn(from)).unwrap();
        assert_eq!(
            r.open_segment_base(),
            Some(want_base),
            "reader_from({from}) must open the containing segment"
        );
        drop(r);
        let start = from.max(1);
        let want: Vec<(u64, Vec<u8>)> = all.iter().filter(|(l, _)| *l >= start).cloned().collect();
        assert_eq!(replay(wal, Lsn(from)), want, "from={from}");
    }

    #[test]
    fn v7_reader_from_opens_the_containing_segment() {
        // §8.5 (v7): the reader opens the greatest base ≤ from — NOT segments[0] —
        // and still yields exactly the records ≥ from in order (D6). Covers from
        // == a base, base − 1, mid-segment, the durable tip, and past it.
        let dir = tmp();
        let payloads = three_segment_log(dir.path()); // bases 1, 3, 5; LSNs 1..=5
        let (wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        let all: Vec<(u64, Vec<u8>)> = (1..=5u64).zip(payloads).collect();
        assert_eq!(replay(&wal, Lsn(0)), all);
        let cases: &[(u64, u64)] = &[
            (0, 1), // "from the beginning"
            (1, 1),
            (2, 1), // base 3 − 1
            (3, 3), // == base
            (4, 3), // base 5 − 1
            (5, 5), // == active base == durable_lsn
            (6, 5), // past durable_lsn ⇒ active segment, nothing yielded
            (1000, 5),
        ];
        for &(from, base) in cases {
            assert_seek(&wal, &all, from, Lsn(base));
        }
    }

    #[test]
    fn v7_reader_from_seeks_in_a_seeded_checkpointed_log() {
        // Same, on a log cold-started at 100 and checkpointed (oldest > seed): the
        // seek uses the live segment list, below-floor stays a fatal gap.
        let dir = tmp();
        let (mut wal, _) = Wal::options()
            .seed(Lsn(100))
            .open(dir.path(), tiny_cfg())
            .unwrap();
        let mut all = Vec::new();
        for i in 0..7u8 {
            let p = vec![i; 200];
            let lsn = wal.append(&p).unwrap();
            all.push((lsn.0, p));
        }
        assert_eq!(wal.commit().unwrap(), Lsn(106));
        assert_eq!(wal.segments, vec![Lsn(100), Lsn(102), Lsn(104), Lsn(106)]);
        wal.checkpoint(Lsn(101)).unwrap();
        assert_eq!(wal.oldest_lsn(), Lsn(102));
        let all: Vec<(u64, Vec<u8>)> = all.into_iter().filter(|(l, _)| *l >= 102).collect();
        assert!(matches!(
            wal.reader_from(Lsn(101)),
            Err(WalError::ContiguityViolation)
        ));
        let cases: &[(u64, u64)] = &[
            (0, 102),
            (102, 102),
            (103, 102),
            (104, 104),
            (105, 104),
            (106, 106),
            (107, 106),
        ];
        for &(from, base) in cases {
            assert_seek(&wal, &all, from, Lsn(base));
        }
    }

    // §14.4a/§14.4c (v7): cold-start-at-N crash points, fabricated
    // deterministically (the same §8.4 machinery as the roll case, now with
    // base = N). `segment::create` = create_new (size 0) → fallocate (zeros) →
    // header pwrite → fdatasync; `cold_start` then fsyncs the directory.

    #[test]
    fn v7_crash_after_create_before_fallocate_recovers() {
        // Crash right after create_new: a size-0 `{N}.wal`, no records ⇒ §8.4
        // discard, then cold start at the (re)open's seed (D9).
        let n = 5000u64;
        let dir = tmp();
        File::create(dir.path().join(segment::filename_for(Lsn(n)))).unwrap();
        let (mut wal, r) = Wal::options().seed(Lsn(n)).open(dir.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(n), Lsn(n - 1)));
        assert_eq!(r.tail_state, TailState::Clean);
        assert_eq!(wal.append(b"a").unwrap(), Lsn(n));
        wal.commit().unwrap();
        assert_eq!(replay(&wal, Lsn(0)), vec![(n, b"a".to_vec())]);
    }

    #[test]
    fn v7_crash_after_fallocate_before_header_recovers() {
        // Crash after pre-allocation, before the header write: a segment-sized
        // all-zero `{N}.wal` ⇒ no valid header, no record ⇒ discard ⇒ cold start.
        let n = 1u64 << 33;
        let dir = tmp();
        segment::create(dir.path(), Lsn(n), cfg().segment_size).unwrap();
        let f = OpenOptions::new()
            .write(true)
            .open(dir.path().join(segment::filename_for(Lsn(n))))
            .unwrap();
        f.write_all_at(&[0u8; HEADER_SIZE as usize], 0).unwrap();
        f.sync_data().unwrap();
        drop(f);
        let (_, r) = Wal::options().seed(Lsn(n)).open(dir.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(n), Lsn(n - 1)));
        assert_eq!(wal_files(dir.path()), vec![format!("{n:020}.wal")]);
    }

    #[test]
    fn v7_crash_with_torn_header_recovers() {
        // Crash mid header write / before its fdatasync (torn header): discard ⇒
        // cold start. No durable record ever existed, so nothing is lost even
        // when the reopen supplies a *different* seed (it simply cold-starts
        // there — the old file held no log).
        let n = 321u64;
        let dir = tmp();
        segment::create(dir.path(), Lsn(n), cfg().segment_size).unwrap();
        clobber_header(dir.path(), Lsn(n));
        let (_, r) = Wal::options().seed(Lsn(n)).open(dir.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(n), Lsn(n - 1)));

        let d2 = tmp();
        segment::create(d2.path(), Lsn(n), cfg().segment_size).unwrap();
        clobber_header(d2.path(), Lsn(n));
        let original = std::fs::read(d2.path().join(segment::filename_for(Lsn(n)))).unwrap();
        let (_, r) = Wal::options().seed(Lsn(9)).open(d2.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(9), Lsn(8)));
        assert_eq!(wal_files(d2.path()), vec![format!("{:020}.wal", 9)]);
        // Audit F10: the torn create was renamed aside, not unlinked.
        assert_eq!(
            std::fs::read(discarded_path(d2.path(), Lsn(n))).unwrap(),
            original
        );
    }

    #[test]
    fn v7_crash_before_dir_fsync_recovers() {
        // Crash after the header is synced but before the dir-fsync: either the
        // dirent survived (a valid empty segment at N ⇒ adopted as the empty
        // active segment — the adoption is now followed by a sync of the segment
        // and a directory fsync, §8.1 step 5, so its name is durable before
        // anything is committed into it — durable = N − 1, and authoritative over any seed) or
        // it was lost (empty dir ⇒ cold start at the seed). Both are valid D9
        // outcomes; neither holds a durable record.
        let n = 64u64;
        let dir = tmp();
        segment::create(dir.path(), Lsn(n), cfg().segment_size).unwrap(); // no dir-fsync
        let (mut wal, r) = Wal::options().seed(Lsn(3)).open(dir.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(n), Lsn(n - 1)));
        assert_eq!(wal.append(b"z").unwrap(), Lsn(n));
        wal.commit().unwrap();
        drop(wal);
        let (wal, r) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(n), Lsn(n)));
        assert_eq!(replay(&wal, Lsn(0)), vec![(n, b"z".to_vec())]);

        // Dirent lost ⇒ the directory is empty ⇒ cold start at the seed.
        let d2 = tmp();
        let (_, r) = Wal::options().seed(Lsn(n)).open(d2.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(n), Lsn(n - 1)));
    }

    #[test]
    fn v7_crash_during_first_roll_of_seeded_log_recovers() {
        // The roll case on a seeded log: an incomplete highest-base file above a
        // populated seeded segment is discarded; the seeded segment stays active.
        let dir = tmp();
        fab_segment(dir.path(), Lsn(900), &[b"a", b"b"]);
        segment::create(dir.path(), Lsn(902), cfg().segment_size).unwrap();
        clobber_header(dir.path(), Lsn(902));
        let (wal, r) = Wal::options().seed(Lsn(1)).open(dir.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(900), Lsn(901)));
        assert_eq!(wal.segments, vec![Lsn(900)]);
        assert_eq!(
            replay(&wal, Lsn(0)),
            vec![(900, b"a".to_vec()), (901, b"b".to_vec())]
        );
    }

    // ----- audit F10: the incomplete highest segment is checked whole and set
    // aside, never unlinked (§8.4) -----

    /// Where §8.4 sets an incomplete create aside.
    fn discarded_path(dir: &Path, base: Lsn) -> PathBuf {
        dir.join(format!("{}.discarded", segment::filename_for(base)))
    }

    /// `segment::first_nonzero` reads 64 KiB chunks, so a body that one chunk
    /// covers cannot tell a whole-body check from a first-chunk one. Four
    /// chunks: `[64, 65600)`, `[65600, 131136)`, `[131136, 196672)`,
    /// `[196672, 262144)`.
    fn big_cfg() -> WalConfig {
        WalConfig {
            segment_size: 4 * 64 * 1024,
            max_record_size: 4096,
        }
    }

    /// A log for the F10 tests under `big_cfg()`: segment 1 holding records
    /// 1–2, and a highest-base file at 3 with a valid-size, all-zero body and a
    /// header whose magic is clobbered. Returns the path of the base-3 file.
    fn f10_log(dir: &Path) -> PathBuf {
        let size = big_cfg().segment_size;
        let f = segment::create(dir, Lsn(1), size).unwrap();
        let mut buf = Vec::new();
        let mut offset = HEADER_SIZE;
        for (i, p) in [b"a", b"b"].iter().enumerate() {
            buf.clear();
            let framed = record::encode_into(&mut buf, Lsn(1 + i as u64), *p);
            f.write_all_at(&buf, offset).unwrap();
            offset += framed as u64;
        }
        f.sync_data().unwrap();
        segment::create(dir, Lsn(3), size).unwrap();
        clobber_header(dir, Lsn(3));
        dir.join(segment::filename_for(Lsn(3)))
    }

    fn write_at(path: &Path, bytes: &[u8], offset: u64) {
        let f = OpenOptions::new().write(true).open(path).unwrap();
        f.write_all_at(bytes, offset).unwrap();
        f.sync_data().unwrap();
    }

    /// Every name in `dir`, sorted (segments, `LOCK`, set-aside files).
    fn all_files(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .collect();
        v.sort();
        v
    }

    /// `open` must fail with `BadSegmentHeader` and leave the base-3 file
    /// exactly as it was: same name, same bytes, nothing set aside.
    fn assert_f10_fatal_and_untouched(dir: &Path, seg3: &Path, what: &str) {
        let before = std::fs::read(seg3).unwrap();
        let names = all_files(dir);
        let r = Wal::open(dir, big_cfg());
        assert!(
            matches!(r, Err(WalError::BadSegmentHeader)),
            "{what}: a highest-base file with a bad header and a non-zero byte after it \
             may be a populated segment — open must fail with BadSegmentHeader, got {:?}",
            r.as_ref().map(|(_, rep)| rep.durable_lsn)
        );
        drop(r);
        assert!(
            seg3.exists(),
            "{what}: the file must keep its name (not unlinked, not renamed)"
        );
        assert!(
            !discarded_path(dir, Lsn(3)).exists(),
            "{what}: a file that may hold data must not be set aside"
        );
        assert!(
            std::fs::read(seg3).unwrap() == before,
            "{what}: the file's bytes must be untouched"
        );
        // Only `LOCK` may have appeared.
        let mut after = all_files(dir);
        after.retain(|n| n != "LOCK");
        let mut names = names;
        names.retain(|n| n != "LOCK");
        assert_eq!(after, names, "{what}: directory contents");
    }

    #[test]
    fn o3a_bad_header_with_a_valid_record_at_a_later_offset_is_fatal() {
        // Header invalid, first record slot zero, a CRC-valid record further
        // in (third 64 KiB chunk). Before F10 only the first slot was examined
        // and this file was unlinked.
        let dir = tmp();
        let seg3 = f10_log(dir.path());
        let mut rec = Vec::new();
        record::encode_into(&mut rec, Lsn(3), b"a record that must not be deleted");
        let at = HEADER_SIZE + 2 * 64 * 1024 + 4096;
        write_at(&seg3, &rec, at);
        // Anti-vacuity: the first slot is empty and the planted record decodes.
        let mut buf = Vec::new();
        let f = File::open(&seg3).unwrap();
        assert!(matches!(
            segment::read_record_at(&f, HEADER_SIZE, big_cfg().segment_size, 4096, &mut buf)
                .unwrap(),
            ScanOutcome::CleanEnd
        ));
        assert!(matches!(
            segment::read_record_at(&f, at, big_cfg().segment_size, 4096, &mut buf).unwrap(),
            ScanOutcome::Record { lsn: Lsn(3), .. }
        ));
        drop(f);
        assert_f10_fatal_and_untouched(dir.path(), &seg3, "O3a");
    }

    #[test]
    fn o3b_bad_header_with_a_nonzero_last_byte_is_fatal() {
        // The last byte of the segment (fourth chunk of the verify read).
        let dir = tmp();
        let seg3 = f10_log(dir.path());
        write_at(&seg3, &[0x01], big_cfg().segment_size - 1);
        assert_f10_fatal_and_untouched(dir.path(), &seg3, "O3b (last byte)");
    }

    #[test]
    fn o3b_bad_header_with_a_nonzero_byte_in_a_middle_chunk_is_fatal() {
        // A byte in a middle chunk (the third).
        let dir = tmp();
        let seg3 = f10_log(dir.path());
        write_at(&seg3, &[0x80], HEADER_SIZE + 2 * 64 * 1024 + 5);
        assert_f10_fatal_and_untouched(dir.path(), &seg3, "O3b (middle chunk)");
    }

    #[test]
    fn o3c_bad_header_with_a_zero_body_is_set_aside_not_unlinked() {
        let dir = tmp();
        let seg3 = f10_log(dir.path());
        let original = std::fs::read(&seg3).unwrap();
        assert_eq!(original.len() as u64, big_cfg().segment_size);
        assert!(original[HEADER_SIZE as usize..].iter().all(|&b| b == 0));

        let (wal, report) = Wal::open(dir.path(), big_cfg()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(2));
        assert_eq!(report.oldest_lsn, Lsn(1));
        assert_eq!(wal.segments, vec![Lsn(1)]);
        assert_eq!(
            replay(&wal, Lsn(0)),
            vec![(1, b"a".to_vec()), (2, b"b".to_vec())]
        );
        drop(wal);
        assert!(!seg3.exists(), "no longer a segment name");
        let aside = discarded_path(dir.path(), Lsn(3));
        assert!(
            aside.exists(),
            "O3c: the incomplete create must be renamed to <name>.wal.discarded, not unlinked"
        );
        assert!(
            std::fs::read(&aside).unwrap() == original,
            "O3c: the set-aside file holds the original bytes"
        );
        assert_eq!(
            all_files(dir.path()),
            vec![
                "00000000000000000001.wal".to_string(),
                "00000000000000000003.wal.discarded".to_string(),
                "LOCK".to_string(),
            ]
        );

        // A second open is clean and does not touch the set-aside file.
        let meta = std::fs::metadata(&aside).unwrap();
        let (wal, report) = Wal::open(dir.path(), big_cfg()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(2));
        assert_eq!(report.tail_state, TailState::Clean);
        assert_eq!(report.segments_scanned, 1);
        drop(wal);
        let meta2 = std::fs::metadata(&aside).unwrap();
        assert!(std::fs::read(&aside).unwrap() == original);
        assert_eq!(meta.modified().unwrap(), meta2.modified().unwrap());
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(meta.ino(), meta2.ino(), "the same file, not a new one");
            assert_eq!(meta.ctime_nsec(), meta2.ctime_nsec());
            assert_eq!(meta.ctime(), meta2.ctime());
        }
    }

    #[test]
    fn o3d_zero_length_highest_file_is_renamed_not_unlinked() {
        let dir = tmp();
        fab_segment(dir.path(), Lsn(1), &[b"a", b"b"]);
        File::create(dir.path().join(segment::filename_for(Lsn(3)))).unwrap();
        let (wal, report) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(2));
        assert_eq!(wal.segments, vec![Lsn(1)]);
        drop(wal);
        assert!(!dir.path().join(segment::filename_for(Lsn(3))).exists());
        let aside = discarded_path(dir.path(), Lsn(3));
        assert!(
            aside.exists(),
            "O3d: a size-0 highest file is renamed to <name>.wal.discarded, not unlinked"
        );
        assert_eq!(std::fs::metadata(&aside).unwrap().len(), 0);
    }

    #[test]
    fn o3e_an_older_discarded_file_of_the_same_name_is_replaced() {
        let dir = tmp();
        let seg3 = f10_log(dir.path());
        let aside = discarded_path(dir.path(), Lsn(3));
        std::fs::write(&aside, b"an older set-aside file").unwrap();
        let original = std::fs::read(&seg3).unwrap();
        let (_, report) = Wal::open(dir.path(), big_cfg()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(2));
        assert!(!seg3.exists());
        assert!(
            std::fs::read(&aside).unwrap() == original,
            "O3e: the older .discarded file is replaced by the newly set-aside one"
        );
    }

    #[test]
    fn o3e_a_directory_in_the_way_fails_open_with_io() {
        // The stated limit: `<name>.wal.discarded` exists as a directory ⇒ the
        // rename fails ⇒ `Io`; nothing is deleted.
        let dir = tmp();
        let seg3 = f10_log(dir.path());
        std::fs::create_dir(discarded_path(dir.path(), Lsn(3))).unwrap();
        let original = std::fs::read(&seg3).unwrap();
        let r = Wal::open(dir.path(), big_cfg());
        assert!(
            matches!(r, Err(WalError::Io(_))),
            "expected Io, got {:?}",
            r.as_ref().map(|(_, rep)| rep.durable_lsn)
        );
        assert!(std::fs::read(&seg3).unwrap() == original);
    }

    #[test]
    fn o3f_roll_to_the_same_base_and_checkpoint_leave_the_discarded_file_alone() {
        // tiny_cfg: two 200-byte records (224 framed) fill a segment's 448
        // usable bytes, so record 3 forces a roll to base 3 — the very name the
        // set-aside file had.
        let dir = tmp();
        let p = |b: u8| vec![b; 200];
        {
            let (mut wal, _) = Wal::open(dir.path(), tiny_cfg()).unwrap();
            wal.append(&p(1)).unwrap();
            wal.append(&p(2)).unwrap();
            assert_eq!(wal.commit().unwrap(), Lsn(2));
            assert_eq!(wal.segments, vec![Lsn(1)]);
        }
        // A crashed roll: a full-size, all-zero file at base 3 with a torn
        // header (non-zero bytes in the header only).
        let seg3 = dir.path().join(segment::filename_for(Lsn(3)));
        let mut torn = vec![0u8; tiny_cfg().segment_size as usize];
        torn[..8].copy_from_slice(b"WAL\0SEG1");
        std::fs::write(&seg3, &torn).unwrap();

        let aside = discarded_path(dir.path(), Lsn(3));
        let (mut wal, report) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        assert_eq!(report.durable_lsn, Lsn(2));
        assert!(std::fs::read(&aside).unwrap() == torn);
        assert!(!seg3.exists());

        // The roll recreates `…0003.wal` (`create_new` must not collide).
        assert_eq!(wal.append(&p(3)).unwrap(), Lsn(3));
        assert_eq!(wal.commit().unwrap(), Lsn(3));
        assert_eq!(wal.segments, vec![Lsn(1), Lsn(3)]);
        assert!(seg3.exists(), "the roll created a real segment at base 3");
        assert!(
            std::fs::read(&aside).unwrap() == torn,
            "O3f: the roll must not touch the set-aside file"
        );

        // Checkpoint deletes segment 1 and nothing else.
        wal.checkpoint(Lsn(2)).unwrap();
        assert_eq!(wal.segments, vec![Lsn(3)]);
        assert_eq!(
            all_files(dir.path()),
            vec![
                "00000000000000000003.wal".to_string(),
                "00000000000000000003.wal.discarded".to_string(),
                "LOCK".to_string(),
            ],
            "O3f: checkpoint removes whole segments only"
        );
        assert!(std::fs::read(&aside).unwrap() == torn);
        drop(wal);

        // A reopen ignores the set-aside file: it is not a segment.
        let (wal, report) = Wal::open(dir.path(), tiny_cfg()).unwrap();
        assert_eq!((report.oldest_lsn, report.durable_lsn), (Lsn(3), Lsn(3)));
        assert_eq!(report.segments_scanned, 1);
        assert_eq!(replay(&wal, Lsn(0)), vec![(3, p(3))]);
        assert!(std::fs::read(&aside).unwrap() == torn);
    }

    #[test]
    fn o3_discarded_names_are_not_segment_names() {
        assert_eq!(
            segment::parse_base_lsn("00000000000000000003.wal.discarded"),
            None
        );
        assert_eq!(
            discarded_name(&segment::filename_for(Lsn(3))),
            "00000000000000000003.wal.discarded"
        );
    }

    // ----- v7.1: LsnExhausted (non-poisoning) + cross-segment capacity -----

    const MAX: Lsn = Lsn(u64::MAX);

    #[test]
    fn v71_append_at_max_is_lsn_exhausted_and_not_poisoned() {
        // A log at capacity is FULL, not BROKEN (§12): LsnExhausted leaves the
        // handle usable — last/durable unchanged, the staged batch still commits,
        // reads work, and every further append is LsnExhausted (never Poisoned).
        let dir = tmp();
        let (mut wal, _) = Wal::options()
            .seed(Lsn(u64::MAX - 1))
            .open(dir.path(), cfg())
            .unwrap();
        assert_eq!(wal.append(b"a").unwrap(), Lsn(u64::MAX - 1));
        wal.commit().unwrap();
        assert_eq!(wal.append(b"b").unwrap(), MAX); // staged, not yet committed
        let staged = wal.staging.len();
        assert!(matches!(wal.append(b"c"), Err(WalError::LsnExhausted)));
        assert!(!wal.poisoned, "LsnExhausted must not poison");
        assert_eq!(wal.last_lsn(), MAX);
        assert_eq!(wal.durable_lsn(), Lsn(u64::MAX - 1));
        assert_eq!(wal.staging.len(), staged, "staging must be untouched");
        // Reads work before and after the commit.
        assert_eq!(replay(&wal, Lsn(0)).len(), 1);
        assert_eq!(wal.commit().unwrap(), MAX);
        assert_eq!(
            replay(&wal, Lsn(0)),
            vec![(u64::MAX - 1, b"a".to_vec()), (u64::MAX, b"b".to_vec())]
        );
        // Repeatedly LsnExhausted, never Poisoned; commit stays a valid no-op.
        for _ in 0..3 {
            assert!(matches!(wal.append(b"d"), Err(WalError::LsnExhausted)));
        }
        assert_eq!(wal.commit().unwrap(), MAX);
        assert!(wal.checkpoint(Lsn(0)).is_ok());
        // An oversized payload still reports RecordTooLarge first (§7.1 order).
        assert!(matches!(
            wal.append(&vec![0u8; cfg().max_record_size as usize + 1]),
            Err(WalError::RecordTooLarge)
        ));
        drop(wal);

        // Recovery of the at-capacity log is clean and still refuses appends.
        let (mut wal, r) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!((r.durable_lsn, r.tail_state), (MAX, TailState::Clean));
        assert!(matches!(wal.append(b"e"), Err(WalError::LsnExhausted)));
        assert!(!wal.poisoned);
    }

    #[test]
    fn v71_seed_at_max_allows_exactly_one_append() {
        // seed(u64::MAX) is legal (not rejected): one append at MAX, then full.
        let dir = tmp();
        let (mut wal, r) = Wal::options().seed(MAX).open(dir.path(), cfg()).unwrap();
        assert_eq!((r.oldest_lsn, r.durable_lsn), (MAX, Lsn(u64::MAX - 1)));
        assert_eq!(wal.append(b"only").unwrap(), MAX);
        assert!(matches!(wal.append(b"dup"), Err(WalError::LsnExhausted)));
        assert_eq!(wal.commit().unwrap(), MAX);
        drop(wal);
        let (wal, r) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(r.durable_lsn, MAX);
        assert_eq!(replay(&wal, Lsn(0)), vec![(u64::MAX, b"only".to_vec())]);
    }

    #[test]
    fn v71_seed_near_max_yields_distinct_dense_lsns() {
        // seed(MAX − 2): three appends succeed, the fourth is LsnExhausted, and the
        // recovered LSNs are distinct and dense — also across a split/roll.
        for config in [cfg(), tiny_cfg()] {
            let dir = tmp();
            let base = u64::MAX - 2;
            let (mut wal, _) = Wal::options()
                .seed(Lsn(base))
                .open(dir.path(), config)
                .unwrap();
            for i in 0..3u64 {
                assert_eq!(wal.append(&[i as u8; 200]).unwrap(), Lsn(base + i));
            }
            assert!(matches!(
                wal.append(&[9u8; 200]),
                Err(WalError::LsnExhausted)
            ));
            assert_eq!(wal.commit().unwrap(), MAX);
            drop(wal);
            let (wal, r) = Wal::open(dir.path(), config).unwrap();
            assert_eq!((r.oldest_lsn, r.durable_lsn), (Lsn(base), MAX));
            let got: Vec<u64> = replay(&wal, Lsn(0)).into_iter().map(|(l, _)| l).collect();
            assert_eq!(got, vec![base, base + 1, u64::MAX]);
        }
    }

    /// Hand-craft a segment at `base` holding records with the given explicit
    /// `lsns` (which may repeat — impossible via the writer), via the production
    /// encoder.
    fn fab_lsns(dir: &Path, base: Lsn, lsns: &[u64]) {
        let f = segment::create(dir, base, cfg().segment_size).unwrap();
        let mut offset = HEADER_SIZE;
        let mut buf = Vec::new();
        for &l in lsns {
            buf.clear();
            offset += record::encode_into(&mut buf, Lsn(l), b"p") as u64;
            f.write_all_at(&buf, offset - buf.len() as u64).unwrap();
        }
        f.sync_data().unwrap();
    }

    #[test]
    fn v71_segment_after_max_segment_is_contiguity_violation() {
        // §8.1 (v7.1): a sealed segment whose max is u64::MAX can have no
        // successor. Saturating `next()` made `MAX.next() == MAX == base` pass;
        // now it is ContiguityViolation — populated or empty successor.
        for successor in [&[u64::MAX][..], &[][..]] {
            let dir = tmp();
            fab_lsns(dir.path(), Lsn(u64::MAX - 1), &[u64::MAX - 1, u64::MAX]);
            fab_lsns(dir.path(), MAX, successor);
            assert!(
                matches!(
                    Wal::open(dir.path(), cfg()),
                    Err(WalError::ContiguityViolation)
                ),
                "successor {successor:?}"
            );
        }
        // Control: the at-capacity segment alone opens cleanly.
        let dir = tmp();
        fab_lsns(dir.path(), Lsn(u64::MAX - 1), &[u64::MAX - 1, u64::MAX]);
        let (_, r) = Wal::open(dir.path(), cfg()).unwrap();
        assert_eq!(r.durable_lsn, MAX);
    }

    #[test]
    fn v71_duplicate_max_on_disk_fails_open() {
        // End-to-end via the public open path: [MAX][MAX] is fatal Corruption.
        let dir = tmp();
        fab_lsns(dir.path(), MAX, &[u64::MAX, u64::MAX]);
        assert!(matches!(
            Wal::open(dir.path(), cfg()),
            Err(WalError::Corruption { segment, .. }) if segment == MAX
        ));
    }

    #[test]
    fn v71_reader_stops_after_max_and_never_yields_a_duplicate() {
        // Live-reader hygiene (v7.1 follow-up): the Reader sequences with
        // `checked_next`, so after yielding `u64::MAX` nothing more is yielded —
        // even if a CRC-valid duplicate `u64::MAX` record lands on disk after
        // recovery (which recovery itself would refuse on the next open).
        let dir = tmp();
        let (mut wal, _) = Wal::options()
            .seed(Lsn(u64::MAX - 1))
            .open(dir.path(), cfg())
            .unwrap();
        wal.append(b"a").unwrap();
        wal.append(b"last").unwrap();
        assert_eq!(wal.commit().unwrap(), MAX);
        // Plant a duplicate MAX record right after the last real one.
        let mut buf = Vec::new();
        record::encode_into(&mut buf, MAX, b"duplicate");
        wal.active.write_all_at(&buf, wal.write_offset).unwrap();
        assert_eq!(
            replay(&wal, Lsn(0)),
            vec![(u64::MAX - 1, b"a".to_vec()), (u64::MAX, b"last".to_vec())],
            "the duplicate u64::MAX must not be yielded"
        );
        assert_eq!(replay(&wal, MAX), vec![(u64::MAX, b"last".to_vec())]);
    }
}
