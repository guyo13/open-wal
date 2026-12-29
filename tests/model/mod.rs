//! M6 — stateful model/oracle harness executor (§14.3).
//!
//! A single executor, [`run`], drives a randomized op-script against the real
//! [`Wal`] **and** an independent in-memory [`Oracle`], asserting the durability
//! envelope (D1/D2/D3/D6/D7/D8) after every crash/recover. Included via
//! `mod model;` by `tests/model_oracle.rs` (the proptest driver).
//!
//! **Crash model (§14.0):** this is the *state machine* model, never power loss.
//! A "crash" = abandon the handle (drop, no further `commit`) and reopen. Because
//! `append` is pure memory and only `commit` writes+`fdatasync`s, dropping loses
//! exactly the uncommitted staging buffer, so reopen must recover exactly the
//! committed suffix (D3). This harness does **not** simulate torn writes or power
//! loss — that is the LazyFS suite (§14.4b/c) and the deferred F4 fuzz (§14.5).
//!
//! **Independence:** the oracle is a pure model. It never inspects `Wal`
//! internals and never re-derives an answer from the implementation; its
//! committed map is the source of truth, checked *before* any resync. The only
//! values it adopts from the implementation are tail watermarks the contract
//! explicitly leaves to the implementation (never-acknowledged records past the
//! committed watermark) — and only after the core checks pass.
//!
//! **F4 reuse:** this module has **no proptest dependency** and uses plain
//! `assert!`/`panic!` (proptest shrinks on panic). The M9 cargo-fuzz F4 target
//! (§14.5) drives this *identical* [`run`] from fuzzer-decoded op-scripts with
//! zero duplication; a future LazyFS-backed crash variant can reuse it too (hence
//! the envelope is a refinement relation, not exact equality).

// Each test binary that includes this module uses all of it, but the fuzz target
// (M9) will not — keep it quiet for either consumer.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;

use open_wal::{Lsn, RecoveryReport, Wal, WalConfig};

/// One step of a randomized program. `Debug`/`Clone` so proptest prints a
/// minimal, re-runnable shrunk reproducer on failure.
#[derive(Debug, Clone)]
pub enum Op {
    /// Buffer a record (pure memory; durable only after a covering `Commit`).
    Append(Vec<u8>),
    /// Make all buffered records durable.
    Commit,
    /// `checkpoint(up_to)`; the executor clamps the raw value to `≤ durable_lsn`
    /// (the only constraint the test must respect — §9). `u64::MAX` therefore
    /// means "checkpoint right up to `durable_lsn`".
    Checkpoint(u64),
    /// Abrupt restart: drop the handle **without** committing (lose the staged
    /// tail), then reopen. Exercises D3.
    CrashAndRecover,
    /// Clean restart: commit the staged tail, drop, then reopen. Exercises D7
    /// idempotence (nothing should change across a no-mutation reopen).
    Reopen,
    /// Kickoff Q2 (C14): **tear the last batch and salvage.** The staged
    /// records are written through the real writer as one batch that the model
    /// treats as **never acknowledged** (its commit is not recorded by the
    /// oracle). The handle is dropped and one record of that batch in the
    /// active segment is damaged (`record` selects it, `start`/`len` the bytes
    /// flipped inside its frame). Then a strict `open`:
    ///
    /// - `TornMidLog` (a later record of the batch is intact): salvage with the
    ///   floor at the oracle's committed watermark from before the batch. The
    ///   log must end exactly before the damaged record, and no record at or
    ///   above the cut may ever be seen again.
    /// - anything else (the damaged record was the batch's last in the
    ///   segment: a torn tail; or nothing could be damaged): the semantics of
    ///   [`Op::CrashAndRecover`], loss allowed only in that last batch.
    TearLastBatchAndSalvage { record: u16, start: u16, len: u16 },
}

/// How often [`Op::TearLastBatchAndSalvage`] ended in an accepted salvage, and
/// how often it degraded (process-wide; for anti-vacuity checks in tests).
pub static SALVAGES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static TEAR_DEGRADED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Pure in-memory model of the durable contract — independent of the WAL.
struct Oracle {
    /// The committed (durable) set, `lsn → payload`. Pruned below `oldest_lsn` to
    /// bound memory on long runs.
    committed: BTreeMap<u64, Vec<u8>>,
    /// Appended-but-uncommitted records, `(lsn, payload)`, in order.
    staged: Vec<(u64, Vec<u8>)>,
    /// `P`: oldest LSN still expected to be available (1 until the first
    /// checkpoint reclaims a prefix). Monotonic non-decreasing.
    oldest_lsn: u64,
    /// Committed watermark `k`: the highest committed LSN (0 = nothing committed).
    durable_lsn: u64,
    /// The LSN the next `append` will receive.
    next_lsn: u64,
    /// Highest `up_to` ever passed to `checkpoint` — bounds how far a prefix may
    /// legitimately have been reclaimed (D8).
    max_ckpt_up_to: u64,
    /// Records a salvage removed (`lsn → old payload`, every LSN at or above a
    /// cut). None of them may be seen again above the committed watermark
    /// (G7 / D10).
    ghosts: BTreeMap<u64, Vec<u8>>,
}

impl Oracle {
    fn new() -> Oracle {
        Oracle {
            committed: BTreeMap::new(),
            staged: Vec::new(),
            oldest_lsn: 1,
            durable_lsn: 0,
            next_lsn: 1,
            max_ckpt_up_to: 0,
            ghosts: BTreeMap::new(),
        }
    }

    /// Move the staged tail into the committed set, returning the new watermark.
    /// An empty staging buffer is a no-op that returns the prior watermark.
    fn commit_staged(&mut self) -> u64 {
        if let Some(&(last, _)) = self.staged.last() {
            for (lsn, payload) in self.staged.drain(..) {
                self.committed.insert(lsn, payload);
            }
            self.durable_lsn = last;
        }
        self.durable_lsn
    }
}

/// Run `ops` against a fresh WAL under `cfg`, asserting the §14.3 envelope after
/// every recovery (and a terminal recovery at the end). Panics on any violation;
/// the panic carries the failing invariant.
pub fn run(cfg: WalConfig, ops: &[Op]) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path();

    let mut oracle = Oracle::new();
    let (wal0, initial) = Wal::open(path, cfg).expect("initial open");
    let mut wal = Some(wal_check_initial(wal0, initial, &oracle));
    let mut prev_report = Some(initial);
    // "Has any Append/Commit/Checkpoint mutated state since the last open?" —
    // drives the D7 idempotence check (a no-mutation reopen must be a no-op).
    let mut dirty = false;

    for op in ops {
        match op {
            Op::Append(payload) => {
                let w = wal.as_mut().expect("live handle");
                let lsn = w.append(payload).expect("append within max_record_size");
                assert_eq!(
                    lsn.0, oracle.next_lsn,
                    "append assigned LSN {} but oracle expected {}",
                    lsn.0, oracle.next_lsn
                );
                oracle.staged.push((oracle.next_lsn, payload.clone()));
                oracle.next_lsn += 1;
                dirty = true;
            }
            Op::Commit => {
                let w = wal.as_mut().expect("live handle");
                let returned = w.commit().expect("commit").0;
                let staged_was_empty = oracle.staged.is_empty();
                let watermark = oracle.commit_staged();
                assert_eq!(
                    returned, watermark,
                    "commit returned watermark {returned} but oracle expected {watermark}"
                );
                if !staged_was_empty {
                    dirty = true;
                }
            }
            Op::Checkpoint(raw) => {
                let w = wal.as_mut().expect("live handle");
                // §9: up_to ≤ durable_lsn is the only constraint the test must
                // honor. `u64::MAX` clamps to exactly durable_lsn.
                let up_to = (*raw).min(w.durable_lsn().0);
                w.checkpoint(Lsn(up_to)).expect("checkpoint");
                oracle.max_ckpt_up_to = oracle.max_ckpt_up_to.max(up_to);
                live_probe(w, &oracle);
                dirty = true;
            }
            Op::CrashAndRecover => {
                // Abrupt: drop without committing ⇒ the staged tail is lost (D3).
                // The drop releases the flock so the reopen below can acquire it.
                drop(wal.take());
                oracle.staged.clear();
                oracle.next_lsn = oracle.durable_lsn + 1;
                let (w, r) = recover_and_check(path, cfg, &mut oracle, prev_report, dirty);
                wal = Some(w);
                prev_report = Some(r);
                dirty = false;
            }
            Op::TearLastBatchAndSalvage { record, start, len } => {
                // The batch goes through the real writer, but the oracle does
                // not record the commit: it is never acknowledged.
                let batch: Vec<(u64, Vec<u8>)> = std::mem::take(&mut oracle.staged);
                let watermark = oracle.durable_lsn;
                {
                    let w = wal.as_mut().expect("live handle");
                    let returned = w.commit().expect("commit of the batch to tear").0;
                    let want = batch.last().map_or(watermark, |(l, _)| *l);
                    assert_eq!(returned, want, "commit watermark of the batch to tear");
                }
                drop(wal.take());
                if !batch.is_empty() {
                    dirty = true;
                }
                oracle.next_lsn = watermark + 1;

                // Damage one record of the batch in the active segment.
                let torn = tear(path, watermark, *record, *start, *len);

                let (w, r) = match Wal::open(path, cfg) {
                    Err(open_wal::WalError::TornMidLog { segment, offset }) => {
                        let t = torn.expect("TornMidLog without any damage");
                        assert_eq!(
                            (segment.0, offset),
                            (t.segment, t.offset),
                            "TornMidLog must name the damaged record"
                        );
                        assert!(
                            !t.last,
                            "D4: damage in the last record of the log is a torn tail"
                        );
                        let request = open_wal::Salvage {
                            segment,
                            offset,
                            acknowledged_floor: Lsn(watermark),
                        };
                        let (w, r) = match Wal::options().salvage(request).open(path, cfg) {
                            Ok(ok) => ok,
                            // A frame inside the damaged record's own bytes can
                            // make the scan refuse (a documented limit, in the
                            // safe direction). Accepted only if the bytes show
                            // it; the log then stays in its fatal state, so
                            // the script ends here.
                            Err(open_wal::WalError::SalvageRefused { reason, .. })
                                if t.frame_inside(path, cfg, &reason) =>
                            {
                                return;
                            }
                            Err(e) => panic!(
                                "salvage of a batch torn at LSN {} (floor {watermark}) failed: {e:?}",
                                t.lsn
                            ),
                        };
                        assert_eq!(
                            r.durable_lsn.0,
                            t.lsn - 1,
                            "G5: the log must end exactly before the first damaged record"
                        );
                        assert!(
                            matches!(
                                r.tail_state,
                                open_wal::TailState::Salvaged { segment_base, offset: o, first_dropped, .. }
                                    if (segment_base, o, first_dropped.0) == (segment, offset, t.lsn)
                            ),
                            "G8: a salvage must report Salvaged at the cut, got {:?}",
                            r.tail_state
                        );
                        let (w, r) =
                            check_recovered(w, r, &mut oracle, prev_report, dirty, Some(&batch));
                        // Nothing at or above the cut is ever seen again.
                        for (lsn, payload) in &batch {
                            if *lsn >= t.lsn {
                                oracle.ghosts.insert(*lsn, payload.clone());
                            }
                        }
                        // G9: the next open is clean and changes nothing.
                        drop(w);
                        let (w, r2) = recover_and_check(path, cfg, &mut oracle, Some(r), false);
                        assert_eq!(
                            r2.tail_state,
                            open_wal::TailState::Clean,
                            "G9: the open after a salvage must be Clean"
                        );
                        SALVAGES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        (w, r2)
                    }
                    Ok((w, r)) => {
                        // Crash-and-recover semantics: loss only in the batch.
                        let want = match &torn {
                            // A torn tail at the damaged record (D4).
                            Some(t) => t.lsn - 1,
                            // Process-crash model: the whole batch is there.
                            None => batch.last().map_or(watermark, |(l, _)| *l),
                        };
                        assert_eq!(
                            r.durable_lsn.0, want,
                            "tear without TornMidLog: durable_lsn"
                        );
                        TEAR_DEGRADED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        check_recovered(w, r, &mut oracle, prev_report, dirty, Some(&batch))
                    }
                    Err(e) => panic!("strict open after tearing the last batch: {e:?}"),
                };
                wal = Some(w);
                prev_report = Some(r);
                dirty = false;
            }
            Op::Reopen => {
                // Clean: commit the staged tail first, then drop + reopen.
                {
                    let w = wal.as_mut().expect("live handle");
                    let returned = w.commit().expect("commit on reopen").0;
                    let staged_was_empty = oracle.staged.is_empty();
                    let watermark = oracle.commit_staged();
                    assert_eq!(returned, watermark, "reopen-commit watermark mismatch");
                    if !staged_was_empty {
                        dirty = true;
                    }
                }
                // Drop (releasing the flock) before reopening below.
                drop(wal.take());
                let (w, r) = recover_and_check(path, cfg, &mut oracle, prev_report, dirty);
                wal = Some(w);
                prev_report = Some(r);
                dirty = false;
            }
        }
    }

    // Terminal reopen (refinement #2): an op-script ending on a Checkpoint with
    // no following reopen would otherwise let a checkpoint over-deletion slip past
    // the live probe (which lacks an authoritative oldest_lsn). A final recovery
    // with the authoritative RecoveryReport.oldest_lsn closes that hole.
    drop(wal.take());
    oracle.staged.clear();
    oracle.next_lsn = oracle.durable_lsn + 1;
    recover_and_check(path, cfg, &mut oracle, prev_report, dirty);
}

/// Sanity-check the very first (cold-start) open and return the handle. A fresh
/// directory recovers to the empty log: `oldest_lsn == 1`, `durable_lsn == 0`.
fn wal_check_initial(wal: Wal, report: RecoveryReport, _oracle: &Oracle) -> Wal {
    assert_eq!(report.oldest_lsn, Lsn(1), "cold start oldest_lsn must be 1");
    assert_eq!(
        report.durable_lsn,
        Lsn(0),
        "cold start durable_lsn must be 0"
    );
    wal
}

/// Drop-then-reopen has already happened by the time this is called (the handle
/// is gone). Reopen, assert the full envelope against the oracle, resync the
/// oracle for continuation, and return the new handle + report.
fn recover_and_check(
    path: &Path,
    cfg: WalConfig,
    oracle: &mut Oracle,
    prev_report: Option<RecoveryReport>,
    dirty: bool,
) -> (Wal, RecoveryReport) {
    let (wal, report) = Wal::open(path, cfg).expect("reopen");
    check_recovered(wal, report, oracle, prev_report, dirty, None)
}

/// The envelope checks of [`recover_and_check`], on a handle that is already
/// open. `unacked`: the batch a tear op wrote through the writer without
/// acknowledging it (`None` for every other recovery); records above the
/// committed watermark are then expected to be exactly a prefix of it.
fn check_recovered(
    wal: Wal,
    report: RecoveryReport,
    oracle: &mut Oracle,
    prev_report: Option<RecoveryReport>,
    dirty: bool,
    unacked: Option<&[(u64, Vec<u8>)]>,
) -> (Wal, RecoveryReport) {
    // ---- Monotonicity + D7 idempotence (across reopens) ----
    if let Some(prev) = prev_report {
        assert!(
            report.durable_lsn.0 >= prev.durable_lsn.0,
            "durable_lsn regressed across reopen: {} < {}",
            report.durable_lsn.0,
            prev.durable_lsn.0
        );
        assert!(
            report.oldest_lsn.0 >= prev.oldest_lsn.0,
            "oldest_lsn regressed across reopen: {} < {}",
            report.oldest_lsn.0,
            prev.oldest_lsn.0
        );
        if !dirty {
            // D7: nothing mutated since the previous open ⇒ recovery is a no-op.
            assert_eq!(
                report.oldest_lsn, prev.oldest_lsn,
                "D7: oldest_lsn changed with no intervening mutation"
            );
            assert_eq!(
                report.durable_lsn, prev.durable_lsn,
                "D7: durable_lsn changed with no intervening mutation"
            );
        }
    }

    // ---- D8 oldest bounds: never reclaim past an authorized checkpoint ----
    assert!(report.oldest_lsn.0 >= 1, "oldest_lsn must be ≥ 1");
    assert!(
        report.oldest_lsn.0 <= oracle.max_ckpt_up_to + 1,
        "D8: oldest_lsn {} exceeds max_ckpt_up_to+1 {} (reclaimed an unauthorized record)",
        report.oldest_lsn.0,
        oracle.max_ckpt_up_to + 1
    );

    // ---- D1/D3 watermark superset ----
    assert!(
        report.durable_lsn.0 >= oracle.durable_lsn,
        "D1/D3: recovered durable_lsn {} < oracle committed watermark {}",
        report.durable_lsn.0,
        oracle.durable_lsn
    );
    // After recovery (no staged records) the highest assigned LSN equals the
    // durable watermark.
    assert_eq!(
        wal.last_lsn().0,
        report.durable_lsn.0,
        "post-recovery last_lsn must equal durable_lsn"
    );

    // ---- Replay the surviving suffix ----
    let replay = replay_all(&wal);

    // ---- D2 density: a contiguous run oldest_lsn..=durable_lsn ----
    if replay.is_empty() {
        assert_eq!(
            report.durable_lsn.0 + 1,
            report.oldest_lsn.0,
            "empty suffix ⇒ durable_lsn must be oldest_lsn-1"
        );
    } else {
        assert_eq!(
            replay[0].0, report.oldest_lsn.0,
            "D2: replay must start at oldest_lsn"
        );
        for pair in replay.windows(2) {
            assert_eq!(
                pair[1].0,
                pair[0].0 + 1,
                "D2: replay must be dense (hole between {} and {})",
                pair[0].0,
                pair[1].0
            );
        }
        assert_eq!(
            replay.last().unwrap().0,
            report.durable_lsn.0,
            "D2: replay must reach durable_lsn"
        );
    }

    let committed_watermark = oracle.durable_lsn;

    // ---- D1/D3/D8: every committed record is retained or authorized-reclaimed ----
    for (&lsn, payload) in &oracle.committed {
        if lsn >= report.oldest_lsn.0 {
            let got = lookup(&replay, lsn).unwrap_or_else(|| {
                panic!("D1/D3: committed record {lsn} (≥ oldest) missing from recovery")
            });
            assert_eq!(
                got,
                &payload[..],
                "D6: committed record {lsn} not byte-identical"
            );
        } else {
            // Reclaimed prefix — legal only if a checkpoint authorized it.
            assert!(
                lsn <= oracle.max_ckpt_up_to,
                "D1/D3/D8: committed record {lsn} lost (< oldest {} but > max_ckpt_up_to {})",
                report.oldest_lsn.0,
                oracle.max_ckpt_up_to
            );
        }
    }

    // ---- D6/D10: no resurrection; replayed records ≤ watermark match the oracle ----
    // (Records past the watermark are density-preserving extras — global density
    //  was already asserted, so a non-dense extra would have failed above.)
    for (lsn, payload) in &replay {
        if *lsn <= committed_watermark {
            let want = oracle.committed.get(lsn).unwrap_or_else(|| {
                panic!("D6/D10: replayed record {lsn} ≤ watermark not in committed oracle (resurrection?)")
            });
            assert_eq!(payload, want, "D6: replayed record {lsn} mismatches oracle");
        }
    }

    // ---- Kickoff Q2: records above the committed watermark ----
    for (lsn, payload) in &replay {
        if *lsn <= committed_watermark {
            continue;
        }
        match unacked {
            // After a tear op: only records of the unacknowledged batch, as
            // they were appended (loss is allowed in that batch, invention is
            // not).
            Some(batch) => {
                let want = batch.iter().find(|(l, _)| l == lsn).unwrap_or_else(|| {
                    panic!("D6/D10: record {lsn} above the watermark is not of the torn batch")
                });
                assert_eq!(
                    payload, &want.1,
                    "D6: unacknowledged record {lsn} not byte-identical"
                );
            }
            // Any other recovery: nothing a salvage removed may come back.
            None => assert!(
                !oracle.ghosts.contains_key(lsn),
                "G7/D10: record {lsn}, at or above a salvage cut, was seen again"
            ),
        }
    }

    // ---- §15.4: a reader below the oldest available LSN is a fatal gap ----
    if report.oldest_lsn.0 > 1 {
        assert!(
            wal.reader_from(Lsn(report.oldest_lsn.0 - 1)).is_err(),
            "§15.4: reader_from below oldest_lsn must be a fatal gap, not a silent skip"
        );
    }

    // ---- Resync the oracle for continuation ----
    // Adopt density-preserving tail records beyond the committed watermark (none
    // in the state-machine model; defensive for a future power-loss variant).
    for (lsn, payload) in &replay {
        if *lsn > committed_watermark {
            oracle.committed.insert(*lsn, payload.clone());
        }
    }
    oracle.durable_lsn = report.durable_lsn.0;
    oracle.oldest_lsn = report.oldest_lsn.0;
    oracle.next_lsn = report.durable_lsn.0 + 1;
    oracle.staged.clear();
    oracle
        .committed
        .retain(|&lsn, _| lsn >= report.oldest_lsn.0);

    (wal, report)
}

/// A **live** post-checkpoint probe (no reopen). It cannot test the §15.4 gap
/// boundary — there is no authoritative live `oldest_lsn` and computing one would
/// require modeling segment-packing math, breaking the oracle's independence — so
/// it asserts only what `reader_from(0)` can establish without knowing the live
/// oldest: `durable_lsn` is unchanged, the visible suffix is dense and reaches the
/// committed watermark (the active segment is never deleted), and visible records
/// are byte-identical. The precise D8/§15.4 checks are anchored at the next
/// recovery in [`recover_and_check`].
fn live_probe(wal: &Wal, oracle: &Oracle) {
    assert_eq!(
        wal.durable_lsn().0,
        oracle.durable_lsn,
        "checkpoint must not change durable_lsn"
    );
    let replay = replay_all(wal);

    if oracle.durable_lsn == 0 {
        assert!(replay.is_empty(), "nothing committed ⇒ empty live replay");
        return;
    }

    // Kickoff Q2: after a tear op the active segment can hold no record (the
    // cut, or the torn tail, was its first record). A checkpoint up to
    // `durable_lsn` may then reclaim every sealed segment, which leaves an
    // empty visible suffix. Legal only if a checkpoint authorized all of it
    // AND the handle itself says nothing is retained below the active
    // segment (`oldest_lsn = durable_lsn + 1`): a reader that merely yields
    // nothing while records are still retained is a bug, not this state.
    if replay.is_empty()
        && oracle.max_ckpt_up_to >= oracle.durable_lsn
        && wal.oldest_lsn().0 == oracle.durable_lsn + 1
    {
        return;
    }

    for pair in replay.windows(2) {
        assert_eq!(
            pair[1].0,
            pair[0].0 + 1,
            "live: visible suffix must be dense (hole between {} and {})",
            pair[0].0,
            pair[1].0
        );
    }
    assert_eq!(
        replay
            .last()
            .expect("durable ≥ 1 ⇒ non-empty live replay")
            .0,
        oracle.durable_lsn,
        "live: visible suffix must reach durable_lsn (active segment never deleted)"
    );
    for (lsn, payload) in &replay {
        if *lsn <= oracle.durable_lsn {
            let want = oracle
                .committed
                .get(lsn)
                .unwrap_or_else(|| panic!("live: visible record {lsn} not in committed oracle"));
            assert_eq!(payload, want, "live: record {lsn} not byte-identical");
        }
    }
}

/// Replay the whole surviving log from the oldest available LSN into owned
/// `(lsn, payload)` pairs.
fn replay_all(wal: &Wal) -> Vec<(u64, Vec<u8>)> {
    let mut r = wal.reader_from(Lsn(0)).expect("reader_from(0)");
    let mut out = Vec::new();
    while let Some(item) = r.next() {
        let (lsn, payload) = item.expect("replay item");
        out.push((lsn.0, payload.to_vec()));
    }
    out
}

/// Find the payload for `lsn` in a replay (small, dense; linear scan is fine).
fn lookup(replay: &[(u64, Vec<u8>)], lsn: u64) -> Option<&[u8]> {
    replay
        .iter()
        .find(|(l, _)| *l == lsn)
        .map(|(_, p)| p.as_slice())
}

/// Where [`tear`] damaged the log.
struct Torn {
    /// Base LSN of the active segment.
    segment: u64,
    /// Offset and frame length of the damaged record, and its LSN.
    offset: u64,
    framed: u64,
    lsn: u64,
    /// Whether it is the last record of the segment (damage ⇒ a torn tail).
    last: bool,
}

impl Torn {
    /// Whether a refusal names a CRC-valid frame that really sits strictly
    /// inside the damaged record's bytes (checked from the file).
    fn frame_inside(&self, dir: &Path, cfg: WalConfig, reason: &open_wal::SalvageRefusal) -> bool {
        let at = match reason {
            open_wal::SalvageRefusal::AcknowledgedDataFollows { offset, .. }
            | open_wal::SalvageRefusal::NoBatchInformation { offset, .. } => *offset,
            _ => return false,
        };
        if at <= self.offset || at >= self.offset + self.framed {
            return false;
        }
        let img =
            std::fs::read(dir.join(format!("{:020}.wal", self.segment))).expect("read segment");
        let p = at as usize;
        let Some(h) = img.get(p..) else { return false };
        if h.len() < 20 {
            return false;
        }
        let length = u32::from_le_bytes(h[4..8].try_into().unwrap());
        let framed = (20 + length as usize).div_ceil(8) * 8;
        length <= cfg.max_record_size
            && framed <= h.len()
            && h[16] == 1
            && open_wal::crc32c(&h[4..framed]) == u32::from_le_bytes(h[0..4].try_into().unwrap())
    }
}

/// The fault injector of [`Op::TearLastBatchAndSalvage`]: in the active
/// (highest-base) segment, pick one record with an LSN above `watermark` and
/// flip `1..` bytes inside its frame. Walks the frames by their `length`
/// fields (spec §5.3; the real writer has just written them). `None` if the
/// active segment holds no record above the watermark.
fn tear(dir: &Path, watermark: u64, record: u16, start: u16, len: u16) -> Option<Torn> {
    use std::os::unix::fs::FileExt;
    let mut bases: Vec<u64> = std::fs::read_dir(dir)
        .expect("read_dir")
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let digits = name.strip_suffix(".wal")?;
            (digits.len() == 20).then(|| digits.parse().ok())?
        })
        .collect();
    bases.sort_unstable();
    let segment = *bases.last()?;
    let path = dir.join(format!("{segment:020}.wal"));
    let img = std::fs::read(&path).expect("read the active segment");

    // (offset, framed, lsn) of every record above the watermark.
    let mut recs: Vec<(usize, usize, u64)> = Vec::new();
    let mut p = 64;
    while p + 20 <= img.len() && img[p + 16] == 1 {
        let length = u32::from_le_bytes(img[p + 4..p + 8].try_into().unwrap()) as usize;
        let lsn = u64::from_le_bytes(img[p + 8..p + 16].try_into().unwrap());
        let framed = (20 + length).div_ceil(8) * 8;
        if p + framed > img.len() {
            break;
        }
        if lsn > watermark {
            recs.push((p, framed, lsn));
        }
        p += framed;
    }
    if recs.is_empty() {
        return None;
    }
    let v = usize::from(record) % recs.len();
    let (off, framed, lsn) = recs[v];
    let a = usize::from(start) % framed;
    let b = (a + 1 + usize::from(len) % framed).min(framed);
    let flipped: Vec<u8> = img[off + a..off + b].iter().map(|x| x ^ 0xFF).collect();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("open the active segment");
    file.write_all_at(&flipped, (off + a) as u64)
        .expect("damage the record");
    Some(Torn {
        segment,
        offset: off as u64,
        framed: framed as u64,
        lsn,
        last: v == recs.len() - 1,
    })
}
