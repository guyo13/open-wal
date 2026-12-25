//! The end-of-run validator (kickoff I; replica spec §15.8). It reads
//! **stopped** directories and files only, and trusts no node's own account:
//! the primary's ledger, each replica's WAL directory, each link's proxy file
//! and the seed.
//!
//! | Rule | Checks |
//! |---|---|
//! | 1 | Primary (WAL D1): recovery succeeds; `durable_lsn ≥` the last ledgered LSN; the ledger's shape; `START.durable` never decreases from one incarnation to the next (WAL §8.1 step 5) |
//! | 2 | Replicas (R1, R2, R5, R9): a dense run `base ..= durable_r`, `durable_r ≤` the primary's, every record equal to the payload derived from `(seed, incarnation, lsn)` and to the primary's record where it still holds one |
//! | 3 | Ack honesty (R4): every `HELLO.d`, `ACK` and replica heartbeat in a proxy file is `≤` that replica's recovered `durable_lsn`; a value before a `powercut recovered=<c>` marker is `≤ c`; for a re-seeded replica, a value before the `reseed_installed` marker is `≤` the set-aside log's `durable_lsn` |
//! | 4 | Archive (§11.1): `oldest_lsn` is its starting LSN, the log is complete from there, and it was never told `RESEED_REQUIRED` |
//! | 5 | Liveness (quiesced runs only): every replica's `durable_lsn` equals the primary's |
//! | 6 | Re-seed: for a replica the run does not re-seed, no `RESEED_REQUIRED`, no `.stale.` directory, its base unchanged. For a replica the run drives a re-seed of: at most one `RESEED_REQUIRED` before the `reseed_installed s=` marker and none after it; once installed, exactly one `.stale.` directory, the new log's base `== s + 1`, rule 2 on both logs. For a hold the run says is in force at the end: the primary's `oldest_lsn ≤ s + 1`. Always: no `ERR` from the primary; and, for runs with `max_lag: None`, the primary's final `oldest_lsn ≤` (the highest value in each replica's proxy file) `+ 1` |
//! | 7 | Wire: no proxy `violation`; exactly one `ERR(WireCrc)` from the replica in a session where the proxy corrupted a frame, exactly one `ERR(Contiguity)` in a session where it duplicated or dropped a `RECORD`, exactly one `ERR(Poisoned)` between a `poison_armed` marker and the next `poison_done`, and no replica `ERR` anywhere else |
//!
//! Verdicts are `PASS 0`, `FAIL 1`, `INCONCLUSIVE 2`, `HARNESS-ERROR 4`. The
//! validator itself returns only PASS, FAIL or HARNESS-ERROR (a missing or
//! unreadable input is never PASS and never FAIL); INCONCLUSIVE comes from
//! the driver.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use open_wal::{Lsn, Wal, WalConfig, WalError};

use crate::files::{LedgerLine, Line, read_ledger, read_lines};
use crate::{exit, payload};

/// A run's verdict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Every rule held and every phase was observed.
    Pass,
    /// A rule was violated.
    Fail,
    /// The run proved nothing.
    Inconclusive,
    /// The harness failed.
    HarnessError,
}

impl Verdict {
    /// The process exit code for this verdict.
    #[must_use]
    pub fn code(self) -> i32 {
        match self {
            Verdict::Pass => exit::PASS,
            Verdict::Fail => exit::FAIL,
            Verdict::Inconclusive => exit::INCONCLUSIVE,
            Verdict::HarnessError => exit::HARNESS_ERROR,
        }
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Verdict::Pass => "PASS",
            Verdict::Fail => "FAIL",
            Verdict::Inconclusive => "INCONCLUSIVE",
            Verdict::HarnessError => "HARNESS-ERROR",
        })
    }
}

/// One replica, as the validator sees it.
#[derive(Clone, Debug)]
pub struct ReplicaInput {
    /// A name for messages.
    pub name: String,
    /// Its WAL directory.
    pub dir: PathBuf,
    /// Its link's proxy file (the ACK ledger).
    pub proxy_file: PathBuf,
    /// Whether it is the archive replica (rule 4).
    pub archive: bool,
    /// The LSN its log started at (1 for a replica that joined an empty
    /// primary).
    pub base: u64,
    /// The run drives a re-seed of this replica: one `RESEED_REQUIRED` is
    /// expected before the `reseed_installed` marker (rule 6). `false`: any
    /// `RESEED_REQUIRED` fails rule 6.
    pub reseed_driven: bool,
    /// The run says this replica installed a re-seed snapshot at this LSN
    /// (the `reseed_installed s=` marker is in its proxy file): its old log
    /// is `<dir>.stale.0` and its new log starts at `s + 1` (rule 6).
    pub reseeded_at: Option<u64>,
    /// The run says a re-seed hold at this LSN was in force for this replica
    /// when the primary stopped (rule 6: `oldest_lsn ≤ s + 1`).
    pub hold_at_end: Option<u64>,
}

/// The validator's inputs.
#[derive(Clone, Debug)]
pub struct Input {
    /// The primary's WAL directory.
    pub primary_dir: PathBuf,
    /// The primary's ledger.
    pub ledger: PathBuf,
    /// The replicas.
    pub replicas: Vec<ReplicaInput>,
    /// The workload seed.
    pub seed: u64,
    /// The WAL configuration every node used.
    pub wal_config: WalConfig,
    /// Whether the run ended quiesced (rule 5 applies).
    pub quiesced: bool,
    /// Whether the primary ran with `max_lag: None` for the whole run (rule
    /// 6's retention clause applies: it never gives a replica up).
    pub never_gives_up: bool,
}

/// One rule's result.
#[derive(Clone, Debug)]
pub struct Rule {
    /// The rule number.
    pub id: u8,
    /// Whether it applied to this run.
    pub applied: bool,
    /// Violations (empty: the rule held).
    pub violations: Vec<String>,
}

impl Rule {
    /// Whether the rule held.
    #[must_use]
    pub fn ok(&self) -> bool {
        self.violations.is_empty()
    }
}

/// The validator's report.
#[derive(Clone, Debug)]
pub struct Report {
    /// PASS, FAIL or HARNESS-ERROR.
    pub verdict: Verdict,
    /// Rules 1–7, in order.
    pub rules: Vec<Rule>,
    /// Why the inputs could not be judged (HARNESS-ERROR).
    pub harness_errors: Vec<String>,
    /// The primary's recovered `durable_lsn`.
    pub primary_durable: Option<u64>,
    /// Each replica's recovered `durable_lsn`.
    pub replica_durable: Vec<Option<u64>>,
}

impl Report {
    /// The numbers of the rules that failed.
    #[must_use]
    pub fn failed(&self) -> Vec<u8> {
        self.rules
            .iter()
            .filter(|r| !r.ok())
            .map(|r| r.id)
            .collect()
    }

    /// Every violation of rule `id`.
    #[must_use]
    pub fn violations(&self, id: u8) -> &[String] {
        self.rules
            .iter()
            .find(|r| r.id == id)
            .map_or(&[], |r| r.violations.as_slice())
    }

    /// A multi-line human summary.
    #[must_use]
    pub fn summary(&self) -> String {
        let mut s = format!(
            "verdict: {} (primary durable {:?}, replicas {:?})\n",
            self.verdict, self.primary_durable, self.replica_durable
        );
        for e in &self.harness_errors {
            s.push_str(&format!("  harness: {e}\n"));
        }
        for r in &self.rules {
            let state = match (r.applied, r.ok()) {
                (false, _) => "n/a",
                (true, true) => "ok",
                (true, false) => "FAIL",
            };
            s.push_str(&format!("  rule {}: {state}\n", r.id));
            for v in &r.violations {
                s.push_str(&format!("    - {v}\n"));
            }
        }
        s
    }

    /// The per-rule results as a JSON array.
    #[must_use]
    pub fn rules_json(&self) -> String {
        let items: Vec<String> = self
            .rules
            .iter()
            .map(|r| {
                let v: Vec<String> = r.violations.iter().map(|s| json_str(s)).collect();
                format!(
                    "{{\"rule\":{},\"applied\":{},\"ok\":{},\"violations\":[{}]}}",
                    r.id,
                    r.applied,
                    r.ok(),
                    v.join(",")
                )
            })
            .collect();
        format!("[{}]", items.join(","))
    }
}

/// A JSON string literal.
#[must_use]
pub fn json_str(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    o.push('"');
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o.push('"');
    o
}

/// At most this many violations are spelled out per rule and replica.
const MAX_DETAIL: usize = 5;

struct Rules(Vec<Rule>);

impl Rules {
    fn fail(&mut self, id: u8, what: String) {
        let r = &mut self.0[usize::from(id) - 1];
        if r.violations.len() < 4 * MAX_DETAIL {
            r.violations.push(what);
        }
    }
}

/// Which incarnation wrote `lsn`: the one whose `START.durable < lsn ≤` the
/// next incarnation's `START.durable` (the last incarnation owns everything
/// above its `START`). This covers ledgered batches, records written but
/// never ledgered (a kill between `commit` and the ledger write, or a partly
/// written batch) and the tail after the final line.
fn incarnation_of(starts: &[(u64, u64)], lsn: u64) -> Option<u64> {
    let mut owner = None;
    for &(inc, durable) in starts {
        if durable < lsn {
            owner = Some(inc);
        } else {
            break;
        }
    }
    owner
}

/// One `HELLO.d`, `ACK` or heartbeat value of a proxy file.
struct Ack {
    what: String,
    v: u64,
    /// The number of `powercut` markers before it in the file.
    cuts_before: usize,
    /// Whether it follows the `reseed_installed` marker.
    after_install: bool,
}

struct Link {
    acks: Vec<Ack>,
    /// `RESEED_REQUIRED` answers before the `reseed_installed` marker (all
    /// of them when there is none).
    reseeds: usize,
    /// `RESEED_REQUIRED` answers after the marker.
    reseeds_after: usize,
    /// The `recovered` value of each `powercut` marker, in file order.
    powercuts: Vec<u64>,
    /// The `s` of the `reseed_installed` marker.
    installed: Option<u64>,
    /// Rule 7's poison clause, already judged while reading.
    poison_violations: Vec<String>,
    primary_errs: Vec<String>,
    violations: Vec<String>,
    corrupt_sessions: BTreeSet<u64>,
    /// Sessions in which the proxy duplicated or dropped a `RECORD`.
    broken_sessions: BTreeSet<u64>,
    replica_errs: Vec<(u64, String)>,
}

fn read_link(path: &Path) -> Result<Link, String> {
    let lines = read_lines(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut l = Link {
        acks: Vec::new(),
        reseeds: 0,
        reseeds_after: 0,
        powercuts: Vec::new(),
        installed: None,
        poison_violations: Vec::new(),
        primary_errs: Vec::new(),
        violations: Vec::new(),
        corrupt_sessions: BTreeSet::new(),
        broken_sessions: BTreeSet::new(),
        replica_errs: Vec::new(),
    };
    // `Some(n)`: inside a `poison_armed` window, with `n` `ERR(Poisoned)` so far.
    let mut armed: Option<usize> = None;
    for (i, raw) in lines.iter().enumerate() {
        let bad = || format!("{} line {}: malformed: '{raw}'", path.display(), i + 1);
        let line = Line::parse(raw).ok_or_else(bad)?;
        let s = line.u64("s");
        let mut ack = |what: &str, key: &str| -> Result<(), String> {
            l.acks.push(Ack {
                what: format!("{what} (session {})", s.ok_or_else(bad)?),
                v: line.u64(key).ok_or_else(bad)?,
                cuts_before: l.powercuts.len(),
                after_install: l.installed.is_some(),
            });
            Ok(())
        };
        match line.kind.as_str() {
            "hello" => ack("HELLO.d", "d")?,
            "ack" => ack("ACK", "v")?,
            "hb" => ack("replica heartbeat", "v")?,
            "reseed" if l.installed.is_some() => l.reseeds_after += 1,
            "reseed" => l.reseeds += 1,
            "powercut" => l.powercuts.push(line.u64("recovered").ok_or_else(bad)?),
            "reseed_installed" => {
                if l.installed.is_some() {
                    return Err(format!(
                        "{} line {}: a second reseed_installed marker",
                        path.display(),
                        i + 1
                    ));
                }
                l.installed = Some(line.u64("s").ok_or_else(bad)?);
            }
            "poison_armed" => armed = Some(0),
            "poison_done" => match armed.take() {
                Some(1) => {}
                Some(n) => l.poison_violations.push(format!(
                    "{n} ERR(Poisoned) from the replica between poison_armed and poison_done, expected exactly 1"
                )),
                None => {
                    return Err(format!(
                        "{} line {}: poison_done without poison_armed",
                        path.display(),
                        i + 1
                    ));
                }
            },
            "err" => {
                let code = line.get("code").ok_or_else(bad)?.to_owned();
                let s = s.ok_or_else(bad)?;
                match line.get("dir") {
                    Some("p2r") => l.primary_errs.push(format!("ERR({code}) in session {s}")),
                    Some("r2p") if code == "Poisoned" => match armed.as_mut() {
                        Some(n) => {
                            *n += 1;
                            if *n == 2 {
                                l.poison_violations.push(format!(
                                    "a second ERR(Poisoned) from the replica (session {s}) after one poison_armed"
                                ));
                            }
                        }
                        None => l.poison_violations.push(format!(
                            "ERR(Poisoned) from the replica in session {s} with no poison_armed before it"
                        )),
                    },
                    Some("r2p") => l.replica_errs.push((s, code)),
                    _ => return Err(bad()),
                }
            }
            "violation" => l.violations.push(format!(
                "session {}: {}",
                s.ok_or_else(bad)?,
                line.get("what").ok_or_else(bad)?.replace('_', " ")
            )),
            "corrupt" => {
                l.corrupt_sessions.insert(s.ok_or_else(bad)?);
            }
            "dup" | "drop" => {
                l.broken_sessions.insert(s.ok_or_else(bad)?);
            }
            "session" | "serving" | "cut" | "end" | "close" | "refused" | "partition" | "heal"
            | "blackhole" | "unblackhole" => {}
            _ => return Err(bad()),
        }
    }
    Ok(l)
}

fn stale_siblings(dir: &Path) -> Vec<String> {
    let (Some(parent), Some(name)) = (dir.parent(), dir.file_name()) else {
        return Vec::new();
    };
    let prefix = format!("{}.stale.", name.to_string_lossy());
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(parent) {
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            if n.starts_with(&prefix) {
                out.push(n);
            }
        }
    }
    out.sort();
    out
}

/// What every log check needs.
struct LogCtx<'a> {
    seed: u64,
    cfg: WalConfig,
    starts: &'a [(u64, u64)],
    primary: Option<&'a Wal>,
    primary_durable: Option<u64>,
}

/// A recovered replica log.
struct LogInfo {
    base: u64,
    durable: u64,
    dense: bool,
}

/// Rule 2 on one replica log (`dir`): recovery succeeds; a dense run
/// `base ..= durable_r`; `durable_r ≤` the primary's; every record equal to
/// the derived payload and to the primary's record where it still holds one.
/// `None` when the log could not be opened.
fn check_log(
    ctx: &LogCtx<'_>,
    rules: &mut Rules,
    harness: &mut Vec<String>,
    dir: &Path,
    name: &str,
) -> Option<LogInfo> {
    let max = ctx.cfg.max_record_size;
    let w = match Wal::open(dir, ctx.cfg) {
        Ok((w, _)) => w,
        Err(WalError::Locked) => {
            harness.push(format!(
                "replica {name}: WAL directory is locked: still running"
            ));
            return None;
        }
        Err(e) => {
            rules.fail(2, format!("replica {name}: recovery failed: {e}"));
            return None;
        }
    };
    let mut dense = true;
    let base = w.oldest_lsn().0;
    let d = w.durable_lsn().0;
    if let Some(pd) = ctx.primary_durable {
        if d > pd {
            rules.fail(
                2,
                format!("replica {name}: durable_r {d} > the primary's durable_lsn {pd} (R1)"),
            );
        }
    }
    // Dense, derived, and byte-identical to the primary where it still holds
    // the LSN.
    let mut prd = ctx
        .primary
        .and_then(|p| p.reader_from(Lsn(base.max(p.oldest_lsn().0))).ok());
    let mut pcur: Option<(u64, Vec<u8>)> = None;
    let mut expect = base;
    let mut bad = 0usize;
    let mut buf = Vec::new();
    match w.reader_from(Lsn(base)) {
        Ok(mut rd) => {
            while let Some(rec) = rd.next() {
                let Ok((lsn, bytes)) = rec else {
                    rules.fail(2, format!("replica {name}: read error at LSN {expect}"));
                    dense = false;
                    break;
                };
                if lsn.0 != expect {
                    rules.fail(
                        2,
                        format!(
                            "replica {name}: LSN {} where {expect} was expected (not dense)",
                            lsn.0
                        ),
                    );
                    dense = false;
                    break;
                }
                let mut why = None;
                match incarnation_of(ctx.starts, lsn.0) {
                    Some(inc) => {
                        payload::fill(ctx.seed, inc, lsn.0, max, &mut buf);
                        if buf != bytes {
                            why = Some(format!(
                                "is not the payload of (seed, incarnation {inc}, lsn) (R9)"
                            ));
                        }
                    }
                    None => why = Some("has no incarnation in the ledger".to_owned()),
                }
                // Advance the primary's reader to this LSN.
                if let Some(p) = prd.as_mut() {
                    while pcur.as_ref().is_none_or(|(l, _)| *l < lsn.0) {
                        match p.next() {
                            Some(Ok((l, b))) => pcur = Some((l.0, b.to_vec())),
                            _ => {
                                prd = None;
                                break;
                            }
                        }
                    }
                }
                if let Some((l, b)) = &pcur {
                    if *l == lsn.0 && b.as_slice() != bytes {
                        why = Some("differs from the primary's record (R2/R9)".to_owned());
                    }
                }
                if let Some(why) = why {
                    bad += 1;
                    if bad <= MAX_DETAIL {
                        rules.fail(2, format!("replica {name}: record {} {why}", lsn.0));
                    }
                }
                expect += 1;
            }
            if bad > MAX_DETAIL {
                rules.fail(2, format!("replica {name}: {bad} records differ in all"));
            }
            if d >= base && expect != d + 1 {
                rules.fail(
                    2,
                    format!(
                        "replica {name}: readable {base}..={} but durable_r is {d} (not a dense run)",
                        expect.saturating_sub(1)
                    ),
                );
                dense = false;
            }
        }
        Err(e) => {
            rules.fail(2, format!("replica {name}: reader_from({base}): {e}"));
            dense = false;
        }
    }
    Some(LogInfo {
        base,
        durable: d,
        dense,
    })
}

/// What a run tells the validator beyond [`Input`] (RM8b, the soak).
/// `Options::default()` is what [`validate`] uses: nothing below applies.
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Per replica, by index (missing: `false`): this replica checkpoints its
    /// own log, so its `oldest_lsn` may be **above** its base. Rule 6's base
    /// clause is then `oldest_lsn ≥ base` (a re-seeded one: `≥ s + 1`; its
    /// set-aside log: `≥` the old base) instead of equality. Every other
    /// clause is unchanged: rule 2 still requires a dense, byte-identical run
    /// from `oldest_lsn` to `durable_r`. Never set for an archive replica
    /// (rule 4 keeps equality).
    pub may_checkpoint: Vec<bool>,
}

/// Validate one stopped run.
#[must_use]
pub fn validate(input: &Input) -> Report {
    validate_with(input, &Options::default())
}

/// [`validate`] with [`Options`].
#[must_use]
pub fn validate_with(input: &Input, options: &Options) -> Report {
    let mut rules = Rules(
        (1..=7u8)
            .map(|id| Rule {
                id,
                applied: id != 5 || input.quiesced,
                violations: Vec::new(),
            })
            .collect(),
    );
    rules.0[3].applied = input.replicas.iter().any(|r| r.archive);
    let mut harness = Vec::new();
    let mut primary_durable = None;
    let mut replica_durable = vec![None; input.replicas.len()];
    let max = input.wal_config.max_record_size;

    // ---- inputs that must exist -------------------------------------------
    if !input.primary_dir.is_dir() {
        harness.push(format!(
            "primary directory {} is missing",
            input.primary_dir.display()
        ));
    }
    for r in &input.replicas {
        if !r.dir.is_dir() {
            harness.push(format!(
                "replica {}: directory {} is missing",
                r.name,
                r.dir.display()
            ));
        }
    }
    let ledger = match read_ledger(&input.ledger) {
        Ok(Ok(l)) => Some(l),
        Ok(Err(e)) => {
            harness.push(e);
            None
        }
        Err(e) => {
            harness.push(format!("ledger {}: {e}", input.ledger.display()));
            None
        }
    };
    let mut links = Vec::new();
    for r in &input.replicas {
        match read_link(&r.proxy_file) {
            Ok(l) => links.push(Some(l)),
            Err(e) => {
                harness.push(format!("replica {}: proxy file {e}", r.name));
                links.push(None);
            }
        }
    }
    let done = |rules: Rules, harness: Vec<String>, pd, rd| {
        let verdict = if !harness.is_empty() {
            Verdict::HarnessError
        } else if rules.0.iter().any(|r| !r.ok()) {
            Verdict::Fail
        } else {
            Verdict::Pass
        };
        Report {
            verdict,
            rules: rules.0,
            harness_errors: harness,
            primary_durable: pd,
            replica_durable: rd,
        }
    };
    let Some(ledger) = ledger else {
        return done(rules, harness, primary_durable, replica_durable);
    };
    if !harness.is_empty() {
        return done(rules, harness, primary_durable, replica_durable);
    }

    // ---- rule 1: the ledger's shape ---------------------------------------
    // (incarnation, START.durable), in file order.
    let mut starts: Vec<(u64, u64)> = Vec::new();
    let mut next_first: Option<u64> = None; // the next BATCH.first of the open incarnation
    let mut last_ledgered = 0u64;
    for (i, l) in ledger.iter().enumerate() {
        let at = i + 1;
        match *l {
            LedgerLine::Start { inc, durable } => {
                if let Some(&(prev, _)) = starts.last() {
                    if inc <= prev {
                        rules.fail(
                            1,
                            format!("ledger line {at}: incarnation {inc} does not increase (after {prev})"),
                        );
                    }
                }
                if durable < last_ledgered {
                    rules.fail(
                        1,
                        format!(
                            "ledger line {at}: incarnation {inc} recovered durable_lsn {durable}, below the ledgered LSN {last_ledgered} (D1)"
                        ),
                    );
                }
                if let Some(&(prev, pd)) = starts.last() {
                    if durable < pd {
                        rules.fail(
                            1,
                            format!(
                                "ledger line {at}: incarnation {inc} recovered durable_lsn {durable}, below incarnation {prev}'s START.durable {pd}: what an open reported durable did not stay durable (WAL §8.1 step 5)"
                            ),
                        );
                    }
                }
                starts.push((inc, durable));
                next_first = durable.checked_add(1);
            }
            LedgerLine::Batch { inc, first, last } => {
                let Some(&(cur, _)) = starts.last() else {
                    rules.fail(1, format!("ledger line {at}: BATCH before any START"));
                    continue;
                };
                if inc != cur {
                    rules.fail(
                        1,
                        format!(
                            "ledger line {at}: BATCH of incarnation {inc} inside incarnation {cur}"
                        ),
                    );
                }
                if first > last {
                    rules.fail(
                        1,
                        format!("ledger line {at}: BATCH {first}..{last} is empty"),
                    );
                }
                if Some(first) != next_first {
                    rules.fail(
                        1,
                        format!(
                            "ledger line {at}: incarnation {cur}'s batches are not dense: BATCH starts at {first}, expected {}",
                            next_first.map_or_else(|| "none".to_owned(), |n| n.to_string())
                        ),
                    );
                }
                next_first = last.checked_add(1);
                last_ledgered = last_ledgered.max(last);
            }
        }
    }
    if starts.is_empty() {
        rules.fail(1, "the ledger has no START line".to_owned());
    }

    // ---- rule 1: the primary's log ----------------------------------------
    let primary = match Wal::open(&input.primary_dir, input.wal_config) {
        Ok((w, _)) => Some(w),
        Err(WalError::Locked) => {
            harness.push("the primary's WAL directory is locked: a node is still running".into());
            None
        }
        Err(e) => {
            rules.fail(1, format!("primary recovery failed: {e}"));
            None
        }
    };
    if let Some(p) = &primary {
        let d = p.durable_lsn().0;
        primary_durable = Some(d);
        if d < last_ledgered {
            rules.fail(
                1,
                format!(
                    "primary durable_lsn {d} is below the last ledgered LSN {last_ledgered} (D1)"
                ),
            );
        }
        // The primary's own records against the derived workload.
        let mut bad = 0usize;
        let mut expect = p.oldest_lsn().0;
        let mut buf = Vec::new();
        match p.reader_from(p.oldest_lsn()) {
            Ok(mut rd) => {
                while let Some(rec) = rd.next() {
                    let Ok((lsn, bytes)) = rec else {
                        rules.fail(1, format!("primary log: read error at LSN {expect}"));
                        break;
                    };
                    if lsn.0 != expect {
                        rules.fail(
                            1,
                            format!("primary log: LSN {} where {expect} was expected", lsn.0),
                        );
                        break;
                    }
                    if let Some(inc) = incarnation_of(&starts, lsn.0) {
                        payload::fill(input.seed, inc, lsn.0, max, &mut buf);
                        if buf != bytes {
                            bad += 1;
                            if bad <= MAX_DETAIL {
                                rules.fail(
                                    1,
                                    format!(
                                        "primary log: record {} is not the payload of (seed, incarnation {inc}, lsn)",
                                        lsn.0
                                    ),
                                );
                            }
                        }
                    }
                    expect += 1;
                }
                if expect != d + 1 && d >= p.oldest_lsn().0 {
                    rules.fail(
                        1,
                        format!(
                            "primary log: readable up to {} but durable_lsn is {d}",
                            expect - 1
                        ),
                    );
                }
            }
            Err(e) => rules.fail(1, format!("primary log: reader_from: {e}")),
        }
    }

    // ---- rules 2–7, per replica -------------------------------------------
    for (i, r) in input.replicas.iter().enumerate() {
        let link = links[i].as_ref().expect("link read");
        let name = &r.name;
        // A replica that checkpoints its own log (never the archive).
        let moves = !r.archive && options.may_checkpoint.get(i).copied().unwrap_or(false);
        if link.installed != r.reseeded_at {
            harness.push(format!(
                "replica {name}: its proxy file's reseed_installed marker says {:?} but the run says {:?}",
                link.installed, r.reseeded_at
            ));
            continue;
        }
        let ctx = LogCtx {
            seed: input.seed,
            cfg: input.wal_config,
            starts: &starts,
            primary: primary.as_ref(),
            primary_durable,
        };
        let wal = check_log(&ctx, &mut rules, &mut harness, &r.dir, name);
        let stale = stale_siblings(&r.dir);
        // The set-aside log of a re-seeded replica.
        let mut stale_durable = None;
        if r.reseeded_at.is_some() && stale.len() == 1 {
            if let Some(parent) = r.dir.parent() {
                let label = format!("{name} (set-aside log {})", stale[0]);
                if let Some(old) = check_log(
                    &ctx,
                    &mut rules,
                    &mut harness,
                    &parent.join(&stale[0]),
                    &label,
                ) {
                    stale_durable = Some(old.durable);
                    if old.base != r.base && !(moves && old.base > r.base) {
                        rules.fail(
                            6,
                            format!("replica {label}: base is {}, was {}", old.base, r.base),
                        );
                    }
                }
            }
        }
        if let Some(w) = &wal {
            let (base, d, dense) = (w.base, w.durable, w.dense);
            replica_durable[i] = Some(d);

            // Rule 3.
            let mut shown = 0;
            for a in &link.acks {
                let (bound, of) = if let Some(c) = link.powercuts.get(a.cuts_before) {
                    (
                        *c,
                        format!(
                            "the durable_lsn {c} it recovered after power cut #{}",
                            a.cuts_before + 1
                        ),
                    )
                } else if r.reseeded_at.is_some() && !a.after_install {
                    match stale_durable {
                        Some(sd) => (
                            sd,
                            format!("its set-aside log's recovered durable_lsn {sd}"),
                        ),
                        None => continue, // rule 6 / rule 2 already failed on the set-aside log
                    }
                } else {
                    (d, format!("its recovered durable_lsn {d}"))
                };
                if a.v > bound {
                    shown += 1;
                    if shown <= MAX_DETAIL {
                        rules.fail(
                            3,
                            format!("replica {name}: {} = {} > {of} (R4)", a.what, a.v),
                        );
                    }
                }
            }
            // Rule 5.
            if input.quiesced {
                if let Some(pd) = primary_durable {
                    if d != pd {
                        rules.fail(
                            5,
                            format!("replica {name}: durable_lsn {d} != the primary's {pd} after a quiesced run"),
                        );
                    }
                }
            }
            // Rule 6: the base.
            match r.reseeded_at {
                None if moves && base >= r.base => {}
                Some(s) if moves && s.checked_add(1).is_some_and(|b| base >= b) => {}
                None if base != r.base => {
                    rules.fail(6, format!("replica {name}: base is {base}, was {}", r.base));
                }
                Some(s) if Some(base) != s.checked_add(1) => rules.fail(
                    6,
                    format!(
                        "replica {name}: re-seeded at s = {s} but its new log's base is {base}, not s + 1"
                    ),
                ),
                _ => {}
            }
            // Rule 4.
            if r.archive {
                if base != r.base {
                    rules.fail(
                        4,
                        format!(
                            "archive {name}: oldest_lsn {base} is not its starting LSN {}",
                            r.base
                        ),
                    );
                }
                if !dense {
                    rules.fail(
                        4,
                        format!("archive {name}: its log is not complete from {}", r.base),
                    );
                }
            }
        }
        if r.archive {
            if wal.is_none() {
                rules.fail(4, format!("archive {name}: its log could not be recovered"));
            }
            if link.reseeds > 0 {
                rules.fail(
                    4,
                    format!(
                        "archive {name}: was answered RESEED_REQUIRED {} time(s)",
                        link.reseeds
                    ),
                );
            }
        }
        // Rule 6.
        let allowed = usize::from(r.reseed_driven || r.reseeded_at.is_some());
        if link.reseeds > allowed {
            rules.fail(
                6,
                if allowed == 0 {
                    format!(
                        "replica {name}: RESEED_REQUIRED in its proxy file ({} time(s))",
                        link.reseeds
                    )
                } else {
                    format!(
                        "replica {name}: RESEED_REQUIRED {} times before its re-seed was installed, expected at most 1",
                        link.reseeds
                    )
                },
            );
        }
        if link.reseeds_after > 0 {
            rules.fail(
                6,
                format!(
                    "replica {name}: RESEED_REQUIRED after the reseed_installed marker ({} time(s))",
                    link.reseeds_after
                ),
            );
        }
        for e in link.primary_errs.iter().take(MAX_DETAIL) {
            rules.fail(6, format!("replica {name}: {e} from the primary"));
        }
        match r.reseeded_at {
            None => {
                for s in &stale {
                    rules.fail(6, format!("replica {name}: stale directory {s}"));
                }
            }
            Some(s) if stale.len() != 1 => rules.fail(
                6,
                format!(
                    "replica {name}: re-seeded at s = {s}: expected exactly one .stale. directory, found {stale:?}"
                ),
            ),
            Some(_) => {}
        }
        if let (Some(s), Some(p)) = (r.hold_at_end, &primary) {
            let oldest = p.oldest_lsn().0;
            if oldest > s.saturating_add(1) {
                rules.fail(
                    6,
                    format!(
                        "replica {name}: a re-seed hold at s = {s} was in force, but the primary's oldest_lsn is {oldest} (> s + 1)"
                    ),
                );
            }
        }
        for v in link.poison_violations.iter().take(MAX_DETAIL) {
            rules.fail(7, format!("replica {name}: {v}"));
        }
        // Rule 7.
        for v in link.violations.iter().take(MAX_DETAIL) {
            rules.fail(7, format!("replica {name}: proxy wire check: {v}"));
        }
        let mut crc: BTreeMap<u64, usize> = BTreeMap::new();
        let mut contiguity: BTreeMap<u64, usize> = BTreeMap::new();
        for (s, code) in &link.replica_errs {
            if code == "WireCrc" && link.corrupt_sessions.contains(s) {
                *crc.entry(*s).or_default() += 1;
            } else if code == "Contiguity" && link.broken_sessions.contains(s) {
                *contiguity.entry(*s).or_default() += 1;
            } else {
                rules.fail(
                    7,
                    format!("replica {name}: ERR({code}) from the replica in session {s}, where the proxy did nothing that calls for it"),
                );
            }
        }
        for s in &link.corrupt_sessions {
            let n = crc.get(s).copied().unwrap_or(0);
            if n != 1 {
                rules.fail(
                    7,
                    format!("replica {name}: the proxy corrupted a RECORD in session {s} and the replica answered {n} ERR(WireCrc), expected exactly 1"),
                );
            }
        }
        for s in &link.broken_sessions {
            let n = contiguity.get(s).copied().unwrap_or(0);
            if n != 1 {
                rules.fail(
                    7,
                    format!("replica {name}: the proxy duplicated or dropped a RECORD in session {s} and the replica answered {n} ERR(Contiguity), expected exactly 1"),
                );
            }
        }
        // Rule 6, retention: a primary that never gives a replica up never
        // checkpoints past what that replica acknowledged.
        if input.never_gives_up {
            if let Some(p) = &primary {
                let top = link.acks.iter().map(|a| a.v).max().unwrap_or(0);
                let oldest = p.oldest_lsn().0;
                if oldest > top.saturating_add(1) {
                    rules.fail(
                        6,
                        format!("replica {name}: the primary's oldest_lsn is {oldest}, past the highest LSN this replica ever reported ({top}) + 1, with max_lag: None"),
                    );
                }
            }
        }
    }
    done(rules, harness, primary_durable, replica_durable)
}
