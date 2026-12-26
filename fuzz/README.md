# open-wal fuzz targets (M9, §14.5)

cargo-fuzz / libFuzzer targets that drive the recovery parser and codec with
adversarial input to prove **D11** (bounded recovery: terminate, never panic /
OOB / unbounded-alloc / unbounded-scan for *any* input bytes) and the
tail-vs-corruption classifier (D4/D5/D10).

## Targets

| Target | Slice | What it fuzzes |
|---|---|---|
| `recovery` | F1 | A whole **directory of segment files** (adversarial filenames + `base_lsn`s) driven through the real public `Wal::open`, plus a secondary single-file `recover_segment` probe. Asserts the bounded forward scan never exceeds `scan_bound(max_record_size)`. Kickoff Q1: a fuzzer-chosen acknowledged floor. Kickoff Q2: a fuzzer-chosen salvage request checked against a reference `open` of a copy (G3), refusals leave no trace, a cut reopens `Clean`, the coverage scan's budget probe. |
| `decode` | F2 | The **single-record decoder** in isolation: raw bytes as the decode buffer × a boundary-biased `max_record_size` set. Asserts bounds-soundness of any returned record (payload ≤ max, framed ≤ buf, ≥ 20, 8-aligned, header+payload ≤ framed). Corpus seeded with genuine CRC-valid frames so the Record path is reached. |
| `structure` | F3 | **Structure-aware classifier**: a valid dense segment + one localized mutation (flip CRC/body, zero `rec_type`, extend length, tamper padding, reserved type) driving the real `Wal::open`. Sharp oracle: interior corruption fatal (D5), last corruption truncates (D4), surviving suffix dense + byte-identical (D6/D10), idempotent reopen (D7). Kickoff Q2: records under a fuzzer-chosen batch layout, up to four damaged ranges, and on `TornMidLog` a salvage request whose verdict is asserted against that layout (accepted only if no intact record of a later batch follows the damage; evidence file; refusals leave no trace). |
| `model` | F4 | **Op-script oracle**: decodes fuzzer bytes into a `WalConfig` + `Vec<Op>` and drives the M6 stateful executor (`tests/model/mod.rs::run`, reused verbatim) against an independent oracle — panics on any D1/D2/D3/D6/D7/D8 breach. Process-crash model only (page cache survives), not power loss, except the Kickoff Q2 op `TearLastBatchAndSalvage` (bytes of one record of an unacknowledged last batch are flipped; on `TornMidLog` the log is salvaged). Slowest target (real `fdatasync` per `Commit`). |

## Running

Requires the nightly toolchain and `cargo-fuzz` (`cargo install cargo-fuzz`).

```bash
# Build all targets (link-checks the libFuzzer harness).
cargo +nightly fuzz build

# Short smoke run.
cargo +nightly fuzz run recovery -- -runs=100000

# Long run (the §14.13 release gate: >= 24 CPU-hours PER TARGET, zero crashes,
# bounded-scan counter never exceeded, accumulated SINCE the last parser/format
# change THAT TARGET can reach. The clock is per target — currently recovery
# f190a8a (the audit-F10 change, PR #73),
# structure d844d5f, decode and model 2b198e7 — see the regrow log below).
cargo +nightly fuzz run recovery
```

The crate depends on `open-wal` with the `fuzzing` feature, which exposes the
internal parse entry points (the `open_wal::fuzzing` module) and compiles in the
bounded-scan instrumentation. **The public `Wal::open` is the primary surface
under test**; the re-exported helpers are for the secondary direct-probe mode and
for generating valid input bytes.

## Corpus

`corpus/<target>/` holds the seed corpus. For `recovery` it is the
fuzzer-grown, `cargo fuzz cmin`-minimized coverage-preserving set (so it includes
inputs that reach the deeper multi-segment-continuity states a cold-start fuzzer
takes longest to discover — and which a hand-authored byte seed cannot easily
encode for a typed-`Arbitrary` target). Regrow + re-minimize after any
parser/format change. **A reproducible crash input is gold**: minimize it
(`cargo +nightly fuzz cmin` / `tmin`) and commit it into `corpus/<target>/` (or
`artifacts/<target>/`) as a regression seed, then fix the underlying bug — never
tune the test to hide it.

### Regrow log (the "since the last format change" clock in §14.13)

A format change resets the §14.13 CPU-hour clock and mandates a regrow so the
committed corpus reflects the *current* classification. Record each regrow here
so the next format change has a precedent:

- **`2b198e7` (all-zero-header sentinel fix, issue #26)** — regrown + `cargo fuzz
  cmin`'d for all four targets on the post-fix format (the fix changed how
  `rec_type==0, crc≠0` is classified: sentinel → `Invalid` → `TornMidLog`/torn-tail,
  a path the pre-fix corpus never exercised). Minimized entries: recovery
  174→316, structure 130→129, decode 17→40, model 321→348; per-target coverage
  rose (recovery 780→892, structure 561→592, model 798→839); zero crashes. The
  24-CPU-hour/target gate clock therefore starts at `2b198e7`.
- **v7.1 (`d844d5f`, `Mutation::DuplicateMaxLsn` added to F3)** — `structure` only.
  Adding an enum variant re-maps how existing corpus bytes `Arbitrary`-decode to
  mutations (still valid inputs, but a stale coverage map — the same hygiene rule
  as a format change, applied to a mutation-menu change). Regrown (`-max_total_time=300`,
  278 148 execs, zero crashes) + `cargo fuzz cmin`: **129 → 141** minimized entries,
  coverage **664 → 681** edges (features 1715 → 1794), 19 entries now reach
  `DuplicateMaxLsn`. The presence check showed `cmin` had **dropped** the interior
  `ZeroRecType` shape, so one fuzzer-found seed reaching it was re-added
  (`54c1894f…`, see below) ⇒ **142** entries.
  **Gate clock (designer decision):** v7.1 added a recovery-classification arm (the
  at-`u64::MAX` `Corruption` rule) — a classification change, like `2b198e7` — so the
  §14.13 clock **resets to `d844d5f`** for the targets that can reach it: **F1
  `recovery`** (its `Arbitrary` `base_lsn` spans all of `u64`) and **F3 `structure`**
  (`DuplicateMaxLsn`). **F2 `decode` and F4 `model` carry over** from `2b198e7`: F2's
  single-record decoder is byte-identical, and F4 has no seed so it cannot construct a
  `u64::MAX` log. The 24-CPU-h gate was met at `2b198e7` for all four; F1 + F3 re-run
  pending (~48 CPU-h). `fuzz-gate.yml` defaulted its single `format_baseline` to `d844d5f`
  at that time (replaced by per-target baselines, below).
- **Audit-F2 fix (kickoff N: every recovering `open` zeroes the active segment's tail)** —
  no corpus regrow (no format, classifier or decoder change). Rule (designer decision
  2026-12-05): the **F1 `recovery` clock resets to the merge commit of the F2 fix**;
  F2 `decode`, F3 `structure` and F4 `model` carry over from their current baselines.
  That merge commit is `48b6c61` (PR #72).
- **Per-target baselines (kickoff O).** `fuzz-gate.yml` takes one baseline per target
  instead of the single `format_baseline` input: `baseline_recovery` = `48b6c61`,
  `baseline_structure` = `d844d5f`, `baseline_decode` = `2b198e7`, `baseline_model` =
  `2b198e7`. The ancestry check runs for each, and the evidence JSON records each
  target's own baseline (a `baselines` object, and `baseline` in every target row).
  **The baselines say where each clock starts; they do not shorten the gate run**,
  which still runs all four targets for the full hours.
- **Audit-F10 fix (kickoff O, PR #73: §8.4, which highest-base files `open` accepts)** —
  no corpus regrow (no format or decoder change). A recovery-classification change
  that F1 reaches, so the **F1 `recovery` clock resets to its merge commit,
  `f190a8a`**, and `baseline_recovery` defaults to it. F2 `decode` and F4 `model`
  stay at `2b198e7`, F3 `structure` at `d844d5f`.
- **Audit-F10 fix (kickoff O: an invalid highest header with a non-zero byte after it
  is fatal; an all-zero body is renamed aside)** — no corpus regrow (no format,
  classifier or decoder change). Rule (designer decision): it changes which files
  `open` accepts, a path F1 `recovery` reaches, so the **F1 `recovery` clock resets
  again, to the merge commit of that change**; F2, F3 and F4 carry over. The
  `baseline_recovery` default is updated to that commit once it exists (after merge).

- **Kickoff Q1 (`OpenOptions::acknowledged_floor`; `open` decides first and writes
  second)** — `recovery` only. The F1 target gained two leading fields (`floor_sel`,
  `floor`: a fuzzer-chosen acknowledged floor, passed to `open` in one input of four)
  and two assertions (`Ok` ⇒ `durable_lsn >= floor`; `BelowAcknowledgedFloor` ⇒ every
  file of the directory is unchanged). New struct fields re-map how the existing corpus
  bytes `Arbitrary`-decode (still valid inputs, a stale coverage map), so the corpus was
  regrown on top of the old one (`-max_total_time=300`, 177 193 execs, zero crashes) and
  `cargo fuzz cmin`'d: **316 → 319** minimized entries; coverage of the re-decoded old
  corpus **886** edges, after the regrow **1221** (features 2668 → 4193). Not checked:
  how many of the 319 entries reach a refusal. No format, classifier or decoder change.
  **Gate clock (designer ruling, to confirm at merge):** the place of recovery's writes
  changes for every `open`, which F1 drives, so the **F1 `recovery` clock resets to this
  change's merge commit**; F2 `decode`, F3 `structure` and F4 `model` carry over. The
  `baseline_recovery` default in `fuzz-gate.yml` is moved by the designer after the merge.

- **Kickoff Q2 (batch index in every record, §5.3; one-shot salvage of a diagnosed
  `TornMidLog`, §8.2 step 5a)** — `recovery`, `structure` and `model`; `decode` untouched
  (the decoder is byte-identical, its clock carries over).
  - **What changed in the targets.** F3 `structure`: records carry the `batch_index` of a
    fuzzer-chosen batch layout, up to 12 records (was 6), three new trailing fields
    (`more_cuts`, `ranges`, `floor_sel`): up to four damaged ranges after the localized
    mutation, then, on `TornMidLog`, a salvage request whose verdict is asserted against
    the layout. F1 `recovery`: five new trailing fields (a fuzzer-chosen request: arbitrary
    coordinates, or those of the `TornMidLog` a reference `open` of a copy returned), and
    structured records take a `batch_index` (0..=4) from their first payload byte. F4
    `model`: one new op (`TearLastBatchAndSalvage`, selector value 7, taken from `Append`).
    Each change re-maps how the committed corpus bytes decode, so all three were regrown on
    top of the old corpus (`-max_total_time=300`, one job) and `cargo fuzz cmin`'d.
  - **Numbers** (entries before → after `cmin`; executions of the regrow run; edges of the
    re-decoded old corpus → after the regrow, features in brackets; crashes):
    | Target | Entries | Executions | Coverage | Crashes |
    |---|---|---|---|---|
    | `recovery` | 319 → 391 (+1 seed, below) = 392 | 165 479 | 1616 → 1667 (5416 → 5733) | none |
    | `structure` | 142 → 337 | 145 539 | 1323 → 1391 (2945 → 3780) | none |
    | `model` | 348 → 527 | 55 118 | 1341 → 1400 (6873 → 7812) | none |
  - **Reach, counted by replaying the minimized corpora with temporary `eprintln!` lines.**
    `structure`: 97 entries reach the salvage request (39 accepted, 49
    `AcknowledgedDataFollows`, 9 refused by the floor), all in the "clean" case (no valid
    frame other than an untouched record); **none reaches `TooDamaged` or
    `NoBatchInformation`**. `recovery`: 185 entries carry a request; 154 have no effect
    (G3), 31 are at the diagnosed coordinates (13 accepted, 13 `NoBatchInformation`, 5
    floor). One more `recovery` seed was added by hand after `cmin`:
    `corpus/recovery/23d34619e16fcef37baf9bd32e33b1b11fd010ff`, the input that reaches the
    ninth budget unit (found with the budget refusal removed from `src/`; on the unmodified
    tree it passes).
  - **Presence check** (`structure`, the ritual below, after `cmin`): `ZeroRecType
    interior=true` with no damaged range: 2 entries. No seed had to be re-added.
  - **Gate clock (designer ruling, to confirm at merge):** F1 `recovery`, F3 `structure`
    and F4 `model` reset to **this PR's merge commit (not yet known; the PR awaits the
    owner's confirmation of the format extension, so no fuzz hours count toward §14.13 for
    F1, F3, F4 until it merges)**. F2 `decode` carries over from `2b198e7`. The baseline
    defaults in `fuzz-gate.yml` are moved by the designer after the merge.

## Coverage & regression trust model

**How the committed corpus is consumed (be explicit, so this is documented rather
than assumed):** the corpus is used **as-is** — no CI job re-derives `cargo fuzz
coverage`. The per-target coverage numbers in the regrow log above (e.g. recovery
780→892) are a **one-time provenance record** of the `2b198e7` regrow, not a
self-correcting metric. Re-deriving coverage in CI would need the nightly
sanitizer/coverage toolchain and would be informational-only (same contingent
posture as the rest of `fuzz.yml`); we deliberately do **not** add that job — its
value would be marginal because the **durable** regression proof does not live in a
coverage number at all (see below).

**The durable, churn-proof anchors** for the recovery classifier — in particular the
issue-#26 interior `rec_type→0 ⇒ TornMidLog` path this whole hardening arc exists to
catch — are two **deterministic** tests, independent of what `cmin` keeps:

- `tests/differential.rs` — its scenario matrix contains the interior `rec_type→0`
  case (and the tail case) as explicit, named, exact-match assertions (variant +
  offset + `max_lsn`), run against an independent reference parser (§14.9).
- `recovery::rec_type_zeroed_interior_is_fatal_tornmidlog` (+ the tail companion
  `…_at_tail_is_torn_tail_and_zeroed`) in `src/recovery.rs` — the unit-level
  fail-before/pass-after regression tests for the fix.

Those are the proof. The **fuzzer** additionally starts from that shape: the
`structure` corpus already carries an interior-`ZeroRecType` entry (verified by
replaying the target's `arbitrary` decode + record-build + mutation-selection logic
over the committed corpus — 1 interior-`ZeroRecType` and 11 total-`ZeroRecType`
entries as of the `2b198e7` regrow). **Correction (v7.1 regrow):** the shape is
*not* guaranteed to survive `cmin` — the interior `rec_type→0 → CRC-fail → classify →
TornMidLog` path shares its coverage with interior `FlipCrc`/`FlipBody` entries, and
the v7.1 `cmin` dropped it. Per this policy a fresh seed was re-added:
`corpus/structure/54c1894fb00b53174610d5f00c4c25dbf8b29530`, found by running the
target with a temporary "panic on interior `ZeroRecType`" hook (the saved artifact is
the seed), then confirmed against the real target. **Presence check** (re-run after
every `structure` regrow): temporarily add
`eprintln!("PRESENCE {:?} interior={}", s.mutation, m < n - 1)` after
`apply_mutation`, run `cargo +nightly fuzz run structure -- -runs=0`, and
`grep -o 'PRESENCE.*' | sort | uniq -c`; expect `ZeroRecType interior=true ≥ 1`.
The two deterministic tests above hold the line regardless.

## CI

`.github/workflows/fuzz.yml` runs the targets time-boxed on a schedule / manual
dispatch (informational until the N-CPU-hour gate is met on a dedicated runner —
the same honest stopgap as the LazyFS/dm-flakey gates). A short per-PR smoke in
`ci.yml` reds a PR on any reproducible crash (a real D11 bug).