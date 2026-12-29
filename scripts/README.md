# `scripts/` — developer harnesses

## `lazyfs-gate.sh` — run the M3 power-loss gate

The M3 LazyFS gate (`tests/lazyfs_gate.rs`, §14.4b + §14.4g) proves the durability
contract under **power loss**: it runs the WAL against a real
[LazyFS](https://github.com/dsrhaslab/lazyfs)/FUSE mount and injects
`lazyfs::clear-cache`, which drops everything not `fdatasync`'d. Those tests are
`#[ignore]` by default and need a built + mounted LazyFS plus three env vars
(`LAZYFS_MNT`/`LAZYFS_FIFO`/`LAZYFS_LOG`). This script sets all of that up so you
don't have to.

### Quick start (Linux)

```bash
scripts/lazyfs-gate.sh deps    # once: apt-installs fuse3 + libfuse3-dev + build tools
scripts/lazyfs-gate.sh all     # clone+build LazyFS, mount, run the gate, always unmount
```

`all` should finish with the three gate tests passing:

```
test cold_start_segment_survives_power_loss ... ok
test committed_records_survive_power_loss ... ok
test zeroed_tail_survives_power_loss ... ok
```

### Subcommands

| Command   | What it does |
|-----------|--------------|
| `deps`    | Install `fuse3 libfuse3-dev g++ cmake make git pkg-config` via apt (uses `sudo` if not root). Opt-in — `all` does **not** run it. |
| `build`   | Clone `dsrhaslab/lazyfs` at the pinned commit and build it (skips if already built; `build --force` to rebuild). Enables `user_allow_other`. |
| `mount`   | Generate the config, mount LazyFS, and poll until it's ready. |
| `run`     | `cargo test --test lazyfs_gate -- --ignored --test-threads=1` against the mount. |
| `unmount` | Tear the mount + daemon down (idempotent). |
| `env`     | Print `export LAZYFS_*=…` lines, e.g. `eval "$(scripts/lazyfs-gate.sh env)"`. |
| `all`     | `build` → `mount` → `run`, always unmounting on exit. |

### Configuration (env vars, all optional)

| Var           | Default                          | Meaning |
|---------------|----------------------------------|---------|
| `LAZYFS_SRC`  | `$TMPDIR/lazyfs-src`             | Where LazyFS is cloned/built. |
| `LAZYFS_REF`  | pinned commit                    | LazyFS commit to build (reproducibility). |
| `LAZYFS_MNT`  | `$TMPDIR/open-wal-lazyfs/mnt`    | FUSE mount the WAL writes into. |
| `LAZYFS_ROOT` | `…/root`                         | FUSE backing directory. |
| `LAZYFS_FIFO` | `…/faults.fifo`                  | Faults FIFO (`clear-cache`). |
| `LAZYFS_LOG`  | `…/lazyfs.log`                   | LazyFS logfile — the test's completion barrier. |
| `LAZYFS_CACHE`| `0.25GB`                         | Page-cache size (bigger = slower startup). |

### In CI

`.github/workflows/lazyfs.yml` drives this same script (`deps` → cache → `build`
→ `mount` → `run` → always `unmount`) on PRs and `main` that touch the recovery
code. The gate step is **blocking**: a failing power-loss test fails the job. (Add
the job to branch protection to make it a required check.)

### Gotchas this script handles for you (so you don't re-discover them)

- **Config section is `[filesystem]`** (not `[file_system]`/`[file system]`), or
  LazyFS ignores `logfile` and the test's log barrier never fires.
- **`fusermount3`**, not `fusermount` (fuse3); falls back to `umount -l`.
- **Kills the daemon with `pkill -x lazyfs`** — `pkill -f lazyfs` would also match
  the script's own command line and kill your shell.
- **Invokes the LazyFS binary with absolute paths** — the upstream
  `mount-lazyfs.sh` resolves `./build/lazyfs` relative to the current directory.
- **Polls until mounted** — the page-cache pre-allocation takes a few seconds.
- **No `fifo_path_completed`** — LazyFS opens that FIFO `O_WRONLY` once at startup
  and gates all command processing on a persistent reader; the logfile barrier is
  used instead.
- The WAL itself handles LazyFS having **no `fallocate`** (its `segment::create`
  zero-fill fallback) — nothing to do here.

### Platform note

LazyFS is **Linux + FUSE only**. macOS/Windows can't run this gate; the rest of
the suite (`cargo test`) is cross-platform and FUSE-free.

## `lazyfs-torn.sh` — run the LazyFS torn-write cases

The §14.4b `torn-op` / `torn-seq` cases (`tests/lazyfs_torn.rs`). They need the
same LazyFS build as the gate above, but **not** its mount: every torn fault kills
LazyFS, so each case mounts LazyFS itself, several times.

```sh
scripts/lazyfs-gate.sh deps        # once
scripts/lazyfs-torn.sh all         # build LazyFS if needed, then run every case
scripts/lazyfs-torn.sh run         # LazyFS already built
scripts/lazyfs-torn.sh case op-f2-first-block-lost   # one case, prints its verdict line
```

Each case prints one line, `TORN-VERDICT <case> <verdict> <detail>`, and `run`
compares every verdict with `scripts/lazyfs-torn.manifest`. It fails on a
mismatch, on a missing line and on any `INCONCLUSIVE`.

**A green run does not mean every case passed.** The manifest expects
`UNDECIDED(F3:TornMidLog)` for the case that reproduces audit finding F3 (`open`
fails with `TornMidLog` after a power loss that lost nothing acknowledged). That
entry exists so the job turns red when the behaviour changes. The cases that
reproduced audit finding F2 (stale records resurrected; D10 / D6) expected
`VIOLATION(F2)` until kickoff N fixed it (2026-12-05); they are `PASS` now, and
the two `…-zeroing-survives-power-loss` cases check that the zeroing `open` does
is on stable storage when `open` returns. See
`docs/research/torn_write_reachability.md`.

| Var | Default | Meaning |
|---|---|---|
| `LAZYFS_SRC` | `$TMPDIR/lazyfs-src` | The LazyFS checkout `lazyfs-gate.sh build` built. |
| `TORN_WORK` | `$TMPDIR/open-wal-lztorn` | Mount point, per-case roots, LazyFS logs, ledgers, `report.md`. |
| `LAZYFS_CACHE` | `0.25GB` | LazyFS page-cache size. |

Things this harness handles, so you do not rediscover them:

- **Never `occurrence` on the FIFO.** It is a config-file attribute only; on the
  FIFO LazyFS logs `configured successfully` and drops the fault. `run` uses
  exactly this as its self-test: a case armed that way must report `INCONCLUSIVE`.
- **The FUSE requests are not the WAL's `pwrite`s.** The kernel splits by request
  size (1 MiB here, 128 KiB with older libfuse) and at a first page that is not
  up to date. Every fault is derived from a fault-free dry run of the same steps;
  a faulted run whose write shape differs is `INCONCLUSIVE`.
- **`file=` is the path under LazyFS's root directory**, matched as a string.
- **A path containing `-o` breaks LazyFS's argument parser** (`--config-path`).
  The script refuses such a `TORN_WORK`.
- **LazyFS runs in the foreground (`-f`) and is killed by its own pid**, never by
  name, so a concurrent `lazyfs-gate.sh` mount is not touched.

## `perf-gate.sh` — run the §14.7 performance regression gate

Runs the criterion benches (`benches/wal.rs`) and compares a run against a stored
baseline against the §14.7 thresholds: **throughput / median-time > 10%** or
**commit-latency p999 > 20%** regression fails the gate.

Two data sources, on purpose: the throughput/time delta comes from criterion's own
`target/criterion/**/estimates.json` (the **median** point estimate — the mean is
outlier-sensitive on noisy infra), and the p999 delta comes from the bench's own
`target/perf/commit_latency_<batch>.json` (criterion stores no arbitrary
percentiles, so the commit-latency bench emits p50/p99/p999 from an HdrHistogram).

### Quick start

```bash
scripts/perf-gate.sh baseline main      # run benches, store baseline "main"
# ... make a change, rebuild ...
scripts/perf-gate.sh baseline pr        # store baseline "pr"
scripts/perf-gate.sh check  main pr     # exit non-zero if it regressed past thresholds
```

For a fast smoke (instead of a full criterion run):

```bash
BENCH_ARGS="--warm-up-time 0.3 --measurement-time 0.8 --sample-size 10" \
  scripts/perf-gate.sh baseline main
```

### Subcommands

| Command | What it does |
|---------|--------------|
| `baseline <name>` | Run all four bench groups, `--save-baseline <name>`, and snapshot the p999 histogram JSON into `target/perf/<name>/`. |
| `compare <base> <new>` | Print median-time + p999 deltas of two stored baselines (informational; never non-zero). |
| `check <base> <new>` | Like `compare`, but **exit non-zero** if any benchmark regresses past the thresholds. This is the gate. |
| `inspect <name>` | Dump the stored medians for a baseline (needs `jq`). |

Tunable via env: `THROUGHPUT_REGRESS_PCT` (default 10), `P999_REGRESS_PCT`
(default 20), `BENCH_ARGS` (extra criterion args). Needs `python3` (JSON + math).

### In CI

`.github/workflows/bench.yml` runs this on a nightly schedule + manual dispatch and
uploads the results as an artifact. Like the LazyFS gate it runs **informational**
(`continue-on-error`): hosted runners share CPUs and have variable fsync timing, so
a hard gate would flap. The thresholds stay a **real** gate on a controlled,
pinned-CPU-governor (self-hosted) runner — enforcement there is the
`OPEN-pending-controlled-runner` item, *not* a permanent downgrade.

### Device note

Absolute numbers are **device/filesystem-dependent** — on CI/tmpfs the `fdatasync`
cost is unrepresentative, so these catch gross regressions and show the curve
*shape*, not headline throughput. Real durability-throughput numbers belong on
documented target hardware (§14.8 H1/H2). `baseline` prints `uname`/fs/cpu so a
stored baseline records where it was taken.

## `m8/` — hardware/platform durability gates (§14.8 + §14.4d)

M8 is the milestone whose gates **cannot be honestly self-certified in a sandbox**
(an `fdatasync` to tmpfs/RAM returns in ~1.5µs — the data was never at risk, so a
power-pull there passes *vacuously*). These scripts split into what genuinely runs
on any host and what the **owner** must run on real (or properly cache-configured
virtual) hardware. The owner-facing procedure is `docs/m8-runbook.md`. Nothing here
fakes green — the owner-run gates print loud "NOT EXERCISED"/OPEN banners.

| Script | Gate | Runs in sandbox/CI? |
|---|---|---|
| `m8/storage-check.sh` | **H2** vacuous-pass guard (deny-by-default FS/cache classification + empirical loss probe) | static part **yes** |
| `m8/fsync-fault.sh` | **H3 §12 poison state machine** (LD_PRELOAD EIO shim) | **yes — green** |
| `m8/dm-flakey.sh` | **H3 physical** + **§14.4d** dir-fsync negative control | **nightly CI** (hosted ubuntu VMs reach dm-flakey; `m8-dmflakey.yml`); the build sandbox lacked it |
| `m8/parent-dirfsync-presence.sh` | **§8.4.1** parent-directory fsync at `open` (strace: created levels, cold start, exactly one on reopen after the fsync of `dir`, `EINVAL` from it tolerated) | **yes — per-PR** (`ci.yml`); needs `strace` + `python3` |
| `m8/open-sync-presence.sh` | **§8.1 step 5 / §14.4i K2** — a recovering `open` syncs every retained segment once and the WAL directory once, then fsyncs the directory's parent once as its last sync (§8.4.1 rule 3); **§8.2.1 / §14.4j N4** — it zeroes the active segment from the end of records to `segment_size` even when that tail is already zero, syncs it once afterwards, and writes no sealed segment; also a torn-tail open, the discard path (**§8.4, audit F10**: one rename of the incomplete highest file to `<name>.wal.discarded` before the first directory fsync, and no unlink) and sealed segments with slack; no case unlinks a `.wal`; cold-start control unchanged (strace) | **yes — per-PR** (`ci.yml`); needs `strace` + `python3` |
| `m8/cache-drop-presence.sh` | **§8.1 step 1a / §14.4k P3** (audit F1) — a recovering `open` issues `fadvise64(fd, 0, 0, POSIX_FADV_DONTNEED)` on every descriptor it reads a segment through, before the first read or write; none on a cold start, a sync-only descriptor, `LOCK` or a directory; `ENOSYS` / `EOPNOTSUPP` ignored, any other errno fails `open` with `Io` (strace fault injection, both call sites); the `inject_no_cache_drop` build must fail it. strace + python3, per PR | **yes — green** |
| `m8/f1-reopen.sh` | **§8.1 step 1a / §12 / §14.4k P1** (audit F1), behavioural — after a failed sync a same-boot reopen must not report what only the page cache holds. A loop device whose backing file is on a full tmpfs; three cases on ext4, each on the default build (`PASS`) and the `inject_no_cache_drop` build (`VIOLATION(F1)`); XFS / Btrfs informational. Needs root (mount, `losetup`, `drop_caches`). Exit 0 / 1 `FAIL` / 2 `INCONCLUSIVE` / 4 `HARNESS`. Per PR. `m8/dm-flakey.sh f1` is the same case on dm-flakey (P2; nightly, informational, not run here: no device-mapper) | **yes — green (50 of 50)** |
| `m8/power-pull.sh` | **H1** power-pull primitives (workload/receiver/verify; manual cut) | no (needs a cuttable target) |
| `m8/h1-cycle.sh` | **H1** power-pull AUTOMATION (deploy → §3.4 calibrate → ≥50-PASS cycle loop → §5 evidence; pluggable smart-plug cut) | no (needs a wired rig + smart plug) |
| `m8/evidence.sh` | shared **§5 evidence-ledger** JSON emitter (reused by the gates above) | n/a (helper) |

### Runs here (CI-safe)

```bash
scripts/m8/storage-check.sh classify .     # PASS on durable block FS, FAIL on tmpfs/overlay
scripts/m8/fsync-fault.sh                  # build the EIO shim + run the §12 poison gate (green)
```

`fsync-fault.sh` LD_PRELOADs `tests/fault/eio_preload.c` to fail the commit's libc
`fdatasync` and asserts the §12 poison machine (FsyncFailed, no `durable_lsn`
advance, split-batch rest-at-seg1-max, handle poison). An anti-vacuous guard
asserts the EIO actually fired — running without the shim **fails loudly**. It is an
*application-logic* test of the WAL's reaction to a flush failure, **not** a
durability test and **not** a substitute for dm-flakey/power-pull (the shim returns
a fake EIO with data still in cache, and only catches the libc `fdatasync` — the
rustix directory fsync needs the block-layer gate).

### Owner-run (real hardware)

```bash
scripts/m8/dm-flakey.sh check              # detect device-mapper; loud OPEN banner if absent
sudo scripts/m8/dm-flakey.sh h3 ext4       # physical fsync-failure → poison
sudo scripts/m8/dm-flakey.sh dirfsync-negative ext4   # §14.4d (certify on ext4; FS-/timing-sensitive)
scripts/m8/power-pull.sh cycle             # prints the ≥50-cycle power-pull procedure (manual cut)
scripts/m8/h1-cycle.sh config              # H1 automation: show resolved rig config (no hardware)
scripts/m8/h1-cycle.sh run                 # H1 automation: calibrate + ≥50-PASS loop + §5 evidence
```

The H1 automation (`h1-cycle.sh`, driven in CI by `.github/workflows/m8-h1.yml`,
`workflow_dispatch`-only on a `[self-hosted, h1-rig]` runner) cuts via a pluggable
smart-plug local API (`H1_PLUG_TYPE`: `shelly` = Gen2/Gen3/Plus RPC, `shelly-gen1`,
`tasmota`) and runs the §3.4 calibration vacuous-pass gate first. **H1 is owner-run and
never self-certified** — see `docs/m8-runbook.md` → "H1 — power-pull" for the rig setup,
config vars, and the #18 sign-off flow.

See `docs/m8-runbook.md` for cut mechanisms (and why `sysrq-b`/`reboot` are **not**
valid cuts), the network side-channel topology, the FS matrix, and the §14.4d
filesystem-dependence caveat.

### CI automation (Tier 1 / Tier 3)

- **Tier 1 — `.github/workflows/m8-dmflakey.yml`** (push-to-main paths-filtered +
  nightly + `workflow_dispatch`; not per-PR): `modprobe dm-flakey` then runs
  `dm-flakey.sh h3 ext4` and `dirfsync-negative ext4` as **hard** gates (FAIL reds the
  build; INCONCLUSIVE is a loud warning, never a pass), with xfs/btrfs informational.
  #16 PASS requires a **source-confirmed block-layer EIO** (`dmesg`) ANDed with WAL
  poison; #17 runs a **`drop_writes` positive control** first (if drop_writes is inert,
  exit 4 HARNESS — louder than INCONCLUSIVE). **Best-effort + loud skip:** if a runner
  lacks dm-flakey it emits a `::warning::` and the gate stays OPEN — **a green run
  carrying that warning is NOT a passed gate**, never faked green.
- **Tier 3 — `.github/workflows/m8-macos.yml`** (`macos-latest`; per-PR paths-filtered
  + push-to-main + `workflow_dispatch`): `cargo test --test macos_fullfsync` (H4
  **Half A** — the no-privilege routing/smoke; the `dtruss` Half B stays owner-run per
  #19). Per-PR because a macOS-only `F_FULLFSYNC`-routing regression is invisible to
  the Linux PR CI (the `cfg(macos)` path does not compile there).
- Both upload the `evidence.sh` §5 JSON as a workflow artifact **every run**, and post
  it to the gate's tracking issue (#16/#17/#19) **only on a manual `workflow_dispatch`**
  (the human sign-off) — never on the per-PR/push/cron runs, which stay loud as a red
  build.

`m8/evidence.sh emit [out=PATH] KEY=VALUE …` builds the §5 JSON (dotted keys nest;
bare ints/bools unquoted; `@`-prefixed values are JSON literals; `timestamp` defaults
to UTC-now). The gates write `evidence-<gate>.json` under `$WAL_M8_EVIDENCE_DIR`.

## `m9/soak.sh` — run the §14.10 soak / endurance test

Drives `tests/soak.rs` (`#[ignore]`d): a single long-lived `Wal` through a sustained
randomized append/commit/`checkpoint(durable)`/crash-recover workload, re-checking the
§14.3 durability envelope (D1/D2/D3/D6/D8) against an independent oracle after every
recover, with bounded-growth gates on **fd count** / **segment-dir disk** /
**RSS** / **commit-latency p999**. Deterministic (seeded LCG ⇒ a failure reproduces
from `WAL_SOAK_SEED`).

```bash
scripts/m9/soak.sh 5            # 5-second smoke
scripts/m9/soak.sh 14400 123    # 4-hour run, seed 123
WAL_M9_EVIDENCE=soak.json scripts/m9/soak.sh 5   # also write a §5 evidence ledger
```

| Arg / env | Default | Meaning |
|---|---|---|
| `$1` / `WAL_SOAK_SECONDS` | `5` (script) | Wall-clock duration. **< 600 s = smoke** (not the gate); ≥ 600 s accrues gate evidence. |
| `$2` / `WAL_SOAK_SEED` | test's fixed seed | LCG seed. |
| `WAL_M9_EVIDENCE` | unset | Path for the assembled §5 evidence JSON (reuses `m8/evidence.sh`). |

**Honest framing (same stopgap as LazyFS/bench):** a short run proves the
driver/monitors/oracle work but is **NOT** the §14.13 gate — that is a **multi-hour**
run on a dedicated runner with zero resource regression and zero oracle violation. A
failure (a resource leak or an invariant breach) is a real bug and reds the run.
`.github/workflows/soak.yml` runs this nightly + on dispatch (informational/contingent),
uploading the evidence artifact; it is **not** a per-PR gate.

## `mutants/run.py` — checked-in mutation rows

`mutants/manifest.toml` holds deliberate bugs, each with the command that must
fail under it and the failure text that command must print (issue #58).

```sh
python3 scripts/mutants/run.py                 # every row this machine can run
python3 scripts/mutants/run.py --list          # what would run or be skipped
python3 scripts/mutants/run.py --changed-since origin/main
python3 scripts/mutants/selftest.py            # the runner's own tests
```

It works in git worktrees of `HEAD` under a work directory, never in your
checkout. `scripts/mutants/with-lazyfs.sh <command>` runs one command with the LazyFS
gate mount up (used by the rows that need LazyFS). Verdicts, the row format and
what to do when a row turns red: `mutants/README.md`. CI: `mutants.yml`.

## `replica/fuzz-segments.sh` — one fuzz target in bounded segments

Used by `.github/workflows/replica-fuzz-gate.yml` (replica spec §15.6). Runs one
libFuzzer target as a sequence of bounded processes on one corpus directory
until the measured CPU seconds (User + System of each fuzzer process) reach
`--need-cpu`, on one worker per core listed in `--cores`. A segment that exits
non-zero, leaves an artifact or reports no executions ends the target; the
script then exits 1 and starts nothing more. It writes `segments_<target>.tsv`
(one row per segment) and `summary_<target>.env` into `--evidence`. Why
segments: `crates/open-wal-replica/fuzz/README.md`, "Memory growth under ASan".
Needs `/usr/bin/time`, `taskset`, `flock`.

```bash
cd crates/open-wal-replica && cargo +nightly fuzz build --target x86_64-unknown-linux-gnu
TMPDIR=/dev/shm ../../scripts/replica/fuzz-segments.sh --target receiver_peer \
  --bin fuzz/target/x86_64-unknown-linux-gnu/release/receiver_peer \
  --corpus fuzz/corpus/receiver_peer --seeds fuzz/seeds/receiver_peer \
  --artifacts fuzz/artifacts/receiver_peer --evidence /tmp/ev \
  --need-cpu 600 --segment 120 --cores 0
```
