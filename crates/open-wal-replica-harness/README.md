# open-wal-replica-harness

Test-only multi-process harness for `open-wal-replica` (replica spec
`docs/replica_design_v1.md` §15.5 and §15.8; kickoffs `docs/kickoff_i_replica_rm7a.md` and
`docs/kickoff_j_replica_rm7b.md`).
Not published, not a default workspace member: every command needs
`-p open-wal-replica-harness`.

| Part | Where | What |
|---|---|---|
| `repl_primary` | `src/bin/repl_primary.rs` | a WAL + `Shipper` + a seeded workload; ledger (`START` / `BATCH`), status file, kill and hold points |
| `repl_replica` | `src/bin/repl_replica.rs` | a `Receiver` behind its own accept loop; binds port 0 on every start |
| fault proxy | `src/proxy.rs` | one per link, frame by frame; its file is the **ACK ledger** |
| driver | `src/driver.rs` | starts, observes phases, injects faults, quiesces, stops, validates |
| validator | `src/validate.rs`, `repl_validate` | rules 1–7 on stopped directories |
| preload shim (RM7b) | `shim/rm7b_preload.c`, `src/shim.rs` | holds, fails or delays one chosen `fdatasync` on a `.wal` file |
| layout (RM7b) | `src/layout.rs` | which batch splits, found by writing through a real `Wal` |
| LazyFS (RM7b) | `src/lazyfs.rs` | `clear-cache` as a power cut, its barrier, the mount precondition |

Verdicts and exit codes, as in M8: `PASS 0`, `FAIL 1`, `INCONCLUSIVE 2`, `HARNESS-ERROR 4`.
A phase that was not observed, a deadline, a node that did not start, a missing file: never
PASS. Status files are for phase detection only; the oracle is the validator. When a step
ends INCONCLUSIVE the driver still runs the validator on what is there: a real bug is FAIL.

## Run everything (per PR)

```sh
cargo test -p open-wal-replica-harness
# Negative control N2 is its own build (a receiver that ACKs before commit):
cargo test -p open-wal-replica-harness --features inject_ack_before_commit --test n2
```

| Test binary | Runs |
|---|---|
| `bounce` | A: the 27-cell bounce matrix (one test, serial); N5 |
| `kill` | B: `--die-at` points, random SIGKILLs while streaming / checkpointing / catching up |
| `link` | C: wire corruption; D: partition, mid-frame cut, slow link; R3: a duplicated / dropped `RECORD`; the two timeouts under a blackhole; R4 on heartbeat values |
| `archive` | E: a pinned archive under `max_lag`; N3 |
| `n1` | N1 (release on capture) and the same cell on the correct build |
| `n2` (feature) / `n2_control` | N2 (ACK before commit) / the same scenario on the normal build |
| `validator` | N4: hand-made directories through the library and `repl_validate` |
| `schedule` | F: randomized schedules (`#[ignore]`) |
| `commit_failure` | RM7b C2 (a failed `fdatasync` in a split-batch commit, no power cut), D (a poisoned replica) |
| `reseed` | RM7b E1–E4b (a driven re-seed), N9 |
| `validator_rm7b` | RM7b N10: hand-made files for the rules RM7b changed |
| `lazyfs` | RM7b on LazyFS, all `#[ignore]`: N11, A1–A4, B1, B2, C1, D with a power cut, N6, N8; N7 with the feature |

## Run one cell

```sh
RM7A_CELL=primary-sigkill-catchup \
  cargo test -p open-wal-replica-harness --test bounce bounce_matrix -- --nocapture
```

`RM7A_CELL` is a substring of `bounce-<primary|replica|archive>-<sigterm|sigkill|pause>-<streaming|catchup|storm>`.
`RM7A_SEED=<n>` changes the base seed. Every run prints its seed and its schedule.

## Run one randomized schedule

```sh
RM7A_SCHEDULE_SECS=180 RM7A_SEED=42 RM7A_SCHEDULE_RUNS=1 \
  cargo test -p open-wal-replica-harness --test schedule -- --ignored --nocapture
```

## Where a run leaves its files

`target/tmp/rm7a/<run>/`: `primary/`, `r0/`, `a1/` (WAL directories), `primary.ledger`,
`primary.status`, `<replica>.status`, `<replica>.proxy`, `*.log` (the nodes' stdout / stderr).
The evidence record is `target/tmp/rm7a/<run>.evidence.json` (seed, schedule, phases observed,
verdict, per-rule results) and is always kept. The run directory is removed when the run ended
as its test expects, and left in place otherwise.

## Run the validator by hand

On the directories a failed run left behind (all nodes stopped):

```sh
R=target/tmp/rm7a/bounce-primary-sigkill-catchup
cargo run -p open-wal-replica-harness --bin repl_validate -- \
  --primary-dir $R/primary --ledger $R/primary.ledger --seed <seed printed by the run> \
  --replica r0:$R/r0:$R/r0.proxy --replica a1:$R/a1:$R/a1.proxy --archive a1 \
  --segment-size 65536 --max-record-size 512 --quiesced
echo $?   # 0 PASS, 1 FAIL, 4 HARNESS-ERROR
```

Leave `--quiesced` out for a run that did not end healed and quiesced (rule 5 then does not
apply). Add `--max-lag-none` for a run whose primary had `max_lag: None` (rule 6's retention
clause). Note that the validator opens each WAL (recovery runs), so it needs write access.

## Run the nodes by hand

```sh
B=target/debug
$B/repl_replica --dir /tmp/h/r0 --status /tmp/h/r0.status &
PORT=$(sed -n 's/^start .*port=\([0-9]*\).*/\1/p' /tmp/h/r0.status | tail -1)
$B/repl_primary --dir /tmp/h/primary --replica 127.0.0.1:$PORT --seed 1 --incarnation 1 \
  --ledger /tmp/h/primary.ledger --status /tmp/h/primary.status --control /tmp/h/primary.control
echo quiesce > /tmp/h/primary.control   # stop appending, keep polling
```

`--die-at <point>:<n>` aborts at the n-th time a point is reached, `--hold-at <point>:<n>`
blocks there (points: `after_append`, `after_commit_before_ledger`,
`after_ledger_before_on_commit`, `after_on_commit`, `at_cutover`; replica: `on_durable`).

## RM7b: power loss, failed syncs, a driven re-seed

### The LazyFS cells

They need FUSE and a LazyFS mount, and run serially (`clear-cache` is global to the mount):

```sh
scripts/lazyfs-gate.sh deps                 # once (apt)
scripts/replica/harness-lazyfs.sh all       # build LazyFS, mount, run every cell, unmount
# or, against an existing mount (scripts/lazyfs-gate.sh mount):
scripts/replica/harness-lazyfs.sh run
RM7B_CUTS=300 RM7B_SEED=6 scripts/replica/harness-lazyfs.sh random   # A3 and B2 only
```

- `RM7B_SEED` (default 5) is the base seed of every RM7b cell. The deterministic cells need
  a first roll that splits a batch. **Seeds 1 and 7 give an empty-prefix first roll: seven
  cells then end INCONCLUSIVE** (A1, A2 ×2, A4, C1 ×2 and the second-segment B1; also C2 per
  PR, N6 and N8). Pick another seed for those; A3 and B2 do not depend on it.

- `LAZYFS_WORK` / `TMPDIR` must not contain the characters `-o` (LazyFS then ignores its
  config and the mount dies): use e.g. `LAZYFS_WORK=$(mktemp -d /tmp/lzt.XXXXXX)`.
- `lazyfs-gate.sh mount` / `unmount` run `pkill -x lazyfs`: not while another LazyFS mount
  on the machine is in use.
- The script fails unless every cell's test name appears as `ok`; without the mount it
  prints "NOT EXERCISED" and fails. A bare `cargo test` shows the cells as ignored.
- One cell: `eval "$(scripts/lazyfs-gate.sh env)"; export LAZYFS_MNT LAZYFS_FIFO LAZYFS_LOG;
  cargo test -p open-wal-replica-harness --test lazyfs -- --ignored --test-threads=1 --nocapture a4_`
- A power cut is: SIGKILL the node, reap it, `lazyfs::clear-cache`, wait for the log
  barrier. Every file reverts to its last synced content. **Torn writes are not modelled.**
- At most one node's WAL directory is on the mount (`<mount>/<cell>-<pid>/<node>`); every
  other file of a run is under `target/tmp/rm7b/<run>/`. A cell's directory on the mount is
  removed on PASS and left otherwise.
- **Nothing may open a WAL directory on the mount between a node's death and the
  `clear-cache` of that cut** (an open makes the page cache durable). The driver runs
  `clear-cache` before any validation if the node on the mount died without one.

### The shim

`shim/rm7b_preload.c` wraps libc `fdatasync` for `.wal` files only (directory fsyncs are raw
syscalls and are not seen). The tests compile it with `cc`.

```sh
RM7B_SHIM='hold@path:00000000000000000001.wal:4' RM7B_MARKER=/tmp/h/marker \
  LD_PRELOAD=/path/to/rm7b_preload.so target/debug/repl_primary …
```

| | |
|---|---|
| `hold@<target>` | write the marker, block forever without syncing |
| `eio@<target>` | write the marker, return `EIO` without syncing |
| `delay:<ms>@<target>` | sleep, then sync |
| `path:<file>:<k>` | the k-th sync of this process on that segment file (created by this process: 1 = creation, 2 = first data sync; existed at start: 1 = the open-time sync) |
| `all` (`delay` only) | every `.wal` sync except each file's first in this process |

The marker file says `mode= file= count= global=`. A shim-armed node is always started on a
fresh directory.

### New node options and control lines

- `repl_primary --announce-commits` (status `committing first= last=` before each commit),
  `--start-idle` (no append until `resume`); `commit_err` carries `durable=`, `start`
  carries `tail=`.
- The control file is **append-only lines consumed in order**: `quiesce`, `resume`,
  `reseed <id>` (status `reseed id= s=`), `end_reseed <id>`.
- `repl_replica --installed <s>` (passed to `Receiver::open_seeded`).
- Negative-control flags (test code in the binary): `--inject-on-commit-after-failed-commit`
  (N8), `--inject-no-reseed-hold` (N9).

### Validating a re-seeded run by hand

`repl_validate` takes `--reseed-driven <name>` (one `RESEED_REQUIRED` is expected before the
marker), `--reseeded <name>:<s>` (the `reseed_installed s=` marker is in the proxy file; the
old log is `<dir>.stale.0`) and `--hold <name>:<s>` (a hold in force at the end).

## The soak (RM8b, kickoff S)

`tests/soak.rs` (`#[ignore]`d), the pieces in `src/soak.rs`; replica spec §15.8.2, the gate
in §15.6. One primary, two ordinary replicas (`r0`, `r1`) and one archive replica (`a2`) run
a seeded fault per round until a wall-clock budget is used. Every round boundary is
validated (quiesce, drain, snapshot, rules 1–7, resume) without stopping the nodes; the
monitors (descriptors, resident memory, threads, directory sizes) are gated; the stopped
directories and the whole archive are checked at the end.

```sh
scripts/replica/soak.sh                 # 60 s on the fixed seed: a smoke
scripts/replica/soak.sh 1800 42         # 30 minutes, seed 42: still a smoke
scripts/replica/soak.sh 14400           # 4 hours: a gate-length run (spec §15.6)
# or without the script (no evidence file):
REPL_SOAK_SECONDS=60 REPL_SOAK_SEED=1 \
  cargo test -p open-wal-replica-harness --test soak -- --ignored --nocapture
```

- **A run shorter than 4 hours is not the release gate.** The script prints a SHORT-RUN
  banner and writes `gate_length_run: false`.
- Exit 0 is PASS. Anything else fails: a FAIL round (a validator rule, a monitor breach, a
  node that exited by itself), a failed final validation or archive check, more than 5 % of
  the rounds INCONCLUSIVE (or 3 in a row), a harness error.
- The evidence file is `target/tmp/rm8b/soak-evidence.json` (`REPL_SOAK_EVIDENCE` to move
  it). Next to the run directory `target/tmp/rm8b/soak-<seed>/` are
  `soak-<seed>.summary.json` and `soak-<seed>.rounds.jsonl` (one line per round). The run
  directory is removed on PASS and kept otherwise; `snap/` in it is the snapshot the failing
  boundary validated.
- The weights are `soak::WEIGHTS`; a run prints them first. The schedule reproduces from the
  seed as far as timing allows (the faults are the same; where a kill lands is not).
- A long run needs disk: the archive's log grows by roughly 1.5 GiB an hour, and the status,
  proxy and ledger files by roughly 150 MiB an hour.
- `REPL_SOAK_FEATURES=inject_ack_before_commit` is the negative control (the run must FAIL
  rule 3). The other falsifiability rows are source edits: `docs/mutation-rows/seed/m_s.py`.

### What the soak added to the harness

| Where | What |
|---|---|
| `repl_primary` control lines | `unquiesce` (status `unquiesced`), `burst <n>` (the next batch has `n` records and is due at once; status `burst_done first= last=`), `checkpoint` (one checkpoint after the next commit, or at once while quiesced; status `checkpoint_done oldest=`) |
| `repl_replica --checkpoint-keep <n>` | after every session (and at start) checkpoint the replica WAL to `durable_lsn − n`; status `checkpoint up_to= oldest=`. Never for the archive |
| `validate::validate_with`, `Options::may_checkpoint` | for a replica that checkpoints, rule 6's base clause is `oldest_lsn ≥ base`. `validate` is unchanged |
| `Cluster::crash_marker` | after a SIGKILL of a replica: what its log recovers to, as a `powercut recovered=` line (rule 3) |
| `Cluster::trim_history`, `pid`, `exited`, `start_deadline` | for a run of hours |
| `soak::snapshot_wal_dir` | a quiesced node's directory, for the validator: sealed segments hard-linked, the active one copied |

