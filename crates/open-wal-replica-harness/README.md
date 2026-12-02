# open-wal-replica-harness

Test-only multi-process harness for `open-wal-replica` (replica spec
`docs/replica_design_v1.md` §15.5 and §15.8; kickoff `docs/kickoff_i_replica_rm7a.md`).
Not published, not a default workspace member: every command needs
`-p open-wal-replica-harness`.

| Part | Where | What |
|---|---|---|
| `repl_primary` | `src/bin/repl_primary.rs` | a WAL + `Shipper` + a seeded workload; ledger (`START` / `BATCH`), status file, kill and hold points |
| `repl_replica` | `src/bin/repl_replica.rs` | a `Receiver` behind its own accept loop; binds port 0 on every start |
| fault proxy | `src/proxy.rs` | one per link, frame by frame; its file is the **ACK ledger** |
| driver | `src/driver.rs` | starts, observes phases, injects faults, quiesces, stops, validates |
| validator | `src/validate.rs`, `repl_validate` | rules 1–7 on stopped directories |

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

## For RM7b and the RM8 soak

`ClusterConfig` takes the primary's directory (`primary_dir`: a LazyFS mount) and a per-child
environment (`primary_env`, `replica_env`: `LD_PRELOAD`). The validator does not assume an
unledgered tail survived. The soak is `tests/schedule.rs` run for hours.
