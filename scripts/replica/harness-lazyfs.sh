#!/usr/bin/env bash
#
# harness-lazyfs.sh — the replica harness's LazyFS cells (RM7b, kickoff J;
# docs/replica_design_v1.md §15.5, §15.8.1).
#
# Runs crates/open-wal-replica-harness/tests/lazyfs.rs against a LazyFS mount:
# N11 (the mount precondition), A1–A4 (power loss on the primary), B1, B2
# (power loss on a replica), C1 (a failed fdatasync, then power loss), D (a
# poisoned replica, then power loss), the negative controls N6 and N8, and —
# in its own build — N7 (a receiver that ACKs before it commits).
#
# Usage:
#   scripts/replica/harness-lazyfs.sh all      # build LazyFS, mount, run, unmount
#   scripts/replica/harness-lazyfs.sh run      # run against an existing mount
#   scripts/replica/harness-lazyfs.sh random   # A3 and B2 only (RM7B_CUTS, RM7B_SEED)
#
# The mount comes from scripts/lazyfs-gate.sh (build | mount | unmount | env).
# NOTE: `mount` and `unmount` run `pkill -x lazyfs`; do not run this while
# another LazyFS mount on the machine is in use.
#
# LAZYFS_WORK / TMPDIR must not contain the characters "-o": LazyFS then
# ignores its --config-path and the mount dies. This script refuses such a
# path.
#
# The script FAILS unless every expected test name appears as "... ok" in the
# output: a run that compiled the cells out or filtered them away is not a
# pass. A run without the mount environment is "NOT EXERCISED" and fails.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
GATE="$REPO_ROOT/scripts/lazyfs-gate.sh"
OUT_DIR="${RM7B_OUT:-$REPO_ROOT/target/tmp/rm7b}"

log() { printf '\033[1;34m[harness-lazyfs]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[harness-lazyfs] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

MAIN_TESTS=(
  n11_a_node_directory_off_the_mount_is_a_harness_error
  a1_power_loss_with_a_commit_in_flight
  a2_power_loss_with_a_split_batch_in_flight_data_sync
  a2_power_loss_with_a_split_batch_in_flight_creation_sync
  a3_random_power_cuts_of_the_primary_under_load
  a4_process_crash_then_restart_then_power_loss
  b1_power_loss_with_a_replica_commit_in_flight_first_segment
  b1_power_loss_with_a_replica_commit_in_flight_second_segment
  b2_random_power_cuts_of_a_replica_while_streaming
  b2_random_power_cuts_of_a_replica_while_catching_up
  c1_a_failed_data_sync_of_a_split_batch_then_power_loss
  c1_a_failed_creation_sync_of_a_split_batch_then_power_loss
  d_a_poisoned_replica_then_power_loss
  n6_release_on_capture_fails_rule_2_after_a_power_cut
  n6_control_without_the_power_cut_the_same_cell_passes
  n8_on_commit_after_a_failed_commit_fails_rule_2
)
N7_TESTS=(
  n7_ack_before_commit_fails_rule_3_on_the_powercut_marker
)
RANDOM_TESTS=(
  a3_random_power_cuts_of_the_primary_under_load
  b2_random_power_cuts_of_a_replica_while_streaming
  b2_random_power_cuts_of_a_replica_while_catching_up
)

check_work_path() {
  local w="${LAZYFS_WORK:-${TMPDIR:-/tmp}/open-wal-lazyfs}"
  case "$w" in
    *-o*) die "the LazyFS work directory '$w' contains \"-o\": LazyFS would ignore its config. Set LAZYFS_WORK to e.g. \$(mktemp -d /tmp/lzt.XXXXXX)" ;;
  esac
}

load_env() {
  eval "$("$GATE" env)"
  export LAZYFS_MNT LAZYFS_FIFO LAZYFS_LOG
  if ! mount | grep -q " on ${LAZYFS_MNT} "; then
    log "================================================================"
    log "NOT EXERCISED: no LazyFS mount at ${LAZYFS_MNT}."
    log "================================================================"
    die "the LazyFS cells did not run"
  fi
  command -v cc >/dev/null 2>&1 || die "no cc: the preload shim cannot be compiled (HARNESS-ERROR)"
}

# run_tests <output file> <cargo feature args...> -- <test names...>
run_tests() {
  local out="$1"; shift
  local feat=()
  while [ "$1" != "--" ]; do feat+=("$1"); shift; done
  shift
  local rc=0 t
  mkdir -p "$(dirname "$out")"
  ( cd "$REPO_ROOT" && \
    cargo test -p open-wal-replica-harness "${feat[@]}" --test lazyfs -- \
      --ignored --test-threads=1 --nocapture "${FILTER[@]}" ) 2>&1 | tee "$out" || rc=$?
  [ "$rc" -eq 0 ] || die "a LazyFS cell did not end as expected (see the run's output above; directories under $OUT_DIR and on the mount)"
  for t in "$@"; do
    # The cells print between "test <name> ..." and "ok", so look for the
    # name's start line and for an "ok" that closes it.
    sed 's/\x1b\[[0-9;]*m//g' "$out" | awk -v t="$t" '
      index($0, "test " t " ... ") == 1 { open = 1 }
      open && /(^| )ok$/ { found = 1; exit }
      open && /FAILED$/ { exit }
      END { exit !found }' \
      || die "anti-vacuity: '${t}' did not run and pass (no 'test ${t} ... ok' in the output)"
    log "ran and passed: ${t}"
  done
}

cmd_run() {
  load_env
  FILTER=()
  log "LazyFS cells (normal build)"
  run_tests "$OUT_DIR/lazyfs-main.out" -- "${MAIN_TESTS[@]}"
  log "N7 (its own build: --features inject_ack_before_commit)"
  run_tests "$OUT_DIR/lazyfs-n7.out" --features inject_ack_before_commit -- "${N7_TESTS[@]}"
  log "all LazyFS cells ran: ${#MAIN_TESTS[@]} + ${#N7_TESTS[@]}"
}

cmd_random() {
  load_env
  FILTER=(a3_ b2_)
  log "random power cuts: RM7B_CUTS=${RM7B_CUTS:-30} RM7B_SEED=${RM7B_SEED:-default}"
  run_tests "$OUT_DIR/lazyfs-random.out" -- "${RANDOM_TESTS[@]}"
}

cmd_all() {
  check_work_path
  trap '"$GATE" unmount' EXIT
  "$GATE" build
  "$GATE" mount
  cmd_run
}

case "${1:-}" in
  all)    cmd_all ;;
  run)    check_work_path; cmd_run ;;
  random) check_work_path; cmd_random ;;
  *)
    grep -E '^#( |$)' "$0" | sed -E 's/^# ?//' | sed -n '1,26p'
    exit 1
    ;;
esac
