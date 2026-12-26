#!/usr/bin/env bash
#
# soak.sh — the replica soak (RM8b; docs/replica_design_v1.md §15.6, §15.8).
#
# Thin wrapper around crates/open-wal-replica-harness/tests/soak.rs: the
# multi-process harness (one primary, two ordinary replicas, one archive
# replica) run against a wall-clock budget, with a seeded fault per round, a
# validation at every round boundary, resource monitors and a final check of
# the archive. It runs the test, takes the one-line JSON summary it prints and
# writes it as an evidence file through scripts/m8/evidence.sh.
#
# HONEST FRAMING (as scripts/m9/soak.sh): the RELEASE GATE is one run of at
# least 4 hours on one seed with zero FAIL rounds and no monitor breach
# (replica spec §15.6). Anything shorter is a smoke: it shows that the driver,
# the monitors and the validator work, and it is NOT the gate. A failure of
# any length is a real finding.
#
# Usage:
#   scripts/replica/soak.sh [SECONDS] [SEED]
# Env (or positional):
#   REPL_SOAK_SECONDS   wall-clock budget of the rounds (default 60)
#   REPL_SOAK_SEED      seed of the schedule and the workload (default: the test's)
#   REPL_SOAK_EVIDENCE  the evidence file (default: target/tmp/rm8b/soak-evidence.json)
#   REPL_SOAK_FEATURES  cargo features for the build. Only for the negative
#                       control: inject_ack_before_commit (the run must FAIL).
#   REPL_SOAK_PROFILE   "release" to build with --release (default: dev, as the
#                       harness's other tests)
# Exit: 0 PASS; non-zero otherwise (a FAIL round, a monitor breach, a failed
# final validation, too many INCONCLUSIVE rounds, a harness error).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
GATE_SECONDS=14400

log() { printf '\033[1;34m[replica/soak]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[replica/soak] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

SECONDS_ARG="${1:-${REPL_SOAK_SECONDS:-60}}"
SEED_ARG="${2:-${REPL_SOAK_SEED:-}}"
case "$SECONDS_ARG" in ''|*[!0-9]*) die "SECONDS must be a number, got '$SECONDS_ARG'" ;; esac
export REPL_SOAK_SECONDS="$SECONDS_ARG"
if [ -n "$SEED_ARG" ]; then export REPL_SOAK_SEED="$SEED_ARG"; else unset REPL_SOAK_SEED; fi

banner() {
  if [ "$SECONDS_ARG" -lt "$GATE_SECONDS" ]; then
    log "=================================================================="
    log "SHORT RUN: ${SECONDS_ARG} s is below the gate duration (${GATE_SECONDS} s)."
    log "This is a smoke. It is NOT the RM8 release gate (spec §15.6)."
    log "=================================================================="
  else
    log "GATE-LENGTH RUN: ${SECONDS_ARG} s. PASS with no monitor breach is gate evidence for this commit."
  fi
}
banner

cd "$ROOT"
args=(-p open-wal-replica-harness --test soak)
[ -n "${REPL_SOAK_FEATURES:-}" ] && args+=(--features "$REPL_SOAK_FEATURES")
[ "${REPL_SOAK_PROFILE:-}" = "release" ] && args+=(--release)

out_file="$(mktemp)"
trap 'rm -f "$out_file"' EXIT
set +e
cargo test "${args[@]}" -- --ignored --nocapture 2>&1 | tee "$out_file"
status="${PIPESTATUS[0]}"
set -e

summary="$(grep -m1 '^replica soak summary: ' "$out_file" | sed 's/^replica soak summary: //' || true)"
evidence="${REPL_SOAK_EVIDENCE:-$ROOT/target/tmp/rm8b/soak-evidence.json}"
mkdir -p "$(dirname "$evidence")"
commit="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
dirty=false
[ -n "$(git -C "$ROOT" status --porcelain 2>/dev/null)" ] && dirty=true
if [ -n "$summary" ]; then
  verdict="$(printf '%s' "$summary" | python3 -c 'import sys,json; print(json.load(sys.stdin)["verdict"])')"
  gate_length=false
  [ "$SECONDS_ARG" -ge "$GATE_SECONDS" ] && gate_length=true
  WAL_M8_EVIDENCE="$evidence" "$ROOT/scripts/m8/evidence.sh" emit \
    gate=replica-soak commit="$commit" tree_dirty="$dirty" \
    features="${REPL_SOAK_FEATURES:-}" profile="${REPL_SOAK_PROFILE:-dev}" \
    seconds="$SECONDS_ARG" gate_seconds="$GATE_SECONDS" gate_length_run="$gate_length" \
    exit_status="$status" verdict="$verdict" run="@$summary"
else
  WAL_M8_EVIDENCE="$evidence" "$ROOT/scripts/m8/evidence.sh" emit \
    gate=replica-soak commit="$commit" tree_dirty="$dirty" \
    seconds="$SECONDS_ARG" gate_seconds="$GATE_SECONDS" gate_length_run=false \
    exit_status="$status" verdict=HARNESS-ERROR reason="the test printed no summary line"
fi

banner
if [ "$status" -ne 0 ]; then
  die "the soak did not PASS (exit $status). Evidence: $evidence. The run directory is kept under target/tmp/rm8b/."
fi
[ -n "$summary" ] || die "the test exited 0 but printed no summary line"
log "soak PASS (${SECONDS_ARG} s). Evidence: $evidence"
