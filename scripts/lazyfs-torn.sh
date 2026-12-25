#!/usr/bin/env bash
#
# lazyfs-torn.sh — run the LazyFS torn-write cases (`torn-op`, `torn-seq`) and
# compare every verdict with the checked-in manifest.
#
# The cases live in `tests/lazyfs_torn.rs` (spec §14.4b; audit findings F2 / F3 /
# F4, `docs/research/crash_consistency_audit.md`). Unlike the clear-cache gate
# (`scripts/lazyfs-gate.sh run`, one long-lived mount), every torn fault kills
# LazyFS, so each case mounts LazyFS itself, several times: a fault-free dry run
# to learn the FUSE request shapes, the faulted run, and a fault-free remount of
# the same root to verify. This script only builds, runs the cases one by one,
# and judges the verdict lines. It never touches the clear-cache gate's mount,
# config or processes (LazyFS daemons are killed by their own pid, never by name).
#
# Each case prints exactly one line:
#   TORN-VERDICT <case> PASS|VIOLATION(F2)|UNDECIDED(F3:<class>)|INCONCLUSIVE <detail>
# (`FAIL <detail>` for a contract failure that is not audit F2; no manifest
# entry can match it.) The run FAILS on any verdict that differs from
# `scripts/lazyfs-torn.manifest`, any case without a verdict line, any
# INCONCLUSIVE, and any case missing from the manifest or from the binary. So a
# case expected to show F2 turns the job red the day it stops showing it.
#
# Usage:
#   scripts/lazyfs-torn.sh run            # all manifest cases + the self-test
#   scripts/lazyfs-torn.sh case <name>    # one case; prints its verdict line
#   scripts/lazyfs-torn.sh all            # `lazyfs-gate.sh build`, then `run`
#
# Config via env vars:
#   LAZYFS_SRC   LazyFS checkout built by `scripts/lazyfs-gate.sh build`
#                (default: $TMPDIR/lazyfs-src — the gate script's default)
#   TORN_WORK    work directory: mount point, roots, logs, ledgers, reports
#                (default: $TMPDIR/open-wal-lztorn). Its path must not contain
#                "-o" (any case): LazyFS's argument parser rejects such a
#                --config-path.
#   LAZYFS_CACHE LazyFS page-cache size (default: 0.25GB)
#
set -euo pipefail

_tmp="${TMPDIR:-/tmp}"
LAZYFS_SRC="${LAZYFS_SRC:-${_tmp%/}/lazyfs-src}"
LAZYFS_BIN="${LAZYFS_SRC}/lazyfs/build/lazyfs"
TORN_WORK="${TORN_WORK:-${_tmp%/}/open-wal-lztorn}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST="${REPO_ROOT}/scripts/lazyfs-torn.manifest"

log() { printf '\033[1;34m[lazyfs-torn]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[lazyfs-torn] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

preflight() {
  [ -x "$LAZYFS_BIN" ] || die "LazyFS not built at $LAZYFS_BIN — run 'scripts/lazyfs-gate.sh build' (or 'scripts/lazyfs-torn.sh all')"
  command -v fusermount3 >/dev/null 2>&1 || die "fusermount3 not found — run 'scripts/lazyfs-gate.sh deps'"
  case "$(printf '%s' "$TORN_WORK" | tr '[:upper:]' '[:lower:]')" in
    *-o*) die "TORN_WORK ($TORN_WORK) contains \"-o\"; LazyFS's argument parser cannot take such a config path. Choose another directory." ;;
  esac
  mkdir -p "$TORN_WORK"
  log "building the test binary"
  ( cd "$REPO_ROOT" && cargo test --test lazyfs_torn --no-run ) >&2
}

# Run one case; stdout is the case's stdout (the verdict line).
run_case() {
  ( cd "$REPO_ROOT" && \
    TORN_CASE="$1" LAZYFS_BIN="$LAZYFS_BIN" TORN_WORK="$TORN_WORK" \
    cargo test -q --test lazyfs_torn 2>>"${TORN_WORK}/cargo.err" ) || true
}

manifest_cases() { grep -Ev '^[[:space:]]*(#|$)' "$MANIFEST" | awk '{print $1}'; }
manifest_verdict() { grep -Ev '^[[:space:]]*(#|$)' "$MANIFEST" | awk -v c="$1" '$1 == c {print $2}'; }

cmd_case() {
  [ -n "${1:-}" ] || die "usage: scripts/lazyfs-torn.sh case <name>"
  preflight
  run_case "$1"
}

cmd_run() {
  preflight
  : > "${TORN_WORK}/cargo.err"
  rm -rf "${TORN_WORK}/report"
  local failures=0 c want out line got n

  if grep -Ev '^[[:space:]]*(#|$)' "$MANIFEST" | awk '{print $2}' | grep -Eq '^(INCONCLUSIVE|FAIL)'; then
    die "the manifest must never expect INCONCLUSIVE or FAIL"
  fi

  # The manifest and the binary must name the same cases.
  local known listed
  known="$(run_case list | sort)"
  listed="$(manifest_cases | sort)"
  [ -n "$known" ] || die "the test binary listed no cases"
  if [ "$known" != "$listed" ]; then
    printf 'binary:\n%s\nmanifest:\n%s\n' "$known" "$listed" >&2
    die "the manifest and tests/lazyfs_torn.rs do not name the same cases"
  fi

  # Harness self-test: the fault derivation on request shapes this kernel may
  # not produce (pure logic, no mount).
  if [ "$(run_case selftest-derive)" = "TORN-SELFTEST derive ok" ]; then
    log "self-test ok: fault derivation"
  else
    log "self-test FAILED: fault derivation (see ${TORN_WORK}/cargo.err)"
    failures=$((failures + 1))
  fi

  # Harness self-test: a fault LazyFS accepts on the FIFO but never injects
  # (an `occurrence` attribute) must come back INCONCLUSIVE, not as a verdict.
  log "self-test: a fault that is armed but not injected must be INCONCLUSIVE"
  out="$(TORN_SELFTEST_NO_INJECT=1 run_case op-f2-first-block-lost)"
  line="$(printf '%s\n' "$out" | grep -E '^TORN-VERDICT op-f2-first-block-lost ' || true)"
  if [ "$(printf '%s\n' "$line" | awk '{print $3}')" = "INCONCLUSIVE" ]; then
    log "self-test ok: ${line}"
  else
    log "self-test FAILED: expected INCONCLUSIVE, got: ${line:-<no verdict line>}"
    failures=$((failures + 1))
  fi

  local results="${TORN_WORK}/verdicts.txt"
  : > "$results"
  for c in $(manifest_cases); do
    want="$(manifest_verdict "$c")"
    out="$(run_case "$c")"
    n="$(printf '%s\n' "$out" | grep -Ec "^TORN-VERDICT " || true)"
    line="$(printf '%s\n' "$out" | grep -E "^TORN-VERDICT ${c} " || true)"
    if [ "$n" != "1" ] || [ -z "$line" ]; then
      log "MISMATCH ${c}: expected exactly one verdict line, got ${n}"
      printf '%s\n' "$out" >&2
      failures=$((failures + 1))
      continue
    fi
    printf '%s\n' "$line" | tee -a "$results"
    got="$(printf '%s\n' "$line" | awk '{print $3}')"
    if [ "$got" = "INCONCLUSIVE" ]; then
      log "INCONCLUSIVE ${c}: the case did not reach or prove its state (not a pass)"
      failures=$((failures + 1))
    elif [ "$got" != "$want" ]; then
      log "MISMATCH ${c}: manifest expects ${want}, the case reported ${got}"
      failures=$((failures + 1))
    fi
  done

  # One report for the run (the per-case files are written by the test binary).
  {
    echo "# LazyFS torn-write run"
    echo
    echo "- kernel: $(uname -r)"
    echo "- libfuse: $(fusermount3 -V 2>/dev/null | head -1)"
    echo "- LazyFS: $(git -C "$LAZYFS_SRC" rev-parse HEAD 2>/dev/null || echo unknown)"
    echo
    for c in $(manifest_cases); do
      cat "${TORN_WORK}/report/${c}.md" 2>/dev/null || echo "### \`${c}\`: no report"
      echo
    done
  } > "${TORN_WORK}/report.md"
  log "report: ${TORN_WORK}/report.md"

  log "================================================================"
  log "An UNDECIDED(F3:...) line above is NOT a pass: it pins audit finding"
  log "F3 (D9 vs D5), an open contract question, until the owner decides it."
  log "================================================================"
  [ "$failures" -eq 0 ] || die "${failures} case(s) did not match the manifest (see above)"
  log "all $(manifest_cases | wc -l) cases match scripts/lazyfs-torn.manifest"
}

cmd_all() {
  LAZYFS_SRC="$LAZYFS_SRC" "${REPO_ROOT}/scripts/lazyfs-gate.sh" build
  cmd_run
}

case "${1:-}" in
  run)  cmd_run ;;
  case) shift; cmd_case "${1:-}" ;;
  all)  cmd_all ;;
  *)
    grep -E '^#( |$)' "$0" | sed -E 's/^# ?//' | sed -n '1,36p'
    exit 1
    ;;
esac
