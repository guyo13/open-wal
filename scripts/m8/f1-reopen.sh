#!/usr/bin/env bash
#
# f1-reopen.sh — §8.1 step 1a / §12, audit F1, test P1 (behavioural, per PR).
#
# A same-boot reopen after a failed sync must not report as durable what only
# the page cache holds (D1, D3). The rule under test: every recovering `open`
# asks the kernel to release the segment files' cached pages before it reads
# them (`posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED)`), so recovery reads the
# device.
#
# THE FAULT (no device-mapper needed). The file system under test sits on a
# loop device whose backing file is a sparse file on a dedicated tmpfs. Filling
# the tmpfs makes every write to a never-written block of the backing file
# fail; the loop driver reports it and the file system sees a write error
# (`FsyncFailed(ENOSPC)`: the thin-provisioning shape). Deleting the ballast
# ends the fault. Blocks written earlier stay writable throughout. The TEST
# switches the fault on and off itself (F1_FAULT_ON / F1_FAULT_OFF), right
# around the one failing call, because a fault that lasts damages the file
# system (ext4 remounts read-only within tens of seconds).
#
# GEOMETRY that must hold (each found by a run that went wrong without it):
#   - a NEW file system for every case (the allocator reuses blocks an earlier
#     case wrote, and then the fault does not fire);
#   - ext4 with lazy_itable_init=0,lazy_journal_init=0 (journal and inode
#     tables already allocated in the backing file, so metadata writes work);
#   - a 16 MiB pad file allocated and synced before the case (without it XFS
#     placed the segment on blocks mkfs had written);
#   - the tmpfs has an explicit size (an unsized tmpfs is half of RAM);
#   - the script removes its mounts and loop device on every exit path and
#     refuses to start if its mount points are already mounted.
#   The rest (cold-start handle, page-aligned failing batch, `sync` before the
#   fault) is in tests/f1_reopen_after_failed_sync.rs.
#
# WHAT IS RUN. Every case on BOTH builds, each on its own new file system:
#   - the default build: every case must print PASS;
#   - `--features inject_no_cache_drop` (the same commit without the cache
#     drop): P1a and P1c must print VIOLATION(F1); P1b VIOLATION(F1) or MASKED
#     (kernel-dependent, see the test file). If that build prints PASS, this
#     environment does not produce the F1 state and the default build's PASS
#     proves nothing ⇒ HARNESS, exit 4.
#   ext4 runs cases a, b and c and decides the exit code. XFS and Btrfs run
#   case a and are INFORMATIONAL (printed, never part of the exit code); a
#   missing mkfs.xfs / mkfs.btrfs is a loud skip of that line only.
#   Case m (the mapped-page limit) runs once on ext4, default build, and only
#   prints `F1-LIMIT …`; it is never part of the verdict.
#
# A case that prints INCONCLUSIVE(...) is retried, up to three attempts.
#
# Exit codes (as dm-flakey.sh): 0 pass, 1 FAIL, 2 INCONCLUSIVE, 4 HARNESS.
#
# Usage:
#   scripts/m8/f1-reopen.sh            # build both variants, run everything
#   scripts/m8/f1-reopen.sh build      # only build the two test binaries
#   scripts/m8/f1-reopen.sh one <default|inject> <a|b|c|m> <fs>   # one attempt
#   scripts/m8/f1-reopen.sh teardown   # remove mounts and loop device
#
# Environment: WAL_F1_WORK (mounts and scratch, default /tmp/open-wal-f1),
# WAL_F1_BIN_DIR (the two test binaries), WAL_F1_NO_BUILD=1 (do not rebuild).
#
# Needs root (or sudo) for mount, losetup, mkfs and /proc/sys/vm/drop_caches.
# Linux only.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="${WAL_F1_WORK:-/tmp/open-wal-f1}"
BIN_DIR="${WAL_F1_BIN_DIR:-$REPO_ROOT/target/f1/bin}"
TMPFS="$WORK/tmpfs"
MNT="$WORK/mnt"
HEALTHY="$WORK/healthy"
IMG="$TMPFS/backing.img"
TMPFS_SIZE="${WAL_F1_TMPFS_SIZE:-700M}"
IMG_SIZE="${WAL_F1_IMG_SIZE:-600M}"
TEST=f1_reopen_after_failed_sync

log() { printf '\033[1;34m[m8/f1-reopen]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[m8/f1-reopen] ERROR:\033[0m %s\n' "$*" >&2; exit 4; }

as_root() { if [ "$(id -u)" -eq 0 ]; then "$@"; else sudo "$@"; fi; }

# Build the test binary twice, into two target directories, and copy each under
# its own name: a later step can never run the wrong variant.
cmd_build() {
  command -v python3 >/dev/null 2>&1 || die "python3 not installed (needed to find the test binary)"
  mkdir -p "$BIN_DIR"
  local variant
  for variant in default inject; do
    local -a feat=()
    [ "$variant" = inject ] && feat=(--features inject_no_cache_drop)
    log "building the test binary ($variant)…"
    local exe
    exe="$(cd "$REPO_ROOT" && cargo test --quiet --no-run --test "$TEST" "${feat[@]}" \
            --target-dir "$REPO_ROOT/target/f1/$variant" --message-format=json \
          | python3 -c '
import json, sys
exe = None
for line in sys.stdin:
    try:
        m = json.loads(line)
    except ValueError:
        continue
    if m.get("reason") == "compiler-artifact" and m.get("executable") \
            and m.get("target", {}).get("name") == sys.argv[1]:
        exe = m["executable"]
print(exe or "")' "$TEST")"
    if [ -z "$exe" ] || [ ! -x "$exe" ]; then
      die "the $variant test binary was not built"
    fi
    cp "$exe" "$BIN_DIR/f1-$variant"
  done
}

cmd_teardown() {
  as_root umount "$MNT" 2>/dev/null || true
  if [ -f "$WORK/loop" ]; then
    as_root losetup -d "$(cat "$WORK/loop")" 2>/dev/null || true
    rm -f "$WORK/loop"
  fi
  as_root umount "$TMPFS" 2>/dev/null || true
}

mounted() { grep -qs " $1 " /proc/mounts; }

# A new tmpfs, a new sparse image, a new file system, mounted at $MNT.
setup() {
  local fs="$1"
  mkdir -p "$WORK" "$TMPFS" "$MNT" "$HEALTHY"
  if mounted "$TMPFS" || mounted "$MNT"; then
    die "$TMPFS or $MNT is already mounted — run '$0 teardown' first"
  fi
  as_root mount -t tmpfs -o "size=$TMPFS_SIZE" f1-backing "$TMPFS"
  as_root truncate -s "$IMG_SIZE" "$IMG"
  local loop
  loop="$(as_root losetup -f --show "$IMG")"
  echo "$loop" > "$WORK/loop"
  case "$fs" in
    ext4)  as_root mkfs.ext4 -q -F -E lazy_itable_init=0,lazy_journal_init=0 "$loop" ;;
    xfs)   as_root mkfs.xfs -q -f "$loop" ;;
    btrfs) as_root mkfs.btrfs -q -f "$loop" ;;
    *)     die "unknown file system $fs" ;;
  esac
  as_root mount "$loop" "$MNT"
  as_root fallocate -l 16M "$MNT/pad"
  sync
}

# One attempt of one case on one build. Prints the test's output to stderr and
# its F1-VERDICT (or F1-LIMIT) line to stdout. Always tears down.
attempt() {
  local variant="$1" case="$2" fs="$3" out="$WORK/out.txt"
  [ -x "$BIN_DIR/f1-$variant" ] || die "$BIN_DIR/f1-$variant missing — run '$0 build'"
  setup "$fs"
  local pre
  pre="$(as_root dmesg 2>/dev/null | wc -l || echo 0)"
  # The fill: 1 MiB writes until ENOSPC, then 4 KiB writes until ENOSPC.
  local on="dd if=/dev/zero of='$TMPFS/ballast.1m' bs=1M 2>/dev/null; dd if=/dev/zero of='$TMPFS/ballast.4k' bs=4k 2>/dev/null; true"
  local off="rm -f '$TMPFS/ballast.1m' '$TMPFS/ballast.4k'"
  set +e
  as_root env F1_CASE="$case" F1_DIR="$MNT/wal" F1_FS="$fs" \
      F1_FAULT_ON="$on" F1_FAULT_OFF="$off" F1_HEALTHY_DIR="$HEALTHY" \
      "$BIN_DIR/f1-$variant" --ignored --exact f1_case --nocapture --test-threads=1 \
      >"$out" 2>&1
  set -e
  sed 's/^/    | /' "$out" >&2
  # Informational: did the kernel log a write error for the loop device?
  local kerr
  kerr="$(as_root dmesg 2>/dev/null | tail -n "+$((pre + 1))" | grep -ciE 'i/o error|loop[0-9]+.*error|lost (async|sync) page write' || true)"
  log "info: $kerr kernel-log line(s) with a write error in this attempt (informational)"
  cmd_teardown
  grep -E '^F1-(VERDICT|LIMIT) ' "$out" || true
}

class_of() { printf '%s\n' "$1" | awk '{print $4}'; }

# run_case <variant> <case> <fs>: up to three attempts while INCONCLUSIVE.
# Sets LINE (the last verdict line) and CLASS.
LINE=""; CLASS=""
run_case() {
  local variant="$1" case="$2" fs="$3" n
  for n in 1 2 3; do
    log "case $case on $fs, $variant build (attempt $n of 3)"
    LINE="$(attempt "$variant" "$case" "$fs" | grep '^F1-VERDICT ' | tail -n 1 || true)"
    if [ -z "$LINE" ]; then
      CLASS="NO-VERDICT"
      return
    fi
    CLASS="$(class_of "$LINE")"
    case "$CLASS" in INCONCLUSIVE*) ;; *) return ;; esac
  done
}

# The table. want <variant> <case>: the accepted classes, space-separated.
want() {
  case "$1:$2" in
    default:*) echo "PASS" ;;
    inject:b)  echo "VIOLATION(F1) MASKED" ;;
    inject:*)  echo "VIOLATION(F1)" ;;
  esac
}

# judge <variant> <case> <class>: prints ok | FAIL | INCONCLUSIVE | HARNESS.
judge() {
  local variant="$1" case="$2" class="$3" w
  for w in $(want "$variant" "$case"); do
    [ "$class" = "$w" ] && { echo ok; return; }
  done
  case "$class" in
    INCONCLUSIVE*) echo INCONCLUSIVE ;;
    PASS)
      # Only reachable for the inject build: without the cache drop the case
      # still passed, so this environment does not produce the F1 state.
      echo HARNESS ;;
    MASKED)
      # Case b on the default build can never be MASKED (aside=no there means
      # the cached header was read); on case a / c the class does not exist.
      echo FAIL ;;
    *) echo FAIL ;;
  esac
}

cmd_run() {
  [ "$(uname -s)" = Linux ] || die "Linux only"
  command -v mkfs.ext4 >/dev/null 2>&1 || die "mkfs.ext4 not installed"
  command -v losetup >/dev/null 2>&1 || die "losetup not installed"
  # WAL_F1_NO_BUILD=1: use the two binaries already in $BIN_DIR (a repeat run).
  [ "${WAL_F1_NO_BUILD:-0}" = 1 ] || cmd_build
  trap cmd_teardown EXIT
  log "kernel $(uname -r)"

  local fail=0 inconclusive=0 harness=0
  local -a summary=()
  local fs variant case verdict
  for fs in ext4 xfs btrfs; do
    local cases="a b c" required=1
    if [ "$fs" != ext4 ]; then
      cases="a"; required=0
      if ! command -v "mkfs.$fs" >/dev/null 2>&1; then
        log "SKIP (informational): mkfs.$fs not installed — case a on $fs NOT RUN"
        summary+=("$fs a: NOT RUN (mkfs.$fs missing; informational)")
        continue
      fi
    fi
    for case in $cases; do
      for variant in default inject; do
        run_case "$variant" "$case" "$fs"
        verdict="$(judge "$variant" "$case" "$CLASS")"
        local tag="required"
        [ "$required" -eq 1 ] || tag="informational"
        summary+=("$fs $case $variant [$tag]: $verdict — ${LINE:-no F1-VERDICT line}")
        if [ "$required" -eq 1 ]; then
          case "$verdict" in
            ok) ;;
            FAIL) fail=1 ;;
            INCONCLUSIVE) inconclusive=1 ;;
            HARNESS) harness=1 ;;
          esac
        fi
      done
    done
  done

  # P1m, the mapped-page limit: informational, one attempt, never a verdict.
  log "case m (mapped-page limit) on ext4, default build — informational"
  local limit
  limit="$(attempt default m ext4 | grep '^F1-LIMIT ' | tail -n 1 || true)"
  summary+=("limit: ${limit:-F1-LIMIT line not printed (informational)}")

  log "================ F1 / P1 summary (kernel $(uname -r)) ================"
  local s
  for s in "${summary[@]}"; do log "  $s"; done
  if [ "$fail" -eq 1 ]; then
    log "FAIL: a required case did not print its expected class."
    exit 1
  fi
  if [ "$harness" -eq 1 ]; then
    log "HARNESS: the build WITHOUT the cache drop printed PASS — this environment"
    log "does not produce the F1 state, so the default build's PASS proves nothing."
    exit 4
  fi
  if [ "$inconclusive" -eq 1 ]; then
    log "INCONCLUSIVE after three attempts — not a pass."
    exit 2
  fi
  log "PASS: after a failed sync, a same-boot reopen of the default build reports"
  log "only what the device holds (cases a, b, c on ext4), and the same commit"
  log "without the cache drop loses acknowledged commits in the same cases."
}

case "${1:-run}" in
  run)      cmd_run ;;
  build)    cmd_build ;;
  one)      [ $# -eq 4 ] || die "usage: $0 one <default|inject> <a|b|c|m> <fs>"
            trap cmd_teardown EXIT
            attempt "$2" "$3" "$4" ;;
  teardown) cmd_teardown ;;
  *)        die "usage: $0 [run|build|one <variant> <case> <fs>|teardown]" ;;
esac
