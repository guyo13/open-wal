#!/usr/bin/env bash
#
# fuzz-segments.sh — run ONE libFuzzer target in bounded segments until its
# MEASURED CPU seconds reach a requirement (replica spec §15.6; used by
# .github/workflows/replica-fuzz-gate.yml).
#
# Why segments: under AddressSanitizer every thread a process ever created
# leaves about 0.2 KB of sanitizer bookkeeping that is never released (measured;
# crates/open-wal-replica/fuzz/README.md, "Memory growth under ASan").
# `receiver_peer` and `model` spawn threads on every execution, so one process
# cannot run for 24 CPU-hours under a fixed -rss_limit_mb. A segment is one
# libFuzzer process with -max_total_time; the next one starts from the same
# corpus directory.
#
# What a restart must never do is hide a failure. So:
#   - a segment that exits non-zero (a crash, a timeout, an out-of-memory, a
#     leak report: libFuzzer and ASan all exit non-zero) FAILS the target;
#   - a file in the artifact directory after a segment FAILS the target;
#   - a segment that exits 0 without a libFuzzer stats line, or with zero
#     executions, FAILS the target (it did not fuzz);
#   - after the first failure no further segment is started (a worker that is
#     in the middle of a segment finishes it and is recorded);
#   - hitting --max-wall before the CPU requirement FAILS the target.
# The script exits 0 only if the CPU requirement was reached with none of the
# above. It never deletes an artifact and never retries a failed segment.
#
# CPU seconds are the User+System time of each fuzzer process, from
# /usr/bin/time (the fuzzer binary is run directly, so no cargo time is in
# it), summed over all segments of all workers. Executions are libFuzzer's
# `stat::number_of_executed_units`, summed the same way; every segment reads
# the corpus again, and those executions are counted (they are executions).
#
# Several workers (--cores "2,3": one worker per listed core) run the same
# target at once on the same corpus directory; libFuzzer's default -reload=1
# makes each pick up the others' new inputs. Their CPU seconds add up. This is
# for a target that uses less than one core per process (`model`).
#
# Usage:
#   fuzz-segments.sh --target NAME --bin PATH --corpus DIR [--seeds DIR]
#                    --artifacts DIR --evidence DIR --need-cpu SECONDS
#                    [--segment SECONDS=1800] [--cores LIST=0] [--rss-mb N=1400]
#                    [--timeout SECONDS=300] [--max-wall SECONDS=0 (none)]
#
# Output, in --evidence:
#   segments_<target>.tsv       one line per finished segment
#   summary_<target>.env        totals, sourced by the workflow's evaluate step
#   run_<target>.w<W>.s<N>.log  each segment's libFuzzer output
set -u

TARGET="" BIN="" CORPUS="" SEEDS="" ART="" EV="" NEED=""
SEGMENT=1800 CORES=0 RSS_MB=1400 UNIT_TIMEOUT=300 MAX_WALL=0
while [ $# -gt 0 ]; do
  case "$1" in
    --target) TARGET=$2 ;; --bin) BIN=$2 ;; --corpus) CORPUS=$2 ;;
    --seeds) SEEDS=$2 ;; --artifacts) ART=$2 ;; --evidence) EV=$2 ;;
    --need-cpu) NEED=$2 ;; --segment) SEGMENT=$2 ;; --cores) CORES=$2 ;;
    --rss-mb) RSS_MB=$2 ;; --timeout) UNIT_TIMEOUT=$2 ;; --max-wall) MAX_WALL=$2 ;;
    *) echo "fuzz-segments: unknown argument '$1'" >&2; exit 2 ;;
  esac
  shift 2 || { echo "fuzz-segments: '$1' needs a value" >&2; exit 2; }
done
for v in TARGET BIN CORPUS ART EV NEED; do
  [ -n "${!v}" ] || { echo "fuzz-segments: --${v,,} is required" >&2; exit 2; }
done
for n in "$NEED" "$SEGMENT" "$RSS_MB" "$UNIT_TIMEOUT" "$MAX_WALL"; do
  case "$n" in ''|*[!0-9]*) echo "fuzz-segments: '$n' is not a whole number" >&2; exit 2 ;; esac
done
[ "$SEGMENT" -ge 1 ] || { echo "fuzz-segments: --segment must be at least 1" >&2; exit 2; }
[ -x "$BIN" ] || { echo "fuzz-segments: '$BIN' is not an executable" >&2; exit 2; }
[ -d "$CORPUS" ] || { echo "fuzz-segments: corpus '$CORPUS' is not a directory" >&2; exit 2; }
[ -z "$SEEDS" ] || [ -d "$SEEDS" ] || { echo "fuzz-segments: seeds '$SEEDS' is not a directory" >&2; exit 2; }
for tool in /usr/bin/time taskset flock; do
  command -v "$tool" >/dev/null || { echo "fuzz-segments: $tool is missing" >&2; exit 2; }
done
mkdir -p "$ART" "$EV" || exit 2
ART=${ART%/}

# cargo-fuzz sets this for the binaries it runs; the fuzzer is run directly here.
export ASAN_OPTIONS="${ASAN_OPTIONS:+$ASAN_OPTIONS:}detect_odr_violation=0"

TSV="$EV/segments_${TARGET}.tsv"
LOCK="$EV/.segments_${TARGET}.lock"
FAILED="$EV/.failed_${TARGET}"
rm -f "$FAILED"
: > "$LOCK"
printf 'worker\tsegment\tcore\texit\twall_s\tcpu_s\texecutions\tpeak_rss_kb\tartifacts\tverdict\n' > "$TSV"
T0=$(date +%s)

artifacts() { find "$ART" -type f 2>/dev/null | wc -l | tr -d ' '; }

# CPU seconds of all finished segments (fractions kept; the total is floored
# once, at the end, so rounding never adds CPU time that was not measured).
cpu_done() { awk -F'\t' 'NR>1{s+=$6} END{printf "%d", s}' "$TSV"; }

# A leftover artifact from before this run would be blamed on the first segment.
if [ "$(artifacts)" -ne 0 ]; then
  echo "fuzz-segments[$TARGET]: $ART already holds $(artifacts) file(s); refusing to start (move them away, they are evidence)." >&2
  echo "pre-existing artifacts" > "$FAILED"
fi

worker() {
  local w=$1 core=$2 n=0 log tfile rc wall cpu execs rss arts verdict remaining secs
  while :; do
    # Decide under the lock, so two workers never both start a segment the
    # requirement no longer needs.
    exec 9>>"$LOCK"; flock 9
    [ -e "$FAILED" ] && { flock -u 9; return; }
    remaining=$(( NEED - $(cpu_done) ))
    flock -u 9
    [ "$remaining" -le 0 ] && return
    if [ "$MAX_WALL" -gt 0 ] && [ $(( $(date +%s) - T0 )) -ge "$MAX_WALL" ]; then
      return
    fi
    # One process yields at most one CPU second per wall second, so a segment
    # of `remaining` seconds cannot overshoot by more than it helps.
    secs=$SEGMENT
    [ "$remaining" -lt "$secs" ] && secs=$remaining
    [ "$secs" -lt 60 ] && secs=60
    n=$(( n + 1 ))
    log="$EV/run_${TARGET}.w${w}.s${n}.log"
    tfile="$EV/.time_${TARGET}.w${w}"
    # shellcheck disable=SC2086  # SEEDS is one optional directory argument
    taskset -c "$core" /usr/bin/time -f '%e %U %S %M' -o "$tfile" \
      "$BIN" "$CORPUS" ${SEEDS:+"$SEEDS"} \
        -max_total_time="$secs" \
        -rss_limit_mb="$RSS_MB" \
        -timeout="$UNIT_TIMEOUT" \
        -artifact_prefix="$ART/" \
        -print_final_stats=1 \
      > "$log" 2>&1
    rc=$?
    # /usr/bin/time writes "Command exited with non-zero status N" (or
    # "terminated by signal") above the numbers: take the last line.
    read -r wall user sys rss < <(tail -n 1 "$tfile" 2>/dev/null) || true
    cpu=$(awk -v u="${user:-0}" -v s="${sys:-0}" 'BEGIN{printf "%.2f", u+s}')
    execs=$(awk '/^stat::number_of_executed_units:/{v=$NF} END{print v}' "$log")
    case "${execs:-}" in ''|*[!0-9]*) execs=0 ;; esac
    arts=$(artifacts)
    verdict=ok
    [ "$rc" -eq 0 ] || verdict="exit-$rc"
    [ "$arts" -eq 0 ] || verdict="${verdict/ok/artifact}"
    [ "$verdict" != ok ] || [ "$execs" -gt 0 ] || verdict="no-executions"
    exec 9>>"$LOCK"; flock 9
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
      "$w" "$n" "$core" "$rc" "${wall:-0}" "$cpu" "$execs" "${rss:-0}" "$arts" "$verdict" >> "$TSV"
    if [ "$verdict" != ok ]; then
      echo "worker $w segment $n: $verdict (log: $log)" >> "$FAILED"
      echo "fuzz-segments[$TARGET]: worker $w segment $n FAILED: $verdict — see $log; no further segment starts." >&2
    fi
    flock -u 9
    [ "$verdict" = ok ] || return
  done
}

IFS=, read -r -a CORE_LIST <<< "$CORES"
if [ ! -e "$FAILED" ]; then
  w=0
  for c in "${CORE_LIST[@]}"; do
    w=$(( w + 1 ))
    worker "$w" "$c" &
  done
  wait
fi

read -r SEGS BAD CPU EXECS RSS < <(awk -F'\t' '
  NR>1 { n++; if ($10 != "ok") bad++; cpu+=$6; ex+=$7; if ($8+0 > rss) rss=$8+0 }
  END  { printf "%d %d %d %d %d\n", n, bad, cpu, ex, rss }' "$TSV")
WALL=$(( $(date +%s) - T0 ))
ARTS=$(artifacts)
STATUS=ok
if [ -e "$FAILED" ]; then
  STATUS=failed
elif [ "$CPU" -lt "$NEED" ]; then
  STATUS=short      # --max-wall was reached first
fi
{
  echo "SEG_STATUS=$STATUS"
  echo "SEG_SEGMENTS=$SEGS"
  echo "SEG_FAILED_SEGMENTS=$BAD"
  echo "SEG_CPU_SECONDS=$CPU"
  echo "SEG_EXECUTIONS=$EXECS"
  echo "SEG_ARTIFACTS=$ARTS"
  echo "SEG_WORKERS=${#CORE_LIST[@]}"
  echo "SEG_WALL_SECONDS=$WALL"
  echo "SEG_PEAK_RSS_KB=$RSS"
} > "$EV/summary_${TARGET}.env"
echo "fuzz-segments[$TARGET]: status=$STATUS segments=$SEGS failed=$BAD cpu_seconds=$CPU (need $NEED) executions=$EXECS artifacts=$ARTS workers=${#CORE_LIST[@]} wall_seconds=$WALL peak_rss_kb=$RSS"
[ -e "$FAILED" ] && cat "$FAILED" >&2
[ "$STATUS" = ok ]
