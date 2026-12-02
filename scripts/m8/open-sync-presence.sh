#!/usr/bin/env bash
#
# open-sync-presence.sh — §8.1 step 5, test K2 (PRIMARY for the syscalls,
# deterministic, FS-independent).
#
# The regression guard for "when `open` recovers an existing log it syncs EVERY
# retained segment and fsyncs the WAL directory before it reports `durable_lsn`"
# (§8.1 step 5; D1, D3). It asserts the SYSCALL TRACE of an `open` that recovers
# and then does nothing else.
#
# SCOPE / BOUNDARY: this proves the syncs are ISSUED, once per segment and once
# on the directory. The data half has a behavioural power-loss test too (K1,
# tests/lazyfs_recovered_tail.rs, on LazyFS). The DIRECTORY fsync has none:
# LazyFS does not model metadata loss, so this trace is the only test of it —
# "not claimed" behaviourally, as for §8.4.1.
#
# Method: `power_pull_workload` with 4096-byte segments and 200-byte payloads (a
# framed record is 224 bytes; 18 fill a segment exactly), traced with
# `strace -y` (fd→path annotation):
#   1. COLD (control) — pre-existing empty dir, 6 records in one commit:
#        the syncs are what a cold start has always issued — 2 fdatasyncs of the
#        one segment (create + the commit), 1 fsync of dir, 1 fsync of dir's
#        parent. The rule adds nothing to a cold start.
#   2. REOPEN, three segments — a log of 45 records (18 + 18 + 9) opened with
#        total = 45, so the workload opens, appends nothing and exits:
#        no segment is created; no pwrite64 on any `.wal`; exactly ONE fdatasync
#        on EACH `.wal` in the directory; exactly ONE fsync of the directory; no
#        fsync of dir's parent; every sync returns 0 and precedes exit.
#   3. REOPEN, empty active segment — a full first segment plus a second segment
#        that holds a valid header and no record (what a crash in `roll` leaves),
#        opened with total = 18: the same assertions. The empty active segment
#        must be synced too.
#
# Needs only strace + python3 — no privileges, no specific filesystem — so it runs
# per-PR (.github/workflows/ci.yml). A missing strace is a FAILURE, never a skip.
# Exit 0 = PASS, non-zero = FAIL.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

log() { printf '\033[1;34m[m8/open-sync-presence]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[m8/open-sync-presence] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

command -v strace >/dev/null 2>&1 || die "strace not installed (apt-get install -y strace) — this gate FAILS without it, it does not skip"
command -v python3 >/dev/null 2>&1 || die "python3 not installed — needed to check the syscall trace"

log "building power_pull_workload (shipping configuration)…"
( cd "$REPO_ROOT" && cargo build --quiet --bin power_pull_workload )
BIN="$WORK/workload"
cp "$REPO_ROOT/target/debug/power_pull_workload" "$BIN"

ROOT="$(realpath "$WORK")/root"
mkdir -p "$ROOT"

export WAL_SEGMENT_SIZE=4096 WAL_MAX_RECORD_SIZE=256
PAYLOAD=200   # frames to 224 bytes; 18 records fill a 4096-byte segment exactly

# run <dir> <total> <batch>: an untraced workload run (used to populate a log).
run() {
  "$BIN" "$1" stdout "$2" "$3" "$PAYLOAD" >/dev/null 2>&1 \
    || die "populating $1 failed (workload exited non-zero)"
}

# trace_run <tag> <dir> <total> <batch>: one traced workload run, into
# $WORK/trace_<tag>.txt.
trace_run() {
  local tag="$1" dir="$2" total="$3" batch="$4"
  strace -y -f -e trace=openat,fsync,fdatasync,pwrite64,exit_group -o "$WORK/trace_${tag}.txt" \
    "$BIN" "$dir" stdout "$total" "$batch" "$PAYLOAD" >/dev/null 2>&1 \
    || die "${tag}: the traced workload exited non-zero (see $WORK/trace_${tag}.txt)"
}

# check <case> <trace> <dir>: parse the trace into ordered events and assert.
check() {
  python3 - "$1" "$2" "$3" <<'PY'
import os, re, sys

case, trace, wal_dir = sys.argv[1], sys.argv[2], sys.argv[3]
parent = os.path.dirname(wal_dir)

# Sync calls are matched whatever they return, so a failing one is seen too.
FSYNC = re.compile(r'\bfsync\(\d+<([^>]+)>\)\s+= (-?\d+)')
FDATA = re.compile(r'\bfdatasync\(\d+<([^>]+)>\)\s+= (-?\d+)')
PWRITE = re.compile(r'\bpwrite64\(\d+<([^>]+)>')
WALCREATE = re.compile(r'\bopenat\([^"]*"([^"]+\.wal)", [^)]*O_CREAT[^)]*\)\s+= \d+')
WALOPEN = re.compile(r'\bopenat\([^"]*"([^"]+\.wal)", [^)]*\)\s+= \d+')
EXIT = re.compile(r'\bexit_group\(')

events = []  # (kind, path, rc) in trace order
for line in open(trace, encoding="utf-8", errors="replace"):
    line = line.rstrip("\n")
    if EXIT.search(line):
        events.append(("exit", "", 0))
        continue
    for kind, rx in (("fsync", FSYNC), ("fdatasync", FDATA), ("pwrite", PWRITE),
                     ("walcreate", WALCREATE), ("walopen", WALOPEN)):
        m = rx.search(line)
        if m:
            rc = int(m.group(2)) if kind in ("fsync", "fdatasync") else 0
            events.append((kind, os.path.normpath(m.group(1)), rc))
            break

def fail(msg):
    print(f"FAIL [{case}]: {msg}", file=sys.stderr)
    print(f"  dir    = {wal_dir}\n  parent = {parent}", file=sys.stderr)
    print("  ordered events:", file=sys.stderr)
    for i, (k, p, rc) in enumerate(events):
        print(f"    {i:3d} {k:9s} {p} = {rc}", file=sys.stderr)
    sys.exit(1)

def in_dir(p):
    return os.path.dirname(p) == wal_dir

def short(paths):
    return sorted(os.path.basename(p) for p in paths)

on_disk = sorted(os.path.join(wal_dir, n) for n in os.listdir(wal_dir) if n.endswith(".wal"))
exits = [i for i, e in enumerate(events) if e[0] == "exit"]
if len(exits) != 1:
    fail(f"expected exactly one exit_group in the trace, got {len(exits)} — trace broken")
syncs = [(i, k, p, rc) for i, (k, p, rc) in enumerate(events) if k in ("fsync", "fdatasync")]
bad = [(k, p, rc) for _, k, p, rc in syncs if rc != 0]
if bad:
    fail(f"a sync call did not return 0: {bad}")
if any(i > exits[0] for i, *_ in syncs):
    fail("a sync call follows exit_group")

creates = [p for k, p, _ in events if k == "walcreate" and in_dir(p)]
opened = {p for k, p, _ in events if k == "walopen" and in_dir(p)}
wal_fdatasync = {}
for k, p, _ in events:
    if k == "fdatasync" and in_dir(p) and p.endswith(".wal"):
        wal_fdatasync[p] = wal_fdatasync.get(p, 0) + 1
other_wal_sync = [(k, p) for k, p, _ in events
                  if p.endswith(".wal") and in_dir(p) and k == "fsync"]
dir_fsyncs = sum(1 for k, p, _ in events if k == "fsync" and p == wal_dir)
parent_fsyncs = sum(1 for k, p, _ in events if k == "fsync" and p == parent)
wal_pwrites = [p for k, p, _ in events if k == "pwrite" and p.endswith(".wal")]

if case == "cold":
    # Control: what a cold start issued before the rule, pinned exactly.
    if len(creates) != 1 or len(on_disk) != 1:
        fail(f"expected a cold start creating exactly one segment, got creates="
             f"{short(creates)} on disk={short(on_disk)}")
    seg = on_disk[0]
    if not any(p == seg for p in wal_pwrites):
        fail("no pwrite64 on the segment — the pwrite trace is broken, so the "
             "reopen cases' 'no pwrite64' check would be meaningless")
    got = (wal_fdatasync.get(seg, 0), dir_fsyncs, parent_fsyncs)
    if got != (2, 1, 1):
        fail(f"a cold start's syncs changed: (fdatasync of the segment, fsync of "
             f"dir, fsync of dir's parent) = {got}, expected (2, 1, 1) — create + "
             f"one commit, the cold-start dir fsync, the §8.4.1 parent fsync")
elif case in ("reopen", "reopen-empty-active"):
    want_segments = 3 if case == "reopen" else 2
    if len(on_disk) != want_segments:
        fail(f"fixture broken: expected {want_segments} segments on disk, got {short(on_disk)}")
    if creates:
        fail(f"a .wal file was created ({short(creates)}) — not a pure reopen")
    if opened != set(on_disk):
        fail(f"the open did not open exactly the segments on disk: opened "
             f"{short(opened)}, on disk {short(on_disk)}")
    if wal_pwrites:
        fail(f"pwrite64 on a .wal during a clean reopen ({short(wal_pwrites)}): "
             f"recovering a clean log must not write (D7, D12)")
    if other_wal_sync:
        fail(f"unexpected fsync (not fdatasync) on a segment: {other_wal_sync}")
    for seg in on_disk:
        n = wal_fdatasync.get(seg, 0)
        if n != 1:
            role = "the ACTIVE segment" if seg == on_disk[-1] else "a SEALED segment"
            empty = " (which holds no record)" if (case == "reopen-empty-active" and seg == on_disk[-1]) else ""
            fail(f"expected exactly 1 fdatasync on {os.path.basename(seg)} — {role}"
                 f"{empty} — before open returns, got {n}; per-segment counts: "
                 f"{ {os.path.basename(s): wal_fdatasync.get(s, 0) for s in on_disk} }")
    if dir_fsyncs != 1:
        fail(f"expected exactly 1 fsync of the WAL directory when open recovers "
             f"an existing log, got {dir_fsyncs}")
    if parent_fsyncs:
        fail(f"a reopen issued {parent_fsyncs} fsync(s) of dir's PARENT; §8.4.1 rule 3 says none")
else:
    fail(f"unknown case {case}")

print(f"ok [{case}]: segments={len(on_disk)} fdatasync(.wal)={sorted(wal_fdatasync.values())} "
      f"fsync(dir)={dir_fsyncs} fsync(parent)={parent_fsyncs} pwrite64(.wal)={len(wal_pwrites)}",
      file=sys.stderr)
PY
}

fail=0

log "case 1 COLD (control): pre-existing empty dir, one commit of 6"
COLD="$ROOT/cold/wal"
mkdir -p "$COLD"
trace_run cold "$COLD" 6 6
check cold "$WORK/trace_cold.txt" "$COLD" || fail=1

log "case 2 REOPEN: a three-segment log (18 + 18 + 9 records) opened, nothing appended"
MULTI="$ROOT/multi/wal"
mkdir -p "$MULTI"
run "$MULTI" 45 9
trace_run reopen "$MULTI" 45 9
check reopen "$WORK/trace_reopen.txt" "$MULTI" || fail=1

log "case 3 REOPEN, EMPTY ACTIVE: a full segment plus a header-only second segment"
# Built from case 2's files: segment 1 as is, and segment 19 with everything
# after its 64-byte header zeroed — a valid, empty active segment, which is what
# a crash in `roll` after `segment::create` leaves behind.
EMPTY="$ROOT/empty/wal"
mkdir -p "$EMPTY"
SEG1="$(printf '%020d.wal' 1)"
SEG19="$(printf '%020d.wal' 19)"
if [ ! -f "$MULTI/$SEG1" ] || [ ! -f "$MULTI/$SEG19" ]; then
  die "fixture broken: $SEG1 / $SEG19 missing from the case-2 log"
fi
cp "$MULTI/$SEG1" "$EMPTY/$SEG1"
head -c 64 "$MULTI/$SEG19" > "$EMPTY/$SEG19"
truncate -s 4096 "$EMPTY/$SEG19"
trace_run reopen_empty "$EMPTY" 18 9
check reopen-empty-active "$WORK/trace_reopen_empty.txt" "$EMPTY" || fail=1

[ "$fail" -eq 0 ] || die "§8.1 step 5 K2 (open syncs the recovered log) FAILED — see the case output above."

log "PASS: a recovering open syncs every retained segment once and the directory once, writes nothing, and a cold start's syncs are unchanged."
