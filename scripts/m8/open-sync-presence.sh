#!/usr/bin/env bash
#
# open-sync-presence.sh — §8.1 step 5, test K2 (PRIMARY for the syscalls,
# deterministic, FS-independent).
#
# The regression guard for "when `open` recovers an existing log it syncs EVERY
# retained segment and fsyncs the WAL directory before it reports `durable_lsn`"
# (§8.1 step 5; D1, D3), and — test L1 — for "it then fsyncs the directory's
# PARENT, as the last sync of `open`" (§8.4.1 rule 3; D1). It asserts the SYSCALL
# TRACE of an `open` that recovers and then does nothing else.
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
#        on EACH `.wal` in the directory; exactly ONE fsync of the directory;
#        exactly ONE fsync of dir's parent, and it is the LAST sync event (after
#        every `.wal` fdatasync and after the last fsync of the directory); every
#        sync returns 0 and precedes exit.
#   3. REOPEN, empty active segment — a full first segment plus a second segment
#        that holds a valid header and no record (what a crash in `roll` leaves),
#        opened with total = 18: the same assertions. The empty active segment
#        must be synced too.
#   4. REOPEN, TORN TAIL — the three-segment log with its last record corrupted,
#        so recovery truncates and zeroes the active segment's tail (§8.2.1):
#        the sync is UNCONDITIONAL — one fdatasync on each sealed segment, exactly
#        two on the active segment (the zeroing's own and step 5's), one fsync of
#        the directory, and pwrite64 on the active segment ONLY.
#   5. REOPEN, DISCARD — the three-segment log plus a zero-length highest `.wal`
#        (a crashed segment create, §8.4): the file is unlinked and what was a
#        sealed segment becomes the active one. One fdatasync on each remaining
#        segment, no pwrite64, and exactly TWO fsyncs of the directory (the
#        discard's and step 5's). The parent fsync follows BOTH.
#   Cases 2–5 all assert the parent fsync the same way (exactly one, last).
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
# Ask cargo where it put the binary: with CARGO_TARGET_DIR set (or a configured
# target-dir) "$REPO_ROOT/target" is missing or holds a stale build.
TARGET_DIR="$(cd "$REPO_ROOT" && cargo metadata --format-version 1 --no-deps \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')"
[ -x "$TARGET_DIR/debug/power_pull_workload" ] || die "built binary not found at $TARGET_DIR/debug/power_pull_workload"
cp "$TARGET_DIR/debug/power_pull_workload" "$BIN"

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
elif case in ("reopen", "reopen-empty-active", "reopen-torn", "reopen-discard"):
    want_segments = 2 if case == "reopen-empty-active" else 3
    if len(on_disk) != want_segments:
        fail(f"fixture broken: expected {want_segments} segments on disk after the "
             f"run, got {short(on_disk)}")
    if creates:
        fail(f"a .wal file was created ({short(creates)}) — not a pure reopen")
    active = on_disk[-1]
    if case == "reopen-discard":
        # The zero-length highest file is opened, then unlinked (§8.4).
        gone = opened - set(on_disk)
        if len(gone) != 1 or not set(on_disk) <= opened:
            fail(f"expected the open to open the three segments plus the one "
                 f"discarded file: opened {short(opened)}, on disk {short(on_disk)}")
    elif opened != set(on_disk):
        fail(f"the open did not open exactly the segments on disk: opened "
             f"{short(opened)}, on disk {short(on_disk)}")
    if case == "reopen-torn":
        # Anti-vacuity: recovery really zeroed a torn tail, on the active segment.
        if active not in wal_pwrites:
            fail("no pwrite64 on the active segment — the fixture did not produce a "
                 "torn tail, so this case proves nothing about a torn-tail open")
        sealed_writes = [p for p in wal_pwrites if p != active]
        if sealed_writes:
            fail(f"pwrite64 on a SEALED segment ({short(sealed_writes)}): only the "
                 f"active segment may be written, and only to zero its torn tail (D12)")
    elif wal_pwrites:
        fail(f"pwrite64 on a .wal during a clean reopen ({short(wal_pwrites)}): "
             f"recovering a clean log must not write (D7, D12)")
    if other_wal_sync:
        fail(f"unexpected fsync (not fdatasync) on a segment: {other_wal_sync}")
    counts = {os.path.basename(s): wal_fdatasync.get(s, 0) for s in on_disk}
    for seg in on_disk:
        n = wal_fdatasync.get(seg, 0)
        want = 2 if (case == "reopen-torn" and seg == active) else 1
        if n != want:
            role = "the ACTIVE segment" if seg == active else "a SEALED segment"
            note = ""
            if case == "reopen-empty-active" and seg == active:
                note = " (which holds no record)"
            elif case == "reopen-torn" and seg == active:
                note = " (the torn-tail zeroing's sync plus the unconditional sync of step 5)"
            elif case == "reopen-torn":
                note = " (the sync is unconditional: a torn tail on the active segment does not excuse it)"
            elif case == "reopen-discard" and seg == active:
                note = " (sealed until the incomplete highest file was discarded)"
            fail(f"expected exactly {want} fdatasync on {os.path.basename(seg)} — {role}"
                 f"{note} — before open returns, got {n}; per-segment counts: {counts}")
    want_dir = 2 if case == "reopen-discard" else 1
    if dir_fsyncs != want_dir:
        what = ("the discard's and step 5's" if case == "reopen-discard"
                else "when open recovers an existing log")
        fail(f"expected exactly {want_dir} fsync of the WAL directory ({what}), "
             f"got {dir_fsyncs}")
    if parent_fsyncs != 1:
        fail(f"expected exactly 1 fsync of dir's PARENT when open recovers an "
             f"existing log (§8.4.1 rule 3), got {parent_fsyncs}")
    # These cases append nothing, so the parent fsync must be the LAST sync of
    # the run: after every .wal fdatasync and after the last fsync of dir.
    last_i, last_k, last_p, _ = syncs[-1]
    if not (last_k == "fsync" and last_p == parent):
        at = next(i for i, k, p, _ in syncs if k == "fsync" and p == parent)
        later = [f"{k} {os.path.basename(p)}" for i, k, p, _ in syncs if i > at]
        fail(f"the fsync of dir's PARENT is not the last sync of open: it must come "
             f"after every .wal fdatasync and after the last fsync of dir (§8.1 "
             f"step 5 first, then §8.4.1 rule 3); sync calls issued after it: {later}")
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

log "case 4 REOPEN, TORN TAIL: the three-segment log with its last record corrupted"
# Segment 37 holds records 37..45 (nine of them); record 45 starts at
# 64 + 8*224 = 1856. Overwrite 8 payload bytes of it: its CRC fails, nothing valid
# follows, so recovery truncates at 1856 and zeroes [1856, EOF) (§8.2.1). The
# open then reports 44, so total = 44 appends nothing.
TORN="$ROOT/torn/wal"
mkdir -p "$TORN"
SEG37="$(printf '%020d.wal' 37)"
[ -f "$MULTI/$SEG37" ] || die "fixture broken: $SEG37 missing from the case-2 log"
cp "$MULTI/$SEG1" "$MULTI/$SEG19" "$MULTI/$SEG37" "$TORN/"
printf '\377\377\377\377\377\377\377\377' | dd of="$TORN/$SEG37" bs=1 seek=1900 conv=notrunc status=none
trace_run reopen_torn "$TORN" 44 9
check reopen-torn "$WORK/trace_reopen_torn.txt" "$TORN" || fail=1

log "case 5 REOPEN, DISCARD: the three-segment log plus a zero-length highest .wal"
DISCARD="$ROOT/discard/wal"
mkdir -p "$DISCARD"
cp "$MULTI/$SEG1" "$MULTI/$SEG19" "$MULTI/$SEG37" "$DISCARD/"
: > "$DISCARD/$(printf '%020d.wal' 46)"
trace_run reopen_discard "$DISCARD" 45 9
check reopen-discard "$WORK/trace_reopen_discard.txt" "$DISCARD" || fail=1

[ "$fail" -eq 0 ] || die "§8.1 step 5 K2 (open syncs the recovered log) FAILED — see the case output above."

log "PASS: a recovering open syncs every retained segment and the directory, then fsyncs the directory's parent as its last sync — clean, empty-active, torn-tail and after a discard alike — and a cold start's syncs are unchanged."
