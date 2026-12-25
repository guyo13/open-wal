#!/usr/bin/env bash
#
# open-sync-presence.sh — §8.1 step 5, test K2 (PRIMARY for the syscalls,
# deterministic, FS-independent).
#
# The regression guard for "when `open` recovers an existing log it syncs EVERY
# retained segment and fsyncs the WAL directory before it reports `durable_lsn`"
# (§8.1 step 5; D1, D3), and — test L1 — for "it then fsyncs the directory's
# PARENT, as the last sync of `open`" (§8.4.1 rule 3; D1), and — test N4 — for
# "it zeroes the ACTIVE segment from the end of records to the end of the
# segment, unconditionally, before that segment's one sync" (§8.2.1; D10). It
# asserts the SYSCALL TRACE of an `open` that recovers and then does nothing else.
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
#        parent. The rule adds nothing to a cold start: its pwrite64 calls on
#        the segment are exactly the header and the one commit (plus the
#        whole-file zero fill where the file system has no fallocate).
#   2. REOPEN, three segments — a log of 45 records (18 + 18 + 9) opened with
#        total = 45, so the workload opens, appends nothing and exits:
#        no segment is created; no pwrite64 on any SEALED `.wal`; on the ACTIVE
#        segment, whose tail is already zero, pwrite64 calls that cover exactly
#        [X, segment_size) (X = the end of records; contiguous, the first at X,
#        the last ending at segment_size) — the zeroing is unconditional (N4);
#        exactly ONE fdatasync on EACH `.wal` in the directory, the active
#        segment's coming AFTER its last pwrite64; exactly ONE fsync of the directory;
#        exactly ONE fsync of dir's parent, and it is the LAST sync event (after
#        every `.wal` fdatasync and after the last fsync of the directory); every
#        sync returns 0 and precedes exit.
#   3. REOPEN, empty active segment — a full first segment plus a second segment
#        that holds a valid header and no record (what a crash in `roll` leaves),
#        opened with total = 18: the same assertions (X = 64). The empty active
#        segment must be zeroed and synced too.
#   4. REOPEN, TORN TAIL — the three-segment log with its last record corrupted,
#        so recovery truncates and zeroes the active segment's tail (§8.2.1):
#        the sync is UNCONDITIONAL — one fdatasync on each sealed segment, exactly
#        ONE on the active segment (step 5's: recovery writes the zeros and does
#        not sync them itself), after the zeroing's last pwrite64; one fsync of
#        the directory; pwrite64 on the active segment ONLY, from the truncation
#        point X = 1856 to segment_size.
#   5. REOPEN, DISCARD — the three-segment log plus a zero-length highest `.wal`
#        (a crashed segment create, §8.4): the file is RENAMED to the same name
#        plus `.discarded` — exactly one rename, never an unlink (audit F10) —
#        and that rename comes before the first fsync of the directory. What was
#        a sealed segment becomes the active one and is zeroed like any active
#        segment. One fdatasync on each remaining segment, and exactly TWO fsyncs
#        of the directory (the discard's and step 5's). The parent fsync follows
#        BOTH.
#   Every case asserts that no `.wal` is unlinked; every case but 5 asserts
#   that nothing in the directory is renamed or unlinked at all.
#   6. REOPEN, SEALED SLACK — cases 2–5 use sealed segments that are exactly
#        full, where a zeroing of `[X, segment_size)` would be empty and so could
#        not be seen. Here the payload is 180 bytes (a 200-byte frame; 20 fill a
#        segment and leave 32 zero bytes, a clean end INSIDE each sealed segment),
#        50 records (20 + 20 + 10): the same assertions as case 2 — in
#        particular NO pwrite64 on a sealed segment (D12).
#   Cases 2–6 all assert the parent fsync the same way (exactly one, last).
#   No case creates a directory (every directory pre-exists; the mkdir that
#   §8.4.1's creation walk issues on an existing directory fails with EEXIST
#   and is not counted).
#
# Kickoff Q1-7 (spec §8.1 steps 2–6, `OpenOptions::acknowledged_floor`): `open`
# decides first and writes second, so an `open` the floor refuses has written
# NOTHING. The workload passes `WAL_ACK_FLOOR` to `open` and exits 9 when the
# open is refused.
#   7. FLOOR REFUSED, CLEAN / TORN / DISCARD — the states of cases 2, 4 and 5
#        (fresh copies), opened with a floor one above the LSN the log ends at:
#        the process issues NO pwrite64, fdatasync, fsync, rename or unlink at
#        all and no mkdir that succeeds (the EEXIST probe of the existing
#        directory is the base's and creates nothing), it did open every segment (the read phase ran), and the
#        segment files are byte-identical afterwards. The clean case is the one
#        that sees a zero write issued before the floor check (the tail is
#        already zero, so no byte comparison can).
#   8. FLOOR REFUSED, MISSING DIR — a directory that does not exist, floor 1:
#        the same, and no openat with O_CREAT; the directory still does not
#        exist.
#   9. FLOOR PASS, CLEAN / TORN / DISCARD — the same three states opened with
#        the floor AT the LSN the log ends at: every assertion of case 2 / 4 / 5
#        holds, and the ordered sequence of write-class calls (pwrite64 with
#        offset and length, fdatasync, fsync, rename, unlink, mkdir, segment
#        creation) is IDENTICAL to the no-floor trace of that state.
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
TRACE_SET=openat,fsync,fdatasync,pwrite64,rename,renameat,renameat2,unlink,unlinkat,mkdir,mkdirat,exit_group
PAYLOAD=200   # frames to 224 bytes; 18 records fill a 4096-byte segment exactly

# run <dir> <total> <batch>: an untraced workload run (used to populate a log).
run() {
  "$BIN" "$1" stdout "$2" "$3" "${4:-$PAYLOAD}" >/dev/null 2>&1 \
    || die "populating $1 failed (workload exited non-zero)"
}

# trace_run <tag> <dir> <total> <batch> [payload]: one traced workload run, into
# $WORK/trace_<tag>.txt.
trace_run() {
  local tag="$1" dir="$2" total="$3" batch="$4" payload="${5:-$PAYLOAD}"
  strace -y -f -e trace="$TRACE_SET" -o "$WORK/trace_${tag}.txt" \
    "$BIN" "$dir" stdout "$total" "$batch" "$payload" >/dev/null 2>&1 \
    || die "${tag}: the traced workload exited non-zero (see $WORK/trace_${tag}.txt)"
}

# trace_refused <tag> <dir> <floor>: one traced workload run whose `open` must be
# refused by the acknowledged floor (the workload then exits 9), into
# $WORK/trace_<tag>.txt.
trace_refused() {
  local tag="$1" dir="$2" floor="$3" rc=0
  WAL_ACK_FLOOR="$floor" strace -y -f -e trace="$TRACE_SET" -o "$WORK/trace_${tag}.txt" \
    "$BIN" "$dir" stdout 1000 9 "$PAYLOAD" >/dev/null 2>"$WORK/stderr_${tag}.txt" || rc=$?
  if [ "$rc" -ne 9 ]; then
    cat "$WORK/stderr_${tag}.txt" >&2
    die "${tag}: expected the open to be refused by the floor (workload exit 9), got exit $rc"
  fi
}

# segments_digest <dir>: names and SHA-256 of every entry but LOCK (a refused
# open may create LOCK, nothing else).
segments_digest() {
  ( cd "$1" && find . -mindepth 1 ! -name LOCK -print0 | sort -z | xargs -0 -r sha256sum )
}

# check_refused <case> <trace> <dir>: a refused open issued no write-class call.
check_refused() {
  python3 - "$1" "$2" "$3" <<'PY'
import os, re, sys

case, trace, wal_dir = sys.argv[1], sys.argv[2], sys.argv[3]
lines = [l.rstrip("\n") for l in open(trace, encoding="utf-8", errors="replace")]

def fail(msg):
    print(f"FAIL [{case}]: {msg}", file=sys.stderr)
    print("  trace:", file=sys.stderr)
    for l in lines:
        if "ENOENT" in l and "openat" in l and wal_dir not in l:
            continue
        print(f"    {l}", file=sys.stderr)
    sys.exit(1)

if sum(1 for l in lines if re.search(r'\bexit_group\(9\)', l)) != 1:
    fail("expected exactly one exit_group(9) — the workload's refused-open exit")

# Every write-class call the trace selects, whatever its path and result.
WRITE_CLASS = re.compile(r'\b(pwrite64|fdatasync|fsync|rename|renameat|renameat2|'
                         r'unlink|unlinkat|mkdir|mkdirat)\(')
def creates_nothing(l):
    # §8.4.1's creation walk probes an existing directory with a mkdir that
    # fails with EEXIST. It creates nothing; any other mkdir result counts.
    return re.search(r'\bmkdir(?:at)?\(', l) and re.search(r'= -1 EEXIST\b', l)
issued = [l for l in lines if WRITE_CLASS.search(l) and not creates_nothing(l)]
if issued:
    names = sorted({WRITE_CLASS.search(l).group(1) for l in issued})
    fail(f"a refused open issued write-class calls ({names}): with a floor, open "
         f"must compare first and write nothing — no zero write, no sync, no "
         f"rename, no mkdir (§8.1 steps 4–6); the calls: {issued}")

creates = [l for l in lines if re.search(r'\bopenat\(', l) and "O_CREAT" in l]
if case == "floor-refused-missing-dir":
    if creates:
        fail(f"openat with O_CREAT for a missing directory under an unsatisfiable "
             f"floor: nothing may be created (§8.1 step 2); the calls: {creates}")
    if os.path.lexists(wal_dir):
        fail("the WAL directory exists after the refused open")
else:
    # The one thing a refused open may create is LOCK, in an existing directory.
    not_lock = [l for l in creates if f'"{wal_dir}/LOCK"' not in l]
    if not_lock:
        fail(f"a refused open created something other than LOCK: {not_lock}")
    # Anti-vacuity: the read phase ran — every segment file was opened.
    on_disk = sorted(n for n in os.listdir(wal_dir) if n.endswith(".wal"))
    if not on_disk:
        fail("fixture broken: no .wal file in the directory")
    for n in on_disk:
        if not any(re.search(r'\bopenat\(', l) and f'"{wal_dir}/{n}"' in l for l in lines):
            fail(f"the refused open never opened {n}: the floor check must come "
                 f"after the whole read phase")
    if any(n.endswith(".discarded") for n in os.listdir(wal_dir)):
        fail("a .discarded file is in the directory after a refused open")

print(f"ok [{case}]: no pwrite64 / fdatasync / fsync / rename / unlink, nothing created by mkdir",
      file=sys.stderr)
PY
}

# same_writes <case> <trace A> <dir A> <trace B> <dir B>: the ordered sequence of
# write-class calls of the two traces is identical (paths taken relative to each
# run's WAL directory).
same_writes() {
  python3 - "$1" "$2" "$3" "$4" "$5" <<'PY'
import os, re, sys

case = sys.argv[1]
QUOTED = re.compile(r'"([^"]*)"')

def sequence(trace, wal_dir):
    parent = os.path.dirname(wal_dir)
    def rel(p):
        p = os.path.normpath(p)
        if p == wal_dir:
            return "<dir>"
        if p == parent:
            return "<parent>"
        if os.path.dirname(p) == wal_dir:
            return os.path.basename(p)
        return p
    out = []
    for line in open(trace, encoding="utf-8", errors="replace"):
        m = re.search(r'\b(fsync|fdatasync)\(\d+<([^>]+)>\)\s+= (-?\d+)', line)
        if m:
            out.append((m.group(1), rel(m.group(2)), int(m.group(3))))
            continue
        m = re.search(r'\bpwrite64\(\d+<([^>]+)>, .*, (\d+), (\d+)\)\s+= (-?\d+)', line)
        if m:
            out.append(("pwrite64", rel(m.group(1)), int(m.group(3)), int(m.group(2)), int(m.group(4))))
            continue
        m = re.search(r'\b(rename|renameat|renameat2|unlink|unlinkat|mkdir|mkdirat)\(.*\)\s+= (-?\d+)', line)
        if m:
            out.append((m.group(1), tuple(rel(q) for q in QUOTED.findall(line)), int(m.group(2))))
            continue
        m = re.search(r'\bopenat\([^"]*"([^"]+)", [^)]*O_CREAT[^)]*\)\s+= (-?\d+)', line)
        if m and not m.group(1).endswith("/LOCK"):
            out.append(("create", rel(m.group(1))))
    return out

a = sequence(sys.argv[2], sys.argv[3])
b = sequence(sys.argv[4], sys.argv[5])
if not a:
    print(f"FAIL [{case}]: no write-class call parsed from the no-floor trace — "
          f"the comparison would be vacuous", file=sys.stderr)
    sys.exit(1)
if a != b:
    print(f"FAIL [{case}]: an open whose floor is satisfied must issue the same "
          f"write-class calls, in the same order, as the open without a floor "
          f"(§8.1 step 6).\n  no floor:   {a}\n  with floor: {b}", file=sys.stderr)
    sys.exit(1)
print(f"ok [{case}]: {len(a)} write-class calls, identical with and without the floor",
      file=sys.stderr)
PY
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
# pwrite64(fd<path>, "…"..., LENGTH, OFFSET) = RETURNED
PWRITE = re.compile(r'\bpwrite64\(\d+<([^>]+)>, .*, (\d+), (\d+)\)\s+= (-?\d+)')
SEGMENT_SIZE = 4096
FRAMED = 224  # a 200-byte payload
WALCREATE = re.compile(r'\bopenat\([^"]*"([^"]+\.wal)", [^)]*O_CREAT[^)]*\)\s+= \d+')
WALOPEN = re.compile(r'\bopenat\([^"]*"([^"]+\.wal)", [^)]*\)\s+= \d+')
EXIT = re.compile(r'\bexit_group\(')
# rename("old", "new") / renameat(AT_FDCWD<…>, "old", AT_FDCWD<…>, "new") /
# renameat2(…, "old", …, "new", flags); unlink("path") / unlinkat(AT_FDCWD<…>, "path", flags).
RENAME = re.compile(r'\brename(?:at2?)?\(.*\)\s+= (-?\d+)')
UNLINK = re.compile(r'\bunlink(?:at)?\(.*\)\s+= (-?\d+)')
MKDIR = re.compile(r'\bmkdir(?:at)?\(.*\)\s+= (-?\d+)')
QUOTED = re.compile(r'"([^"]*)"')

mkdirs = []  # every mkdir / mkdirat that succeeded, whatever its path
events = []  # (kind, path, rc) in trace order
pw = {}      # event index of a pwrite -> (offset, length, returned)
renamed_to = {}  # event index of a rename -> the new path
for line in open(trace, encoding="utf-8", errors="replace"):
    line = line.rstrip("\n")
    if EXIT.search(line):
        events.append(("exit", "", 0))
        continue
    m = RENAME.search(line)
    if m:
        names = QUOTED.findall(line)
        if len(names) != 2:
            print(f"FAIL [{case}]: cannot parse the rename line: {line}", file=sys.stderr)
            sys.exit(1)
        renamed_to[len(events)] = os.path.normpath(names[1])
        events.append(("rename", os.path.normpath(names[0]), int(m.group(1))))
        continue
    m = MKDIR.search(line)
    if m:
        # `open` probes an existing directory with a mkdir that fails (EEXIST,
        # §8.4.1's creation walk); only a mkdir that CREATES something counts.
        if int(m.group(1)) == 0:
            mkdirs.append(line)
        continue
    m = UNLINK.search(line)
    if m:
        names = QUOTED.findall(line)
        if len(names) != 1:
            print(f"FAIL [{case}]: cannot parse the unlink line: {line}", file=sys.stderr)
            sys.exit(1)
        events.append(("unlink", os.path.normpath(names[0]), int(m.group(1))))
        continue
    for kind, rx in (("fsync", FSYNC), ("fdatasync", FDATA), ("pwrite", PWRITE),
                     ("walcreate", WALCREATE), ("walopen", WALOPEN)):
        m = rx.search(line)
        if m:
            rc = int(m.group(2)) if kind in ("fsync", "fdatasync") else 0
            if kind == "pwrite":
                pw[len(events)] = (int(m.group(3)), int(m.group(2)), int(m.group(4)))
            events.append((kind, os.path.normpath(m.group(1)), rc))
            break

def fail(msg):
    print(f"FAIL [{case}]: {msg}", file=sys.stderr)
    print(f"  dir    = {wal_dir}\n  parent = {parent}", file=sys.stderr)
    print("  ordered events:", file=sys.stderr)
    for i, (k, p, rc) in enumerate(events):
        extra = ""
        if i in pw:
            extra = f"  offset={pw[i][0]} length={pw[i][1]} returned={pw[i][2]}"
        if i in renamed_to:
            extra = f"  -> {renamed_to[i]}"
        print(f"    {i:3d} {k:9s} {p} = {rc}{extra}", file=sys.stderr)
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

# Every directory of every case pre-exists: `open` creates none.
if mkdirs:
    fail(f"unexpected mkdir: {mkdirs}")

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
if "pwrite64(" in open(trace, encoding="utf-8", errors="replace").read() and not pw:
    fail("pwrite64 lines are in the trace but none parsed — the PWRITE pattern is broken")

# Audit F10 (§8.4): nothing is ever unlinked by `open`, and only the discard of
# an incomplete highest file renames anything.
renames = [(i, p, renamed_to[i], rc) for i, (k, p, rc) in enumerate(events)
           if k == "rename" and (in_dir(p) or in_dir(renamed_to[i]))]
unlinks = [(i, p, rc) for i, (k, p, rc) in enumerate(events) if k == "unlink" and in_dir(p)]
wal_unlinks = [os.path.basename(p) for _, p, _ in unlinks if p.endswith(".wal")]
if wal_unlinks:
    fail(f"a .wal file was unlinked ({wal_unlinks}): open never unlinks a segment file — "
         f"an incomplete highest file is renamed to <name>.wal.discarded (§8.4)")
if case != "reopen-discard":
    if renames:
        fail(f"unexpected rename in the WAL directory: "
             f"{[(os.path.basename(a), os.path.basename(b)) for _, a, b, _ in renames]}")
    if unlinks:
        fail(f"unexpected unlink in the WAL directory: "
             f"{[os.path.basename(p) for _, p, _ in unlinks]}")

def writes_on(seg):
    """[(event index, offset, length, returned)] of the pwrite64 calls on seg."""
    return [(i, *pw[i]) for i, (k, p, _) in enumerate(events) if k == "pwrite" and p == seg]

if case == "cold":
    # Control: what a cold start issued before the rule, pinned exactly.
    if len(creates) != 1 or len(on_disk) != 1:
        fail(f"expected a cold start creating exactly one segment, got creates="
             f"{short(creates)} on disk={short(on_disk)}")
    seg = on_disk[0]
    if not any(p == seg for p in wal_pwrites):
        fail("no pwrite64 on the segment — the pwrite trace is broken, so the "
             "reopen cases' pwrite64 checks would be meaningless")
    # N4: a cold start writes the header and the commit, nothing else. (Where
    # the file system has no fallocate, segment creation zero-fills the whole
    # file first, §5.4.) In particular it does not zero the tail again.
    got_w = [(off, ln) for _, off, ln, _ in writes_on(seg)]
    header_and_commit = [(0, 64), (64, 6 * FRAMED)]
    if got_w not in (header_and_commit, [(0, SEGMENT_SIZE)] + header_and_commit):
        fail(f"a cold start's pwrite64 calls on the segment changed: (offset, length) "
             f"= {got_w}, expected {header_and_commit} (the header and the one "
             f"commit; a cold start does not zero the tail of the segment it just "
             f"created)")
    got = (wal_fdatasync.get(seg, 0), dir_fsyncs, parent_fsyncs)
    if got != (2, 1, 1):
        fail(f"a cold start's syncs changed: (fdatasync of the segment, fsync of "
             f"dir, fsync of dir's parent) = {got}, expected (2, 1, 1) — create + "
             f"one commit, the cold-start dir fsync, the §8.4.1 parent fsync")
elif case in ("reopen", "reopen-empty-active", "reopen-torn", "reopen-discard",
              "reopen-sealed-slack"):
    want_segments = 2 if case == "reopen-empty-active" else 3
    if len(on_disk) != want_segments:
        fail(f"fixture broken: expected {want_segments} segments on disk after the "
             f"run, got {short(on_disk)}")
    if creates:
        fail(f"a .wal file was created ({short(creates)}) — not a pure reopen")
    active = on_disk[-1]
    if case == "reopen-discard":
        # The zero-length highest file is opened, then renamed aside (§8.4).
        gone = opened - set(on_disk)
        if len(gone) != 1 or not set(on_disk) <= opened:
            fail(f"expected the open to open the three segments plus the one "
                 f"discarded file: opened {short(opened)}, on disk {short(on_disk)}")
        highest = max(opened)
        if highest not in gone:
            fail(f"fixture broken: the file that disappeared ({short(gone)}) is not the "
                 f"highest-base one ({os.path.basename(highest)})")
        if unlinks:
            fail(f"unlink in the WAL directory ({[os.path.basename(p) for _, p, _ in unlinks]}): "
                 f"the incomplete highest file must be renamed aside, never unlinked (§8.4)")
        want_rename = (highest, highest + ".discarded")
        got_renames = [(a, b) for _, a, b, _ in renames]
        if got_renames != [want_rename]:
            fail(f"expected exactly one rename, of the highest .wal to the same name plus "
                 f".discarded ({os.path.basename(want_rename[0])} -> "
                 f"{os.path.basename(want_rename[1])}), got "
                 f"{[(os.path.basename(a), os.path.basename(b)) for a, b in got_renames]}")
        if renames[0][3] != 0:
            fail(f"the rename returned {renames[0][3]}")
        if not os.path.isfile(want_rename[1]):
            fail(f"{os.path.basename(want_rename[1])} is not in the directory after the run")
        dir_fsync_at = [i for i, (k, p, _) in enumerate(events) if k == "fsync" and p == wal_dir]
        if not dir_fsync_at or renames[0][0] > dir_fsync_at[0]:
            fail("the rename of the incomplete highest file must come BEFORE the first fsync "
                 "of the WAL directory: that fsync is what makes the rename durable (§8.4)")
    elif opened != set(on_disk):
        fail(f"the open did not open exactly the segments on disk: opened "
             f"{short(opened)}, on disk {short(on_disk)}")
    # D12: a sealed segment is never written, whatever the active segment needs.
    sealed_writes = [p for p in wal_pwrites if p != active]
    if sealed_writes:
        fail(f"pwrite64 on a SEALED segment ({short(sealed_writes)}): only the "
             f"active segment may be written, and only to zero its tail (D12)")
    # N4 (§8.2.1, D10): every recovering open zeroes the active segment from the
    # end of records X to the end of the segment — also when the tail is already
    # zero — and syncs it once, afterwards.
    #   reopen / reopen-discard: segment 37 holds 9 records      => X = 64 + 9*224
    #   reopen-empty-active:     header only                     => X = 64
    #   reopen-torn:             record 45 (the 9th) is invalid  => X = 64 + 8*224
    #   reopen-sealed-slack:     segment 41 holds 10 200-byte frames => X = 64 + 10*200
    want_x = {"reopen": 64 + 9 * FRAMED, "reopen-discard": 64 + 9 * FRAMED,
              "reopen-empty-active": 64, "reopen-torn": 64 + 8 * FRAMED,
              "reopen-sealed-slack": 64 + 10 * 200}[case]
    if case == "reopen-sealed-slack":
        # Anti-vacuity: each sealed segment really has a clean end before its
        # last byte (20 frames of 200 bytes end at 4064), with zeros after it.
        for seg in on_disk[:-1]:
            tail = open(seg, "rb").read()[64 + 20 * 200:]
            if len(tail) != 32 or any(tail):
                fail(f"fixture broken: {os.path.basename(seg)} does not end in 32 zero "
                     f"bytes after 20 records")
    aw = writes_on(active)
    if not aw:
        fail(f"no pwrite64 on the active segment {os.path.basename(active)}: every "
             f"recovering open must zero [X, segment_size) of the active segment, "
             f"whether or not its tail is already zero (§8.2.1, D10)")
    short_w = [(off, ln, ret) for _, off, ln, ret in aw if ret != ln]
    if short_w:
        fail(f"a pwrite64 on the active segment was short or failed: {short_w}")
    if aw[0][1] != want_x:
        fail(f"the first pwrite64 on the active segment is at offset {aw[0][1]}, "
             f"expected the end of records X = {want_x}; (offset, length) = "
             f"{[(o, l) for _, o, l, _ in aw]}")
    for (_, o1, l1, _), (_, o2, _, _) in zip(aw, aw[1:]):
        if o2 != o1 + l1:
            fail(f"the pwrite64 calls on the active segment do not cover one "
                 f"contiguous range: (offset, length) = {[(o, l) for _, o, l, _ in aw]}")
    if aw[-1][1] + aw[-1][2] != SEGMENT_SIZE:
        fail(f"the zeroing of the active segment ends at offset "
             f"{aw[-1][1] + aw[-1][2]}, expected segment_size = {SEGMENT_SIZE} (to "
             f"EOF, never a bounded window); (offset, length) = "
             f"{[(o, l) for _, o, l, _ in aw]}")
    active_syncs = [i for i, k, p, _ in syncs if k == "fdatasync" and p == active]
    if active_syncs and active_syncs[0] < aw[-1][0]:
        fail(f"the fdatasync of the active segment precedes its last pwrite64: the "
             f"zeros written after it are not made durable before open returns "
             f"(§8.1 step 5 must follow the zeroing)")
    if other_wal_sync:
        fail(f"unexpected fsync (not fdatasync) on a segment: {other_wal_sync}")
    counts = {os.path.basename(s): wal_fdatasync.get(s, 0) for s in on_disk}
    for seg in on_disk:
        n = wal_fdatasync.get(seg, 0)
        want = 1
        if n != want:
            role = "the ACTIVE segment" if seg == active else "a SEALED segment"
            note = ""
            if case == "reopen-empty-active" and seg == active:
                note = " (which holds no record)"
            elif case == "reopen-torn" and seg == active:
                note = " (step 5's sync is the only one: the torn-tail zeroing does not sync on its own)"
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

log "case 6 REOPEN, SEALED SLACK: three segments of 200-byte frames (20 + 20 + 10 records); each sealed segment has a clean end 32 bytes before its end"
SLACK="$ROOT/slack/wal"
mkdir -p "$SLACK"
run "$SLACK" 50 10 180
trace_run reopen_slack "$SLACK" 50 10 180
check reopen-sealed-slack "$WORK/trace_reopen_slack.txt" "$SLACK" || fail=1

# ---- Kickoff Q1-7: the acknowledged floor ----------------------------------

# fresh_state <state> <dir>: an unopened copy of the state of case 2 (clean),
# case 4 (torn) or case 5 (discard). $MULTI is unchanged by its traced reopen (a
# clean tail is rewritten with the zeros it already held).
fresh_state() {
  local state="$1" dir="$2"
  mkdir -p "$dir"
  cp "$MULTI/$SEG1" "$MULTI/$SEG19" "$MULTI/$SEG37" "$dir/"
  case "$state" in
    clean) ;;
    torn) printf '\377\377\377\377\377\377\377\377' | dd of="$dir/$SEG37" bs=1 seek=1900 conv=notrunc status=none ;;
    discard) : > "$dir/$(printf '%020d.wal' 46)" ;;
    *) die "unknown state $state" ;;
  esac
}

# state: the LSN the log ends at (k) and the existing no-floor case of that state.
for spec in "clean 45 reopen reopen" "torn 44 reopen-torn reopen_torn" "discard 45 reopen-discard reopen_discard"; do
  # shellcheck disable=SC2086
  set -- $spec
  state="$1" k="$2" base_case="$3" base_tag="$4"
  case "$state" in
    clean) base_dir="$MULTI" ;;
    torn) base_dir="$TORN" ;;
    *) base_dir="$DISCARD" ;;
  esac

  log "case 7 FLOOR REFUSED, ${state}: floor $((k + 1)) on a log that ends at $k"
  REFUSED="$ROOT/refused_${state}/wal"
  fresh_state "$state" "$REFUSED"
  before="$(segments_digest "$REFUSED")"
  trace_refused "floor_refused_${state}" "$REFUSED" "$((k + 1))"
  check_refused "floor-refused-${state}" "$WORK/trace_floor_refused_${state}.txt" "$REFUSED" || fail=1
  if [ "$before" != "$(segments_digest "$REFUSED")" ]; then
    log "FAIL [floor-refused-${state}]: the directory's files changed across a refused open"
    fail=1
  fi

  log "case 9 FLOOR PASS, ${state}: floor $k on a log that ends at $k"
  PASSDIR="$ROOT/pass_${state}/wal"
  fresh_state "$state" "$PASSDIR"
  WAL_ACK_FLOOR="$k" trace_run "floor_pass_${state}" "$PASSDIR" "$k" 9
  check "$base_case" "$WORK/trace_floor_pass_${state}.txt" "$PASSDIR" || fail=1
  same_writes "floor-pass-${state}" "$WORK/trace_${base_tag}.txt" "$base_dir" \
    "$WORK/trace_floor_pass_${state}.txt" "$PASSDIR" || fail=1
done

log "case 8 FLOOR REFUSED, MISSING DIR: a directory that does not exist, floor 1"
MISSING="$ROOT/missing/wal"
trace_refused floor_refused_missing "$MISSING" 1
check_refused floor-refused-missing-dir "$WORK/trace_floor_refused_missing.txt" "$MISSING" || fail=1
[ ! -e "$ROOT/missing" ] || { log "FAIL [floor-refused-missing-dir]: $ROOT/missing exists after the refused open"; fail=1; }

[ "$fail" -eq 0 ] || die "§8.1 step 5 K2 / §8.2.1 N4 (open zeroes the active tail and syncs the recovered log) FAILED — see the case output above."

log "PASS: a recovering open zeroes the active segment from the end of records to the end of the segment and writes no sealed segment, syncs every retained segment once (the active one after its zeroing) and the directory, then fsyncs the directory's parent as its last sync — clean, empty-active, torn-tail and after a discard alike — an incomplete highest file is renamed aside (never unlinked) before the first directory fsync, and a cold start's syncs and writes are unchanged. An open that the acknowledged floor refuses issues no write-class call at all (clean, torn, discard, missing directory), and an open whose floor is satisfied issues exactly the calls of the open without a floor."
