#!/usr/bin/env bash
#
# cache-drop-presence.sh — §8.1 step 1a, audit F1, test P3 (presence guard,
# deterministic, FS-independent).
#
# The regression guard for "every recovering `open` asks the kernel to release
# the cached pages of every segment file it reads, on the descriptor it reads
# it through, before the first read or write: `posix_fadvise(fd, 0, 0,
# POSIX_FADV_DONTNEED)`" (§8.1 step 1a; D1, D3). It asserts the SYSCALL TRACE of
# an `open` that recovers and then does nothing else.
#
# SCOPE / BOUNDARY: this proves the call is ISSUED, where and with which
# arguments, and how its errors are handled. It does not prove that the kernel
# released anything (the call is advisory). The behavioural test is P1,
# scripts/m8/f1-reopen.sh.
#
# Method: `power_pull_workload` with 4096-byte segments and 200-byte payloads (a
# framed record is 224 bytes; 18 fill a segment exactly), traced with
# `strace -y -f`. The fixtures are those of scripts/m8/open-sync-presence.sh
# cases 1 to 5. Descriptor numbers are reused, so every call is paired with its
# `openat` by position in the trace, never by number.
#
#   For every REOPEN case (three segments; empty active segment; torn tail;
#   discard of an incomplete highest file):
#     rule 1  every `openat` of a `.wal` whose descriptor later receives a
#             `pread64` has exactly ONE `fadvise64` on that descriptor, it
#             returns 0, and it comes before the first `pread64` and the first
#             `pwrite64` on that descriptor;
#     rule 2  its arguments are exactly offset 0, length 0, POSIX_FADV_DONTNEED;
#     rule 3  counts per path: each sealed segment 1; the highest file 2 (the
#             §8.4 check and recovery); in the discard case the discarded file
#             1 and every remaining segment 1;
#     rule 4  no `fadvise64` on a descriptor that never reads (the sealed
#             segments reopened by §8.1 step 5), none on `LOCK`, none on a
#             directory;
#     rule 5  no `fdatasync` on a `.wal` precedes that file's last `fadvise64`
#             (no sync before the drop).
#   The same rules run once more on a log of 64 KiB segments (case 5b): with
#   one-page segments a length derived from the file size can come out as 0.
#   COLD START:
#     rule 6  zero `fadvise64` calls.
#   ERRORS, with strace's own fault injection (`-e inject=fadvise64:error=E`),
#   on the three-segment log:
#     rule 7  ENOSYS and EOPNOTSUPP: `open` succeeds, the calls are still
#             issued where rule 1 wants them, and the rest of the trace has
#             K2's counts (one fdatasync per `.wal`, one fsync of the
#             directory, one of its parent, writes on the active segment only);
#     rule 8  EIO and EINVAL: `open` fails with `Io`, the message names
#             `posix_fadvise` and carries the errno, and the trace holds no
#             `pwrite64` and no `fdatasync` on any `.wal`. Each is run TWICE:
#             injected on every call (fails at the §8.4 site, the first call)
#             and with `:when=2` (the §8.4 call passes; the first call in
#             `recover_all` fails). Without the second run an error swallowed
#             at the `recover_all` site would pass.
#   INVERSE CHECK, so this script cannot pass on a build without the call:
#     rule 9  the `--features inject_no_cache_drop` build of the three-segment
#             case shows zero `fadvise64` calls, and the checker FAILS it on
#             rule 1.
#
# Needs only strace + python3 — no privileges, no specific file system — so it
# runs per PR (.github/workflows/ci.yml). A missing strace is a FAILURE, never a
# skip. The syscall is named `fadvise64` on x86_64 and aarch64; on another
# architecture this script fails loudly (no `fadvise64` line is found).
# Exit 0 = PASS, non-zero = FAIL.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

log() { printf '\033[1;34m[m8/cache-drop-presence]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[m8/cache-drop-presence] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

command -v strace >/dev/null 2>&1 || die "strace not installed (apt-get install -y strace) — this gate FAILS without it, it does not skip"
command -v python3 >/dev/null 2>&1 || die "python3 not installed — needed to check the syscall trace"

log "building power_pull_workload (shipping configuration)…"
( cd "$REPO_ROOT" && cargo build --quiet --bin power_pull_workload )
TARGET_DIR="$(cd "$REPO_ROOT" && cargo metadata --format-version 1 --no-deps \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')"
[ -x "$TARGET_DIR/debug/power_pull_workload" ] || die "built binary not found at $TARGET_DIR/debug/power_pull_workload"
BIN="$WORK/workload"
cp "$TARGET_DIR/debug/power_pull_workload" "$BIN"

# The negative control is built into its own target directory and copied under
# its own name, so no step can run the wrong variant.
log "building power_pull_workload with --features inject_no_cache_drop (negative control)…"
( cd "$REPO_ROOT" && cargo build --quiet --bin power_pull_workload \
    --features inject_no_cache_drop --target-dir "$TARGET_DIR/f1/inject" )
[ -x "$TARGET_DIR/f1/inject/debug/power_pull_workload" ] || die "the negative-control binary was not built"
BIN_INJECT="$WORK/workload-inject"
cp "$TARGET_DIR/f1/inject/debug/power_pull_workload" "$BIN_INJECT"

ROOT="$(realpath "$WORK")/root"
mkdir -p "$ROOT"

export WAL_SEGMENT_SIZE=4096 WAL_MAX_RECORD_SIZE=256
PAYLOAD=200   # frames to 224 bytes; 18 records fill a 4096-byte segment exactly
TRACE=openat,close,fadvise64,pread64,pwrite64,fdatasync,fsync,exit_group

# run <dir> <total> <batch>: an untraced workload run (used to populate a log).
run() {
  "$BIN" "$1" stdout "$2" "$3" "$PAYLOAD" >/dev/null 2>&1 \
    || die "populating $1 failed (workload exited non-zero)"
}

# trace_run <tag> <dir> <total> <batch> [bin] [strace option…]: one traced run
# that must exit 0, into $WORK/trace_<tag>.txt.
trace_run() {
  local tag="$1" dir="$2" total="$3" batch="$4" bin="${5:-$BIN}"
  shift; shift; shift; shift; [ $# -gt 0 ] && shift
  strace -y -f -e "trace=$TRACE" "$@" -o "$WORK/trace_${tag}.txt" \
    "$bin" "$dir" stdout "$total" "$batch" "$PAYLOAD" >/dev/null 2>"$WORK/stderr_${tag}.txt" \
    || die "${tag}: the traced workload exited non-zero (see $WORK/trace_${tag}.txt): $(tail -n 3 "$WORK/stderr_${tag}.txt")"
}

# trace_fail <tag> <dir> <total> <batch> <strace option…>: one traced run that
# must exit NON-zero; its stderr is kept for the checker.
trace_fail() {
  local tag="$1" dir="$2" total="$3" batch="$4"
  shift; shift; shift; shift
  if strace -y -f -e "trace=$TRACE" "$@" -o "$WORK/trace_${tag}.txt" \
      "$BIN" "$dir" stdout "$total" "$batch" "$PAYLOAD" >/dev/null 2>"$WORK/stderr_${tag}.txt"; then
    printf '\033[1;31mFAIL [%s]:\033[0m the workload exited 0: open succeeded although fadvise64 returned an error that is not tolerated (only ENOSYS and EOPNOTSUPP are; §8.1 step 1a)\n' "$tag" >&2
    return 1
  fi
}

# check <mode> <case> <trace> <dir> [more]: parse the trace and assert.
#   mode = rules            rules 1–5 (reopen cases) or rule 6 (case "cold")
#   mode = tolerated E      rule 7: every fadvise64 returns -1 E, open succeeds
#   mode = fatal E N STDERR rule 8: the N-th fadvise64 returns -1 E, open fails
check() {
  python3 - "$@" <<'PY'
import os, re, sys

mode, case, trace, wal_dir = sys.argv[1:5]
extra = sys.argv[5:]
parent = os.path.dirname(wal_dir)

# `strace -y` annotates a descriptor as N<path>; an openat returns "= N<path>".
OPENAT = re.compile(r'\bopenat\([^"]*"[^"]+", ([^)]*)\)\s+= (\d+)<([^>]+)>')
CLOSE = re.compile(r'\bclose\((\d+)<')
FADV = re.compile(r'\bfadvise64\((\d+)<([^>]+)>, (-?\d+), (-?\d+), (\w+)\)\s+= (-?\d+)(?: (\w+))?')
PREAD = re.compile(r'\bpread64\((\d+)<([^>]+)>, ')
PWRITE = re.compile(r'\bpwrite64\((\d+)<([^>]+)>, ')
FDATA = re.compile(r'\bfdatasync\((\d+)<([^>]+)>\)\s+= (-?\d+)')
FSYNC = re.compile(r'\bfsync\((\d+)<([^>]+)>\)\s+= (-?\d+)')
EXIT = re.compile(r'\bexit_group\(')

text = open(trace, encoding="utf-8", errors="replace").read().splitlines()

# One "instance" per successful openat: the life of one open file description.
instances = []          # dicts: path, opened_at, events [(line no, kind, detail)]
by_fd = {}              # fd number -> instance, while it is open
orphans = []            # calls on a descriptor whose openat is not in the trace
events = []             # (line no, kind, path, detail) for path-level rules
unparsed_fadvise = []

def fail(msg):
    print(f"FAIL [{case}]: {msg}", file=sys.stderr)
    print(f"  dir = {wal_dir}", file=sys.stderr)
    print("  per-descriptor events on segment files, in trace order:", file=sys.stderr)
    for ins in instances:
        if ins["path"].endswith(".wal"):
            kinds = [k if k != "fadvise" else f"fadvise{d}" for _, k, d in ins["events"]]
            brief = []
            for k in kinds:  # collapse runs
                if brief and brief[-1][0] == k:
                    brief[-1][1] += 1
                else:
                    brief.append([k, 1])
            shown = ", ".join(k if n == 1 else f"{k} x{n}" for k, n in brief)
            print(f"    openat {os.path.basename(ins['path'])}: {shown or '(nothing)'}", file=sys.stderr)
    sys.exit(1)

for no, line in enumerate(text):
    if EXIT.search(line):
        events.append((no, "exit", "", None))
        continue
    m = OPENAT.search(line)
    if m:
        # The path strace resolved for the new descriptor (the argument can
        # name the same file through a symlink).
        ins = {"path": os.path.normpath(m.group(3)), "flags": m.group(1), "opened_at": no, "events": []}
        instances.append(ins)
        by_fd[int(m.group(2))] = ins
        continue
    m = CLOSE.search(line)
    if m:
        by_fd.pop(int(m.group(1)), None)
        continue
    for kind, rx in (("fadvise", FADV), ("pread", PREAD), ("pwrite", PWRITE),
                     ("fdatasync", FDATA), ("fsync", FSYNC)):
        m = rx.search(line)
        if not m:
            continue
        fd, path = int(m.group(1)), os.path.normpath(m.group(2))
        detail = None
        if kind == "fadvise":
            rc = int(m.group(6))
            detail = (int(m.group(3)), int(m.group(4)), m.group(5), m.group(7) if rc != 0 else "0")
        elif kind in ("fdatasync", "fsync"):
            detail = int(m.group(3))
        ins = by_fd.get(fd)
        if ins is None or ins["path"] != path:
            orphans.append((no, kind, path))
        else:
            ins["events"].append((no, kind, detail))
        events.append((no, kind, path, detail))
        break
    else:
        if "fadvise64(" in line:
            unparsed_fadvise.append(line)

if unparsed_fadvise:
    fail(f"a fadvise64 line did not parse — the pattern is broken: {unparsed_fadvise[0]}")
if orphans:
    fail(f"calls on a descriptor with no openat in the trace (pairing broken): {orphans[:3]}")
if sum(1 for e in events if e[1] == "exit") != 1 and mode != "fatal":
    fail("expected exactly one exit_group in the trace — trace broken")

def in_dir(p):
    return os.path.dirname(p) == wal_dir

def is_wal(p):
    return in_dir(p) and p.endswith(".wal")

fadvise_all = [(no, p, d) for no, k, p, d in events if k == "fadvise"]
wal_instances = [i for i in instances if is_wal(i["path"])]
on_disk = sorted(os.path.join(wal_dir, n) for n in os.listdir(wal_dir) if n.endswith(".wal"))
ARGS = (0, 0, "POSIX_FADV_DONTNEED")

if case == "cold":
    # Rule 6.
    if not any(k == "pwrite" and is_wal(p) for _, k, p, _ in events):
        fail("no pwrite64 on a segment — the trace is broken, so 'no fadvise64' would mean nothing")
    if fadvise_all:
        fail(f"a cold start issued fadvise64 ({[(os.path.basename(p), d) for _, p, d in fadvise_all]}): "
             f"a segment that open has just created is not advised (rule 6, §8.1 step 1a)")
    print(f"ok [{case}]: a cold start issues no fadvise64", file=sys.stderr)
    sys.exit(0)

want_rc = "0"
if mode in ("tolerated", "fatal"):
    want_rc = extra[0]

def check_rule_1_2(instances_to_check):
    """Rules 1 and 2 on the given reading instances."""
    for ins in instances_to_check:
        name = os.path.basename(ins["path"])
        kinds = [k for _, k, _ in ins["events"]]
        fadv = [(i, d) for i, (_, k, d) in enumerate(ins["events"]) if k == "fadvise"]
        if len(fadv) != 1:
            fail(f"rule 1: expected exactly 1 fadvise64 on the descriptor that open reads {name} "
                 f"through, got {len(fadv)} (every recovering open asks the kernel to release the "
                 f"segment's cached pages before it reads it, §8.1 step 1a; D1, D3)")
        pos, (off, ln, advice, rc) = fadv[0]
        first_io = next((i for i, k in enumerate(kinds) if k in ("pread", "pwrite")), None)
        if first_io is not None and pos > first_io:
            fail(f"rule 1: the fadvise64 on {name} comes after the first {kinds[first_io]}64 on that "
                 f"descriptor: the drop must precede every read and write (what was read before "
                 f"it came from the page cache)")
        if (off, ln, advice) != ARGS:
            fail(f"rule 2: fadvise64 on {name} has arguments (offset {off}, length {ln}, {advice}), "
                 f"expected (offset 0, length 0, POSIX_FADV_DONTNEED): the whole file, its last "
                 f"partial page included")
        if rc != want_rc:
            fail(f"rule 1: fadvise64 on {name} returned {rc}, expected {want_rc}")

def k2_counts(active):
    """The sync and write counts of open-sync-presence.sh (K2), compactly."""
    for seg in on_disk:
        n = sum(1 for _, k, p, _ in events if k == "fdatasync" and p == seg)
        if n != 1:
            fail(f"expected exactly 1 fdatasync on {os.path.basename(seg)}, got {n}")
    bad = [(k, os.path.basename(p), d) for _, k, p, d in events if k in ("fdatasync", "fsync") and d != 0]
    if bad:
        fail(f"a sync call did not return 0: {bad}")
    dirs = sum(1 for _, k, p, _ in events if k == "fsync" and p == wal_dir)
    want_dirs = 2 if case == "reopen-discard" else 1
    if dirs != want_dirs:
        fail(f"expected {want_dirs} fsync of the WAL directory, got {dirs}")
    par = sum(1 for _, k, p, _ in events if k == "fsync" and p == parent)
    if par != 1:
        fail(f"expected 1 fsync of the directory's parent, got {par}")
    writes = {p for _, k, p, _ in events if k == "pwrite" and is_wal(p)}
    if writes != {active}:
        fail(f"pwrite64 expected on the active segment only, got {sorted(os.path.basename(p) for p in writes)}")

if mode == "fatal":
    # Rule 8: the N-th fadvise64 fails with E; nothing was written or synced.
    errno_name, nth, stderr_path = extra[0], int(extra[1]), extra[2]
    code = {"EIO": 5, "EINVAL": 22, "EPERM": 1}[errno_name]
    if len(fadvise_all) != nth:
        fail(f"rule 8: expected the trace to hold exactly {nth} fadvise64 call(s) (open must stop "
             f"at the first one that fails), got {len(fadvise_all)}: "
             f"{[(os.path.basename(p), d[3]) for _, p, d in fadvise_all]}")
    for i, (_, p, d) in enumerate(fadvise_all, 1):
        want = errno_name if i == nth else "0"
        if d[3] != want:
            fail(f"rule 8: fadvise64 call {i} (on {os.path.basename(p)}) returned {d[3]}, expected {want} — the injection did not land where intended")
    highest, first = on_disk[-1], on_disk[0]
    want_path = highest if nth == 1 else first
    if fadvise_all[-1][1] != want_path:
        site = "the §8.4 check of the highest file" if nth == 1 else "recover_all's first segment"
        fail(f"rule 8: the failing fadvise64 is on {os.path.basename(fadvise_all[-1][1])}, "
             f"expected {os.path.basename(want_path)} ({site})")
    touched = [(k, os.path.basename(p)) for _, k, p, _ in events if k in ("pwrite", "fdatasync") and is_wal(p)]
    if touched:
        fail(f"rule 8: open failed on fadvise64 but the trace holds writes or syncs on a segment: "
             f"{touched[:4]} — the call precedes every write, so a failing open has written nothing")
    err = open(stderr_path, encoding="utf-8", errors="replace").read()
    if "open WAL: Io(" not in err:
        fail(f"rule 8: open must fail with WalError::Io; the workload printed: {err.strip()[-300:]}")
    if "posix_fadvise" not in err:
        fail(f"rule 8: the error must name posix_fadvise, so an operator can tell which call "
             f"failed; the workload printed: {err.strip()[-300:]}")
    if f"code: {code}," not in err:
        fail(f"rule 8: the error must carry the errno {errno_name} ({code}); the workload "
             f"printed: {err.strip()[-300:]}")
    print(f"ok [{case}]: fadvise64 call {nth} = {errno_name} ⇒ open fails with Io naming "
          f"posix_fadvise and errno {code}; no pwrite64, no fdatasync on any segment", file=sys.stderr)
    sys.exit(0)

# Reopen cases (mode "rules" or "tolerated").
want_segments = 2 if case == "reopen-empty-active" else 3
if len(on_disk) != want_segments:
    fail(f"fixture broken: expected {want_segments} segments on disk after the run, got "
         f"{[os.path.basename(p) for p in on_disk]}")
if not wal_instances:
    fail("no openat of a .wal in the trace — trace broken")
active = on_disk[-1]
readers = [i for i in wal_instances if any(k == "pread" for _, k, _ in i["events"])]
non_readers = [i for i in wal_instances if i not in readers]
if not readers:
    fail("no descriptor on a .wal received a pread64 — trace broken")

check_rule_1_2(readers)

# Rule 4: nothing else is advised.
for ins in non_readers:
    if any(k == "fadvise" for _, k, _ in ins["events"]):
        fail(f"rule 4: fadvise64 on a descriptor of {os.path.basename(ins['path'])} that never "
             f"reads (a sealed segment reopened only to be synced by §8.1 step 5 gets no call)")
stray = [(os.path.basename(p) or p, d) for _, p, d in fadvise_all if not is_wal(p)]
if stray:
    fail(f"rule 4: fadvise64 on something that is not a segment file: {stray}")
if len(non_readers) != len(on_disk) - 1:
    fail(f"expected {len(on_disk) - 1} descriptor(s) that never read (step 5's reopen of each "
         f"sealed segment), got {len(non_readers)} — the trace does not have the shape rule 4 assumes")

# Rule 3: counts per path.
opened_paths = sorted({i["path"] for i in wal_instances})
discarded = [p for p in opened_paths if p not in on_disk]
if case == "reopen-discard":
    if len(discarded) != 1 or discarded[0] != max(opened_paths):
        fail(f"fixture broken: expected exactly the highest opened .wal to be gone after the run, "
             f"got {[os.path.basename(p) for p in discarded]}")
    want_count = {p: 1 for p in opened_paths}
else:
    if discarded:
        fail(f"fixture broken: a .wal was opened and is gone: {[os.path.basename(p) for p in discarded]}")
    want_count = {p: (2 if p == active else 1) for p in on_disk}
got_count = {p: sum(1 for _, q, _ in fadvise_all if q == p) for p in want_count}
if got_count != want_count:
    def show(d):
        return {os.path.basename(p): n for p, n in sorted(d.items())}
    fail(f"rule 3: fadvise64 calls per segment file = {show(got_count)}, expected {show(want_count)} "
         f"(each sealed segment once; the highest file twice — the §8.4 check and recovery; in "
         f"the discard case the discarded file once and every remaining segment once)")

# Rule 5: no sync before the drop.
for p in want_count:
    last_fadv = max((no for no, q, _ in fadvise_all if q == p), default=None)
    early = [no for no, k, q, _ in events if k == "fdatasync" and q == p and last_fadv is not None and no < last_fadv]
    if early:
        fail(f"rule 5: an fdatasync on {os.path.basename(p)} precedes its last fadvise64: no sync "
             f"is issued before the drop (§8.1 step 5 issues the only sync of a segment, after "
             f"recovery)")

if mode == "tolerated":
    k2_counts(active)
    print(f"ok [{case}]: every fadvise64 returned {want_rc}, open succeeded, the calls are where "
          f"rule 1 wants them and the sync / write counts are K2's", file=sys.stderr)
else:
    def show(d):
        return {os.path.basename(p): n for p, n in sorted(d.items())}
    print(f"ok [{case}]: fadvise64(fd, 0, 0, POSIX_FADV_DONTNEED) = 0 before the first read on "
          f"each of {len(readers)} reading descriptors; per file {show(got_count)}; none on "
          f"{len(non_readers)} sync-only descriptor(s), LOCK or a directory; no fdatasync before a drop",
          file=sys.stderr)
PY
}

fail=0

log "case 1 COLD (rule 6): pre-existing empty dir, one commit of 6"
COLD="$ROOT/cold/wal"
mkdir -p "$COLD"
trace_run cold "$COLD" 6 6
check rules cold "$WORK/trace_cold.txt" "$COLD" || fail=1

log "case 2 REOPEN (rules 1–5): a three-segment log (18 + 18 + 9 records) opened, nothing appended"
MULTI="$ROOT/multi/wal"
mkdir -p "$MULTI"
run "$MULTI" 45 9
trace_run reopen "$MULTI" 45 9
check rules reopen "$WORK/trace_reopen.txt" "$MULTI" || fail=1

SEG1="$(printf '%020d.wal' 1)"
SEG19="$(printf '%020d.wal' 19)"
SEG37="$(printf '%020d.wal' 37)"
for s in "$SEG1" "$SEG19" "$SEG37"; do
  [ -f "$MULTI/$s" ] || die "fixture broken: $s missing from the case-2 log"
done

log "case 3 REOPEN, EMPTY ACTIVE (rules 1–5): a full segment plus a header-only second segment"
EMPTY="$ROOT/empty/wal"
mkdir -p "$EMPTY"
cp "$MULTI/$SEG1" "$EMPTY/$SEG1"
head -c 64 "$MULTI/$SEG19" > "$EMPTY/$SEG19"
truncate -s 4096 "$EMPTY/$SEG19"
trace_run reopen_empty "$EMPTY" 18 9
check rules reopen-empty-active "$WORK/trace_reopen_empty.txt" "$EMPTY" || fail=1

log "case 4 REOPEN, TORN TAIL (rules 1–5): the three-segment log with its last record corrupted"
TORN="$ROOT/torn/wal"
mkdir -p "$TORN"
cp "$MULTI/$SEG1" "$MULTI/$SEG19" "$MULTI/$SEG37" "$TORN/"
printf '\377\377\377\377\377\377\377\377' | dd of="$TORN/$SEG37" bs=1 seek=1900 conv=notrunc status=none
trace_run reopen_torn "$TORN" 44 9
check rules reopen-torn "$WORK/trace_reopen_torn.txt" "$TORN" || fail=1

log "case 5 REOPEN, DISCARD (rules 1–5): the three-segment log plus a zero-length highest .wal"
DISCARD="$ROOT/discard/wal"
mkdir -p "$DISCARD"
cp "$MULTI/$SEG1" "$MULTI/$SEG19" "$MULTI/$SEG37" "$DISCARD/"
: > "$DISCARD/$(printf '%020d.wal' 46)"
trace_run reopen_discard "$DISCARD" 45 9
check rules reopen-discard "$WORK/trace_reopen_discard.txt" "$DISCARD" || fail=1

log "case 5b REOPEN, 64 KiB SEGMENTS (rule 2 with a file larger than one page): three segments of 64 KiB (292 + 292 + 100 records)"
# Cases 2-5 use 4096-byte segments: one page. A length DERIVED FROM THE FILE
# SIZE (for example "file size minus one page") is 0 for such a file and would
# pass rule 2 unseen. Here a segment is sixteen pages, so any length other than
# the literal 0 shows in the trace. (A 224-byte frame; 292 fill a 65536-byte
# segment and leave 64 bytes.)
BIG="$ROOT/big/wal"
mkdir -p "$BIG"
export WAL_SEGMENT_SIZE=65536
run "$BIG" 684 12
[ "$(find "$BIG" -name '*.wal' -size 65536c | wc -l)" -eq 3 ] \
  || die "fixture broken: expected three 65536-byte segments in $BIG"
trace_run reopen_64k "$BIG" 684 12
export WAL_SEGMENT_SIZE=4096   # back to the one-page segments of every other case
check rules reopen-64k "$WORK/trace_reopen_64k.txt" "$BIG" || fail=1

# fresh <name>: a new copy of the three-segment log (every error case gets its own).
fresh() {
  local d="$ROOT/$1/wal"
  mkdir -p "$d"
  cp "$MULTI/$SEG1" "$MULTI/$SEG19" "$MULTI/$SEG37" "$d/"
  printf '%s\n' "$d"
}

for E in ENOSYS EOPNOTSUPP; do
  log "case 6 TOLERATED (rule 7): every fadvise64 returns $E — open must succeed"
  D="$(fresh "tolerated_$E")"
  if strace -y -f -e "trace=$TRACE" -e "inject=fadvise64:error=$E" -o "$WORK/trace_tolerated_$E.txt" \
      "$BIN" "$D" stdout 45 9 "$PAYLOAD" >/dev/null 2>"$WORK/stderr_tolerated_$E.txt"; then
    check tolerated reopen "$WORK/trace_tolerated_$E.txt" "$D" "$E" || fail=1
  else
    printf '\033[1;31mFAIL [tolerated-%s]:\033[0m rule 7: open failed although fadvise64 returned %s, which must be ignored (a kernel without the call, or a sandbox that answers "unsupported"); the workload printed: %s\n' \
      "$E" "$E" "$(grep -m1 'open WAL' "$WORK/stderr_tolerated_$E.txt" || tail -n 1 "$WORK/stderr_tolerated_$E.txt")" >&2
    fail=1
  fi
done

for E in EIO EINVAL; do
  log "case 7 FATAL (rule 8): every fadvise64 returns $E — open must fail at the §8.4 site"
  D="$(fresh "fatal_all_$E")"
  if trace_fail "fatal_all_$E" "$D" 45 9 -e "inject=fadvise64:error=$E"; then
    check fatal "fatal-all-$E" "$WORK/trace_fatal_all_$E.txt" "$D" "$E" 1 "$WORK/stderr_fatal_all_$E.txt" || fail=1
  else
    fail=1
  fi
  log "case 8 FATAL (rule 8): the SECOND fadvise64 returns $E — open must fail at the recover_all site"
  D="$(fresh "fatal_2_$E")"
  if trace_fail "fatal_2_$E" "$D" 45 9 -e "inject=fadvise64:error=$E:when=2"; then
    check fatal "fatal-when2-$E" "$WORK/trace_fatal_2_$E.txt" "$D" "$E" 2 "$WORK/stderr_fatal_2_$E.txt" || fail=1
  else
    fail=1
  fi
done

log "case 9 INVERSE (rule 9): the inject_no_cache_drop build must issue no fadvise64 and must FAIL rule 1"
INV="$(fresh inverse)"
trace_run inverse "$INV" 45 9 "$BIN_INJECT"
if grep -q 'fadvise64(' "$WORK/trace_inverse.txt"; then
  printf '\033[1;31mFAIL [inverse]:\033[0m the inject_no_cache_drop build issued fadvise64 — the negative control is not a negative control\n' >&2
  fail=1
elif check rules reopen "$WORK/trace_inverse.txt" "$INV" 2>"$WORK/inverse.err"; then
  printf '\033[1;31mFAIL [inverse]:\033[0m the checker PASSED a build that issues no fadvise64 — this script cannot detect the removal of the call\n' >&2
  fail=1
elif ! grep -q 'rule 1: expected exactly 1 fadvise64' "$WORK/inverse.err"; then
  printf '\033[1;31mFAIL [inverse]:\033[0m the checker failed the negative control, but not on rule 1:\n' >&2
  cat "$WORK/inverse.err" >&2
  fail=1
else
  log "ok [inverse]: zero fadvise64 in the negative-control build; the checker failed it as expected: $(head -n 1 "$WORK/inverse.err")"
fi

[ "$fail" -eq 0 ] || die "§8.1 step 1a P3 (a recovering open drops the segment files' cached pages before it reads them) FAILED — see the case output above."

log "PASS: a recovering open issues fadvise64(fd, 0, 0, POSIX_FADV_DONTNEED) on every descriptor it reads a segment through, before the first read or write — each sealed segment once, the highest file twice, a discarded file once — never on a sync-only descriptor, LOCK or a directory, never after a sync, and never on a cold start; ENOSYS and EOPNOTSUPP are ignored, any other errno fails open with Io at either site before anything is written; and the build without the call fails this script."
