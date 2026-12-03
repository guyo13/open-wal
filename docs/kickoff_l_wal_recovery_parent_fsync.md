**STATUS: DRAFT, not dispatched. Waits on the owner's decision in "Decision needed" below.**

# Kickoff L — `open-wal`: a recovering `open` fsyncs the directory's parent (D1, audit F6)

You are closing one small durability gap in the root crate `open-wal`. Copy this file into
your branch (it is on `claude/epic-hopper-2jb32q`, not on `main`). Base your branch on `main`
(at or after `8587192`).

## The gap (read from the code, not reproduced)
`open_seeded` in `src/wal.rs` fsyncs `dir`'s parent only on the cold-start branch:

```rust
let rec = if bases.is_empty() {
    let rec = Self::cold_start(dir, config.segment_size, seed)?;
    fsync_parent_of(dir, dir_existed)?;
    rec
} else {
    Self::recover_all(dir, &bases, config)?
};
```

Schedule:
1. First `open` of a **pre-existing empty** directory (made by a deploy script, not by `open`;
   a directory `open` itself creates has its parent fsynced right after `mkdir`, §8.4.1 rule 1).
   `cold_start` creates segment 1, syncs it and fsyncs `dir`.
2. The process dies before `fsync_parent_of` returns. `dir`'s own entry in its parent is not
   durable by POSIX.
3. Restart. `bases` is not empty, so `open` takes the recovery branch. Since #67 it syncs every
   segment and fsyncs `dir`. It never fsyncs the parent.
4. `commit` returns `Ok`. Power loss. By POSIX the whole directory may be gone: D1.

The same holds for a directory restored from a backup by copy (spec §15.6 currently tells the
restore procedure to fsync the parent itself).

On ext4, XFS and Btrfs this is very likely masked, as §14.4d was. No behavioural test exists
for it and none is asked for here.

## Decision needed before dispatch (found by the critique, by execution)
Fsync of a directory returns `EINVAL` on squashfs, erofs, `/proc` and `/sys`. With `dir` a
volume mounted under such a parent (a tmpfs or disk at `<read-only image>/data`):
- on `main` the first `open` fails with `Io(EINVAL)` at the cold-start parent fsync but leaves
  segment 1, and the second `open` succeeds;
- with this change every `open` fails, including for logs that exist today.

The parent fsync buys nothing there (a mount is not an entry of the parent). Options:
(a) return every error and document the layout as unsupported;
(b) skip when `dir` and its parent are on different devices (`st_dev`);
(c) tolerate `EINVAL` from the parent fsync (the file system has no directory fsync, so nothing
    more can be done). PostgreSQL ignores `EINVAL` / `EBADF` from directory fsyncs for this reason.
**Designer's recommendation: (c), on both branches, with a test.** Not verified: NFS, 9p, FUSE
without `fsyncdir`, a read-only ext4 parent.

## The rule (owner decision 2026-12-03)
Every successful `open` fsyncs `dir`'s parent before it returns. Spec §8.4.1 rule 3 ("a reopen
issues no parent fsync") is reversed.

- On the recovery branch call the parent fsync after `recover_all` has returned `Ok` (so after
  §8.1 step 5's data syncs and directory fsync), before `open` reports `durable_lsn`.
- A directory on the recovery branch pre-existed, so the existing tolerance applies: if the
  parent cannot be **opened** with `PermissionDenied`, skip. Any other error from opening it,
  and any error from the `fsync` itself, is returned as `Io`. No handle exists yet, so nothing
  is poisoned and the lock is released.
- The cold-start branch issues the same parent fsync as today. You may hoist the one call
  after the `if/else` or add a second call in the else-branch.
- An `Io` here can follow a torn-tail truncation that recovery already made durable. That is
  harmless (D7); say so in the spec.
- `parent_dir_of` is unchanged (lexical parent; root ⇒ none). The symlink limit in §8.4.1
  stays as written.

## Read first
1. Root `CLAUDE.md`: prime directives, D1–D12, the fsync discipline.
2. `docs/wal_design_v7.md` §8.1 (step 5), §8.4.1, §12, §15.6, and the changelog entries for
   kickoff F and kickoff K.
3. `src/wal.rs`: `open_seeded`, `create_dir_durable`, `fsync_parent_of`, `parent_dir_of`,
   `recover_all`, `sync_recovered_log`.
4. `tests/parent_dir_fsync.rs`, `src/parent_dir_tests.rs`,
   `scripts/m8/parent-dirfsync-presence.sh`, `scripts/m8/open-sync-presence.sh`.
5. In `crates/open-wal-replica`: the E9 strace check (search for `strace` under `crates/`) and
   `Receiver::open_seeded`. Do not change the replica's `src/`.

## Scope
**`src/` change:** `src/wal.rs` only, the recovery branch of `open_seeded` (and doc comments).
Nothing in `append`, `commit`, `roll`, `checkpoint`, `recovery.rs`, `segment.rs`, the reader
or the on-disk format. No new dependency, no version bump.

**Existing tests and scripts you may edit, and only as stated:**
- `scripts/m8/parent-dirfsync-presence.sh`, reopen case: it asserts zero parent fsyncs. Change
  it to assert **exactly one**. This case appends after `open`, so `.wal` syncs follow the
  parent fsync; assert only that it comes after the first `.wal` `fdatasync` and after the
  fsync of `dir`. You may also replace its hard-coded `target/debug` with the `cargo metadata`
  lookup `open-sync-presence.sh` uses.
- `scripts/m8/open-sync-presence.sh`, every reopen case (`reopen`, `reopen-empty-active`,
  `reopen-torn`, `reopen-discard`): exactly one parent fsync, and it is the **last** sync event
  before exit: after every `.wal` `fdatasync` and after the **last** fsync of `dir`
  (`reopen-discard` has two; the discard's precedes `recover_all`). These cases append nothing,
  so this is the strict order check. The cold-start case stays at one.
- The `ci.yml` step name and the `scripts/README.md` row that say "none on reopen".
- Any other existing test that fails because of this change: stop and report its name and
  failure before editing it. Run the whole suite on unmodified `main` first and record the
  result.

**Docs that state the old rule (fix every one; grep for more):** `docs/wal_design_v7.md` lines
near 15, 23–27, 528, 532, 752, 784, 870, 907, 985; `book/src/external-access.md`; root
`CLAUDE.md` (fsync discipline and the kickoff-F entry's rule line); comments in `src/wal.rs`
and the header of `tests/parent_dir_fsync.rs`; both script headers and PASS lines. The replica
docs (`crates/open-wal-replica/CLAUDE.md`, `docs/replica_design_v1.md`, "once more after a
cold start") are docs, not `src/`: fix them too. In detail: spec §8.4.1 (rule 3 rewritten, changelog entry that says which earlier statements it
supersedes), §8.1 step 5, §15.6 (the restore procedure no longer needs its own parent fsync;
say what is still the restorer's job: the files' data are synced by `open`, not by the copy),
the book pages that state the old rule, root `CLAUDE.md` fsync-discipline bullet, and a status
entry.

## Tests (each must be shown to fail under its mutation)
- **L1, presence (strace), per-PR:** the two scripts above. Order is asserted in the
  `parent-dirfsync-presence.sh` reopen case.
- **L2, tolerance, non-root:** the existing
  `f3_pre_existing_dir_under_an_unopenable_parent_opens` already reopens, and fails when the
  recovery branch has no tolerance (as uid 65534: `reopen: Io(… PermissionDenied)`). Add one
  case that differs: a log **copied** into a directory under an unopenable parent (the restore
  shape), never cold-started there. Proves nothing as root: keep the loud "NOT EXERCISED" line,
  run as uid 65534 via `setpriv`, and say in the PR whether CI executed it.
- **L3, a failing parent fsync is returned (Linux only):** cold-start by the real path, then
  reopen through `/proc/self/fd/<fd of the WAL dir>`. The lexical parent `/proc/self/fd` opens
  and its fsync returns `EINVAL`. Expect `Io`, then a reopen by the real path succeeds (lock
  released). **This test depends on the decision above:** under option (c) it cannot be built
  this way; then say what replaces it or list it as not covered.
- **Not covered:** a parent **open** error other than `PermissionDenied` (the lexical parent of
  a resolvable path can only fail on the read bit; it needs an `open` shim).
- **L4, replica:** `cargo test -p open-wal-replica` and `-p open-wal-replica-harness` and the
  replica's strace script still pass. If the replica's strace script counts parent fsyncs and
  now fails, stop and report; do not edit it.

**Mutation table (apply, observe, revert; put the patches in `docs/mutation-rows/seed/m_l.py`
in the style of `m_k.py`, and add the README index row):**

| Mutation | Must fail |
|---|---|
| no parent fsync on the recovery branch | L1 (both scripts) |
| parent fsync issued before `recover_all` | `open-sync-presence.sh` order check (`reopen-discard` and `reopen-torn`) |
| recovery branch passes `dir_existed = false` (no tolerance) | L2 |
| recovery-branch parent fsync result discarded (`let _ =`) | L3 |
| cold start issues no parent fsync | `parent-dirfsync-presence.sh` cold cases, `open-sync-presence.sh` cold case |
| recovery branch fsyncs `dir` again instead of its parent | L1 |

## Gates before you open the PR
`cargo test` (and `--features fuzzing`), `cargo clippy --all-targets -- -D warnings` (both),
`cargo fmt --check`, MSRV 1.85 check, `cargo bench --no-run`, the three strace presence
scripts, `scripts/m8/fsync-fault.sh`, `scripts/lazyfs-gate.sh all` if LazyFS builds for you
(say so if it does not), `cargo test -p open-wal-replica`, `-p open-wal-replica-harness`,
`shellcheck` on edited scripts. Fuzz clock: unchanged (no classifier or decoder change).

**Cost:** measure before and after and report: the `recovery` bench, and the fuzz smoke for
`recovery`, `structure` and `model` at the CI run counts. The critic measured, on ext4 on a
virtual disk: `open` of a one-segment log 101 µs ⇒ 145 µs with a clean parent, 107 µs ⇒ 276 µs
with a parent dirtied before each open (the shape of tests and fuzz targets).

## PR
Open one PR against `main`. In the description: the rule, the diff summary, the mutation table
with the observed failure message per row, what was not run, and "not claimed": a behavioural
power-loss test; a failing parent `fsync`. Reference D1. Then stop: the designer reviews, the
owner merges.

## Guardrails
- Never weaken a test to make it pass. The two authorized script edits replace an assertion
  with a stricter one (zero ⇒ exactly one, with order).
- If the spec is wrong or unclear, flag it in the PR; do not silently diverge.
- No model identifiers in commits, code or the PR.
