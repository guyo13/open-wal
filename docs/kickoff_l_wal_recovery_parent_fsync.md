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
1. First `open` of a new directory. `cold_start` creates segment 1, syncs it and fsyncs `dir`.
2. The process dies before `fsync_parent_of` returns. `dir`'s own entry in its parent is not
   durable by POSIX.
3. Restart. `bases` is not empty, so `open` takes the recovery branch. Since #67 it syncs every
   segment and fsyncs `dir`. It never fsyncs the parent.
4. `commit` returns `Ok`. Power loss. By POSIX the whole directory may be gone: D1.

The same holds for a directory restored from a backup by copy (spec §15.6 currently tells the
restore procedure to fsync the parent itself).

On ext4, XFS and Btrfs this is very likely masked, as §14.4d was. No behavioural test exists
for it and none is asked for here.

## The rule (owner decision 2026-12-03)
Every successful `open` fsyncs `dir`'s parent before it returns. Spec §8.4.1 rule 3 ("a reopen
issues no parent fsync") is reversed.

- On the recovery branch call the parent fsync after `recover_all` has returned `Ok` (so after
  §8.1 step 5's data syncs and directory fsync), before `open` reports `durable_lsn`.
- A directory on the recovery branch pre-existed, so the existing tolerance applies: if the
  parent cannot be **opened** with `PermissionDenied`, skip. Any other error from opening it,
  and any error from the `fsync` itself, is returned as `Io`. No handle exists yet, so nothing
  is poisoned and the lock is released.
- The cold-start branch is unchanged.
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
  it to assert **exactly one**, issued after the last `.wal` `fdatasync` and after the fsync of
  `dir` in that trace.
- `scripts/m8/open-sync-presence.sh`, every reopen case (`reopen`, `reopen-empty-active`,
  `reopen-torn`, `reopen-discard`): the `parent_fsyncs` assertion changes from none to exactly
  one. The cold-start case stays at one.
- Any other existing test that fails because of this change: stop and report its name and
  failure before editing it. Run the whole suite on unmodified `main` first and record the
  result.

**Docs:** spec §8.4.1 (rule 3 rewritten, changelog entry that says which earlier statements it
supersedes), §8.1 step 5, §15.6 (the restore procedure no longer needs its own parent fsync;
say what is still the restorer's job: the files' data are synced by `open`, not by the copy),
the book pages that state the old rule, root `CLAUDE.md` fsync-discipline bullet, and a status
entry.

## Tests (each must be shown to fail under its mutation)
- **L1, presence (strace), per-PR:** the two scripts above. Order is asserted in the
  `parent-dirfsync-presence.sh` reopen case.
- **L2, tolerance, non-root:** in `tests/parent_dir_fsync.rs`, a reopen of an existing log whose
  parent is not readable (mode `0o300` or equivalent) succeeds. Like F3 this proves nothing as
  root: print the same loud "NOT EXERCISED" line there, run it as uid 65534 via `setpriv`, and
  say in the PR whether CI executed it.
- **L3, failure is returned:** a reopen whose parent cannot be opened for a reason other than
  `PermissionDenied` returns `Io` and releases the lock (a second `open` after repairing the
  cause succeeds). If you cannot construct such a state without root or a shim, say so and do
  not fake it. A failing `fsync` on an opened parent is a raw syscall and is not reachable by
  the EIO shim: list it under "not covered".
- **L4, replica:** `cargo test -p open-wal-replica` and `-p open-wal-replica-harness` and the
  replica's strace script still pass. If the replica's strace script counts parent fsyncs and
  now fails, stop and report; do not edit it.

**Mutation table (apply, observe, revert; put the patches in `docs/mutation-rows/seed/m_l.py`
in the style of `m_k.py`, and add the README index row):**

| Mutation | Must fail |
|---|---|
| no parent fsync on the recovery branch | L1 (both scripts) |
| parent fsync issued before `recover_all` | L1 order check |
| recovery branch passes `dir_existed = false` (no tolerance) | L2 |
| `PermissionDenied` tolerated for every error kind | L3 |
| parent fsync moved to the recovery branch and dropped from cold start | `parent-dirfsync-presence.sh` cold cases |
| recovery branch fsyncs `dir` again instead of its parent | L1 |

## Gates before you open the PR
`cargo test` (and `--features fuzzing`), `cargo clippy --all-targets -- -D warnings` (both),
`cargo fmt --check`, MSRV 1.85 check, `cargo bench --no-run`, the three strace presence
scripts, `scripts/m8/fsync-fault.sh`, `scripts/lazyfs-gate.sh all` if LazyFS builds for you
(say so if it does not), `cargo test -p open-wal-replica`, `-p open-wal-replica-harness`,
`shellcheck` on edited scripts. Fuzz clock: unchanged (no classifier or decoder change).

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
