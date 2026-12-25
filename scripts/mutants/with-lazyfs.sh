#!/usr/bin/env bash
#
# with-lazyfs.sh — run one command with the LazyFS gate mount up, for the
# `requires = ["lazyfs"]` rows of mutants/manifest.toml.
#
#   scripts/mutants/with-lazyfs.sh cargo test --test lazyfs_recovered_tail -- \
#       --ignored --test-threads=1 --nocapture
#
# It mounts through scripts/lazyfs-gate.sh (same mount point, FIFO and log as
# the gate), exports LAZYFS_MNT / LAZYFS_FIFO / LAZYFS_LOG / LAZYFS_ROOT, runs
# the command, unmounts, and exits with the command's status. LazyFS must be
# built already (scripts/lazyfs-gate.sh build). The mount point is shared, so
# rows that use this carry `exclusive = "lazyfs"`.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
GATE="${REPO_ROOT}/scripts/lazyfs-gate.sh"

[ "$#" -gt 0 ] || { echo "usage: with-lazyfs.sh <command> [args...]" >&2; exit 2; }

_tmp="${TMPDIR:-/tmp}"
export LAZYFS_WORK="${LAZYFS_WORK:-${_tmp%/}/open-wal-lazyfs}"
export LAZYFS_ROOT="${LAZYFS_ROOT:-${LAZYFS_WORK}/root}"

"$GATE" mount
trap '"$GATE" unmount' EXIT
eval "$("$GATE" env)"

rc=0
( cd "$REPO_ROOT" && "$@" ) || rc=$?
exit "$rc"
