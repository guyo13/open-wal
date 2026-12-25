#!/usr/bin/env bash
S=/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad/f1; P=$S/probe/target/release/probe; B=$S/bench
t() { $P open $1 | sed 's/.* in //'; }
for spec in "128M 134217728 4000 full" "128M 134217728 100 full" "128M 134217728 0 empty" "1G 1073741824 4000 full" "1G 1073741824 0 empty"; do set -- $spec; export SEG=$2; D=$B/$1-$3-$4; rm -rf $D
  if [ $4 = full ]; then $P fill $D $3 >/dev/null; else $P open $D >/dev/null; fi; sync
  echo "== segment $1 payload $3 ($4)"
  for i in 1 2 3; do
    a=$(WAL_PROTO_NO_DROP=1 t $D); b=$(WAL_PROTO_NO_DROP=1 t $D)          # warm cache, no drop (main)
    c=$(t $D); d=$(t $D)                                                    # drop at open
    sync; echo 3 > /proc/sys/vm/drop_caches; e=$(WAL_PROTO_NO_DROP=1 t $D)  # main after a global drop (cold reference)
    echo "  main warm: $a $b | with drop: $c $d | main cold (drop_caches): $e"
  done
done
