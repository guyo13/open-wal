#!/usr/bin/env bash
# usage: f1run.sh <probe-binary> ; reproduces F1 on ext4-on-loop-on-full-tmpfs
set -u
S=/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad/f1
P=$1; D=$S/mnt/wal
umount $S/mnt 2>/dev/null; L=$(cat $S/loopdev); losetup -d $L 2>/dev/null; rm -f $S/tm/*; truncate -s 600M $S/tm/back.img
L=$(losetup --find --show $S/tm/back.img); echo $L > $S/loopdev
case ${FS:-ext4} in
 ext4) mkfs.ext4 -q -E lazy_itable_init=0,lazy_journal_init=0 $L;;
 xfs) mkfs.xfs -q -f $L;;
 btrfs) mkfs.btrfs -q -f $L;;
esac
mount $L $S/mnt || exit 9; fallocate -l 16M $S/mnt/pad; sync
dmesg -C 2>/dev/null
coproc W { $P two $D; }
while read -r line <&${W[0]}; do echo "W: $line"; [ "$line" = READY ] && break; done
# fault on: fill the tmpfs so unallocated blocks of the backing file cannot be written
dd if=/dev/zero of=$S/tm/ballast bs=1M 2>/dev/null; dd if=/dev/zero of=$S/tm/ballast2 bs=4k 2>/dev/null; echo "ballast: $(du -sh $S/tm/ballast | cut -f1)"
echo >&${W[1]}
while read -r line <&${W[0]}; do echo "W: $line"; [ "$line" = DONE ] && break; done
# fault off
rm -f $S/tm/ballast $S/tm/ballast2
echo >&${W[1]}; wait $W_PID 2>/dev/null
SEGF=$D/00000000000000000001.wal
echo "fincore: $(python3 $S/resident.py $SEGF) pages resident"
echo "buffered sha: $(dd if=$SEGF bs=1M 2>/dev/null | sha1sum | cut -c1-12)   direct sha: $(dd if=$SEGF bs=1M iflag=direct 2>/dev/null | sha1sum | cut -c1-12)"
cmp <(dd if=$SEGF bs=1M 2>/dev/null) <(dd if=$SEGF bs=1M iflag=direct 2>/dev/null) | head -2; echo "--- same-boot reopen + one commit:"; $P one $D; ls $D; $P one $D
echo "after reopen: buffered sha: $(dd if=$SEGF bs=1M 2>/dev/null | sha1sum | cut -c1-12)   direct sha: $(dd if=$SEGF bs=1M iflag=direct 2>/dev/null | sha1sum | cut -c1-12)"
sync; echo 3 > /proc/sys/vm/drop_caches
echo "--- after drop_caches (stands in for eviction / power loss):"; $P open $D
dmesg 2>/dev/null | tail -${DMESG:-5}
