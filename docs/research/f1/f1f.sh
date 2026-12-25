#!/usr/bin/env bash
S=/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad/f1; P=$S/probe/target/release/probe; D=$S/mnt/wal; export SEG=65536
umount $S/mnt 2>/dev/null; losetup -d $(cat $S/loopdev) 2>/dev/null; rm -f $S/tm/*; truncate -s 600M $S/tm/back.img
L=$(losetup --find --show $S/tm/back.img); echo $L > $S/loopdev
mkfs.ext4 -q -E lazy_itable_init=0,lazy_journal_init=0 $L && mount $L $S/mnt || exit 9
mkdir $D; cp $S/srclog/00000000000000000062.wal $D/; sync; dmesg -C
dd if=/dev/zero of=$S/tm/ballast bs=1M 2>/dev/null; dd if=/dev/zero of=$S/tm/ballast2 bs=4k 2>/dev/null
cp $S/srclog/00000000000000000001.wal $D/ && echo "copied under fault"
echo "--- open under fault:"; $P open $D
rm -f $S/tm/ballast $S/tm/ballast2
echo "--- same-boot reopen + one commit:"; $P one $D
echo 3 > /proc/sys/vm/drop_caches
echo "--- after drop_caches:"; $P open $D
dmesg | grep -v drop_caches | tail -3
