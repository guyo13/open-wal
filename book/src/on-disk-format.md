# The on-disk format

This chapter is a readable summary — enough to understand what the files are,
reason about recovery, and write an external reader. The normative byte-level
layout is
[§5 of the design spec](https://github.com/guyo13/open-wal/blob/main/docs/wal_design_v7.md),
which wins on any disagreement.

## Directory layout

```text
<wal_dir>/
├── 00000000000000000001.wal    # segment whose first record has LSN 1
├── 00000000000000100001.wal    # base_lsn = 100001
├── 00000000000000200001.wal    # active segment (highest base_lsn)
└── LOCK                        # advisory exclusive-writer lock file
```

- Each segment file is named `{base_lsn:020}.wal` — its first record's LSN,
  zero-padded to 20 digits (the width of `u64::MAX`), so lexicographic and
  numeric order agree.
- **There is no manifest or `CURRENT` file.** The log's state is derived
  entirely by listing the directory, sorting by base LSN, and scanning. A
  manifest would be one more thing that could disagree with reality.
- The **active** segment is the one with the highest base LSN; every other
  segment is **sealed** and immutable until a checkpoint deletes it whole.
- Segments are **pre-allocated** to `segment_size` at creation, so the
  unwritten remainder reads as zeros. During a scan, an all-zero record header
  is the end-of-records sentinel.
- **Supported file systems.** Pre-allocation uses `fallocate`. Where the file
  system has none (some FUSE and network file systems), the WAL writes the
  zeros itself. That fallback is only safe on a file system that never shows
  old disk contents in a file that was just extended. File systems that can
  (ext2-style allocation, or `data=writeback` journaling) are **not supported
  without `fallocate`**: after a crash during segment creation they can leave
  garbage after the header, and the next `open` then fails with
  `BadSegmentHeader` rather than guess whether the file holds records.
- You may also see `<name>.wal.discarded` files. They are leftovers of a
  segment creation that a crash interrupted, set aside by recovery; the WAL
  never uses them again and you can delete them (see
  [Recovery](recovery.md#set-aside-files)).
- After a [salvage](recovery.md#salvaging-a-diagnosed-tornmidlog) you will
  see `<name>.wal.salvaged.<offset>.<n>` files (and, after an interrupted one,
  `<name>.wal.salvaging`). They hold the bytes the salvage erased. The WAL
  never uses them again and you can delete them (see
  [Recovery](recovery.md#evidence-files)).

## Segments

Every segment starts with a fixed 64-byte header: a magic string
(`WAL\0SEG1`), a format version, the segment's `base_lsn`, a creation
timestamp (informational only — recovery never uses it), and a CRC over the
header. The header is written and synced when the segment is created, before
any record — so a corrupt header is never a torn write, and recovery treats it
as fatal (with one carve-out for a crash mid-creation; see
[Recovery](recovery.md)).

Records follow the header back-to-back, 8-byte aligned.

## Records

Each record is framed as:

| Field | Size | Notes |
|---|---|---|
| `crc` | 4 | CRC-32C over everything after this field, **including padding** |
| `length` | 4 | payload length in bytes |
| `lsn` | 8 | the record's LSN |
| `rec_type` | 1 | `1` = full record; other values reserved |
| `rflags` | 1 | reserved, must be zero |
| `batch_index` | 2 | the record's position in its commit batch (see below) |
| payload | `length` | your opaque bytes |
| padding | 0–7 | zeros to the next 8-byte boundary |

Details that carry weight:

- **The checksum is CRC-32C (Castagnoli)** — hardware-accelerated on modern
  CPUs, and the same polynomial ext4, RocksDB, and iSCSI use. The crate
  re-exports the primitive as `open_wal::crc32c` so an external reader can
  match it exactly. (Beware: the popular `crc32fast` crate implements a
  *different* polynomial and will reject every record.)
- **Padding is inside CRC coverage**, so tampered or corrupted padding is
  detected — there is nowhere to hide bytes in a record.
- **A record never spans segments.** This is why
  `max_record_size + 91 <= segment_size` is enforced at `open` (64-byte
  segment header + 20-byte record header + up to 7 bytes padding), and it is
  what makes each segment independently parseable.
- **The end-of-records sentinel is an *all-zero 20-byte header*** — not merely
  `rec_type == 0`. A header with a zero `rec_type` but nonzero CRC is a
  *corrupt record*, not the end of the log; the distinction is what lets
  recovery tell a clean end from a single flipped byte in the middle of
  acknowledged data.
- **`batch_index` is the record's position in its commit batch,** a
  little-endian `u16` inside CRC coverage. The batch is everything appended
  between one `commit` that returned `Ok` and the next (or since `open`).
  - `0`: not recorded. Records written before the field existed carry it.
  - `1` to `65534`: the record was the n-th record of its batch.
  - `65535`: the 65535th record of its batch, or a later one.

  The count belongs to the batch, not to the segment: when a batch is split
  across segments, the records in the next segment continue it. It restarts at
  1 after every `open`. For an exact index, the first LSN of the record's
  batch is `lsn - (batch_index - 1)`.

  **Nothing reads the field except the opt-in
  [salvage](recovery.md#salvaging-a-diagnosed-tornmidlog).** Decoding,
  recovery without a salvage request, and the reader ignore it, and so should
  an external reader. It does **not** make a batch atomic: a batch can still
  be partly durable (see [the durability model](durability-model.md)), and
  nothing may treat a batch as a unit because of it. The format version is
  unchanged: a version of the crate without the field reads these records as
  any record and writes `0`, which the salvage reads as "no information" and
  refuses.

## What a scan looks like

Reading a segment is: skip the 64-byte header, then repeatedly — check for the
sentinel, bounds-check `length`, verify the CRC, verify the LSN is the
expected next one, yield the payload, advance by the padded record size. The
in-crate `Reader`, recovery, and any external tailer all follow this same
logic; [Recovery](recovery.md) adds the tail-classification rules on top.

That's the whole format: sorted filenames, a checksummed header, checksummed
LSN-stamped records, zeros at the end. Boring on purpose.
