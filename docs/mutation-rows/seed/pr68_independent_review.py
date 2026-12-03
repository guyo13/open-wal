#!/usr/bin/env python3
"""Reviewer mutations for PR #68 (torn-write tests). Exact-once substitutions.

Usage: rev68_mutations.py <repo-root> <row>[,<row>...]
Apply to a pristine copy of the PR head; run
    cargo test --test torn_fabricated
Rows: see ROWS at the bottom.
"""
import sys
from pathlib import Path


def sub(root, rel, old, new):
    p = Path(root) / rel
    s = p.read_text()
    n = s.count(old)
    if n != 1:
        raise SystemExit(f"{rel}: expected exactly 1 occurrence, found {n}: {old[:60]!r}")
    p.write_text(s.replace(old, new))


REC = "src/recovery.rs"
SEG = "src/segment.rs"
RDR = "src/reader.rs"

CLEAN_OLD = """            ScanOutcome::CleanEnd => {
                // End of records (§8.2 step 1): a clean tail, no zeroing needed.
"""
HELPER = """
fn rv_tail_nonzero(file: &File, from: u64, to: u64) -> Result<bool> {
    use std::os::unix::fs::FileExt;
    let mut buf = vec![0u8; 64 * 1024];
    let mut off = from;
    while off < to {
        let want = std::cmp::min(buf.len() as u64, to - off) as usize;
        let n = file.read_at(&mut buf[..want], off)?;
        if n == 0 {
            break;
        }
        if buf[..n].iter().any(|&b| b != 0) {
            return Ok(true);
        }
        off += n as u64;
    }
    Ok(false)
}
"""


def _append_helper(root):
    p = Path(root) / REC
    s = p.read_text()
    marker = "/// The v7.1 at-capacity rule (§8.2)"
    assert s.count(marker) == 1
    p.write_text(s.replace(marker, HELPER.lstrip("\n") + "\n" + marker))


def f2_fix(root):
    """(a) The F2 fix: clean end in the active segment, non-zero byte in
    [offset, EOF) => durably zero it. Expect: both known_failing_f2* go red."""
    sub(root, REC, CLEAN_OLD, CLEAN_OLD + """                if is_active && rv_tail_nonzero(file, offset, segment_size)? {
                    segment::zero_to_eof(file, offset, segment_size)?;
                }
""")
    _append_helper(root)


def f2_fix_bounded_window(root):
    """A wrong F2 fix: zero only a scan-bound window, not to EOF. Expect: the
    known_failing tests still panic with AUDIT-F2 (stay green = not fixed)."""
    sub(root, REC, CLEAN_OLD, CLEAN_OLD + """                if is_active && rv_tail_nonzero(file, offset, segment_size)? {
                    let to = (offset + 8 + scan_bound(max_record_size)).min(segment_size);
                    segment::zero_to_eof(file, offset, to)?;
                }
""")
    _append_helper(root)


def skip_zero_on_torn_tail(root):
    """(b1) classify: torn tail reported, [x, EOF) not zeroed."""
    sub(root, REC, "    segment::zero_to_eof(file, x, ctx.segment_size)?;\n    Ok(SegmentRecovery {\n        max_lsn: last_valid,\n        write_offset: x,",
        "    Ok(SegmentRecovery {\n        max_lsn: last_valid,\n        write_offset: x,")


def torn_tail_zero_window_only(root):
    """(b1') classify: zero only the scan-bound window, not to EOF."""
    sub(root, REC, "    segment::zero_to_eof(file, x, ctx.segment_size)?;\n    Ok(SegmentRecovery {\n        max_lsn: last_valid,\n        write_offset: x,",
        "    segment::zero_to_eof(file, x, (x + 8 + scan_bound(ctx.max_record_size)).min(ctx.segment_size))?;\n    Ok(SegmentRecovery {\n        max_lsn: last_valid,\n        write_offset: x,")


def zero_to_eof_first_chunk_only(root):
    """(b1'') zero_to_eof writes its first 64 KiB chunk only."""
    sub(root, SEG, "        file.write_all_at(&zeros[..n], off)?;\n        off += n as u64;\n    }\n    Ok(())\n}\n\n#[cfg(test)]",
        "        file.write_all_at(&zeros[..n], off)?;\n        off += n as u64;\n        if from != HEADER_SIZE && from != 0 {\n            break;\n        }\n    }\n    Ok(())\n}\n\n#[cfg(test)]")


def truncate_one_record_early(root):
    """(b2) torn tail: truncate at the record BEFORE the torn one."""
    sub(root, REC, "    let mut buf = Vec::new();\n    let mut offset = HEADER_SIZE;\n",
        "    let mut buf = Vec::new();\n    let mut offset = HEADER_SIZE;\n    let mut rv_prev = HEADER_SIZE;\n")
    sub(root, REC, "                last_valid = lsn;\n                offset += framed_len as u64;",
        "                last_valid = lsn;\n                rv_prev = offset;\n                offset += framed_len as u64;")
    sub(root, REC, "                };\n                return classify(file, &ctx, offset, want, last_valid, &mut buf);\n            }\n        }\n    }\n}",
        "                };\n                if last_valid.0 >= base_lsn.0 {\n                    return classify(file, &ctx, rv_prev, want, Lsn(last_valid.0 - 1), &mut buf);\n                }\n                return classify(file, &ctx, offset, want, last_valid, &mut buf);\n            }\n        }\n    }\n}")


def never_torn_mid_log(root):
    """(b3) classify never returns TornMidLog (always truncates)."""
    sub(root, REC, "    if forward_scan_finds_valid(file, ctx, x, expected, buf)? {",
        "    if forward_scan_finds_valid(file, ctx, x, expected, buf)? && x == u64::MAX {")


def _wrong_payload(root, lsn):
    sub(root, RDR, "                    let payload = &self.buf[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + payload_len];",
        f"                    let rv = usize::from(lsn.0 == {lsn} && payload_len > 0);\n"
        "                    let payload = &self.buf[RECORD_HEADER_SIZE - rv..RECORD_HEADER_SIZE + payload_len - rv];")


def wrong_payload_acked(root):
    """(b4) reader surfaces record 2 (acknowledged) with wrong bytes."""
    _wrong_payload(root, 2)


def wrong_payload_lsn5(root):
    """(b4') reader surfaces record 5 with wrong bytes."""
    _wrong_payload(root, 5)


def wrong_payload_lsn12(root):
    """(b4'') reader surfaces record 12 with wrong bytes (a new-timeline LSN in
    every fabricated test but f2b, where it is also new)."""
    _wrong_payload(root, 12)


def reader_err_past_end(root):
    """Misattribution probe: the live reader returns Some(Err) at a clean end
    once expected_lsn > 4 (unrelated to stale records). Combine with f2_fix."""
    sub(root, RDR, "                        Ok(false) => {\n                            self.done = true;",
        "                        Ok(false) => {\n                            self.done = true;\n"
        "                            if self.expected_lsn.is_some_and(|l| l.0 > 4) {\n"
        "                                return Some(Err(crate::error::WalError::Poisoned));\n"
        "                            }")


def reader_ghost_record(root):
    """Misattribution probe: the live reader yields one extra record (LSN+1,
    garbage bytes) after the last one once expected_lsn > 4. Not a stale
    record. Combine with f2_fix."""
    sub(root, RDR, "                        Ok(false) => {\n                            self.done = true;",
        "                        Ok(false) => {\n                            self.done = true;\n"
        "                            if let Some(l) = self.expected_lsn.filter(|l| l.0 > 4) {\n"
        "                                self.buf.clear();\n"
        "                                self.buf.resize(1000, 0x5A);\n"
        "                                return Some(Ok((l, &self.buf[..])));\n"
        "                            }")


ROWS = {f.__name__: f for f in [
    f2_fix, f2_fix_bounded_window, skip_zero_on_torn_tail, torn_tail_zero_window_only,
    zero_to_eof_first_chunk_only, truncate_one_record_early, never_torn_mid_log,
    wrong_payload_acked, wrong_payload_lsn5, wrong_payload_lsn12,
    reader_err_past_end, reader_ghost_record,
]}

if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(__doc__ + "\nRows: " + ", ".join(ROWS))
    for row in sys.argv[2].split(","):
        ROWS[row](sys.argv[1])
        print(f"applied {row}")
