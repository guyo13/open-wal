import sys
root, name = sys.argv[1], sys.argv[2]
def sub(path, a, b, count=1):
    p = f"{root}/{path}"; s = open(p).read()
    assert s.count(a) == count, (name, a[:50], s.count(a))
    open(p, 'w').write(s.replace(a, b))
W, R = 'src/wal.rs', 'src/reader.rs'
if name == 'as_reader_from':
    sub(W, "        let next = pos.next_lsn;\n\n        // Rule 1", "        let next = pos.next_lsn;\n        if true { return self.reader_from(next); }\n\n        // Rule 1")
elif name == 'no_lsn_check':
    sub(W, "ScanOutcome::Record { lsn, .. } => lsn == next,", "ScanOutcome::Record { .. } => true,")
elif name == 'no_struct_checks':
    sub(W, "if pos.offset < HEADER_SIZE || pos.offset > self.segment_size || pos.offset % 8 != 0 {", "if false {")
elif name == 'any_clean_end':
    sub(W, "ScanOutcome::CleanEnd => i + 1 == self.segments.len() && next > self.durable_lsn,", "ScanOutcome::CleanEnd => true,")
elif name == 'pos_off_by_one':
    # report the previous record: do not advance offset/expected for position
    sub(R, "                    self.offset += framed_len as u64;", "                    self.pos_lag = Some((self.offset, lsn));\n                    self.offset += framed_len as u64;")
    sub(R, "    resumable: bool,\n}", "    resumable: bool,\n    pos_lag: Option<(u64, Lsn)>,\n}")
    sub(R, "            resumable: true,\n        }", "            resumable: true,\n            pos_lag: None,\n        }")
    sub(R, "        Some(ReaderPos {\n            segment_base: self.segments[self.seg_idx],\n            offset: self.offset,\n            next_lsn: self.expected_lsn?,\n        })",
        "        if let Some((o, l)) = self.pos_lag { return Some(ReaderPos { segment_base: self.segments[self.seg_idx], offset: o, next_lsn: l }); }\n        Some(ReaderPos {\n            segment_base: self.segments[self.seg_idx],\n            offset: self.offset,\n            next_lsn: self.expected_lsn?,\n        })")
elif name == 'eol_none':
    sub(R, "self.resumable = matches!(outcome, ScanOutcome::CleanEnd);", "let _ = outcome; self.resumable = false;")
elif name == 'no_rule1':
    sub(W, "        if next < self.oldest_lsn {\n            return Err(WalError::ContiguityViolation);\n        }\n\n        // Rule 2", "        // Rule 2")
elif name == 'no_rule2':
    sub(W, "if let Ok(j) = self.segments.binary_search(&next) {", "if let (true, Ok(j)) = (false, self.segments.binary_search(&next)) {")
elif name == 'invalid_end_resumable':
    sub(R, "self.resumable = matches!(outcome, ScanOutcome::CleanEnd);", "let _ = outcome; self.resumable = true;")
else:
    raise SystemExit("unknown")
