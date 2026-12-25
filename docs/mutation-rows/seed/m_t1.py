# T1's mutation rows (tests/catchup.rs::t1_overflow_falls_back_in_session_and_cuts_over),
# re-run by the implementing agent after T1's timeouts were changed (the receiver's
# idle_timeout and the shipper's io_timeout both follow the proxy-pause budget).
# Written against 1e197db. Usage: m_t1.py <repo root> <row>, then
#   cargo test -p open-wal-replica --test catchup t1_overflow
# Row -> what T1 failed with:
#   attach_minus1, attach_plus1 -> proxy oracle violations: ERR(Contiguity) from the primary
#   copy_skips_a_record         -> "the session ended mid-catch-up" (session count 2)
#   chunk_no_sent               -> "overflow must fall back in-session" (session count 232)
# A fifth row has no patch: build with `--features inject_ack_before_commit`
#   -> "R4: acked 82 > what the replica WAL certified durable (80)".
import sys
root, name = sys.argv[1], sys.argv[2]
C = f"{root}/crates/open-wal-replica/src/"
def sub(path, a, b, count=1):
    p = C + path; s = open(p).read()
    assert s.count(a) == count, (name, a[:50], s.count(a))
    open(p, 'w').write(s.replace(a, b))
S = 'shipper.rs'
NOSENT = "{ let mut w = self.stream; w.write_all(&self.out)?; self.out.clear(); self.last_send = Instant::now(); }"
M = {
 'attach_minus1': lambda: sub(S, "let end = match self.producer.attach(id, next) {", "let end = match self.producer.attach(id, Lsn(next.0 - 1)) {"),
 'attach_plus1': lambda: sub(S, "let end = match self.producer.attach(id, next) {", "let end = match self.producer.attach(id, Lsn(next.0 + 1)) {"),
 'copy_skips_a_record': lambda: sub(S, "                    chunk_push(buf, lsn, payload);\n", "                    if lsn.0 % 1000 != 500 { chunk_push(buf, lsn, payload); }\n"),
 'chunk_no_sent': lambda: (sub(S, "                self.flush(lsn)?;\n                in_batch = 0;", "                " + NOSENT + "\n                in_batch = 0;"),
                           sub(S, "        if let Some(l) = last {\n            self.flush(l)?;\n        }\n        Ok(())\n    }", "        if let Some(_l) = last {\n            " + NOSENT + "\n        }\n        Ok(())\n    }")),
 'none': lambda: None,
}
M[name]()
