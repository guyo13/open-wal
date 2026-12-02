import sys
root, name = sys.argv[1], sys.argv[2]
C = f"{root}/crates/open-wal-replica/src/"
def sub(path, a, b, count=1):
    p = C + path; s = open(p).read()
    assert s.count(a) == count, (name, a[:50], s.count(a))
    open(p, 'w').write(s.replace(a, b))
S, L, R = 'shipper.rs', 'slot.rs', 'ring.rs'
M = {
 'ceiling_durable': lambda: sub(S, "        let released = self.producer.released();\n        // Answer 2", "        let released = wal.durable_lsn();\n        // Answer 2"),
 'attach_minus1': lambda: sub(S, "let end = match self.producer.attach(id, next) {", "let end = match self.producer.attach(id, Lsn(next.0 - 1)) {"),
 'attach_plus1': lambda: sub(S, "let end = match self.producer.attach(id, next) {", "let end = match self.producer.attach(id, Lsn(next.0 + 1)) {"),
 'sent_after_write': lambda: sub(S, "        self.sent.store(last.0, Ordering::Release);\n        let mut w = self.stream;\n        w.write_all(&self.out)?;", "        let mut w = self.stream;\n        w.write_all(&self.out)?;\n        self.sent.store(last.0, Ordering::Release);"),
 'step1_le': lambda: sub(S, "        if cursor < oldest {\n            return Answer::Reseed { oldest };", "        if cursor <= oldest {\n            return Answer::Reseed { oldest };"),
 'step2_lax': lambda: sub(S, "        if d > wal.durable_lsn() {\n            return Answer::Reject;", "        if d.0 > wal.durable_lsn().0 + 1 {\n            return Answer::Reject;"),
 'step2_strict': lambda: sub(S, "        if d > wal.durable_lsn() {\n            return Answer::Reject;", "        if d.0 + 1 > wal.durable_lsn().0 {\n            return Answer::Reject;"),
 'none_is_end': lambda: sub(S, "                Some(Ok(_)) | None => return Err((expect, true)),", "                Some(Ok(_)) | None => break,"),
 'no_retry': lambda: sub(S, "                    Err(_) => {\n                        buf.clear();\n                        self.position_fallbacks += 1;\n                    }", "                    Err((lsn, sticky)) => return ReadOutcome::Failed { lsn, sticky },"),
 'no_pos_check': lambda: sub(S, "if let Some(p) = pos.filter(|p| p.next_lsn() == cursor) {", "if let Some(p) = pos {"),
 'pos_ignored': lambda: sub(S, "if let Some(p) = pos.filter(|p| p.next_lsn() == cursor) {", "if let Some(p) = pos.filter(|_| false) {"),
 'cap_ignored': lambda: sub(S, "        if pass.readers >= self.readers_per_poll {", "        if false {"),
 'wait_falls_through': lambda: sub(S, "        if cursor > released {\n            return Answer::Wait;\n        }\n        // Answer 3.", "        // Answer 3."),
 'abandon_no_wait': lambda: sub(L, "        while self.state.load(Ordering::Acquire) != DONE {\n            if self.shutdown", "        while false {\n            if self.shutdown"),
 'abandon_plain_store': lambda: sub(L, "        if self\n            .state\n            .compare_exchange(PENDING, IDLE, Ordering::AcqRel, Ordering::Acquire)\n            .is_ok()\n        {", "        if { self.state.store(IDLE, Ordering::Release); true } {"),
 'answer_after_done': lambda: (sub(L, "        self.answer.with_mut(|a| {\n            // SAFETY: TAKEN, as above.\n            unsafe { *a = ans };\n        });\n", ""), sub(L, "        self.loom_preemption_point();\n        if let Some(t) = waker {", "        self.loom_preemption_point();\n        self.answer.with_mut(|a| unsafe { *a = ans });\n        if let Some(t) = waker {")),
 'await_relaxed': lambda: sub(L, "            if self.state.load(Ordering::Acquire) == DONE {\n                // SAFETY: DONE was Acquire-observed: the writer is finished", "            if self.state.load(Ordering::Relaxed) == DONE {\n                // SAFETY: DONE was Acquire-observed: the writer is finished"),
 'pending_before_request': lambda: (sub(L, "        self.request.with_mut(|r| {\n            // SAFETY: IDLE — the writer does not touch the slot.\n            unsafe { *r = req };\n        });\n", ""), sub(L, "        self.state.store(PENDING, Ordering::Release);\n    }", "        self.state.store(PENDING, Ordering::Release);\n        self.request.with_mut(|r| unsafe { *r = req });\n    }")),
 'released_relaxed': lambda: sub(R, "self.shared.released.store(w, Ordering::Release);", "self.shared.released.store(w, Ordering::Relaxed);"),
 'no_unpark': lambda: sub(R, "        self.shared.released.store(w, Ordering::Release);\n        for t in self.wakers.iter().flatten() {\n            t.unpark();\n        }", "        self.shared.released.store(w, Ordering::Release);"),
 'attach_no_clear': lambda: sub(R, "        self.shared.catchup[id].store(false, Ordering::Relaxed);\n        self.shared.cursors[id].store(from, Ordering::Release);", "        self.shared.cursors[id].store(from, Ordering::Release);"),
 'ring_no_bound': lambda: sub(R, "if (lsn != self.next || lsn > MAX_LSN) && !self.discontinuity(lsn) {", "if lsn != self.next && !self.discontinuity(lsn) {"),
}
M[name]()
