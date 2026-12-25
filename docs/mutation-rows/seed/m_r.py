# Kickoff R (replica RM8a: fuzz targets) — the implementing agent's rows.
# Run from the repository root:
#   python3 docs/mutation-rows/seed/m_r.py <row>
# then fuzz the named target from the committed seeds and corpus
#   cd crates/open-wal-replica
#   TMPDIR=/dev/shm cargo +nightly fuzz run <target> /tmp/scratch-corpus \
#       fuzz/corpus/<target> fuzz/seeds/<target> -- -max_total_time=120
# then
#   git checkout crates/open-wal-replica/src
# Row -> target that must crash:
#   crc_skipped              receiver_peer   (also wire_decode)
#   alloc_before_validate    wire_decode
#   len_above_max            wire_decode     (also receiver_peer)
#   payload_above_max        wire_decode     (extra row: the per-RECORD bound)
#   no_contiguity_check      receiver_peer
#   no_contiguity_at_all     receiver_peer   (extra row: the R2 check removed too)
#   ack_before_commit        receiver_peer
#   heartbeat_last_lsn       receiver_peer   (extra row: R4 on heartbeat answers)
#   encoder_wrong_len        wire_decode
#   timed_eintr_is_error     fuzz/tests/signal.rs test 1 (extra row: the defect this PR fixes;
#                            not caught by receiver_peer: libFuzzer's signal lands on the
#                            main thread)
#   timed_no_bound           fuzz/tests/signal.rs tests 2 and 3, and
#                            timed::tests::periodic_signals_cannot_stretch_the_timeout
#                            (review round 1: a retry that waits the full timeout again)
#   timed_swallows_timeouts  receiver_peer (review round 1: "timeouts never fire")
#   reader_swallows_timeouts wire_decode   (the same, inside FrameReader)
#   timed_restarts_when_used_up  timed::tests::a_signal_after_the_timeout_is_used_up_is_timed_out
#                            (review round 2: "a used-up timeout starts over")
#   is_timeout_wouldblock_only   receiver::tests::timed_out_with_records_pending_commits_acks_and_keeps_the_session
#                            (review round 2)
#   release_on_capture       model
#   catchup_one_late         model           (extra row)
import sys

W = "crates/open-wal-replica/src/wire.rs"
R = "crates/open-wal-replica/src/receiver.rs"
S = "crates/open-wal-replica/src/shipper.rs"
T = "crates/open-wal-replica/src/timed.rs"

ROWS = {
    "crc_skipped": (W, [(
        """            if u32_at(body, 8) != record_crc(lsn, payload) {
                return Err(ReplError::WireCrc);
            }
""", "")]),
    "alloc_before_validate": (W, [(
        """    let len = u32::from_le_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]);
""",
        """    let len = u32::from_le_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]);
    std::hint::black_box(Vec::<u8>::with_capacity(len as usize));
""")]),
    "len_above_max": (W, [(
        """    if u64::from(len) > limits.max_len() {
        return Err(ReplError::Protocol("frame exceeds length limit"));
    }
""", "")]),
    "payload_above_max": (W, [(
        """            if payload.len() as u64 > u64::from(limits.max_payload) {
                return Err(ReplError::Protocol(
                    "RECORD payload exceeds max_record_size",
                ));
            }
""", "")]),
    "no_contiguity_check": (R, [(
        """                    if lsn != expected {
                        return Err(ReplError::Contiguity { expected, got: lsn });
                    }
""", "                    let _ = expected;\n")]),
    "no_contiguity_at_all": (R, [
        ("""                    if lsn != expected {
                        return Err(ReplError::Contiguity { expected, got: lsn });
                    }
""", "                    let _ = expected;\n"),
        ("""                    if got != lsn {
                        return Err(ReplError::Contiguity { expected: lsn, got });
                    }
""", ""),
    ]),
    "ack_before_commit": (R, [(
        """        let w = match self.wal.commit() {
""",
        """        let early = self.wal.last_lsn();
        let _ = self.send(stream, &Frame::Ack { durable_lsn: early });
        let w = match self.wal.commit() {
"""), (
        """        let _ = self.send(stream, &Frame::Ack { durable_lsn: w });
        Ok(())
""", "        Ok(())\n")]),
    "heartbeat_last_lsn": (R, [(
        """                    let durable_lsn = self.wal.durable_lsn();
                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;
""",
        """                    let durable_lsn = self.wal.last_lsn();
                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;
""")]),
    "encoder_wrong_len": (W, [(
        """    let len = u32::try_from(1 + body_len).expect("frame body exceeds u32 length field");
""",
        """    let len = u32::try_from(body_len).expect("frame body exceeds u32 length field");
""")]),
    "timed_eintr_is_error": (T, [(
        """                Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                    // A signal.""",
        """                Err(e) if e.kind() == io::ErrorKind::Interrupted && buf.is_empty() => {
                    // A signal.""")]),
    "timed_no_bound": (T, [(
        """                    let Some(timeout) = self.timeout else {
                        continue;
                    };
""",
        """                    let Some(timeout) = self.timeout else {
                        continue;
                    };
                    if !buf.is_empty() {
                        continue;
                    }
""")]),
    "timed_swallows_timeouts": (T, [(
        """                other => break other,
""",
        """                Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {}
                other => break other,
""")]),
    "timed_restarts_when_used_up": (T, [(
        """        let started = Instant::now();
""",
        """        let mut started = Instant::now();
"""), (
        """                    let Some(left) = timeout.checked_sub(started.elapsed()) else {
                        break Err(io::ErrorKind::TimedOut.into());
                    };
                    if left.is_zero() {
                        break Err(io::ErrorKind::TimedOut.into());
                    }
""",
        """                    let left = match timeout.checked_sub(started.elapsed()) {
                        Some(left) if !left.is_zero() => left,
                        _ => {
                            started = Instant::now();
                            timeout
                        }
                    };
""")]),
    "is_timeout_wouldblock_only": (R, [(
        """        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
""",
        """        io::ErrorKind::WouldBlock
""")]),
    "reader_swallows_timeouts": (W, [(
        """        let n = self.inner.read(&mut self.buf[self.end..])?;
""",
        """        let n = loop {
            match self.inner.read(&mut self.buf[self.end..]) {
                Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {}
                other => break other?,
            }
        };
""")]),
    "release_on_capture": (S, [(
        """        self.w.producer.capture(lsn, payload);
    }
""",
        """        self.w.producer.capture(lsn, payload);
        self.w.producer.release(lsn);
    }
""")]),
}

row = sys.argv[1]
path, edits = ROWS[row]
src = open(path).read()
for old, new in edits:
    assert src.count(old) == 1, (row, old)
    src = src.replace(old, new)
open(path, "w").write(src)
print("applied", row, "to", path)
