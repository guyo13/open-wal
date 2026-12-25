# PR #75 (replica RM8a: fuzz targets) — the independent reviewer's rows.
# Written against fc74c3f. Run from the repository root:
#   python3 docs/mutation-rows/seed/m75.py <row>
# then fuzz the named target from the committed seeds and corpus
#   cd crates/open-wal-replica
#   TMPDIR=/dev/shm cargo +nightly fuzz run <target> <scratch-corpus> \
#       fuzz/corpus/<target> fuzz/seeds/<target> -- -max_total_time=120
# (row `eintr_swallows_timeouts` is judged by `cargo test -p open-wal-replica`
# as well), then
#   git checkout crates/open-wal-replica/src
#
# Row -> outcome at fc74c3f (120 s per target, committed seeds + corpus):
#   crc_header_only                  wire_decode CAUGHT, receiver_peer CAUGHT
#   crc_decoder_accepts_header_only  wire_decode CAUGHT (4 s); receiver_peer SURVIVED
#                                    (its script has no "RECORD with a chosen wrong CRC" step)
#   max_len_plus_one                 wire_decode CAUGHT, receiver_peer CAUGHT
#   reader_loses_bytes_at_prefix     wire_decode CAUGHT; receiver_peer SURVIVED
#                                    (needs one socket read ending 4 bytes into the next frame)
#   dup_lsn_appended                 receiver_peer CAUGHT
#   ack_early_on_interval_path       receiver_peer CAUGHT
#   heartbeat_durable_plus_one       receiver_peer CAUGHT
#   no_err_on_protocol_violation     receiver_peer CAUGHT
#   final_batch_not_acked            receiver_peer CAUGHT
#   hello_durable_big_endian         wire_decode CAUGHT, receiver_peer CAUGHT
#   eintr_swallows_timeouts          wire_decode SURVIVED, receiver_peer SURVIVED;
#                                    CAUGHT by `cargo test -p open-wal-replica`
#                                    (wire::tests::frame_reader_keeps_partial_bytes_across_a_timeout;
#                                    tests/book_replication.rs then hangs)
#   catchup_truncates_long_payload   model CAUGHT
#   unseen_replica_does_not_pin      model CAUGHT
import sys

W = "crates/open-wal-replica/src/wire.rs"
R = "crates/open-wal-replica/src/receiver.rs"
S = "crates/open-wal-replica/src/shipper.rs"

ROWS = {
    # (a) The record CRC no longer covers the payload — encoder and decoder
    # alike, so the crate is self-consistent.
    "crc_header_only": (W, [(
        """    crc32c::crc32c_append(crc32c::crc32c(&lsn.0.to_le_bytes()), payload)
""",
        """    let _ = payload;
    crc32c::crc32c(&lsn.0.to_le_bytes())
""")]),
    # (a, second form) The decoder also accepts a CRC over the LSN alone; the
    # encoder is correct.
    "crc_decoder_accepts_header_only": (W, [(
        """            if u32_at(body, 8) != record_crc(lsn, payload) {
                return Err(ReplError::WireCrc);
            }
""",
        """            if u32_at(body, 8) != record_crc(lsn, payload)
                && u32_at(body, 8) != crc32c::crc32c(&lsn.0.to_le_bytes())
            {
                return Err(ReplError::WireCrc);
            }
""")]),
    # (b) Off by one in the frame length limit.
    "max_len_plus_one": (W, [(
        """    if u64::from(len) > limits.max_len() {
        return Err(ReplError::Protocol("frame exceeds length limit"));
    }
""",
        """    if u64::from(len) > limits.max_len() + 1 {
        return Err(ReplError::Protocol("frame exceeds length limit"));
    }
""")]),
    # (c) FrameReader: when exactly the 4-byte length prefix of the next frame
    # is buffered behind a consumed frame, the prefix is not moved to the front.
    "reader_loses_bytes_at_prefix": (W, [(
        """        if self.start > 0 {
            self.buf.copy_within(self.start..self.end, 0);
""",
        """        if self.start > 0 {
            if self.end - self.start != LEN_PREFIX {
                self.buf.copy_within(self.start..self.end, 0);
            }
""")]),
    # (d) A RECORD whose LSN equals last_lsn is appended (as last + 1).
    "dup_lsn_appended": (R, [(
        """                    if lsn != expected {
                        return Err(ReplError::Contiguity { expected, got: lsn });
                    }
""",
        """                    if lsn != expected && lsn != self.wal.last_lsn() {
                        return Err(ReplError::Contiguity { expected, got: lsn });
                    }
"""), (
        """                    if got != lsn {
                        return Err(ReplError::Contiguity { expected: lsn, got });
                    }
""",
        """                    if got != lsn && got.0 != lsn.0.wrapping_add(1) {
                        return Err(ReplError::Contiguity { expected: lsn, got });
                    }
""")]),
    # (e) ACK before commit on the batch_interval (timer) path only.
    "ack_early_on_interval_path": (R, [(
        """                    if now >= deadline {
                        self.commit_and_ack(stream)?;
""",
        """                    if now >= deadline {
                        let early = self.wal.last_lsn();
                        if early != self.wal.durable_lsn() {
                            let _ = self.send(stream, &Frame::Ack { durable_lsn: early });
                            if let Err(e) = self.wal.commit() {
                                self.poisoned = true;
                                return Err(ReplError::Wal(e));
                            }
                            self.watermarks.durable.store(early.0, Ordering::Release);
                        }
""")]),
    # (f) HEARTBEAT answered with durable + 1.
    "heartbeat_durable_plus_one": (R, [(
        """                    let durable_lsn = self.wal.durable_lsn();
                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;
""",
        """                    let durable_lsn = Lsn(self.wal.durable_lsn().0.saturating_add(1));
                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;
""")]),
    # (g) No ERR frame for a protocol violation (the session still ends).
    "no_err_on_protocol_violation": (R, [(
        """        } else {
            e.err_code()
        };
""",
        """        } else {
            e.err_code().filter(|c| !matches!(c, ErrCode::Protocol))
        };
""")]),
    # (h) The end-of-session commit happens, its ACK is never sent.
    "final_batch_not_acked": (R, [(
        """        let res = match (res, self.commit_and_ack(&stream)) {
""",
        """        let fin = if self.wal.last_lsn() == self.wal.durable_lsn() {
            Ok(())
        } else {
            match self.wal.commit() {
                Ok(w) => {
                    self.watermarks.durable.store(w.0, Ordering::Release);
                    Ok(())
                }
                Err(e) => {
                    self.poisoned = true;
                    Err(ReplError::Wal(e))
                }
            }
        };
        let res = match (res, fin) {
""")]),
    # (i) HELLO's durable LSN encoded big-endian.
    "hello_durable_big_endian": (W, [(
        """            out.extend_from_slice(&replica_id.to_le_bytes());
            out.extend_from_slice(&durable_lsn.0.to_le_bytes());
""",
        """            out.extend_from_slice(&replica_id.to_le_bytes());
            out.extend_from_slice(&durable_lsn.0.to_be_bytes());
""")]),
    # (j) The EINTR retry loop also retries a timed-out read: neither the
    # receiver's idle timeout, nor its batch_interval, nor the shipper's ACK
    # timeout can fire.
    "eintr_swallows_timeouts": (W, [(
        """                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
""",
        """                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::Interrupted
                            | io::ErrorKind::WouldBlock
                            | io::ErrorKind::TimedOut
                    ) => {}
""")]),
    # (k) Shipper, catch-up path only: a payload longer than 48 bytes is
    # shipped truncated (with a valid CRC, computed at send).
    "catchup_truncates_long_payload": (S, [(
        """                    chunk_push(buf, lsn, payload);
                    bytes = bytes.saturating_add(payload.len() + CHUNK_RECORD_OVERHEAD);
""",
        """                    chunk_push(buf, lsn, &payload[..payload.len().min(48)]);
                    bytes = bytes.saturating_add(payload.len() + CHUNK_RECORD_OVERHEAD);
""")]),
    # (k, second) checkpoint_bound: a replica never seen is reported as unseen
    # but no longer pins the bound at 0 (§11 row 4).
    "unseen_replica_does_not_pin": (S, [(
        """                bound.unseen.push(id); // row 4
                0
""",
        """                bound.unseen.push(id); // row 4
                continue;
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
