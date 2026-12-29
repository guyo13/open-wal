//! The fault proxy's file must hold the replica's `ERR(Contiguity)` for every
//! `RECORD` the proxy duplicated, also when the primary side keeps sending
//! after the duplicate (validator rule 7 counts exactly that line).
//!
//! Finding of the 2026-12-26 gate-length soak (round 1873, link `a2`, session
//! 676): the proxy file ended `dup`, `ack`, `end` with no `err` and no `close`
//! line, and rule 7 failed with "the proxy duplicated or dropped a RECORD in
//! session 676 and the replica answered 0 ERR(Contiguity), expected exactly
//! 1". The replica had sent the `ERR`; the proxy had stopped reading.
//!
//! Here: a real `Receiver` behind a real `FaultProxy`, and a hand-driven
//! primary side that never stops writing `RECORD`s until its socket fails.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::time::Duration;

use open_wal::{Lsn, WalConfig};
use open_wal_replica::wire::{self, Frame};
use open_wal_replica::{Receiver, ReceiverConfig, ReplError};
use open_wal_replica_harness::files::{Line, read_lines};
use open_wal_replica_harness::proxy::FaultProxy;

const SESSIONS: usize = 100;
const WAL: WalConfig = WalConfig {
    segment_size: 1 << 20,
    max_record_size: 256,
};

fn root() -> PathBuf {
    let d = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("rm8b")
        .join("proxy-dup");
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("run directory");
    d
}

/// Read one frame; `None` at the end of the stream or on any error.
fn read_frame(s: &mut TcpStream, buf: &mut Vec<u8>) -> Option<()> {
    buf.clear();
    buf.resize(wire::LEN_PREFIX, 0);
    s.read_exact(buf).ok()?;
    let len = wire::frame_len(buf, &wire::Limits::new(WAL.max_record_size))
        .ok()
        .flatten()?;
    buf.resize(len, 0);
    s.read_exact(&mut buf[wire::LEN_PREFIX..]).ok()?;
    Some(())
}

#[test]
fn a_duplicate_is_answered_in_the_proxy_file_when_the_primary_keeps_sending() {
    let dir = root();
    let file = dir.join("a.proxy");
    let limits = wire::Limits::new(WAL.max_record_size);

    // The replica: a real receiver whose only commit is the end-of-session
    // one, so its last ACK and its ERR are written together at the close.
    let mut cfg = ReceiverConfig::new(WAL);
    cfg.batch_records = 1_000_000;
    cfg.batch_interval = Duration::from_secs(30);
    let mut rx = Receiver::open(&dir.join("replica"), cfg).expect("receiver");
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let replica = std::thread::spawn(move || {
        let mut results = Vec::new();
        for _ in 0..SESSIONS {
            let (s, _) = listener.accept().expect("accept");
            results.push(rx.serve_connection(s));
        }
        results
    });

    let proxy = FaultProxy::start(&file, WAL.max_record_size).expect("proxy");
    proxy.set_upstream(port);

    let mut buf = Vec::new();
    let mut out = Vec::new();
    for s in 0..SESSIONS {
        // One duplicate per session: the first RECORD is forwarded twice.
        proxy.duplicate_next_record();
        let mut p = TcpStream::connect(proxy.addr()).expect("connect to the proxy");
        p.set_nodelay(true).expect("nodelay");
        p.set_read_timeout(Some(Duration::from_secs(20)))
            .expect("read timeout");
        read_frame(&mut p, &mut buf).expect("HELLO");
        let d = match wire::decode_frame(&buf, &limits) {
            Ok(wire::Decoded::Frame(Frame::Hello { durable_lsn, .. }, _)) => durable_lsn.0,
            other => panic!("session {s}: expected HELLO, got {other:?}"),
        };
        assert_eq!(
            d, s as u64,
            "session {s}: one record is accepted per session"
        );
        out.clear();
        wire::encode_frame(
            &Frame::Serving {
                from_lsn: Lsn(d + 1),
                primary_oldest: Lsn(1),
            },
            &mut out,
        );
        p.write_all(&out).expect("SERVING");
        // The stream: dense RECORDs, never stopping for anything the replica
        // says, until the socket fails (bounded: about 5 MiB).
        let payload = [0x5Au8; 100];
        let mut failed = false;
        for lsn in d + 1..d + 40_000 {
            out.clear();
            wire::encode_record(&mut out, Lsn(lsn), &payload);
            if p.write_all(&out).is_err() {
                failed = true;
                break;
            }
        }
        assert!(
            failed,
            "session {s}: the stream was never cut off: the replica did not close on the \
             duplicate"
        );
        // Read whatever was forwarded back, to the end, before the next session.
        while read_frame(&mut p, &mut buf).is_some() {}
    }

    let results = replica.join().expect("replica thread");
    for (s, r) in results.iter().enumerate() {
        assert!(
            matches!(r, Err(ReplError::Contiguity { .. })),
            "session {s}: the receiver returned {r:?}, expected Contiguity"
        );
    }
    assert!(
        proxy.drain(Duration::from_secs(10)),
        "a pump was still blocked 10 s after every session's sockets were closed"
    );
    drop(proxy);

    // Validator rule 7, on this file: exactly one ERR(Contiguity) from the
    // replica in every session in which the proxy duplicated a RECORD.
    let lines: Vec<Line> = read_lines(&file)
        .expect("proxy file")
        .iter()
        .filter_map(|l| Line::parse(l))
        .collect();
    let mut failures = Vec::new();
    let mut dups = 0;
    for s in 0..SESSIONS as u64 {
        let of = |kind: &str| {
            lines
                .iter()
                .filter(|l| l.kind == kind && l.u64("s") == Some(s))
                .collect::<Vec<_>>()
        };
        if of("dup").len() != 1 {
            continue;
        }
        dups += 1;
        let errs = of("err")
            .iter()
            .filter(|l| l.get("dir") == Some("r2p") && l.get("code") == Some("Contiguity"))
            .count();
        if errs != 1 {
            failures.push(format!(
                "the proxy duplicated or dropped a RECORD in session {s} and the replica \
                 answered {errs} ERR(Contiguity), expected exactly 1 (acks logged: {:?}; close \
                 lines: {})",
                of("ack")
                    .iter()
                    .filter_map(|l| l.u64("v"))
                    .collect::<Vec<_>>(),
                of("close").len()
            ));
        }
    }
    assert_eq!(dups, SESSIONS, "every session must have had its duplicate");
    assert!(
        lines.iter().all(|l| l.kind != "violation"),
        "the proxy logged a wire violation"
    );
    assert!(
        failures.is_empty(),
        "{} of {SESSIONS} sessions (proxy file kept: {}):\n{}",
        failures.len(),
        file.display(),
        failures.join("\n")
    );
    let _ = std::fs::remove_dir_all(&dir);
}
