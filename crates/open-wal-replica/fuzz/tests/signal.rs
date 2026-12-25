//! A signal delivered to the thread of a real `Receiver` must not end its
//! session.
//!
//! How this was found: while the `receiver_peer` fuzz target was being built,
//! libFuzzer's timer signal (`SIGALRM`) interrupted the target's own blocking
//! socket read, which failed with `EINTR`. `wire::FrameReader` read its source
//! the same way and returned `EINTR` as a stream error, so a signal handled on
//! a receiver thread (or on the shipper's ACK-reader thread) ended a healthy
//! session: with a read timeout set (`SO_RCVTIMEO`, which both always set),
//! `recv` fails with `EINTR` whatever `SA_RESTART` says (signal(7)). Nothing
//! was lost (the receiver commits and ACKs before it closes, and the primary
//! reconnects), but every signal cost a session.
//!
//! This test delivers the signal to the receiver's thread itself, with
//! `pthread_kill`. Before the fix it fails with
//! `the session ended after the signal: serve_connection returned
//! Err(Io(Os { code: 4, kind: Interrupted, .. }))`.
#![cfg(target_os = "linux")]

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::thread::JoinHandleExt;
use std::time::Duration;

use open_wal::WalConfig;
use open_wal_replica::{Receiver, ReceiverConfig};
use open_wal_replica_fuzz::refwire::{self, Parsed, RefFrame};

extern "C" fn noop(_: libc::c_int) {}

fn send(s: &mut TcpStream, f: &RefFrame<'_>) {
    let mut b = Vec::new();
    refwire::encode(f, &mut b);
    s.write_all(&b).unwrap();
}

/// The next replica → primary frame, or `None` at the end of the stream.
fn next(s: &mut TcpStream, inbox: &mut Vec<u8>) -> Option<(u8, u64)> {
    loop {
        if let Parsed::Frame(f, n) = refwire::parse(inbox, 0) {
            let out = match f {
                RefFrame::Hello { durable, .. } => (1, durable),
                RefFrame::Ack { durable } => (5, durable),
                RefFrame::Heartbeat { durable } => (6, durable),
                RefFrame::Err { code, .. } => (7, u64::from(code)),
                other => panic!("{other:?}"),
            };
            inbox.drain(..n);
            return Some(out);
        }
        let mut chunk = [0u8; 256];
        match s.read(&mut chunk) {
            Ok(0) => return None,
            Ok(n) => inbox.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => panic!("{e}"),
        }
    }
}

#[test]
fn a_signal_on_the_receiver_thread_does_not_end_the_session() {
    // A handler that does nothing, installed WITH `SA_RESTART`: the point is
    // that `recv` under `SO_RCVTIMEO` is interrupted anyway.
    // SAFETY: `sigaction` with a zeroed struct, a valid handler and an empty
    // mask; the handler is async-signal-safe (it does nothing).
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = noop as extern "C" fn(libc::c_int) as usize;
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        assert_eq!(libc::sigaction(libc::SIGUSR1, &sa, std::ptr::null_mut()), 0);
    }

    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = ReceiverConfig::new(WalConfig {
        segment_size: 4096,
        max_record_size: 64,
    });
    cfg.batch_records = 1;
    cfg.idle_timeout = Some(Duration::from_secs(30));
    let mut rx = Receiver::open(&tmp.path().join("wal"), cfg).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut primary = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    primary
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let (served, _) = listener.accept().unwrap();
    let handle = std::thread::spawn(move || {
        let res = rx.serve_connection(served);
        (rx, res)
    });
    let thread = handle.as_pthread_t();

    let mut inbox = Vec::new();
    assert_eq!(next(&mut primary, &mut inbox), Some((1, 0)), "HELLO");
    send(&mut primary, &RefFrame::Serving { from: 1, oldest: 1 });
    send(
        &mut primary,
        &RefFrame::Record {
            lsn: 1,
            payload: b"before",
        },
    );
    assert_eq!(next(&mut primary, &mut inbox), Some((5, 1)), "ACK 1");

    // The receiver is now blocked in `recv`, with nothing pending. Signal its
    // thread three times.
    for _ in 0..3 {
        std::thread::sleep(Duration::from_millis(40));
        // SAFETY: `thread` is the id of a thread that has not been joined.
        assert_eq!(unsafe { libc::pthread_kill(thread, libc::SIGUSR1) }, 0);
    }
    std::thread::sleep(Duration::from_millis(40));

    send(
        &mut primary,
        &RefFrame::Record {
            lsn: 2,
            payload: b"after",
        },
    );
    let got = next(&mut primary, &mut inbox);
    if got != Some((5, 2)) {
        let (_rx, res) = handle.join().unwrap();
        panic!(
            "the session ended after the signal: serve_connection returned {res:?} (next frame \
             on the wire: {got:?})"
        );
    }
    primary.shutdown(Shutdown::Write).unwrap();
    assert_eq!(next(&mut primary, &mut inbox), None);
    let (rx, res) = handle.join().unwrap();
    assert!(res.is_ok(), "{res:?}");
    assert_eq!(rx.durable_lsn().0, 2);
}
