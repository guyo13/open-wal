//! Signals delivered to the thread of a real `Receiver` (spec §7, "Timeouts and
//! signals"): a signal must not end a session, and signals must not keep a
//! timeout from firing.
//!
//! With a read timeout set (`SO_RCVTIMEO`, which the receiver and the
//! shipper's ACK reader always set), `recv` fails with `EINTR` for any handled
//! signal, whatever `SA_RESTART` says (signal(7)).
//!
//! - Returned as a stream error, `EINTR` ended a healthy session on every
//!   signal (the code before this PR; found while the `receiver_peer` fuzz
//!   target was being built, when libFuzzer's timer interrupted the target's
//!   own read). Test 1. Before the fix it fails with `the session ended after
//!   the signal: serve_connection returned Err(Io(Os { code: 4, kind:
//!   Interrupted, .. }))`.
//! - Retried as it is, the `recv` waits its full timeout again, so a signal
//!   source faster than the timeout keeps a dead-primary session open for ever
//!   and holds back the `batch_interval` commit (found in review). Tests 2 and
//!   3. `timed::Timed` bounds the total wait of one read by the timeout.
//!
//! The signals are delivered to the receiver's own thread with `pthread_kill`.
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

/// A handler that does nothing, installed WITH `SA_RESTART`: the point is
/// that `recv` under `SO_RCVTIMEO` is interrupted anyway.
fn install_handler() {
    // SAFETY: `sigaction` with a zeroed struct, a valid handler and an empty
    // mask; the handler is async-signal-safe (it does nothing).
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = noop as extern "C" fn(libc::c_int) as usize;
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        assert_eq!(libc::sigaction(libc::SIGUSR1, &sa, std::ptr::null_mut()), 0);
    }
}

#[test]
fn a_signal_on_the_receiver_thread_does_not_end_the_session() {
    install_handler();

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

/// A receiver serving one connection on its own thread, and a signal source
/// that hits that thread every `every` until told to stop.
struct Signalled {
    primary: TcpStream,
    done: std::sync::mpsc::Receiver<Result<(), open_wal_replica::ReplError>>,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    signals: std::sync::Arc<std::sync::atomic::AtomicU64>,
    _tmp: tempfile::TempDir,
}

fn start(cfg: ReceiverConfig, every: Option<Duration>) -> Signalled {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    install_handler();
    let tmp = tempfile::tempdir().unwrap();
    let mut rx = Receiver::open(&tmp.path().join("wal"), cfg).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let primary = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    primary
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let (served, _) = listener.accept().unwrap();
    let (tx, done) = std::sync::mpsc::channel();
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let signals = std::sync::Arc::new(AtomicU64::new(0));
    let handle = std::thread::spawn(move || {
        let _ = tx.send(rx.serve_connection(served));
    });
    if let Some(every) = every {
        let thread = handle.as_pthread_t();
        let (stop, signals) = (stop.clone(), signals.clone());
        std::thread::spawn(move || {
            // Keeps `handle` (so the thread id stays valid) until told to stop.
            while !stop.load(Ordering::Acquire) {
                std::thread::sleep(every);
                if handle.is_finished() {
                    break;
                }
                // SAFETY: the thread has not been joined (`handle` is alive).
                unsafe { libc::pthread_kill(thread, libc::SIGUSR1) };
                signals.fetch_add(1, Ordering::AcqRel);
            }
        });
    }
    Signalled {
        primary,
        done,
        stop,
        signals,
        _tmp: tmp,
    }
}

impl Drop for Signalled {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
    }
}

/// How long a session with a silent primary lasts under `idle_timeout` 500 ms.
fn silent_primary_session(every: Option<Duration>) -> (Option<Duration>, u64) {
    let mut cfg = ReceiverConfig::new(WalConfig {
        segment_size: 4096,
        max_record_size: 64,
    });
    cfg.idle_timeout = Some(Duration::from_millis(500));
    let mut s = start(cfg, every);
    let mut inbox = Vec::new();
    assert_eq!(next(&mut s.primary, &mut inbox), Some((1, 0)), "HELLO");
    send(&mut s.primary, &RefFrame::Serving { from: 1, oldest: 1 });
    // From here the primary says nothing and keeps its socket open.
    let t0 = std::time::Instant::now();
    let ended = s
        .done
        .recv_timeout(Duration::from_secs(4))
        .ok()
        .map(|_| t0.elapsed());
    (ended, s.signals.load(std::sync::atomic::Ordering::Acquire))
}

#[test]
fn periodic_signals_do_not_keep_a_dead_primary_session_open() {
    // Control: without signals the idle timeout ends the session.
    let (quiet, _) = silent_primary_session(None);
    let quiet = quiet.expect("control: the idle timeout must end the session");
    assert!(
        quiet >= Duration::from_millis(450) && quiet < Duration::from_millis(1500),
        "control: a 500 ms idle timeout ended the session after {quiet:?}"
    );
    // A signal every 100 ms: five times faster than the timeout.
    let (ended, signals) = silent_primary_session(Some(Duration::from_millis(100)));
    let Some(ended) = ended else {
        panic!(
            "a silent primary's session was still open after 4 s under a signal every 100 ms \
             ({signals} signals; idle_timeout 500 ms): the signals kept the timeout from firing"
        );
    };
    assert!(
        signals >= 3,
        "anti-vacuity: only {signals} signals were delivered"
    );
    assert!(
        ended >= Duration::from_millis(450) && ended < Duration::from_millis(1500),
        "idle_timeout 500 ms, a signal every 100 ms: the session ended after {ended:?}"
    );
}

#[test]
fn periodic_signals_do_not_hold_back_the_batch_interval_commit() {
    let mut cfg = ReceiverConfig::new(WalConfig {
        segment_size: 4096,
        max_record_size: 64,
    });
    cfg.batch_records = 1000;
    cfg.batch_interval = Duration::from_millis(400);
    cfg.idle_timeout = Some(Duration::from_secs(30));
    let mut s = start(cfg, Some(Duration::from_millis(100)));
    s.primary
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut inbox = Vec::new();
    assert_eq!(next(&mut s.primary, &mut inbox), Some((1, 0)), "HELLO");
    send(&mut s.primary, &RefFrame::Serving { from: 1, oldest: 1 });
    send(
        &mut s.primary,
        &RefFrame::Record {
            lsn: 1,
            payload: b"pending",
        },
    );
    // One record pending, the batch far from full, nothing more sent: only
    // the batch_interval timer can commit it.
    let t0 = std::time::Instant::now();
    let mut chunk = [0u8; 64];
    let got = loop {
        if let Parsed::Frame(RefFrame::Ack { durable }, _) = refwire::parse(&inbox, 0) {
            break Some(durable);
        }
        match s.primary.read(&mut chunk) {
            Ok(0) => break None,
            Ok(n) => inbox.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => break None,
        }
    };
    let took = t0.elapsed();
    assert_eq!(
        got,
        Some(1),
        "no ACK within 3 s for a record pending under batch_interval 400 ms and a signal every \
         100 ms: the signals held the commit back"
    );
    assert!(
        took >= Duration::from_millis(350) && took < Duration::from_millis(1500),
        "batch_interval 400 ms: the ACK came after {took:?}"
    );
}
