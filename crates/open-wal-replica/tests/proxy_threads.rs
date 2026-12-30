//! The test `Proxy` (`tests/common`) leaves no thread behind: when
//! `Proxy::stop` returns, the accept loop and both pumps of every session
//! have ended and have been joined, whatever they were doing.
//!
//! Why it matters: the `model` fuzz target builds two proxies per execution.
//! A pump that is still running (or still exiting) when an execution returns
//! is alive when libFuzzer runs LeakSanitizer's check, and its `Thread`
//! handle was reported as a leak (fuzz/README.md, "Threads and the leak
//! check").
//!
//! One test, alone in this binary: it counts the process's threads in
//! `/proc/self/task`, so no other test may run beside it. Linux only.

#![cfg(target_os = "linux")]

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

use common::{DurableTap, Proxy};

fn threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("/proc/self/task")
        .count()
}

/// The kernel removes a joined thread's `/proc` entry a moment after `join`
/// returns, so the count is polled for a short time. A thread that is still
/// running (blocked in `read`, or spinning in a pause) never leaves it.
fn assert_threads(want: usize, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let n = threads();
        if n == want {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: {n} threads in the process 2 s after Proxy::stop returned, {want} before \
             the proxy was started: a proxy thread outlived stop()"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A session through `proxy`: the primary's end and the replica's end.
fn session(proxy: &Proxy, upstream: &TcpListener) -> (TcpStream, TcpStream) {
    let before = proxy.session_count();
    let primary = TcpStream::connect(proxy.addr).expect("connect to the proxy");
    let (replica, _) = upstream.accept().expect("accept the proxy's connection");
    common::wait_until(10, "the session to be logged", || {
        proxy.session_count() == before + 1
    });
    (primary, replica)
}

fn stop_bounded(proxy: Proxy, what: &str) {
    let t = Instant::now();
    proxy.stop();
    let took = t.elapsed();
    assert!(
        took < Duration::from_secs(5),
        "{what}: Proxy::stop took {took:?}"
    );
}

#[test]
fn a_stopped_proxy_leaves_no_thread_behind() {
    let upstream = TcpListener::bind("127.0.0.1:0").expect("bind");
    let start = || Proxy::start(upstream.local_addr().unwrap(), DurableTap::default(), 1024);
    let base = threads();

    // (a) Idle sessions: every pump is blocked in `read` on an open socket.
    // Only stop()'s own shutdown of the sockets can end them.
    let proxy = start();
    let held: Vec<_> = (0..3).map(|_| session(&proxy, &upstream)).collect();
    // The accept loop and two pumps a session, all running.
    common::wait_until(10, "(a): the pumps to start", || proxy.thread_count() == 7);
    common::wait_until(10, "(a): 7 more threads", || threads() == base + 7);
    stop_bounded(proxy, "(a) idle sessions");
    assert_threads(base, "(a) idle sessions");
    for (mut primary, mut replica) in held {
        let mut b = [0u8; 1];
        // Both ends were shut down by stop(): end of stream (or a reset).
        assert!(!matches!(primary.read(&mut b), Ok(n) if n > 0));
        assert!(!matches!(replica.read(&mut b), Ok(n) if n > 0));
    }

    // (b) A paused proxy: one primary→replica pump waits in the pause before
    // it reads, the other holds bytes it read as the pause began. stop() must
    // end both, and what they hold is not forwarded.
    let proxy = start();
    let (mut early, mut early_replica) = session(&proxy, &upstream);
    common::wait_until(10, "(b): the pumps to start", || proxy.thread_count() == 3);
    std::thread::sleep(Duration::from_millis(20)); // its pump is in `read`
    proxy.pause();
    early.write_all(&[0u8; 64]).unwrap();
    let (mut primary, mut replica) = session(&proxy, &upstream);
    primary.write_all(&[0u8; 64]).unwrap();
    std::thread::sleep(Duration::from_millis(50)); // let the first pump read
    stop_bounded(proxy, "(b) paused");
    assert_threads(base, "(b) paused");
    let mut got = Vec::new();
    let _ = replica.read_to_end(&mut got);
    let _ = early_replica.read_to_end(&mut got);
    assert!(
        got.is_empty(),
        "(b): {} bytes held by a paused proxy were forwarded by stop()",
        got.len()
    );

    // (c) Sessions the peers already ended, sessions cut by the test, and a
    // session opened just before stop(): finished and running pumps mixed.
    for round in 0..50 {
        let proxy = start();
        let (primary, replica) = session(&proxy, &upstream);
        drop((primary, replica));
        let cut = session(&proxy, &upstream);
        proxy.cut_all();
        let _open = session(&proxy, &upstream);
        common::wait_until(10, "(c): the pumps to start", || proxy.thread_count() == 7);
        stop_bounded(proxy, "(c) mixed");
        assert_threads(base, &format!("(c) mixed, round {round}"));
        drop(cut);
    }

    // (d) No session at all.
    stop_bounded(start(), "(d) no session");
    assert_threads(base, "(d) no session");
}
