//! `repl_replica` — the harness's replica node (kickoff I; replica spec §15.8).
//!
//! Opens a replica WAL with `Receiver::open_seeded(dir, cfg, None, …)` and
//! serves primary connections with its own accept loop over the public
//! `Receiver::serve_connection`, with the same fatal results as
//! `Receiver::run`. (`run` blocks in `accept`, which a signal handler cannot
//! wake.) It binds **port 0 on every start** and writes the port to its
//! status file. Test-only; not part of any library.
//!
//! # The kill point is test code
//! `--die-at on_durable:<n>` makes this binary's `DurabilityObserver`
//! `abort()` inside its n-th call: after the replica's `fdatasync`, before the
//! ACK is sent. In a split batch `on_durable` fires once per segment, so the
//! n-th call can be mid-commit; that is a legal crash point. **A production
//! observer must never do this** (the WAL's observer contract: cheap,
//! non-blocking, no I/O, must not panic).

use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use open_wal::{DurabilityObserver, Lsn, WalConfig};
use open_wal_replica::{Receiver, ReceiverConfig, ReplError};
use open_wal_replica_harness::cli::{self, Args};
use open_wal_replica_harness::files::{append_line, open_append};
use open_wal_replica_harness::{exit, proc};

struct KillPoint {
    calls: u64,
    die_at: Option<u64>,
}

impl DurabilityObserver for KillPoint {
    fn on_durable(&mut self, _durable: Lsn) {
        self.calls += 1;
        if self.die_at == Some(self.calls) {
            // Test-only crash point. Never do this in a real observer.
            std::process::abort();
        }
    }
}

fn fail(code: i32, what: &str) -> ! {
    eprintln!("repl_replica: {what}");
    std::process::exit(code)
}

fn run() -> Result<i32, String> {
    let a = Args::parse(std::env::args().skip(1), &[])?;
    a.only(&[
        "dir",
        "status",
        "parent-pid",
        "segment-size",
        "max-record-size",
        "replica-id",
        "batch-records",
        "batch-interval-ms",
        "idle-timeout-ms",
        "die-at",
        "installed",
        "status-interval-ms",
        "checkpoint-keep",
    ])?;
    let dir = PathBuf::from(a.req("dir")?);
    let status_path = PathBuf::from(a.req("status")?);
    let wal_config = WalConfig {
        segment_size: a.get("segment-size", 64 * 1024)?,
        max_record_size: a.get("max-record-size", 512)?,
    };
    let mut cfg = ReceiverConfig::new(wal_config);
    cfg.replica_id = a.get("replica-id", 0)?;
    cfg.batch_records = a.get("batch-records", 256)?;
    cfg.batch_interval = Duration::from_millis(a.get("batch-interval-ms", 2)?);
    cfg.idle_timeout = Some(Duration::from_millis(a.get("idle-timeout-ms", 1000)?));
    // How often the status thread samples the watermarks (RM7b's random
    // power cuts use 1 ms, to see a commit in flight).
    let status_interval = Duration::from_millis(a.get("status-interval-ms", 10)?);
    // RM8b (the soak): after every session, checkpoint the replica WAL up to
    // `durable_lsn - keep`. The harness has no application snapshot: the
    // snapshot LSN is the durable LSN. Never given to an archive replica.
    let checkpoint_keep: Option<u64> = a.opt("checkpoint-keep")?;
    let die_at = match a.str("die-at") {
        None => None,
        Some(s) => {
            let (p, n) = cli::point(s)?;
            if p != "on_durable" {
                return Err(format!("--die-at: unknown point '{p}'"));
            }
            Some(n)
        }
    };

    proc::die_with_parent(a.opt("parent-pid")?);
    proc::install_sigterm_flag();

    // `--installed <s>`: the LSN of the re-seed snapshot this replica has
    // installed (§10.1). The harness has no application state: the driver
    // passes it.
    let installed: Option<u64> = a.opt("installed")?;
    let (mut rx, report) = match Receiver::open_seeded(&dir, cfg, installed.map(Lsn), || {
        KillPoint { calls: 0, die_at }
    }) {
        Ok(r) => r,
        Err(e) => fail(exit::OPEN_ERR, &format!("open_seeded: {e}")),
    };
    if let Some(p) = &report.set_aside {
        eprintln!("repl_replica: set aside {}", p.display());
    }
    let listener = match TcpListener::bind("127.0.0.1:0") {
        Ok(l) => l,
        Err(e) => fail(exit::REPLICA_LISTENER, &format!("bind: {e}")),
    };
    let addr = match listener.local_addr() {
        Ok(a) => a,
        Err(e) => fail(exit::REPLICA_LISTENER, &format!("local_addr: {e}")),
    };
    let port = addr.port();
    let mut status = match open_append(&status_path, false) {
        Ok(f) => f,
        Err(e) => fail(exit::OPEN_ERR, &format!("status file: {e}")),
    };
    let marks = rx.watermarks();
    let sessions = Arc::new(AtomicU64::new(0));
    let line = |kind: &str, sessions: u64| {
        format!(
            "{kind} t={} port={port} durable={} last={} sessions={sessions}",
            proc::now_ms(),
            marks.durable_lsn().0,
            marks.last_lsn().0
        )
    };
    // The port is known to the driver only through this line.
    if append_line(&mut status, &line("start", 0)).is_err() {
        fail(exit::OPEN_ERR, "cannot write the status file");
    }

    // Status writer: the receiver's thread is inside `serve_connection`.
    {
        let marks = rx.watermarks();
        let sessions = Arc::clone(&sessions);
        let mut status = status.try_clone().map_err(|e| e.to_string())?;
        std::thread::spawn(move || {
            let mut last = (u64::MAX, u64::MAX, u64::MAX);
            loop {
                let now = (
                    marks.durable_lsn().0,
                    marks.last_lsn().0,
                    sessions.load(Ordering::Acquire),
                );
                if now != last {
                    let l = format!(
                        "status t={} port={port} durable={} last={} sessions={}",
                        proc::now_ms(),
                        now.0,
                        now.1,
                        now.2
                    );
                    let _ = append_line(&mut status, &l);
                    last = now;
                }
                std::thread::sleep(status_interval);
            }
        });
    }

    // SIGTERM watcher: end the live session (the receiver then commits, ACKs
    // and returns) and unblock `accept`.
    let live: Arc<Mutex<Option<TcpStream>>> = Arc::new(Mutex::new(None));
    {
        let live = Arc::clone(&live);
        std::thread::spawn(move || {
            while !proc::term_requested() {
                std::thread::sleep(Duration::from_millis(2));
            }
            if let Some(s) = live.lock().expect("live").as_ref() {
                // Read side only: the receiver sees a clean end of stream and
                // can still write its final ACK.
                let _ = s.shutdown(Shutdown::Read);
            }
            let _ = TcpStream::connect(addr);
        });
    }

    // Checkpoint between sessions (the receiver's thread owns the WAL inside
    // `serve_connection`). Returns false when the WAL is poisoned.
    let checkpoint = |rx: &mut Receiver<KillPoint>, status: &mut std::fs::File| -> bool {
        let Some(keep) = checkpoint_keep else {
            return true;
        };
        let up_to = rx.durable_lsn().0.saturating_sub(keep);
        if up_to == 0 {
            return true;
        }
        if let Err(e) = rx.wal_mut().checkpoint(Lsn(up_to)) {
            eprintln!("repl_replica: checkpoint: {e}");
            return false;
        }
        let l = format!(
            "checkpoint t={} port={port} durable={} last={} up_to={up_to} oldest={}",
            proc::now_ms(),
            rx.durable_lsn().0,
            rx.last_lsn().0,
            rx.wal().oldest_lsn().0
        );
        let _ = append_line(status, &l);
        true
    };
    if !checkpoint(&mut rx, &mut status) {
        fail(exit::REPLICA_POISONED, "checkpoint at start failed");
    }

    let code = loop {
        let stream = match listener.accept() {
            Ok((s, _)) => s,
            Err(e) => {
                if proc::term_requested() {
                    break exit::CLEAN;
                }
                eprintln!("repl_replica: accept: {e}");
                break exit::REPLICA_LISTENER;
            }
        };
        if proc::term_requested() {
            break exit::CLEAN;
        }
        match stream.try_clone() {
            Ok(c) => *live.lock().expect("live") = Some(c),
            Err(_) => continue,
        }
        // The watcher may have run between `accept` and the store above.
        if proc::term_requested() {
            let _ = stream.shutdown(Shutdown::Read);
        }
        sessions.fetch_add(1, Ordering::AcqRel);
        let res = rx.serve_connection(stream);
        *live.lock().expect("live") = None;
        match res {
            Ok(()) => {}
            // The same fatal results as `Receiver::run`.
            Err(ReplError::Wal(e)) => {
                eprintln!("repl_replica: poisoned: {e}");
                break exit::REPLICA_POISONED;
            }
            Err(ReplError::ReseedRequired { oldest }) => {
                eprintln!(
                    "repl_replica: RESEED_REQUIRED (primary oldest {})",
                    oldest.0
                );
                break exit::REPLICA_RESEED;
            }
            Err(ReplError::LsnExhausted { .. }) => break exit::REPLICA_LSN_EXHAUSTED,
            Err(_) => {}
        }
        if !checkpoint(&mut rx, &mut status) {
            break exit::REPLICA_POISONED;
        }
        if proc::term_requested() {
            break exit::CLEAN;
        }
    };
    let _ = append_line(&mut status, &line("exit", sessions.load(Ordering::Acquire)));
    drop(rx);
    Ok(code)
}

fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err(e) => {
            eprintln!("repl_replica: {e}");
            std::process::exit(exit::BAD_ARGS);
        }
    }
}
