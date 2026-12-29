//! The fault proxy: a loopback TCP forwarder for one primary → replica link.
//!
//! The primary dials the proxy's fixed listen address; the proxy dials the
//! replica's current port (which changes on every replica start). It forwards
//! **frame by frame**: each frame's original bytes are parsed with
//! `open_wal_replica::wire`, and then the copy is forwarded, mutated or cut.
//!
//! # The proxy file is the ACK ledger
//! Every session start, `HELLO.d`, first answer, `ACK`, replica heartbeat and
//! `ERR` is appended to a per-link file **before** the frame is forwarded.
//! The file is written by the driver's process, not by a node, so it survives
//! any node being killed, and it does not depend on the receiver's own account
//! of what it acknowledged.
//!
//! Every frame the replica sends is logged, up to the end of the replica's
//! stream, **whether or not it can still be forwarded**: a session that ends
//! from the primary's side (the primary died, or a write to the replica
//! failed) only sends the replica a FIN, and the replica → primary pump keeps
//! reading and logging until the replica closes. The validator counts the
//! replica's `ERR`s from this file (rule 7), so a frame the replica sent and
//! the proxy did not read would be a false verdict.
//!
//! Lines (`<kind> key=value …`):
//! `session s= t=`, `hello s= d=`, `serving s= from= oldest=`,
//! `reseed s= oldest=`, `ack s= v=`, `hb s= v=`, `err s= dir=p2r|r2p code=`,
//! `corrupt s= lsn=`, `cut s= lsn=`, `dup s= lsn=`, `drop s= lsn=`,
//! `close s= side=primary|replica t=` (that side closed or reset its
//! connection), `end s= records= t=`, `refused t=`, `partition t=`, `heal t=`,
//! `blackhole dir=p2r|r2p|both t=`, `unblackhole t=`, `violation s= what=`.
//! Driver marker lines (RM7b, [`FaultProxy::marker`]): `powercut recovered=`,
//! `poison_armed`, `poison_done`, `reseed_installed s=`.
//!
//! # Wire checks (per session)
//! `SERVING.from == HELLO.d + 1`; `RECORD` LSNs dense from `SERVING.from`;
//! nothing unparseable. A breach is a `violation` line, which the validator
//! fails on.

use std::fs::File;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use open_wal_replica::wire::{self, Decoded, Frame, LEN_PREFIX, Limits, RECORD_FIXED};

use crate::files::{append_line, open_append};
use crate::proc::now_ms;

struct Inner {
    listen: SocketAddr,
    upstream_port: AtomicU16,
    refusing: AtomicBool,
    stop: AtomicBool,
    delay_us: AtomicU64,
    throttle_bps: AtomicU64,
    /// `n > 0`: corrupt the n-th `RECORD` with a non-empty payload from now.
    corrupt_in: Mutex<u64>,
    cut_armed: AtomicBool,
    dup_armed: AtomicBool,
    drop_armed: AtomicBool,
    /// Bit 1: drop primary → replica frames; bit 2: drop replica → primary.
    blackhole: AtomicU8,
    /// Sessions whose pumps are still running.
    active: AtomicUsize,
    file: Mutex<File>,
    pairs: Mutex<Vec<(usize, TcpStream, TcpStream)>>,
    sessions: AtomicUsize,
    limits: Limits,
}

impl Inner {
    fn log(&self, line: &str) {
        let mut f = self.file.lock().expect("proxy file");
        // A proxy that cannot write its ledger must not forward silently.
        append_line(&mut f, line).expect("write the proxy file");
    }

    fn violation(&self, s: usize, what: &str) {
        self.log(&format!("violation s={s} what={}", what.replace(' ', "_")));
    }
}

/// A fault proxy for one link. Dropping it stops it.
pub struct FaultProxy {
    inner: Arc<Inner>,
    accept: Option<JoinHandle<()>>,
}

impl FaultProxy {
    /// Listen on a fresh loopback port and log to `file` (appended). No
    /// upstream is set: connections are refused until
    /// [`set_upstream`](FaultProxy::set_upstream).
    pub fn start(file: &Path, max_payload: u32) -> io::Result<FaultProxy> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let inner = Arc::new(Inner {
            listen: listener.local_addr()?,
            upstream_port: AtomicU16::new(0),
            refusing: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            delay_us: AtomicU64::new(0),
            throttle_bps: AtomicU64::new(0),
            corrupt_in: Mutex::new(0),
            cut_armed: AtomicBool::new(false),
            dup_armed: AtomicBool::new(false),
            drop_armed: AtomicBool::new(false),
            blackhole: AtomicU8::new(0),
            active: AtomicUsize::new(0),
            file: Mutex::new(open_append(file, false)?),
            pairs: Mutex::new(Vec::new()),
            sessions: AtomicUsize::new(0),
            limits: Limits::new(max_payload),
        });
        let i2 = Arc::clone(&inner);
        let accept = std::thread::spawn(move || accept_loop(&i2, &listener));
        Ok(FaultProxy {
            inner,
            accept: Some(accept),
        })
    }

    /// The address the primary dials. It never changes.
    #[must_use]
    pub fn addr(&self) -> SocketAddr {
        self.inner.listen
    }

    /// Point the proxy at the replica's current port.
    pub fn set_upstream(&self, port: u16) {
        self.inner.upstream_port.store(port, Ordering::Release);
    }

    /// Partition: refuse new connections and cut every live one.
    pub fn partition(&self) {
        self.inner.refusing.store(true, Ordering::SeqCst);
        self.inner.log(&format!("partition t={}", now_ms()));
        self.cut_all();
    }

    /// Heal a partition.
    pub fn heal(&self) {
        self.inner.log(&format!("heal t={}", now_ms()));
        self.inner.refusing.store(false, Ordering::SeqCst);
    }

    /// Cut every live connection (new ones are still accepted).
    pub fn cut_all(&self) {
        for (_, a, b) in self.inner.pairs.lock().expect("pairs").iter() {
            let _ = a.shutdown(Shutdown::Both);
            let _ = b.shutdown(Shutdown::Both);
        }
    }

    /// Delay every forwarded frame by `d` (zero: off).
    pub fn set_delay(&self, d: Duration) {
        self.inner
            .delay_us
            .store(d.as_micros() as u64, Ordering::Release);
    }

    /// Throttle each direction to `bytes_per_sec` (0: off).
    pub fn set_throttle(&self, bytes_per_sec: u64) {
        self.inner
            .throttle_bps
            .store(bytes_per_sec, Ordering::Release);
    }

    /// Cut the link in the middle of the next primary → replica `RECORD`:
    /// half of the frame is forwarded, then both sides are closed.
    pub fn cut_next_record(&self) {
        self.inner.cut_armed.store(true, Ordering::SeqCst);
    }

    /// Flip one payload byte of the `n`-th (`n ≥ 1`) `RECORD` with a non-empty
    /// payload forwarded from now on, keeping its original CRC.
    pub fn corrupt_nth_record(&self, n: u64) {
        *self.inner.corrupt_in.lock().expect("corrupt") = n;
    }

    /// Forward the next primary → replica `RECORD` twice.
    pub fn duplicate_next_record(&self) {
        self.inner.dup_armed.store(true, Ordering::SeqCst);
    }

    /// Do not forward the next primary → replica `RECORD` (the one after it
    /// is forwarded: the replica sees a gap).
    pub fn drop_next_record(&self) {
        self.inner.drop_armed.store(true, Ordering::SeqCst);
    }

    /// Blackhole: stop forwarding without closing anything. Frames are still
    /// read (and, from the replica, still logged — they are what the replica
    /// claimed), then discarded. With `p2r` the primary's close is not passed
    /// on to the replica either: the replica sees pure silence.
    pub fn blackhole(&self, p2r: bool, r2p: bool) {
        let dir = match (p2r, r2p) {
            (true, true) => "both",
            (true, false) => "p2r",
            (false, true) => "r2p",
            (false, false) => return,
        };
        self.inner
            .log(&format!("blackhole dir={dir} t={}", now_ms()));
        self.inner
            .blackhole
            .store(u8::from(p2r) | (u8::from(r2p) << 1), Ordering::SeqCst);
    }

    /// End a blackhole. Frames were discarded, so the sessions that lived
    /// through it are no longer coherent streams: they are cut.
    pub fn end_blackhole(&self) {
        if self.inner.blackhole.swap(0, Ordering::SeqCst) != 0 {
            self.inner.log(&format!("unblackhole t={}", now_ms()));
            self.cut_all();
        }
    }

    /// Wait until every session's pumps have finished and logged their last
    /// frames (call it after the nodes are dead, before the validator reads
    /// the proxy file). A pump that is still blocked after `deadline` is cut.
    /// Returns whether the drain finished without cutting.
    pub fn drain(&self, deadline: Duration) -> bool {
        let end = std::time::Instant::now() + deadline;
        let mut natural = true;
        loop {
            if self.inner.active.load(Ordering::SeqCst) == 0 {
                return natural;
            }
            if natural && std::time::Instant::now() >= end {
                natural = false;
                self.cut_all();
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Append a **driver marker line** to the proxy file (`powercut
    /// recovered=`, `poison_armed`, `poison_done`, `reseed_installed s=`),
    /// after a [`drain`](FaultProxy::drain): the file has one writer (this
    /// proxy) and the line follows everything the sessions so far logged.
    /// Returns whether the drain finished without cutting.
    pub fn marker(&self, line: &str, deadline: Duration) -> bool {
        let natural = self.drain(deadline);
        self.inner.log(line);
        natural
    }

    /// Sessions established so far.
    #[must_use]
    pub fn sessions(&self) -> usize {
        self.inner.sessions.load(Ordering::Acquire)
    }
}

impl Drop for FaultProxy {
    fn drop(&mut self) {
        self.inner.stop.store(true, Ordering::SeqCst);
        self.inner.refusing.store(true, Ordering::SeqCst);
        self.cut_all();
        let _ = TcpStream::connect(self.inner.listen);
        if let Some(h) = self.accept.take() {
            let _ = h.join();
        }
    }
}

fn accept_loop(inner: &Arc<Inner>, listener: &TcpListener) {
    loop {
        let Ok((primary, _)) = listener.accept() else {
            if inner.stop.load(Ordering::SeqCst) {
                return;
            }
            continue;
        };
        if inner.stop.load(Ordering::SeqCst) {
            return;
        }
        if inner.refusing.load(Ordering::SeqCst) {
            inner.log(&format!("refused t={}", now_ms()));
            continue; // dropped: not even a HELLO passes
        }
        let port = inner.upstream_port.load(Ordering::Acquire);
        if port == 0 {
            continue;
        }
        let up = SocketAddr::from(([127, 0, 0, 1], port));
        let Ok(replica) = TcpStream::connect_timeout(&up, Duration::from_millis(200)) else {
            continue; // the replica is down
        };
        let _ = primary.set_nodelay(true);
        let _ = replica.set_nodelay(true);
        let (Ok(p2), Ok(r2)) = (primary.try_clone(), replica.try_clone()) else {
            continue;
        };
        let s = inner.sessions.fetch_add(1, Ordering::AcqRel);
        inner.pairs.lock().expect("pairs").push((s, p2, r2));
        // A partition that began after the first check must still cut this
        // pair: either `cut_all` saw it in `pairs`, or we see the flag here.
        if inner.refusing.load(Ordering::SeqCst) {
            let _ = primary.shutdown(Shutdown::Both);
            let _ = replica.shutdown(Shutdown::Both);
        }
        inner.log(&format!("session s={s} t={}", now_ms()));
        inner.active.fetch_add(1, Ordering::SeqCst);
        let inner = Arc::clone(inner);
        std::thread::spawn(move || session(&inner, s, primary, replica));
    }
}

fn session(inner: &Arc<Inner>, s: usize, primary: TcpStream, replica: TcpStream) {
    let hello: Arc<Mutex<Option<u64>>> = Arc::new(Mutex::new(None));
    let back = {
        let (Ok(from), Ok(to)) = (replica.try_clone(), primary.try_clone()) else {
            inner
                .pairs
                .lock()
                .expect("pairs")
                .retain(|(id, _, _)| *id != s);
            inner.active.fetch_sub(1, Ordering::SeqCst);
            return;
        };
        let inner = Arc::clone(inner);
        let hello = Arc::clone(&hello);
        std::thread::spawn(move || pump_r2p(&inner, s, from, to, &hello))
    };
    let records = pump_p2r(inner, s, primary, replica, &hello);
    let _ = back.join();
    inner
        .pairs
        .lock()
        .expect("pairs")
        .retain(|(id, _, _)| *id != s);
    inner.log(&format!("end s={s} records={records} t={}", now_ms()));
    inner.active.fetch_sub(1, Ordering::SeqCst);
}

/// Read one whole frame into `buf`. `Ok(false)`: clean end of stream at a
/// frame boundary. `Err`: transport error, a torn frame, or an invalid length.
fn read_frame(from: &mut TcpStream, limits: &Limits, buf: &mut Vec<u8>) -> io::Result<bool> {
    buf.clear();
    buf.resize(LEN_PREFIX, 0);
    let mut got = 0;
    while got < LEN_PREFIX {
        match from.read(&mut buf[got..]) {
            Ok(0) if got == 0 => return Ok(false),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    let total = match wire::frame_len(buf, limits) {
        Ok(Some(t)) => t,
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "frame length")),
    };
    buf.resize(total, 0);
    from.read_exact(&mut buf[LEN_PREFIX..])?;
    Ok(true)
}

fn pace(inner: &Inner, bytes: usize) {
    let d = inner.delay_us.load(Ordering::Acquire);
    if d > 0 {
        std::thread::sleep(Duration::from_micros(d));
    }
    let bps = inner.throttle_bps.load(Ordering::Acquire);
    if let Some(us) = (bytes as u64 * 1_000_000).checked_div(bps) {
        std::thread::sleep(Duration::from_micros(us));
    }
}

fn close_both(a: &TcpStream, b: &TcpStream) {
    let _ = a.shutdown(Shutdown::Both);
    let _ = b.shutdown(Shutdown::Both);
}

/// End a session from the primary → replica pump: the primary's socket is
/// shut down, and the replica is sent a FIN. The replica socket's **read**
/// side stays open: the other pump reads and logs what the replica still
/// sends (its last `ACK`, an `ERR`) until the replica closes.
fn end_from_primary(primary: &TcpStream, replica: &TcpStream) {
    let _ = primary.shutdown(Shutdown::Both);
    let _ = replica.shutdown(Shutdown::Write);
}

/// Primary → replica. Returns the number of `RECORD`s forwarded.
fn pump_p2r(
    inner: &Inner,
    s: usize,
    mut from: TcpStream,
    mut to: TcpStream,
    hello: &Mutex<Option<u64>>,
) -> u64 {
    let mut buf = Vec::new();
    let mut answered = false;
    let mut expect: Option<u64> = None;
    let mut records = 0u64;
    loop {
        match read_frame(&mut from, &inner.limits, &mut buf) {
            Ok(true) => {}
            Ok(false) => {
                inner.log(&format!("close s={s} side=primary t={}", now_ms()));
                // The primary half-closed (or closed): pass the FIN on and let
                // the other direction drain — unless this direction is
                // blackholed (the replica must see silence, not a close).
                if inner.blackhole.load(Ordering::SeqCst) & 1 == 0 {
                    let _ = to.shutdown(Shutdown::Write);
                }
                return records;
            }
            Err(e) => {
                if e.kind() == io::ErrorKind::InvalidData {
                    inner.violation(s, "p2r frame length");
                }
                inner.log(&format!("close s={s} side=primary t={}", now_ms()));
                if inner.blackhole.load(Ordering::SeqCst) & 1 == 0 {
                    end_from_primary(&from, &to);
                }
                return records;
            }
        }
        let mut corrupt_at: Option<usize> = None;
        let mut cut = false;
        let mut dup = false;
        let mut skip = false;
        match wire::decode_frame(&buf, &inner.limits) {
            Ok(Decoded::Frame(f, _)) => {
                if !answered {
                    answered = true;
                    match f {
                        Frame::Serving {
                            from_lsn,
                            primary_oldest,
                        } => {
                            inner.log(&format!(
                                "serving s={s} from={} oldest={}",
                                from_lsn.0, primary_oldest.0
                            ));
                            let d = *hello.lock().expect("hello");
                            if d.and_then(|d| d.checked_add(1)) != Some(from_lsn.0) {
                                inner.violation(s, "SERVING.from != HELLO.d + 1");
                            }
                            expect = Some(from_lsn.0);
                        }
                        Frame::ReseedRequired { primary_oldest } => {
                            inner.log(&format!("reseed s={s} oldest={}", primary_oldest.0));
                        }
                        Frame::Err { code, .. } => {
                            inner.log(&format!("err s={s} dir=p2r code={code:?}"));
                        }
                        _ => inner.violation(s, "first frame from the primary is not an answer"),
                    }
                } else {
                    match f {
                        Frame::Record { lsn, payload } => {
                            match expect {
                                Some(e) if e == lsn.0 => {}
                                Some(_) => inner.violation(s, "RECORD LSNs are not dense"),
                                None => inner.violation(s, "RECORD before SERVING"),
                            }
                            expect = lsn.0.checked_add(1);
                            records += 1;
                            if !payload.is_empty() {
                                let mut c = inner.corrupt_in.lock().expect("corrupt");
                                if *c > 0 {
                                    *c -= 1;
                                    if *c == 0 {
                                        corrupt_at =
                                            Some(LEN_PREFIX + 1 + RECORD_FIXED + payload.len() / 2);
                                        inner.log(&format!("corrupt s={s} lsn={}", lsn.0));
                                    }
                                }
                            }
                            let holed = inner.blackhole.load(Ordering::SeqCst) & 1 != 0;
                            if corrupt_at.is_some() || holed {
                                // one fault per frame
                            } else if inner.cut_armed.swap(false, Ordering::SeqCst) {
                                cut = true;
                                inner.log(&format!("cut s={s} lsn={}", lsn.0));
                            } else if inner.dup_armed.swap(false, Ordering::SeqCst) {
                                dup = true;
                                inner.log(&format!("dup s={s} lsn={}", lsn.0));
                            } else if inner.drop_armed.swap(false, Ordering::SeqCst) {
                                skip = true;
                                inner.log(&format!("drop s={s} lsn={}", lsn.0));
                            }
                        }
                        Frame::Heartbeat { .. } => {}
                        Frame::Err { code, .. } => {
                            inner.log(&format!("err s={s} dir=p2r code={code:?}"));
                        }
                        _ => inner.violation(s, "unexpected frame from the primary"),
                    }
                }
            }
            _ => {
                inner.violation(s, "unparseable frame from the primary");
                end_from_primary(&from, &to);
                return records;
            }
        }
        // The original bytes were parsed above; now mutate / cut the copy.
        if let Some(at) = corrupt_at {
            buf[at] ^= 0x01;
        }
        if cut {
            let half = buf.len() / 2;
            let _ = to.write_all(&buf[..half]);
            close_both(&from, &to);
            return records;
        }
        if skip || inner.blackhole.load(Ordering::SeqCst) & 1 != 0 {
            continue;
        }
        pace(inner, buf.len());
        if to.write_all(&buf).is_err() || (dup && to.write_all(&buf).is_err()) {
            // The replica closed or reset its connection (after an `ERR`, for
            // one). Its last frames may still be unread: see
            // `end_from_primary`.
            end_from_primary(&from, &to);
            return records;
        }
    }
}

/// Replica → primary.
///
/// The proxy file is the ACK ledger and what the validator's rule 7 counts
/// the replica's `ERR`s from, so this pump logs **every** frame the replica
/// sends, up to the end of the replica's stream. A forward that fails stops
/// the forwarding only. (Returning there lost an `ERR(Contiguity)` that was
/// already in the receive buffer: the soak finding of 2026-12-26.)
fn pump_r2p(
    inner: &Inner,
    s: usize,
    mut from: TcpStream,
    mut to: TcpStream,
    hello: &Mutex<Option<u64>>,
) {
    let mut buf = Vec::new();
    let mut first = true;
    let mut forwarding = true;
    loop {
        match read_frame(&mut from, &inner.limits, &mut buf) {
            Ok(true) => {}
            Ok(false) => {
                inner.log(&format!("close s={s} side=replica t={}", now_ms()));
                let _ = to.shutdown(Shutdown::Write);
                return;
            }
            Err(e) => {
                if e.kind() == io::ErrorKind::InvalidData {
                    inner.violation(s, "r2p frame length");
                }
                inner.log(&format!("close s={s} side=replica t={}", now_ms()));
                close_both(&from, &to);
                return;
            }
        }
        match wire::decode_frame(&buf, &inner.limits) {
            Ok(Decoded::Frame(f, _)) => match f {
                Frame::Hello { durable_lsn, .. } if first => {
                    *hello.lock().expect("hello") = Some(durable_lsn.0);
                    inner.log(&format!("hello s={s} d={}", durable_lsn.0));
                }
                _ if first => inner.violation(s, "first frame from the replica is not HELLO"),
                Frame::Ack { durable_lsn } => {
                    inner.log(&format!("ack s={s} v={}", durable_lsn.0));
                }
                Frame::Heartbeat { durable_lsn } => {
                    inner.log(&format!("hb s={s} v={}", durable_lsn.0));
                }
                Frame::Err { code, .. } => {
                    inner.log(&format!("err s={s} dir=r2p code={code:?}"));
                }
                _ => inner.violation(s, "unexpected frame from the replica"),
            },
            _ => {
                inner.violation(s, "unparseable frame from the replica");
                close_both(&from, &to);
                return;
            }
        }
        first = false;
        if inner.blackhole.load(Ordering::SeqCst) & 2 != 0 {
            continue; // logged above, then discarded
        }
        if !forwarding {
            continue; // logged above; there is no one left to forward to
        }
        pace(inner, buf.len());
        if to.write_all(&buf).is_err() {
            // The primary's side is gone (or the other pump tore it down).
            // That ends the forwarding, not the reading: what the replica
            // still sends is logged until its stream ends.
            forwarding = false;
            let _ = to.shutdown(Shutdown::Both);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::read_lines;
    use open_wal::Lsn;
    use open_wal_replica::wire::{ErrCode, PROTO_VERSION};

    /// A connected loopback pair: `(the end the test holds, the pump's end)`.
    fn pair() -> (TcpStream, TcpStream) {
        let l = TcpListener::bind("127.0.0.1:0").expect("bind");
        let a = TcpStream::connect(l.local_addr().expect("addr")).expect("connect");
        let (b, _) = l.accept().expect("accept");
        (a, b)
    }

    fn frame(f: &Frame<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        wire::encode_frame(f, &mut out);
        out
    }

    /// The proxy file is the ACK ledger: a frame the replica sent is logged
    /// whether or not it can still be forwarded. Here the primary's socket is
    /// shut down under the replica → primary pump (what the other pump does
    /// when its own write to the replica fails) while the replica's last
    /// `ACK` and its `ERR(Contiguity)` are still to be read. Both must be in
    /// the file, followed by the replica's close.
    #[test]
    fn frames_after_a_failed_forward_are_still_logged() {
        let path = std::env::temp_dir().join(format!(
            "rm8b-proxy-failed-forward-{}.proxy",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let proxy = FaultProxy::start(&path, 256).expect("proxy");
        let (mut replica, from) = pair();
        let (to, mut primary) = pair();
        let teardown = to.try_clone().expect("clone");
        let inner = Arc::clone(&proxy.inner);
        let pump = std::thread::spawn(move || {
            let hello = Mutex::new(None);
            pump_r2p(&inner, 7, from, to, &hello);
        });

        // While the link is whole, frames are logged and forwarded.
        let mut head = frame(&Frame::Hello {
            proto_ver: PROTO_VERSION,
            replica_id: 1,
            durable_lsn: Lsn(10),
        });
        head.extend(frame(&Frame::Ack {
            durable_lsn: Lsn(18),
        }));
        replica.write_all(&head).expect("replica writes");
        let mut got = vec![0u8; head.len()];
        primary.read_exact(&mut got).expect("forwarded");
        assert_eq!(got, head, "HELLO and the first ACK are forwarded unchanged");

        // The other pump tears the primary's socket down: every later
        // forward fails.
        teardown.shutdown(Shutdown::Both).expect("shutdown");

        // The replica's last ACK, its ERR, then its close.
        let mut tail = frame(&Frame::Ack {
            durable_lsn: Lsn(26),
        });
        tail.extend(frame(&Frame::Err {
            code: ErrCode::Contiguity,
            msg: "contiguity",
        }));
        replica.write_all(&tail).expect("replica writes");
        drop(replica);
        pump.join().expect("pump");

        let lines = read_lines(&path).expect("proxy file");
        let _ = std::fs::remove_file(&path);
        let close = lines.last().cloned().unwrap_or_default();
        assert_eq!(
            lines[..lines.len().saturating_sub(1)],
            [
                "hello s=7 d=10",
                "ack s=7 v=18",
                "ack s=7 v=26",
                "err s=7 dir=r2p code=Contiguity",
            ],
            "every frame the replica sent must be logged, also after a forward failed; the \
             proxy file is {lines:?}"
        );
        assert!(
            close.starts_with("close s=7 side=replica t="),
            "the pump must read until the replica's stream ends and log its close; the proxy \
             file is {lines:?}"
        );
    }

    /// A primary that dies in the middle of a frame ends the session, but the
    /// replica's answer to that end (its end-of-session `ACK`) is still read
    /// and logged: the primary → replica pump sends the replica a FIN and
    /// leaves the replica socket's read side to the other pump.
    #[test]
    fn the_replicas_last_frames_are_logged_after_the_primary_died() {
        let path = std::env::temp_dir().join(format!(
            "rm8b-proxy-primary-died-{}.proxy",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let proxy = FaultProxy::start(&path, 256).expect("proxy");
        let (mut primary, p) = pair();
        let (mut replica, r) = pair();
        let inner = Arc::clone(&proxy.inner);
        inner.active.fetch_add(1, Ordering::SeqCst);
        let session = std::thread::spawn(move || session(&inner, 3, p, r));

        let hello = frame(&Frame::Hello {
            proto_ver: PROTO_VERSION,
            replica_id: 1,
            durable_lsn: Lsn(10),
        });
        replica.write_all(&hello).expect("HELLO");
        let mut got = vec![0u8; hello.len()];
        primary.read_exact(&mut got).expect("HELLO forwarded");
        // SERVING, one whole RECORD, half of the next one; then the primary
        // is gone.
        let mut out = frame(&Frame::Serving {
            from_lsn: Lsn(11),
            primary_oldest: Lsn(1),
        });
        let whole = out.len()
            + frame(&Frame::Record {
                lsn: Lsn(11),
                payload: b"eleven",
            })
            .len();
        out.extend(frame(&Frame::Record {
            lsn: Lsn(11),
            payload: b"eleven",
        }));
        let torn = frame(&Frame::Record {
            lsn: Lsn(12),
            payload: b"twelve",
        });
        out.extend(&torn[..torn.len() / 2]);
        primary.write_all(&out).expect("primary writes");
        drop(primary);

        // The replica sees the whole frames and then the end of the stream,
        // and only then answers: its end-of-session ACK, and its close.
        let mut seen = Vec::new();
        replica
            .read_to_end(&mut seen)
            .expect("the replica reads to the FIN");
        assert_eq!(seen, out[..whole], "whole frames only are forwarded");
        replica
            .write_all(&frame(&Frame::Ack {
                durable_lsn: Lsn(11),
            }))
            .expect("the replica's last ACK");
        drop(replica);
        session.join().expect("session");

        let lines = read_lines(&path).expect("proxy file");
        let _ = std::fs::remove_file(&path);
        let kinds: Vec<String> = lines
            .iter()
            .map(|l| match l.split_once(" t=") {
                Some((head, _)) => head.to_owned(),
                None => l.clone(),
            })
            .collect();
        assert_eq!(
            kinds,
            [
                "hello s=3 d=10",
                "serving s=3 from=11 oldest=1",
                "close s=3 side=primary",
                "ack s=3 v=11",
                "close s=3 side=replica",
                "end s=3 records=1",
            ],
            "the replica's last ACK must be logged after the primary died; the proxy file is \
             {lines:?}"
        );
    }
}
