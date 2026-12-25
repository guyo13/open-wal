//! R-F2 — a hostile primary against a real `Receiver` (replica spec §5 R2–R4,
//! R9, §6, §7; kickoff R).
//!
//! The fuzzer plays the primary. Its bytes decode (`src/peer.rs`) into a
//! receiver configuration and a script of steps: well-formed frames with
//! chosen fields, a RECORD with a corrupted body, a truncated frame, raw
//! bytes, frames a primary never sends, and connection closes. The steps are
//! written to a loopback TCP connection served by `Receiver::serve_connection`
//! on a real `Wal` in a temporary directory.
//!
//! **The oracle is a model that shares no code with the receiver or with the
//! crate's decoder.** Every byte this target sends is also given to the
//! spec-derived reference parser (`src/refwire.rs`) and to a state machine
//! written from spec §7. The model says which records the replica must hold,
//! how the session must end, and (when the group-commit timer cannot fire)
//! exactly which ACKs must have been sent. Checked:
//!
//! - **after every step** that leaves the stream on a frame boundary of a live
//!   session (a probe HEARTBEAT is the barrier: its answer arrives after
//!   everything sent before it was processed): the receiver's `last_lsn`
//!   equals the model's (nothing appended that the model did not accept,
//!   nothing missing); every HEARTBEAT answer carries exactly the durable
//!   LSN; the ACKs so far are exactly the model's;
//! - **R4, at send time, not at receipt.** The replica WAL carries a
//!   `DurabilityObserver` tap. Besides publishing the watermark, the tap
//!   writes a marker into the replica → primary stream from inside `commit`,
//!   so markers and ACKs are totally ordered on the wire. Every `ACK{w}` must
//!   have `w` equal to the highest marker before it. A receiver that sends the
//!   ACK first and commits a microsecond later is caught every time; a check
//!   against the tap at receipt would miss it;
//! - **when a session ends** (the model predicts an error, or the script
//!   closes): the result of `serve_connection` is the predicted variant with
//!   the predicted fields (`WireCrc`; `Contiguity{expected, got}`;
//!   `Protocol`; `ReseedRequired{oldest}`; `Remote{code, msg}`;
//!   `LsnExhausted{last}`; `Ok` for a close); an in-band error is reported as
//!   one `ERR` frame with the matching code, last on the wire; everything
//!   appended was committed and ACKed before the close; the replica's log,
//!   read back through the receiver's own WAL handle, is the model's record
//!   list (dense, no gap, no duplicate, byte-identical: R3, R2, R9) — so a
//!   refused frame appended nothing;
//! - **at the end**: the receiver is dropped and the directory reopened with
//!   `Wal::open`; the recovered log is again the model's;
//! - **the group-commit timer** (with a 1 ms `batch_interval`): at a `Pause`
//!   with records appended and not committed, the ACK must arrive with nothing
//!   further sent — a receiver whose read timeout never fires is a hang;
//! - **no panic, no hang** (10 s per socket read, a 30 s per-iteration
//!   watchdog), **no unbounded allocation** (no single allocation above
//!   [`ALLOC_CAP`] while the receiver runs).
//!
//! Not covered here: a failing `commit` (the replica-poison path needs fault
//! injection, RM7b), a receiver restart on an unclean log, more than one
//! primary connection at a time.

#![no_main]

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use open_wal::{DurabilityObserver, Lsn, Wal, WalConfig};
use open_wal_replica::wire::PROTO_VERSION;
use open_wal_replica::{Receiver, ReceiverConfig, ReplError, ReplicaWatermarks};
use open_wal_replica_fuzz::peer::{self, Cfg, Pick, Script, Start, Step};
use open_wal_replica_fuzz::refwire::{self, Parsed, RefFrame};
use open_wal_replica_fuzz::{alloc_cap, watchdog};

/// The replica's `segment_size`: small, so a script rolls segments.
const SEGMENT: u64 = 4096;
/// The receiver's `replica_id`, checked in every HELLO.
const REPLICA_ID: u64 = 7;
/// A marker is a HELLO-shaped frame the receiver itself can never send.
const MARK_VER: u16 = 0xFFFF;
const MARK_ID: u64 = 0x4D41_524B_4D41_524B;
/// No single allocation may exceed this while a receiver runs. The largest
/// legitimate ones are the `FrameReader` buffer (a 64 KiB read chunk plus one
/// maximal frame, doubled by `Vec` growth: 134 KiB with `max_record_size`
/// 1500) and the WAL's 64 KiB zeroing buffer. Measured peak over the seeds and
/// the committed corpus: 131 072 bytes.
const ALLOC_CAP: usize = 256 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(10);
const PAUSE: Duration = Duration::from_millis(2);
/// How long the timer's commit of pending records may take (1 ms interval).
const TIMER_WAIT: Duration = Duration::from_secs(3);
const MAX_PAUSES: usize = 3;
/// Connections per script. Each costs about 1 ms (the receiver's `FrameReader`
/// zero-fills a 64 KiB buffer, slow in an instrumented build); a script that
/// would open more ends early, with its end-of-script checks.
const MAX_SESSIONS: usize = 8;

fn listener() -> &'static TcpListener {
    static L: OnceLock<TcpListener> = OnceLock::new();
    L.get_or_init(|| TcpListener::bind("127.0.0.1:0").expect("bind loopback"))
}

/// The replica WAL's observer: the durable watermark, and a marker written
/// into the session's replica → primary stream at the moment of each advance.
#[derive(Clone, Default)]
struct Tap {
    durable: Arc<AtomicU64>,
    stream: Arc<Mutex<Option<TcpStream>>>,
}

impl DurabilityObserver for Tap {
    fn on_durable(&mut self, d: Lsn) {
        self.durable.fetch_max(d.0, Ordering::AcqRel);
        if let Some(s) = self.stream.lock().unwrap().as_mut() {
            let mut b = Vec::with_capacity(32);
            refwire::encode(
                &RefFrame::Hello {
                    ver: MARK_VER,
                    id: MARK_ID,
                    durable: d.0,
                },
                &mut b,
            );
            // The peer may already have closed: a lost marker then has no ACK
            // after it to judge.
            let _ = s.write_all(&b);
        }
    }
}

/// How the model says a session ends.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Exp {
    Protocol,
    WireCrc,
    Contiguity { expected: u64, got: u64 },
    Reseed(u64),
    Remote(u16, String),
    LsnExhausted(u64),
}

/// A replica → primary frame.
#[derive(Clone, Debug, PartialEq, Eq)]
enum In {
    Hello { ver: u16, id: u64, durable: u64 },
    Ack(u64),
    Heartbeat(u64),
    Err(u16, String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum St {
    AwaitServing,
    Streaming,
}

/// What the replica must hold, by the model alone.
struct Model {
    cfg: Cfg,
    /// The LSN the log starts at.
    first: u64,
    /// The last LSN appended (`first − 1` on an empty log).
    last: u64,
    records: Vec<(u64, Vec<u8>)>,
}

/// One connection, both the wire side and the model's view of it.
struct Session {
    out: TcpStream,
    /// Replica → primary bytes read and not yet parsed.
    inbox: Vec<u8>,
    handle: JoinHandle<(Receiver<Tap>, Result<(), ReplError>)>,
    wm: Arc<ReplicaWatermarks>,
    /// Every byte sent on this connection, and how far the model has parsed.
    sent: Vec<u8>,
    parsed: usize,
    state: St,
    ended: Option<Exp>,
    /// The replica's durable LSN when the session started.
    durable0: u64,
    /// Records appended and not yet in a full batch.
    pending: usize,
    /// ACKs the model expects (exact when the timer cannot fire).
    want_acks: Vec<u64>,
    want_heartbeats: u64,
    // Observed on the wire.
    marker: u64,
    acks: Vec<u64>,
    heartbeats: u64,
    err: Option<(u16, String)>,
    eof: bool,
    /// What the peer is waiting for (for the hang message).
    waiting: &'static str,
}

impl Session {
    fn open(mut rx: Receiver<Tap>, tap: &Tap, m: &Model) -> Session {
        let l = listener();
        let out = TcpStream::connect(l.local_addr().unwrap()).expect("connect");
        let (served, _) = l.accept().expect("accept");
        out.set_nodelay(true).unwrap();
        out.set_read_timeout(Some(READ_TIMEOUT)).unwrap();
        *tap.stream.lock().unwrap() = Some(served.try_clone().expect("clone"));
        let wm = rx.watermarks();
        let handle = std::thread::spawn(move || {
            let res = rx.serve_connection(served);
            (rx, res)
        });
        let mut s = Session {
            out,
            inbox: Vec::with_capacity(2048),
            handle,
            wm,
            sent: Vec::new(),
            parsed: 0,
            state: St::AwaitServing,
            ended: None,
            durable0: m.last,
            pending: 0,
            want_acks: Vec::new(),
            want_heartbeats: 0,
            marker: 0,
            acks: Vec::new(),
            heartbeats: 0,
            err: None,
            eof: false,
            waiting: "an answer",
        };
        // §7 step 2: the receiver speaks first, with its resume point. Every
        // earlier session ended with a commit, so that is everything it holds.
        match s.next_frame() {
            Some(In::Hello { ver, id, durable }) => assert!(
                ver == PROTO_VERSION && id == REPLICA_ID && durable == m.last,
                "HELLO{{ver {ver}, id {id}, durable {durable}}}: expected ver {PROTO_VERSION}, \
                 id {REPLICA_ID}, durable {}",
                m.last
            ),
            other => panic!("the first frame of a session must be HELLO, got {other:?}"),
        }
        s
    }

    /// The next replica → primary frame, parsed with the reference parser
    /// under the limits of the shipper's ACK reader (`max_record_size` 0);
    /// `None` at the end of the stream.
    fn next_frame(&mut self) -> Option<In> {
        loop {
            match refwire::parse(&self.inbox, 0) {
                Parsed::Frame(f, n) => {
                    let f = match f {
                        RefFrame::Hello { ver, id, durable } => In::Hello { ver, id, durable },
                        RefFrame::Ack { durable } => In::Ack(durable),
                        RefFrame::Heartbeat { durable } => In::Heartbeat(durable),
                        RefFrame::Err { code, msg } => In::Err(code, msg.to_owned()),
                        other => {
                            panic!(
                                "the receiver sent a frame it has no business sending: {other:?}"
                            )
                        }
                    };
                    self.inbox.drain(..n);
                    return Some(f);
                }
                Parsed::NeedMore(_) => {}
                bad => panic!("the receiver sent bytes that are not a frame: {bad:?}"),
            }
            let mut chunk = [0u8; 1024];
            match self.out.read(&mut chunk) {
                Ok(0) => {
                    assert!(self.inbox.is_empty(), "the receiver closed inside a frame");
                    return None;
                }
                Ok(n) => self.inbox.extend_from_slice(&chunk[..n]),
                // libFuzzer's timer signal.
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                // A reset can only follow the receiver's own close.
                Err(e) if e.kind() == io::ErrorKind::ConnectionReset => return None,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    panic!(
                        "HANG: the receiver sent nothing while the peer waited for {} (model: \
                         state {:?}, ended {:?}, {} heartbeats answered of {}, durable {})",
                        self.waiting,
                        self.state,
                        self.ended,
                        self.heartbeats,
                        self.want_heartbeats,
                        self.durable()
                    )
                }
                Err(e) => panic!("unreadable replica → primary stream: {e}"),
            }
        }
    }

    /// The durable LSN the receiver must report right now, from the wire.
    fn durable(&self) -> u64 {
        self.durable0.max(self.marker)
    }

    /// Read one replica → primary frame and judge it.
    fn read_one(&mut self, m: &Model) {
        assert!(!self.eof);
        match self.next_frame() {
            Some(In::Hello {
                ver: MARK_VER,
                id: MARK_ID,
                durable: d,
            }) => {
                assert!(
                    d > self.durable() && d <= m.last,
                    "the replica WAL certified durable_lsn {d}; before that it was {}, and the \
                     model has accepted records up to {} only",
                    self.durable(),
                    m.last
                );
                self.marker = d;
            }
            Some(In::Ack(w)) => {
                assert!(
                    self.err.is_none(),
                    "ACK {w} after the ERR frame: ERR must be the last frame"
                );
                // R4, at send time: the commit that made `w` durable must
                // already have completed when the ACK was written.
                assert!(
                    w == self.marker && w > self.durable0,
                    "R4: ACK {w} was sent when the replica WAL had certified durable_lsn {} \
                     (session started at {})",
                    self.durable(),
                    self.durable0
                );
                assert!(
                    self.acks.last().is_none_or(|p| w > *p),
                    "ACK {w} is not above the previous ACK {:?}",
                    self.acks.last()
                );
                self.acks.push(w);
            }
            Some(In::Heartbeat(d)) => {
                assert!(self.err.is_none(), "HEARTBEAT after the ERR frame");
                assert!(
                    d == self.durable(),
                    "R4: a HEARTBEAT answer carries {d} but the replica WAL has certified \
                     durable_lsn {}",
                    self.durable()
                );
                self.heartbeats += 1;
            }
            Some(In::Err(code, msg)) => {
                assert!(self.err.is_none(), "two ERR frames in one session");
                self.err = Some((code, msg));
            }
            Some(f @ In::Hello { .. }) => panic!("a second HELLO in one session: {f:?}"),
            None => self.eof = true,
        }
    }

    /// Write `bytes` and let the model read them.
    fn send(&mut self, bytes: &[u8], m: &mut Model) {
        assert!(self.ended.is_none());
        if let Err(e) = self.out.write_all(bytes) {
            panic!(
                "the receiver closed a session the model says is alive ({e}); state {:?}",
                self.state
            );
        }
        self.sent.extend_from_slice(bytes);
        self.model(m);
    }

    /// Spec §7 over the bytes sent so far.
    fn model(&mut self, m: &mut Model) {
        let max = m.cfg.max_record_size();
        while self.ended.is_none() {
            let frame = match refwire::parse(&self.sent[self.parsed..], max) {
                Parsed::NeedMore(_) => return,
                Parsed::Protocol => {
                    self.ended = Some(Exp::Protocol);
                    return;
                }
                Parsed::WireCrc => {
                    self.ended = Some(Exp::WireCrc);
                    return;
                }
                Parsed::Frame(f, n) => {
                    self.parsed += n;
                    f
                }
            };
            let end = match (self.state, frame) {
                // Step 3: SERVING must start at last + 1.
                (St::AwaitServing, RefFrame::Serving { from, .. }) => {
                    if m.last == u64::MAX {
                        Some(Exp::LsnExhausted(m.last))
                    } else if from != m.last + 1 {
                        Some(Exp::Contiguity {
                            expected: m.last + 1,
                            got: from,
                        })
                    } else {
                        self.state = St::Streaming;
                        None
                    }
                }
                (St::AwaitServing, RefFrame::Reseed { oldest }) => Some(Exp::Reseed(oldest)),
                // Step 4: CRC (the parser), then contiguity, then append.
                (St::Streaming, RefFrame::Record { lsn, payload }) => {
                    if m.last == u64::MAX {
                        Some(Exp::LsnExhausted(m.last))
                    } else if lsn != m.last + 1 {
                        Some(Exp::Contiguity {
                            expected: m.last + 1,
                            got: lsn,
                        })
                    } else {
                        m.records.push((lsn, payload.to_vec()));
                        m.last = lsn;
                        // Step 5: group commit on a full batch.
                        self.pending += 1;
                        if self.pending >= usize::from(m.cfg.batch_records) {
                            self.want_acks.push(lsn);
                            self.pending = 0;
                        }
                        None
                    }
                }
                (St::Streaming, RefFrame::Heartbeat { .. }) => {
                    self.want_heartbeats += 1;
                    None
                }
                (_, RefFrame::Err { code, msg }) => Some(Exp::Remote(code, msg.to_owned())),
                // Anything else is out of sequence.
                _ => Some(Exp::Protocol),
            };
            self.ended = end;
        }
    }

    /// A `Pause` under a 1 ms `batch_interval`. If records are appended and
    /// not yet committed, the group-commit timer alone must commit and ACK
    /// them: nothing further is sent, and the ACK must arrive (§7 step 5).
    /// A receiver whose read timeout never fires hangs here. Otherwise just
    /// sleep.
    fn timer_commit(&mut self, m: &Model) {
        let pending = self.ended.is_none()
            && self.state == St::Streaming
            && self.parsed == self.sent.len()
            && self.durable() < m.last;
        if !pending {
            std::thread::sleep(PAUSE);
            return;
        }
        self.out.set_read_timeout(Some(TIMER_WAIT)).unwrap();
        self.waiting =
            "the batch_interval commit of records that are pending (nothing further was sent)";
        while self.acks.last() != Some(&m.last) {
            self.read_one(m);
            assert!(!self.eof, "the receiver closed while records were pending");
        }
        self.waiting = "an answer";
        self.out.set_read_timeout(Some(READ_TIMEOUT)).unwrap();
        self.pending = 0;
    }

    /// After a step: if the session is alive and on a frame boundary, wait
    /// for the receiver to have processed everything, then compare.
    fn barrier(&mut self, m: &mut Model) {
        if self.ended.is_some() || self.state != St::Streaming || self.parsed != self.sent.len() {
            return;
        }
        let mut probe = Vec::new();
        refwire::encode(&RefFrame::Heartbeat { durable: 0 }, &mut probe);
        self.send(&probe, m);
        while self.heartbeats < self.want_heartbeats {
            self.read_one(m);
            assert!(
                !self.eof && self.err.is_none(),
                "the receiver ended a session the model says is alive (ERR {:?}); {} records \
                 accepted",
                self.err,
                m.records.len()
            );
        }
        // R3 as the receiver itself reports it; the log is read back when the
        // session ends.
        assert!(
            self.wm.last_lsn().0 == m.last,
            "the receiver reports last_lsn {} but the model has accepted records up to {}",
            self.wm.last_lsn().0,
            m.last
        );
        if !m.cfg.short_interval {
            assert!(
                self.acks == self.want_acks,
                "ACKs so far {:?}, expected {:?} (batch_records {})",
                self.acks,
                self.want_acks,
                m.cfg.batch_records
            );
        }
    }

    /// End the session (the model's verdict, or `None` for a close by the
    /// script) and check everything that can be checked at a session end.
    fn finish(mut self, m: &Model, tap: &Tap) -> Receiver<Tap> {
        // A half-close: the receiver still reads what was sent, and its last
        // ACK and ERR still reach this side.
        let _ = self.out.shutdown(Shutdown::Write);
        while !self.eof {
            self.read_one(m);
        }
        let (rx, res) = match self.handle.join() {
            Ok(v) => v,
            Err(p) => std::panic::resume_unwind(p),
        };
        *tap.stream.lock().unwrap() = None;

        let want = self.ended.clone();
        let ok = match (&want, &res) {
            (None, Ok(())) => true,
            (Some(Exp::Protocol), Err(ReplError::Protocol(_))) => true,
            (Some(Exp::WireCrc), Err(ReplError::WireCrc)) => true,
            (
                Some(Exp::Contiguity { expected, got }),
                Err(ReplError::Contiguity {
                    expected: e,
                    got: g,
                }),
            ) => e.0 == *expected && g.0 == *got,
            (Some(Exp::Reseed(o)), Err(ReplError::ReseedRequired { oldest })) => oldest.0 == *o,
            (Some(Exp::Remote(c, msg)), Err(ReplError::Remote { code, msg: got })) => {
                *code as u16 == *c && got == msg
            }
            (Some(Exp::LsnExhausted(l)), Err(ReplError::LsnExhausted { last })) => last.0 == *l,
            _ => false,
        };
        assert!(
            ok,
            "the session must end with {want:?} (None = a clean close), serve_connection \
             returned {res:?}; the replica holds records up to {}, the model accepted up to {}",
            rx.last_lsn().0,
            m.last
        );
        // An in-band error is reported as exactly one ERR frame.
        let want_code = match want {
            // §6: Contiguity = 1, WireCrc = 2, Protocol = 3.
            Some(Exp::Protocol) => Some(3u16),
            Some(Exp::WireCrc) => Some(2),
            Some(Exp::Contiguity { .. }) => Some(1),
            _ => None,
        };
        assert!(
            self.err.as_ref().map(|e| e.0) == want_code,
            "ERR frame on the wire: {:?}, expected code {want_code:?}",
            self.err
        );
        assert!(
            self.heartbeats == self.want_heartbeats,
            "{} HEARTBEAT answers for {} HEARTBEATs",
            self.heartbeats,
            self.want_heartbeats
        );
        // Everything appended is committed and ACKed before the close.
        let mut want_acks = self.want_acks.clone();
        if self.pending > 0 {
            want_acks.push(m.last);
        }
        if m.cfg.short_interval {
            // The timer decides the batches, so only the end is predictable:
            // the last ACK covers the last record appended in this session.
            let want = (m.last > self.durable0).then_some(m.last);
            assert!(
                self.acks.last().copied() == want,
                "the last ACK is {:?}, expected {want:?}",
                self.acks.last()
            );
        } else {
            assert!(
                self.acks == want_acks,
                "ACKs of the session {:?}, expected {:?} (batch_records {})",
                self.acks,
                want_acks,
                m.cfg.batch_records
            );
        }
        check_log("at the end of a session", rx.wal(), m);
        assert!(!rx.is_poisoned());
        if !m.records.is_empty() {
            assert!(
                tap.durable.load(Ordering::Acquire) == m.last,
                "the tap saw durable_lsn {} but the session ended with records up to {}",
                tap.durable.load(Ordering::Acquire),
                m.last
            );
        }
        rx
    }
}

/// R3 / R2 / R9 from the log itself: exactly the model's records.
fn check_log<O: DurabilityObserver>(when: &str, wal: &Wal<O>, m: &Model) {
    assert!(
        wal.durable_lsn().0 == m.last && wal.last_lsn().0 == m.last,
        "{when}: the replica WAL is durable to {} and last at {}; the model accepted records \
         up to {}",
        wal.durable_lsn().0,
        wal.last_lsn().0,
        m.last
    );
    assert!(
        wal.oldest_lsn().0 == m.first,
        "{when}: oldest_lsn {}",
        wal.oldest_lsn().0
    );
    let mut r = wal.reader_from(Lsn(0)).expect("reader_from");
    let mut at = 0usize;
    while let Some(rec) = r.next() {
        let (lsn, p) = rec.expect("the replica's log must replay");
        let Some((want_lsn, want)) = m.records.get(at) else {
            panic!(
                "{when}: the replica holds record {} which the model never accepted (it accepted \
                 {} records, up to {})",
                lsn.0,
                m.records.len(),
                m.last
            );
        };
        assert!(
            lsn.0 == *want_lsn && p == &want[..],
            "{when}: the replica's record {} ({} bytes) is not the accepted record {want_lsn} \
             ({} bytes)",
            lsn.0,
            p.len(),
            want.len()
        );
        at += 1;
    }
    assert!(
        at == m.records.len(),
        "{when}: the replica holds {at} records, the model accepted {}",
        m.records.len()
    );
}

fn resolve(p: Pick, last: u64) -> u64 {
    match p {
        Pick::Next => last.wrapping_add(1),
        Pick::Dup => last,
        Pick::Gap => last.wrapping_add(2),
        Pick::Zero => 0,
        Pick::Max => u64::MAX,
        Pick::Abs(v) => v,
    }
}

fn record(lsn: u64, len: peer::Len, fill: u8, max: u32) -> Vec<u8> {
    let payload = peer::payload(lsn, fill, len.bytes(max));
    let mut b = Vec::new();
    refwire::encode(
        &RefFrame::Record {
            lsn,
            payload: &payload,
        },
        &mut b,
    );
    b
}

/// The bytes of one step, given what the replica holds.
fn bytes_of(step: &Step, last: u64, max: u32) -> Vec<u8> {
    let mut b = Vec::new();
    match step {
        Step::Serving { from, oldest } => refwire::encode(
            &RefFrame::Serving {
                from: resolve(*from, last),
                oldest: u64::from(*oldest),
            },
            &mut b,
        ),
        Step::Record { lsn, len, fill } => b = record(resolve(*lsn, last), *len, *fill, max),
        Step::BadCrc {
            len,
            fill,
            at,
            mask,
        } => {
            b = record(last.wrapping_add(1), *len, *fill, max);
            // Anywhere in the body: the LSN, the CRC or the payload.
            let i = 5 + usize::from(*at) % (b.len() - 5);
            b[i] ^= *mask | 1;
        }
        Step::Heartbeat(v) => refwire::encode(
            &RefFrame::Heartbeat {
                durable: u64::from(*v),
            },
            &mut b,
        ),
        Step::Reseed(v) => refwire::encode(
            &RefFrame::Reseed {
                oldest: u64::from(*v),
            },
            &mut b,
        ),
        Step::Err { code, msg_len } => {
            let msg = "e".repeat(usize::from(*msg_len));
            refwire::encode(
                &RefFrame::Err {
                    code: u16::from(*code),
                    msg: &msg,
                },
                &mut b,
            );
        }
        Step::Truncated { len, fill, keep } => {
            b = record(last.wrapping_add(1), *len, *fill, max);
            b.truncate(1 + usize::from(*keep) % (b.len() - 1));
        }
        Step::Garbage(g) => b.extend_from_slice(g),
        Step::Hello => refwire::encode(
            &RefFrame::Hello {
                ver: PROTO_VERSION,
                id: REPLICA_ID,
                durable: last,
            },
            &mut b,
        ),
        Step::Ack(v) => refwire::encode(
            &RefFrame::Ack {
                durable: u64::from(*v),
            },
            &mut b,
        ),
        Step::Close | Step::Pause => {}
    }
    b
}

fn open_receiver(dir: &Path, cfg: &Cfg, tap: &Tap) -> Receiver<Tap> {
    let mut rc = ReceiverConfig::new(WalConfig {
        segment_size: SEGMENT,
        max_record_size: cfg.max_record_size(),
    });
    rc.replica_id = REPLICA_ID;
    rc.batch_records = usize::from(cfg.batch_records);
    rc.batch_interval = if cfg.short_interval {
        Duration::from_millis(1)
    } else {
        Duration::from_secs(60)
    };
    // The watchdog, not the receiver, ends a stuck iteration.
    rc.idle_timeout = Some(Duration::from_secs(60));
    match cfg.start {
        Start::Fresh => Receiver::open_with(dir, rc, tap.clone()).expect("open"),
        Start::Seeded(s) => {
            let (rx, report) =
                Receiver::open_seeded(dir, rc, Some(Lsn(s)), || tap.clone()).expect("open_seeded");
            assert!(report.set_aside.is_none());
            rx
        }
    }
}

fn run(script: &Script) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path().join("wal");
    let tap = Tap::default();
    let first = match script.cfg.start {
        Start::Fresh => 1,
        Start::Seeded(s) => s + 1,
    };
    let mut m = Model {
        cfg: script.cfg,
        first,
        last: first - 1,
        records: Vec::new(),
    };
    let max = script.cfg.max_record_size();
    let mut rx = Some(open_receiver(&dir, &script.cfg, &tap));
    let mut session: Option<Session> = None;
    let mut pauses = 0;
    let mut sessions = 0;

    for step in &script.steps {
        if session.is_none() {
            if sessions == MAX_SESSIONS {
                break;
            }
            sessions += 1;
            session = Some(Session::open(rx.take().unwrap(), &tap, &m));
        }
        let s = session.as_mut().unwrap();
        match step {
            Step::Close => {}
            Step::Pause => {
                if script.cfg.short_interval && pauses < MAX_PAUSES {
                    pauses += 1;
                    s.timer_commit(&m);
                }
                continue;
            }
            step => {
                let bytes = bytes_of(step, m.last, max);
                s.send(&bytes, &mut m);
                s.barrier(&mut m);
            }
        }
        if *step == Step::Close || s.ended.is_some() {
            rx = Some(session.take().unwrap().finish(&m, &tap));
        }
    }
    if let Some(s) = session.take() {
        rx = Some(s.finish(&m, &tap));
    }
    // Reopen: what recovery finds is what the model accepted.
    drop(rx);
    let (wal, _report) = Wal::open(
        &dir,
        WalConfig {
            segment_size: SEGMENT,
            max_record_size: max,
        },
    )
    .expect("reopen the replica's WAL");
    check_log("after reopening the replica's WAL", &wal, &m);
}

fuzz_target!(|data: &[u8]| {
    let script = peer::decode(data);
    let _guard = watchdog::arm(Duration::from_secs(30));
    alloc_cap::open(ALLOC_CAP);
    run(&script);
    alloc_cap::close();
});
