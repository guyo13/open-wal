//! A socket read whose timeout survives signals (§7, "Timeouts and signals").
//!
//! The receiver and the shipper's ACK reader read their socket under a read
//! timeout (`SO_RCVTIMEO`): the receiver's `idle_timeout` and `batch_interval`,
//! the shipper's ACK timeout. With such a timeout set, `recv` fails with
//! `EINTR` for any handled signal, whatever `SA_RESTART` says (signal(7)).
//!
//! Two wrong ways to treat that:
//! - returning `EINTR` as a stream error ends a healthy session on every
//!   signal;
//! - retrying the `recv` as it is waits the **full** timeout again, so a
//!   signal source faster than the timeout (a profiler, an interval timer)
//!   keeps a read from ever timing out: a dead primary is never detected, a
//!   silent replica is never dropped, a `batch_interval` commit never fires.
//!
//! [`Timed`] does neither. **The total wait of one `read`, across all its
//! retries, never exceeds the timeout the caller set**: the time already spent
//! is measured from the first attempt, each retry waits only for the rest,
//! and once nothing is left the read fails with [`io::ErrorKind::TimedOut`].
//! Without a timeout an interrupted read is simply retried.

use std::io::{self, Read};
use std::net::TcpStream;
use std::time::{Duration, Instant};

/// A source with a settable read timeout: a socket, or a fake in the tests.
pub(crate) trait TimeoutRead {
    /// One `recv`.
    fn read_once(&mut self, buf: &mut [u8]) -> io::Result<usize>;
    /// `SO_RCVTIMEO`. `Some(d)` has `d > 0`.
    fn apply_timeout(&mut self, t: Option<Duration>) -> io::Result<()>;
}

impl TimeoutRead for TcpStream {
    fn read_once(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.read(buf)
    }
    fn apply_timeout(&mut self, t: Option<Duration>) -> io::Result<()> {
        self.set_read_timeout(t)
    }
}

impl TimeoutRead for &TcpStream {
    fn read_once(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.read(buf)
    }
    fn apply_timeout(&mut self, t: Option<Duration>) -> io::Result<()> {
        self.set_read_timeout(t)
    }
}

/// The smallest timeout a socket accepts (`Some(0)` is an error).
const MIN_TIMEOUT: Duration = Duration::from_micros(1);

/// `inner`, read under a timeout that signals cannot stretch.
pub(crate) struct Timed<S> {
    inner: S,
    /// The timeout of the next `read`, as the caller set it.
    timeout: Option<Duration>,
}

impl<S: TimeoutRead> Timed<S> {
    /// Wrap `inner` and set its read timeout.
    pub(crate) fn new(mut inner: S, timeout: Option<Duration>) -> io::Result<Timed<S>> {
        let timeout = timeout.map(|d| d.max(MIN_TIMEOUT));
        inner.apply_timeout(timeout)?;
        Ok(Timed { inner, timeout })
    }

    /// Set the timeout of every later `read` (`None`: wait for ever).
    pub(crate) fn set_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.timeout = timeout.map(|d| d.max(MIN_TIMEOUT));
        self.inner.apply_timeout(self.timeout)
    }

    /// The wrapped source.
    #[cfg_attr(loom, allow(dead_code))] // the shipper is not built under loom
    pub(crate) fn get_ref(&self) -> &S {
        &self.inner
    }
}

impl<S: TimeoutRead> Read for Timed<S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let started = Instant::now();
        let mut shortened = false;
        let res = loop {
            match self.inner.read_once(buf) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                    // A signal. Wait only for what is left of the caller's
                    // timeout; with none left, this read has timed out.
                    let Some(timeout) = self.timeout else {
                        continue;
                    };
                    let Some(left) = timeout.checked_sub(started.elapsed()) else {
                        break Err(io::ErrorKind::TimedOut.into());
                    };
                    if left.is_zero() {
                        break Err(io::ErrorKind::TimedOut.into());
                    }
                    shortened = true;
                    if let Err(e) = self.inner.apply_timeout(Some(left.max(MIN_TIMEOUT))) {
                        break Err(e);
                    }
                }
                other => break other,
            }
        };
        if shortened {
            // The next read starts from the caller's timeout again.
            self.inner.apply_timeout(self.timeout)?;
        }
        res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a fake source does on one `read_once`.
    enum Step {
        /// Sleep, then fail with `EINTR`.
        Signal(Duration),
        Data(&'static [u8]),
        WouldBlock,
    }

    struct Fake {
        steps: Vec<Step>,
        /// After the steps: a signal every this often, for ever.
        then_signal_every: Option<Duration>,
        applied: Vec<Option<Duration>>,
        reads: usize,
    }

    impl Fake {
        fn new(steps: Vec<Step>, then_signal_every: Option<Duration>) -> Fake {
            Fake {
                steps,
                then_signal_every,
                applied: Vec::new(),
                reads: 0,
            }
        }
    }

    impl TimeoutRead for Fake {
        fn read_once(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.reads += 1;
            if self.steps.is_empty() {
                let every = self.then_signal_every.expect("the fake ran out of steps");
                // A real `recv` returns at the signal or at its timeout,
                // whichever comes first.
                let wait = match self.applied.last().copied().flatten() {
                    Some(t) if t < every => {
                        std::thread::sleep(t);
                        return Err(io::ErrorKind::WouldBlock.into());
                    }
                    _ => every,
                };
                assert!(
                    self.reads < 60,
                    "the read is still being retried after {} signals: nothing bounds it",
                    self.reads
                );
                std::thread::sleep(wait);
                return Err(io::ErrorKind::Interrupted.into());
            }
            match self.steps.remove(0) {
                Step::Signal(d) => {
                    std::thread::sleep(d);
                    Err(io::ErrorKind::Interrupted.into())
                }
                Step::Data(d) => {
                    buf[..d.len()].copy_from_slice(d);
                    Ok(d.len())
                }
                Step::WouldBlock => Err(io::ErrorKind::WouldBlock.into()),
            }
        }
        fn apply_timeout(&mut self, t: Option<Duration>) -> io::Result<()> {
            assert_ne!(
                t,
                Some(Duration::ZERO),
                "a zero timeout is an error on a socket"
            );
            self.applied.push(t);
            Ok(())
        }
    }

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn an_interrupted_read_is_retried_and_waits_only_for_the_rest() {
        let fake = Fake::new(
            vec![
                Step::Signal(30 * MS),
                Step::Signal(30 * MS),
                Step::Data(b"abc"),
            ],
            None,
        );
        let mut t = Timed::new(fake, Some(500 * MS)).unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(t.read(&mut buf).unwrap(), 3);
        assert_eq!(&buf[..3], b"abc");
        let a = &t.get_ref().applied;
        // new(), one shortened timeout per signal, then the caller's again.
        assert_eq!(a.len(), 4, "{a:?}");
        assert_eq!(a[0], Some(500 * MS));
        let (first, second) = (a[1].unwrap(), a[2].unwrap());
        assert!(
            first <= 470 * MS,
            "after 30 ms at most 470 ms are left: {first:?}"
        );
        assert!(
            second <= 440 * MS && second < first,
            "{first:?} then {second:?}"
        );
        assert_eq!(
            a[3],
            Some(500 * MS),
            "the next read starts from the full timeout"
        );
    }

    /// The rule itself: signals arriving faster than the timeout do not keep
    /// a read alive. Without the bound this read never returns.
    #[test]
    fn periodic_signals_cannot_stretch_the_timeout() {
        let fake = Fake::new(Vec::new(), Some(40 * MS));
        let mut t = Timed::new(fake, Some(150 * MS)).unwrap();
        let t0 = Instant::now();
        let err = t.read(&mut [0u8; 8]).unwrap_err();
        let took = t0.elapsed();
        assert!(
            matches!(
                err.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ),
            "{err:?}"
        );
        assert!(took >= 150 * MS, "timed out early: {took:?}");
        assert!(
            took < 400 * MS,
            "a 150 ms timeout took {took:?} under a signal every 40 ms"
        );
        assert_eq!(
            t.get_ref().applied.last(),
            Some(&Some(150 * MS)),
            "the caller's timeout is restored"
        );
    }

    /// The `TimedOut` branch itself: a signal that arrives when nothing is
    /// left of the timeout ends the read. (In the periodic test above, the
    /// fake's own timeout ends the read first.)
    #[test]
    fn a_signal_after_the_timeout_is_used_up_is_timed_out() {
        // The first attempt is interrupted only after the whole timeout.
        let fake = Fake::new(vec![Step::Signal(80 * MS), Step::Data(b"late")], None);
        let mut t = Timed::new(fake, Some(30 * MS)).unwrap();
        let err = t.read(&mut [0u8; 8]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err:?}");
        assert_eq!(t.get_ref().reads, 1, "nothing is left: no retry");
        assert_eq!(t.get_ref().applied, vec![Some(30 * MS)]);

        // A first signal with time left (one shortened retry), a second one
        // past the timeout: timed out, and the caller's timeout is restored.
        let fake = Fake::new(
            vec![
                Step::Signal(20 * MS),
                Step::Signal(120 * MS),
                Step::Data(b"late"),
            ],
            None,
        );
        let mut t = Timed::new(fake, Some(100 * MS)).unwrap();
        let err = t.read(&mut [0u8; 8]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err:?}");
        let a = &t.get_ref().applied;
        assert_eq!(a.len(), 3, "{a:?}");
        assert!(a[1].unwrap() <= 80 * MS, "{a:?}");
        assert_eq!(a[2], Some(100 * MS), "the caller's timeout is restored");
        // The next read is a new read with the full timeout: it gets the data.
        assert_eq!(t.read(&mut [0u8; 8]).unwrap(), 4);
    }

    #[test]
    fn a_timeout_of_the_source_is_returned_as_it_is() {
        let fake = Fake::new(vec![Step::WouldBlock, Step::Data(b"x")], None);
        let mut t = Timed::new(fake, Some(500 * MS)).unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(
            t.read(&mut buf).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(t.get_ref().reads, 1, "a timeout is not retried");
        assert_eq!(t.read(&mut buf).unwrap(), 1);
        assert_eq!(t.get_ref().applied, vec![Some(500 * MS)]);
    }

    #[test]
    fn without_a_timeout_an_interrupted_read_is_simply_retried() {
        let fake = Fake::new(
            vec![
                Step::Signal(MS),
                Step::Signal(MS),
                Step::Signal(MS),
                Step::Data(b"ok"),
            ],
            None,
        );
        let mut t = Timed::new(fake, None).unwrap();
        assert_eq!(t.read(&mut [0u8; 8]).unwrap(), 2);
        assert_eq!(t.get_ref().applied, vec![None]);
        t.set_timeout(Some(Duration::ZERO)).unwrap();
        assert_eq!(t.get_ref().applied.last(), Some(&Some(MIN_TIMEOUT)));
    }
}
