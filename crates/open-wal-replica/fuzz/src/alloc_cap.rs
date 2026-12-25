//! A counting global allocator with a cap (kickoff R, R-F1: "prove this with
//! an allocation cap in the target, not by reading the code").
//!
//! Outside a [`window`] it is the system allocator plus two atomic loads.
//! Inside one, it **aborts the process** (so libFuzzer records a crash) when
//!
//! - a single request is larger than `max_request`, or
//! - the net bytes allocated since the window opened exceed `max_live`.
//!
//! The counters are process-wide: `max_live` is meaningful only while one
//! thread allocates (the `wire_decode` target). Multi-threaded targets pass
//! `usize::MAX` for it and rely on `max_request`.
//!
//! The Rust global allocator sees Rust allocations only. libFuzzer's own C++
//! allocations (the input buffer, the corpus) do not pass through it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Write;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};

static MAX_REQUEST: AtomicUsize = AtomicUsize::new(usize::MAX);
static MAX_LIVE: AtomicUsize = AtomicUsize::new(usize::MAX);
static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK_REQUEST: AtomicUsize = AtomicUsize::new(0);

/// The allocator. Installed once, in `lib.rs`.
pub struct Capped;

fn dec(mut n: usize, buf: &mut [u8; 20]) -> &[u8] {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    &buf[i..]
}

/// Report without allocating, then abort.
#[cold]
fn breach(what: &str, got: usize, limit: usize) -> ! {
    // Never re-enter: lift the caps first.
    MAX_REQUEST.store(usize::MAX, Ordering::SeqCst);
    MAX_LIVE.store(usize::MAX, Ordering::SeqCst);
    let (mut a, mut b) = ([0u8; 20], [0u8; 20]);
    let mut e = std::io::stderr();
    let _ = e.write_all(b"ALLOCATION CAP EXCEEDED: ");
    let _ = e.write_all(what.as_bytes());
    let _ = e.write_all(b" of ");
    let _ = e.write_all(dec(got, &mut a));
    let _ = e.write_all(b" bytes, cap ");
    let _ = e.write_all(dec(limit, &mut b));
    let _ =
        e.write_all(b" bytes (an allocation sized by a length the decoder had not validated?)\n");
    std::process::abort();
}

#[inline]
fn on_alloc(size: usize) {
    let max = MAX_REQUEST.load(Ordering::Relaxed);
    if max == usize::MAX {
        return; // no window open
    }
    PEAK_REQUEST.fetch_max(size, Ordering::Relaxed);
    if size > max {
        breach("a single allocation", size, max);
    }
    let live = LIVE.fetch_add(size as isize, Ordering::Relaxed) + size as isize;
    let cap = MAX_LIVE.load(Ordering::Relaxed);
    if live > 0 && live as usize > cap {
        breach("live allocations in the window", live as usize, cap);
    }
}

#[inline]
fn on_free(size: usize) {
    if MAX_REQUEST.load(Ordering::Relaxed) != usize::MAX {
        LIVE.fetch_sub(size as isize, Ordering::Relaxed);
    }
}

// SAFETY: every method forwards to `System` with the caller's layout unchanged;
// the bookkeeping touches atomics only and never allocates.
unsafe impl GlobalAlloc for Capped {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        on_alloc(l.size());
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        on_alloc(l.size());
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        on_free(l.size());
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        on_free(l.size());
        on_alloc(new);
        unsafe { System.realloc(p, l, new) }
    }
}

/// Run `f` with the caps in force. `max_request == usize::MAX` is not a valid
/// cap (it means "no window"); pass `usize::MAX - 1` for "unbounded".
pub fn window<T>(max_request: usize, max_live: usize, f: impl FnOnce() -> T) -> T {
    assert_ne!(max_request, usize::MAX);
    LIVE.store(0, Ordering::SeqCst);
    MAX_LIVE.store(max_live, Ordering::SeqCst);
    MAX_REQUEST.store(max_request, Ordering::SeqCst);
    let out = f();
    MAX_REQUEST.store(usize::MAX, Ordering::SeqCst);
    MAX_LIVE.store(usize::MAX, Ordering::SeqCst);
    out
}

/// Open a window that stays open until [`close`] (for a target whose capped
/// region spans threads).
pub fn open(max_request: usize) {
    assert_ne!(max_request, usize::MAX);
    LIVE.store(0, Ordering::SeqCst);
    MAX_LIVE.store(usize::MAX, Ordering::SeqCst);
    MAX_REQUEST.store(max_request, Ordering::SeqCst);
}

/// Close a window opened with [`open`].
pub fn close() {
    MAX_REQUEST.store(usize::MAX, Ordering::SeqCst);
}

/// The largest single request seen inside any window so far (for sizing a cap
/// from a measurement, and for the README's numbers).
pub fn peak_request() -> usize {
    PEAK_REQUEST.load(Ordering::Relaxed)
}
