//! v7.2 §8.7 / §14.7: `Reader::position` is pure — it performs **zero** heap
//! allocations, before the first `next`, mid-stream and at the end of log.
//!
//! A separate file from `tests/zero_alloc.rs`. The counting allocator counts
//! only the allocations of the thread that is measuring (thread-local flag and
//! counter), for the reason given at the top of that file: with a process-wide
//! counter, an allocation by the test harness's own thread inside the window
//! was counted too.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use open_wal::{Lsn, Wal, WalConfig};

struct CountingAlloc;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
}

fn count_if_measuring() {
    if COUNTING.try_with(Cell::get).unwrap_or(false) {
        let _ = ALLOCS.try_with(|n| n.set(n.get() + 1));
    }
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_if_measuring();
        // SAFETY: forwarding to the system allocator with the same layout.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarding to the system allocator with the same pointer/layout.
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_if_measuring();
        // SAFETY: forwarding to the system allocator with the same pointer/layout.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

fn measure<T, F: FnOnce() -> T>(f: F) -> (T, usize) {
    ALLOCS.with(|n| n.set(0));
    COUNTING.with(|c| c.set(true));
    let out = f();
    COUNTING.with(|c| c.set(false));
    (out, ALLOCS.with(Cell::get))
}

/// The counter is live (see `tests/zero_alloc.rs`).
#[test]
fn the_counter_counts_this_threads_allocations() {
    let (v, n) = measure(|| Vec::<u8>::with_capacity(64));
    assert_eq!(n, 1, "one allocation inside the window must be counted");
    std::hint::black_box(&v);
}

#[test]
fn position_is_zero_alloc() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = WalConfig {
        segment_size: 1 << 20,
        max_record_size: 256,
    };
    let (mut wal, _) = Wal::open(dir.path(), cfg).unwrap();
    for i in 0..16u8 {
        wal.append(&[i; 64]).unwrap();
    }
    wal.commit().unwrap();

    let mut reader = wal.reader_from(Lsn(1)).unwrap();

    // Before the first `next`.
    let (p, allocs) = measure(|| reader.position());
    assert_eq!(p.map(|p| p.next_lsn()), Some(Lsn(1)));
    assert_eq!(allocs, 0, "position() before any next must not allocate");

    // Mid-stream, after every record. `next` is called outside the counted
    // window (its own zero-alloc gate is `tests/zero_alloc.rs`).
    let mut yielded = 0u64;
    while let Some(item) = reader.next() {
        item.unwrap();
        yielded += 1;
        let (p, allocs) = measure(|| reader.position());
        assert_eq!(p.map(|p| p.next_lsn()), Some(Lsn(yielded + 1)));
        assert_eq!(
            allocs, 0,
            "position() after record {yielded} must not allocate"
        );
    }
    assert_eq!(yielded, 16);

    // At the clean end of log, many times over.
    let (p, allocs) = measure(|| {
        let mut last = None;
        for _ in 0..1000 {
            last = reader.position();
        }
        last
    });
    assert_eq!(p.map(|p| p.next_lsn()), Some(Lsn(17)));
    assert_eq!(allocs, 0, "position() at the end of log must not allocate");
}
