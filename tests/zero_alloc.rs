//! §14.7 zero-allocation assertion: steady-state `append`+`commit` (no roll)
//! and `Reader::next` perform **zero** heap allocations after warm-up.
//!
//! A counting global allocator counts **only the allocations of the thread
//! that is measuring**: the on/off flag and the counter are thread-locals of
//! that thread (`const`-initialized `Cell`s with no destructor, so reading them
//! inside the allocator neither allocates nor re-enters it). Setup, `tempfile`
//! and warm-up run with the flag off. `alloc` and `realloc` (buffer growth)
//! both bump the counter.
//!
//! Why per thread. The WAL has no background thread: `append`, `commit` and
//! `Reader::next` run entirely on the caller's thread, so that thread's count
//! is the WAL's count. The earlier version of this file used one process-wide
//! flag and counter, with a mutex around the test bodies. That counted other
//! threads' allocations made while a window was open, and the mutex did not
//! prevent it: libtest starts each test on a new thread, and a new thread
//! allocates before it reaches the test body (std copies the thread's name
//! into a `Box<str>` when it installs the stack-overflow handler), and the
//! harness's main thread allocates too. Observed with a backtrace taken at the
//! first counted allocation: six captures, every one on a thread other than the
//! measuring one (five in `std::sys::…::thread_start` of a sibling test thread,
//! one on `main`), none inside `open_wal`. The symptom was a rare
//! `left: 4, right: 0` (about 1 run in 2000 on an idle machine, more under
//! load). `allocation_on_another_thread_is_not_counted` below reproduces that
//! interference deterministically and passes only with per-thread counting;
//! `the_counter_counts_this_threads_allocations` shows the counter is live.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use open_wal::{Lsn, Wal, WalConfig};

struct CountingAlloc;

thread_local! {
    /// Counting is on for this thread (set only inside [`measure`]).
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    /// Allocations and reallocations this thread made while `COUNTING` was on.
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
}

/// Called from the allocator. `try_with` so that a thread that is being torn
/// down (its thread-locals gone) is simply not counted; nothing here allocates.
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

/// Run `f` with allocation counting enabled **for the calling thread** and
/// return the number of allocations (including reallocations) that thread
/// performed inside `f`.
fn measure<F: FnOnce()>(f: F) -> usize {
    ALLOCS.with(|n| n.set(0));
    COUNTING.with(|c| c.set(true));
    f();
    COUNTING.with(|c| c.set(false));
    ALLOCS.with(Cell::get)
}

/// The counter is live: an allocation and a reallocation made by the measuring
/// thread inside the window are each counted. Without this, a counter that
/// never counts would make every zero-alloc assertion below pass.
#[test]
fn the_counter_counts_this_threads_allocations() {
    let mut v: Vec<u8> = Vec::new();
    let one = measure(|| v.reserve_exact(64));
    assert_eq!(one, 1, "one allocation inside the window must be counted");
    let grown = measure(|| v.reserve_exact(1 << 16));
    assert_eq!(grown, 1, "a reallocation inside the window must be counted");
    let none = measure(|| v.push(1));
    assert_eq!(none, 0, "a push within capacity does not allocate");
    std::hint::black_box(&v);
}

/// The interference that made the zero-alloc tests fail about once in 2000
/// runs, made deterministic: another thread allocates while this thread's
/// window is open. It must not be counted (it is not the WAL's allocation; the
/// WAL runs on the measuring thread only). With one process-wide flag and
/// counter this test fails with `left: 1` or more.
#[test]
fn allocation_on_another_thread_is_not_counted() {
    use std::sync::atomic::{AtomicU8, Ordering};
    // 0 = wait, 1 = allocate now, 2 = done.
    static STEP: AtomicU8 = AtomicU8::new(0);
    let helper = std::thread::spawn(|| {
        while STEP.load(Ordering::SeqCst) != 1 {
            std::hint::spin_loop();
        }
        let v: Vec<u8> = Vec::with_capacity(4096);
        std::hint::black_box(&v);
        STEP.store(2, Ordering::SeqCst);
    });
    let allocs = measure(|| {
        STEP.store(1, Ordering::SeqCst);
        while STEP.load(Ordering::SeqCst) != 2 {
            std::hint::spin_loop();
        }
    });
    helper.join().unwrap();
    assert_eq!(
        allocs, 0,
        "an allocation made by another thread while the window was open was counted"
    );
}

fn config() -> WalConfig {
    WalConfig {
        segment_size: 1 << 20,
        max_record_size: 256,
    }
}

/// Uniform payloads so the reused buffers reach their final capacity during
/// warm-up and never grow inside the measured region.
fn batch() -> Vec<[u8; 64]> {
    (0..16u8).map(|i| [i; 64]).collect()
}

/// Count the `*.wal` segment files in `dir`. Used *outside* the measured window
/// to prove the steady-state commit did not roll (read_dir allocates, so it must
/// never run while the counter is enabled).
fn count_wal_files(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "wal"))
        .count()
}

/// Shared body for the steady-state `append`+`commit` zero-alloc gate, over a
/// batch of `count` records each `payload_len` bytes. Asserts (a) the measured
/// commit performed **zero** heap allocations after warm-up, AND (b) it stayed in
/// the active segment — no roll — by checking the segment-file count and the
/// `durable_lsn` advance across the (un-counted) window boundaries. (b) makes
/// "steady-state, no roll" *enforced*, not assumed, without a segment accessor
/// (§7.5/§14.7).
fn assert_steady_state_zero_alloc(payload_len: usize, count: u8) {
    let dir = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(dir.path(), config()).unwrap();
    let batch: Vec<Vec<u8>> = (0..count).map(|i| vec![i; payload_len]).collect();

    // Warm up: grow the staging buffer to its steady-state capacity.
    for _ in 0..3 {
        for p in &batch {
            wal.append(p).unwrap();
        }
        wal.commit().unwrap();
    }

    // Snapshot roll-relevant state *before* counting (these calls allocate / do I/O).
    let segs_before = count_wal_files(dir.path());
    let durable_before = wal.durable_lsn();

    let allocs = measure(|| {
        for p in &batch {
            wal.append(p).unwrap();
        }
        wal.commit().unwrap();
    });

    let segs_after = count_wal_files(dir.path());
    let durable_after = wal.durable_lsn();

    assert_eq!(
        segs_before, segs_after,
        "measured window must not roll a new segment (steady state, §7.5)"
    );
    assert_eq!(
        durable_after.0 - durable_before.0,
        u64::from(count),
        "durable_lsn must advance by exactly the batch size (one in-segment commit)"
    );
    assert_eq!(allocs, 0, "append+commit must not allocate after warm-up");
}

#[test]
fn append_commit_steady_state_is_zero_alloc() {
    assert_steady_state_zero_alloc(64, 16);
}

#[test]
fn append_commit_max_record_steady_state_is_zero_alloc() {
    // Payloads at exactly `max_record_size` (256 B) — the largest a single record
    // may carry. If this allocates, it is a real §7.5 violation to flag, not patch.
    assert_steady_state_zero_alloc(256, 16);
}

#[test]
fn reader_next_steady_state_is_zero_alloc() {
    let dir = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(dir.path(), config()).unwrap();
    let batch = batch();
    for p in &batch {
        wal.append(p).unwrap();
    }
    wal.commit().unwrap();

    let mut reader = wal.reader_from(Lsn(1)).unwrap();
    // Warm up: the first `next` grows the read buffer to a full record.
    reader.next().unwrap().unwrap();

    let mut count = 0usize;
    let allocs = measure(|| {
        while let Some(item) = reader.next() {
            item.unwrap();
            count += 1;
        }
    });
    assert_eq!(count, batch.len() - 1, "should drain the remaining records");
    assert_eq!(allocs, 0, "Reader::next must not allocate after warm-up");
}
