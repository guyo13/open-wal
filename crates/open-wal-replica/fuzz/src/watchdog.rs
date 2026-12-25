//! A per-iteration watchdog: "no hang" as a crash, not as a stuck fuzzer.

use std::io::Write;
use std::sync::Once;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static ARMED_AT_MS: AtomicU64 = AtomicU64::new(0);
static START: Once = Once::new();
static mut EPOCH: Option<Instant> = None;

fn now_ms() -> u64 {
    // SAFETY: `EPOCH` is written once, inside `START.call_once`, before any
    // reader can run (`arm` calls `call_once` first; the thread is spawned
    // inside it after the write).
    let epoch = unsafe { (*std::ptr::addr_of!(EPOCH)).expect("watchdog started") };
    epoch.elapsed().as_millis() as u64 + 1
}

/// Arm the watchdog for one iteration; the guard disarms it. If the guard
/// lives longer than `limit`, the process aborts.
pub fn arm(limit: Duration) -> Guard {
    START.call_once(|| {
        // SAFETY: the only write, before the watchdog thread exists.
        unsafe { *std::ptr::addr_of_mut!(EPOCH) = Some(Instant::now()) };
        let limit_ms = limit.as_millis() as u64;
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(Duration::from_millis(200));
                let at = ARMED_AT_MS.load(Ordering::Acquire);
                if at != 0 && now_ms().saturating_sub(at) > limit_ms {
                    let _ = std::io::stderr().write_all(
                        b"WATCHDOG: one fuzz iteration exceeded its time limit (a hang)\n",
                    );
                    std::process::abort();
                }
            }
        });
    });
    ARMED_AT_MS.store(now_ms(), Ordering::Release);
    Guard
}

/// Disarms the watchdog on drop.
pub struct Guard;

impl Drop for Guard {
    fn drop(&mut self) {
        ARMED_AT_MS.store(0, Ordering::Release);
    }
}
