//! Process plumbing shared by the node binaries and the driver: signals, the
//! parent-death signal, and a SIGTERM flag.

use std::sync::atomic::{AtomicBool, Ordering};

static TERM: AtomicBool = AtomicBool::new(false);

extern "C" fn on_term(_: libc::c_int) {
    // Async-signal-safe: one atomic store.
    TERM.store(true, Ordering::SeqCst);
}

/// Install the SIGTERM handler (a flag read with [`term_requested`]).
pub fn install_sigterm_flag() {
    // SAFETY: `on_term` only stores to an atomic, which is async-signal-safe;
    // `signal` is given a valid handler for a valid signal number.
    unsafe {
        libc::signal(
            libc::SIGTERM,
            on_term as extern "C" fn(libc::c_int) as libc::sighandler_t,
        );
    }
}

/// Whether SIGTERM has arrived.
#[must_use]
pub fn term_requested() -> bool {
    TERM.load(Ordering::SeqCst)
}

/// A child's first call: ask the kernel to SIGKILL this process when its
/// parent goes away, then check the parent is still the one that spawned us
/// (it may have died before the `prctl`). Also disables core dumps: the
/// `--die-at` points `abort()` on purpose.
///
/// The parent-death signal follows the *thread* that spawned the child, so it
/// is set here, by the child, and is a second line of defence only: the
/// driver's `Drop` guard is the first.
pub fn die_with_parent(expected_parent: Option<u32>) {
    // SAFETY: plain syscalls with valid constant arguments; `rl` is a valid
    // `rlimit` for the duration of the call.
    unsafe {
        #[cfg(target_os = "linux")]
        libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL as libc::c_ulong);
        let rl = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        libc::setrlimit(libc::RLIMIT_CORE, &rl);
        if let Some(pp) = expected_parent {
            if libc::getppid() as u32 != pp {
                libc::_exit(99);
            }
        }
    }
}

/// Send `sig` to `pid`. Returns false if the process does not exist.
#[must_use]
pub fn kill(pid: u32, sig: libc::c_int) -> bool {
    // SAFETY: `kill` with a pid we spawned and a valid signal number.
    unsafe { libc::kill(pid as libc::pid_t, sig) == 0 }
}

/// Milliseconds since the Unix epoch (status-line timestamps; the driver and
/// the nodes share one clock).
#[must_use]
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
