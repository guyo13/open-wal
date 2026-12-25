//! Exit codes of the node binaries and of the validator.

/// Clean stop (SIGTERM).
pub const CLEAN: i32 = 0;
/// Bad arguments.
pub const BAD_ARGS: i32 = 2;
/// `repl_primary`: `commit` returned `Err` (the WAL is poisoned; `on_commit`
/// was NOT called).
pub const PRIMARY_COMMIT_ERR: i32 = 10;
/// `repl_primary`: `Shipper::poll` returned `Err`.
pub const PRIMARY_POLL_ERR: i32 = 11;
/// Either node: `Wal::open` / `Shipper::new` / `Receiver::open_seeded` failed.
pub const OPEN_ERR: i32 = 12;
/// `repl_primary`: `checkpoint_bound` or `checkpoint` returned `Err`.
pub const PRIMARY_CHECKPOINT_ERR: i32 = 13;
/// `repl_primary`: the ledger, status or control file could not be written.
pub const PRIMARY_FILE_ERR: i32 = 14;
/// `repl_primary`: `append` returned `Err`.
pub const PRIMARY_APPEND_ERR: i32 = 15;
/// `repl_replica`: the primary answered `RESEED_REQUIRED`.
pub const REPLICA_RESEED: i32 = 20;
/// `repl_replica`: the replica WAL is poisoned.
pub const REPLICA_POISONED: i32 = 21;
/// `repl_replica`: the listener failed.
pub const REPLICA_LISTENER: i32 = 22;
/// `repl_replica`: the LSN space is exhausted.
pub const REPLICA_LSN_EXHAUSTED: i32 = 23;

/// Validator / driver verdict codes, as in M8.
pub const PASS: i32 = 0;
/// A rule was violated.
pub const FAIL: i32 = 1;
/// The run proved nothing (a phase was not observed, a deadline passed).
pub const INCONCLUSIVE: i32 = 2;
/// The harness itself failed (a node did not start, a file is missing).
pub const HARNESS_ERROR: i32 = 4;
