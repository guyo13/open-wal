//! Test-only multi-process harness for `open-wal-replica` (replica spec §15.5,
//! §15.8; kickoffs I and J, milestones RM7a and RM7b).
//!
//! - binaries `repl_primary`, `repl_replica`: one node each, as a real process;
//! - [`proxy`]: a loopback fault proxy per link, whose append-only file is the
//!   **ACK ledger** (independent of the receiver);
//! - [`driver`]: starts the processes, observes phases, injects faults,
//!   quiesces, stops and validates;
//! - [`validate`] (and the `repl_validate` binary): the end-of-run validator,
//!   which reads stopped directories and files only.
//! - RM7b (kickoff J): [`shim`] (a preload shim that holds, fails or delays one
//!   chosen `fdatasync`), [`layout`] (which batch splits, by execution) and
//!   [`lazyfs`] (`clear-cache` as a power cut).
//!
//! Nothing here is part of either published crate.

#![warn(missing_docs)]

pub mod cli;
pub mod driver;
pub mod exit;
pub mod files;
pub mod layout;
pub mod lazyfs;
pub mod payload;
pub mod proc;
pub mod proxy;
pub mod shim;
pub mod soak;
pub mod validate;
