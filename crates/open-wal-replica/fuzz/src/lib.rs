//! Shared pieces of the replica's fuzz targets (replica spec §15.6, kickoff R).
//!
//! - [`alloc_cap`]: the counting global allocator behind "no allocation driven
//!   by an unvalidated length".
//! - [`refwire`]: a frame parser written from spec §6, calling no code of
//!   `open_wal_replica::wire` (only the shared `crc32c` primitive). The targets
//!   compare the real decoder and the real receiver with it.
//! - [`peer`]: the byte format of a `receiver_peer` script (decoder + encoder).
//! - [`mscript`]: the byte format of a `model` script (decoder + encoder).
//! - [`watchdog`]: aborts the process when one iteration hangs.
//!
//! `cargo test` in this crate (stable) checks both script formats round-trip
//! and that `seeds/` holds exactly what the generator writes
//! (`WRITE_SEEDS=1 cargo test` rewrites it).

pub mod alloc_cap;
pub mod mscript;
pub mod peer;
pub mod refwire;
pub mod watchdog;

#[cfg(test)]
mod seeds;

#[global_allocator]
static GLOBAL: alloc_cap::Capped = alloc_cap::Capped;
