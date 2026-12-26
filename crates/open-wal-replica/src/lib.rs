//! `open-wal-replica` — async primary/replica log shipping for [`open_wal`].
//!
//! One static primary, N replicas, no election, no sharding. A replica only
//! ever appends records `≤` the primary's `durable_lsn`, in order, so it is
//! always a **dense prefix** of the primary and never needs to truncate. The
//! normative contract (invariants R1–R9) is `docs/replica_design_v1.md`.
//!
//! Built in milestones (§14 of the design). **RM0** provides the crate
//! skeleton, the non-panicking [`ReplError`], and the §6 wire codec
//! ([`wire`]): length-prefixed, CRC-protected frames with an attacker-safe,
//! allocation-free decoder. **RM1** adds the replica side, [`Receiver`] (§7):
//! its own WAL, the R3 hard contiguity check before every append, group commit,
//! and R4-honest acks of its `durable_lsn` only. **RM2** adds the primary side,
//! [`Shipper`] (§8): capture-at-append into a preallocated SPMC [`ring`],
//! release-at-commit as a Release/Acquire watermark (the R1 gate), one network
//! thread per replica, and overflow ⇒ `NeedsCatchUp` without ever blocking the
//! writer. The ring is model-checked with loom (§15.7, `tests/loom_ring.rs`).
//! **RM3** adds catch-up / resume (§9): a replica that (re)connects behind the
//! ring, or that the ring overflows past, is served the missing records from
//! the primary's log in bounded chunks on the writer thread
//! ([`Shipper::poll`]`(&wal)`), under the released watermark (R1), and then cut
//! over to the ring — inside its session. A replica below the primary's
//! retention floor is answered `RESEED_REQUIRED` (R6).
//! **RM4** adds re-seed (§10). The application snapshot itself — its content,
//! transport and installation — is the integrator's; the crate owns exactly
//! two things: on the replica, [`Receiver::open_seeded`] sets a log that
//! predates the snapshot aside (renamed, never deleted) and cold-starts a new
//! one at `s + 1`, crash-safely; on the primary, the **re-seed hold**
//! ([`Shipper::begin_reseed`] / [`Shipper::end_reseed`]) validates a snapshot
//! LSN and feeds [`Shipper::retention_floor`], the replica term of the
//! integrator's checkpoint policy (§11), so a re-seed in flight cannot loop.
//! **RM5** adds the checkpoint policy helper (§11):
//! [`Shipper::checkpoint_bound`] turns the replicas' state and a
//! [`RetentionPolicy`] into the `up_to` the integrator passes to
//! `wal.checkpoint`, and names the replicas it does not protect and those
//! that pin the log because they have not been seen yet. Promotion and
//! former-primary rejection (§12) need no code of their own; the operator
//! procedure is the book's "Replication" chapter.

#![warn(missing_docs)]

mod error;
mod receiver;
pub mod ring;
// The shipper spawns real `std` threads around the ring; under `cfg(loom)` only
// the ring itself is built against loom's primitives and model-checked.
#[cfg(not(loom))]
mod shipper;
// The §9.3 request slot is built under `cfg(loom)` too (models L8 / L8b drive
// it). Its methods are safe `&self` methods whose soundness depends on which
// thread calls them, so it is NOT part of the crate's API: it is `pub` only
// under `cfg(loom)`, where `tests/loom_ring.rs` is its one external user.
#[cfg(loom)]
#[doc(hidden)]
pub mod slot;
#[cfg(not(loom))]
pub(crate) mod slot;
mod sync;
mod timed;
pub mod wire;

pub use error::{ReplError, Result};
pub use receiver::{Receiver, ReceiverConfig, ReplicaWatermarks, SeedReport};
#[cfg(not(loom))]
pub use shipper::{
    CheckpointBound, ReplicaId, ReplicaStatus, RetentionPolicy, Shipper, ShipperConfig,
};
