//! Runtime: connects sessions, keeps them alive, fans quotes out, coordinates replicas.
//!
//! * [`transport`] — TCP (+TLS) with Nagle off.
//! * [`driver::SessionDriver`] — runs one venue session: leadership, schedule, connect,
//!   logon, subscribe, reconnect with backoff; feeds the [`hub::Hub`].
//! * [`hub::Hub`] — per-instrument latest value plus a broadcast channel; every update is
//!   serialised once and shared by all subscribers, slow subscribers are conflated.
//! * [`coord::Coordinator`] — who may log on. [`coord::LocalCoordinator`] for one process,
//!   `tolmach-coord-k8s` for Kubernetes Leases. Session state that must survive a
//!   failover (sequence watermarks) travels with the lease, so no database is needed.

pub mod coord;
pub mod driver;
pub mod hub;
pub mod metrics;
pub mod orders;
pub mod store;
pub mod transport;

pub use coord::{Coordinator, LeaseState, LocalCoordinator};
pub use driver::{OrderCommand, Role as ReplicaRole, SessionDriver, SessionSpec, SessionStatus};
pub use hub::{Hub, InstrumentStats, QuoteUpdate};
pub use orders::{OrderError, OrderForwarder, OrderRouter, OrderUpdate, Placed};
pub use store::{Applied, MemoryOrderStore, OrderRecord, OrderStore};
pub use transport::Endpoint;
