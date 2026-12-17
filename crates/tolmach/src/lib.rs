//! # tolmach
//!
//! FIX connectivity for trading platforms. This crate re-exports the building blocks; each
//! also stands alone:
//!
//! * [`fix`] — the tag=value codec;
//! * [`session`] — the FIX session layer as a sans-IO state machine, with trading schedules;
//! * [`model`] — venue-neutral quotes, books, orders, executions;
//! * [`venue`] — the venue plugin contract;
//! * [`engine`] — session drivers, quote fan-out, replica coordination, order routing;
//! * [`lmax`], [`binance`], [`deribit`] — bundled venue plugins (features `lmax`, `binance`,
//!   `deribit`).
//!
//! The gateway binary lives in `tolmach-server`; the Kubernetes coordinator and the Postgres
//! order store in `tolmach-coord-k8s` and `tolmach-store-pg`.

pub use tolmach_engine as engine;
pub use tolmach_fix as fix;
pub use tolmach_model as model;
pub use tolmach_session as session;
pub use tolmach_venue as venue;

#[cfg(feature = "binance")]
pub use tolmach_venue_binance as binance;
#[cfg(feature = "deribit")]
pub use tolmach_venue_deribit as deribit;
#[cfg(feature = "lmax")]
pub use tolmach_venue_lmax as lmax;
