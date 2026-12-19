//! The `tolmach` gateway as a library: configuration, the HTTP/WebSocket front and the
//! follower relay. The `tolmach` binary is a thin CLI over this.

pub mod auth;
pub mod cli;
pub mod config;
pub mod forward;
pub mod relay;
pub mod telemetry;
pub mod tls;
pub mod view;
pub mod ws;
