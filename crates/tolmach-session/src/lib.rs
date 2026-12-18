//! FIX session layer as a sans-IO state machine.
//!
//! [`Session`] owns sequence numbers, logon/logout, heartbeats, test requests, gap
//! detection, resend handling and the "ready" gate for application messages. It does no
//! I/O and reads no clock: the driver feeds it messages, ticks and the current time, and
//! carries out the [`Output`]s it returns. That makes every venue quirk and every incident
//! a deterministic unit test.
//!
//! Venue differences enter through two doors only:
//! * [`SessionConfig`] — data: reset policy, gap policy, settle window, precision…
//! * [`SessionHooks`] — code: extra header fields, logon authentication (password,
//!   Ed25519 signature), venue-specific admin messages.

pub mod schedule;
mod session;

pub use tolmach_fix::Precision;

pub use schedule::{DailyBreak, Schedule, WeeklyWindow};
pub use session::{
    GapPolicy, Hint, LogonContext, NoHooks, Now, Output, SendError, SeqNums, Session, SessionConfig, SessionEvent,
    SessionHooks, State, expected_seq_num,
};
