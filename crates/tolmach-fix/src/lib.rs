//! FIX tag=value codec for tolmach.
//!
//! * [`Decoder`] frames a byte stream into [`Message`]s. It is tolerant where venues
//!   differ (zero-padded BodyLength from Binance, any SendingTime precision) and strict
//!   where it matters (BodyLength and CheckSum must agree with the bytes).
//! * [`Message`] is zero-copy: one shared buffer plus field offsets, so a message can be
//!   handed to many consumers and logged verbatim without copying.
//! * [`OutMsg`] is what venues and the session build; [`encode`] turns a header plus an
//!   [`OutMsg`] into wire bytes.
//!
//! The codec knows nothing about sessions or venues.

mod decode;
mod encode;
mod message;
pub mod tags;
mod time;

pub use decode::{DecodeError, DecodeOptions, Decoder};
pub use encode::{EncodeOptions, OutMsg, encode};
pub use message::{FieldRef, Group, Message, message_from_pipes};
pub use time::{Precision, format_utc_timestamp, parse_utc_timestamp};

/// The FIX field delimiter.
pub const SOH: u8 = 0x01;

/// A FIX tag number.
pub type Tag = u32;

/// Checksum as defined by FIX: the sum of all bytes modulo 256.
pub fn checksum(bytes: &[u8]) -> u8 {
    bytes.iter().fold(0u8, |acc, b| acc.wrapping_add(*b))
}
