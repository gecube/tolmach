use bytes::{Buf, BytesMut};

use crate::message::{FieldRef, Message};
use crate::{SOH, Tag, checksum, tags};

/// Decoder knobs. Defaults suit every venue we know.
#[derive(Clone, Debug)]
pub struct DecodeOptions {
    /// Reject messages whose CheckSum does not match. On by default.
    pub verify_checksum: bool,
    /// Upper bound for one message, to stop a corrupt BodyLength from buffering forever.
    pub max_message_len: usize,
}

impl Default for DecodeOptions {
    fn default() -> Self {
        Self { verify_checksum: true, max_message_len: 1 << 20 }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("skipped {0} bytes that do not start a FIX message")]
    Garbage(usize),
    #[error("malformed header: {0}")]
    Header(&'static str),
    #[error("BodyLength {0} does not end at a CheckSum field")]
    BodyLength(usize),
    #[error("CheckSum mismatch: message says {declared}, bytes give {computed}")]
    CheckSum { declared: u8, computed: u8 },
    #[error("message longer than {0} bytes")]
    TooLong(usize),
    #[error("malformed field at offset {0}")]
    Field(usize),
}

/// Streaming framer: feed bytes as they arrive, take whole messages out.
///
/// After an error the decoder has already skipped past the bad bytes, so the caller
/// may log the error and keep calling [`Decoder::next_message`].
#[derive(Debug)]
pub struct Decoder {
    buf: BytesMut,
    opts: DecodeOptions,
}

impl Decoder {
    pub fn new(opts: DecodeOptions) -> Self {
        Self { buf: BytesMut::with_capacity(64 * 1024), opts }
    }

    pub fn feed(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// Bytes buffered but not yet returned.
    pub fn buffered(&self) -> usize {
        self.buf.len()
    }

    /// Mutable access for zero-copy reads straight into the buffer.
    pub fn buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.buf
    }

    pub fn next_message(&mut self) -> Result<Option<Message>, DecodeError> {
        // Resynchronise on "8=FIX".
        if !self.buf.is_empty() && !self.buf.starts_with(b"8=") {
            let skip = find(&self.buf, b"8=FIX").unwrap_or_else(|| self.buf.len().saturating_sub(4));
            if skip > 0 {
                self.buf.advance(skip);
                return Err(DecodeError::Garbage(skip));
            }
        }
        if self.buf.len() < 16 {
            return Ok(None);
        }
        // 8=BeginString|
        let Some(begin_end) = memchr(SOH, &self.buf) else {
            return self.need_more_or_too_long();
        };
        // 9=BodyLength| (zero padding allowed: Binance sends 9=0000113)
        let rest = &self.buf[begin_end + 1..];
        if rest.len() < 3 {
            return Ok(None);
        }
        if !rest.starts_with(b"9=") {
            return self.bad_header("BodyLength must be the second field");
        }
        let Some(len_end_rel) = memchr(SOH, rest) else {
            return self.need_more_or_too_long();
        };
        let len_str = &rest[2..len_end_rel];
        if len_str.is_empty() || len_str.len() > 9 || !len_str.iter().all(u8::is_ascii_digit) {
            return self.bad_header("BodyLength is not a number");
        }
        let body_len: usize = std::str::from_utf8(len_str).unwrap().parse().unwrap();
        let body_start = begin_end + 1 + len_end_rel + 1;
        let body_end = body_start + body_len;
        let total = body_end + 7; // "10=NNN|"
        if total > self.opts.max_message_len {
            self.skip_one();
            return Err(DecodeError::TooLong(self.opts.max_message_len));
        }
        if self.buf.len() < total {
            return Ok(None);
        }
        let trailer = &self.buf[body_end..total];
        if !(trailer.starts_with(b"10=") && trailer[6] == SOH && trailer[3..6].iter().all(u8::is_ascii_digit)) {
            self.skip_one();
            return Err(DecodeError::BodyLength(body_len));
        }
        let declared: u8 = std::str::from_utf8(&trailer[3..6]).unwrap().parse::<u16>().unwrap_or(256).min(255) as u8;
        let computed = checksum(&self.buf[..body_end]);
        if self.opts.verify_checksum && declared != computed {
            self.buf.advance(total);
            return Err(DecodeError::CheckSum { declared, computed });
        }
        let raw = self.buf.split_to(total).freeze();
        let fields = parse_fields(&raw).map_err(DecodeError::Field)?;
        Ok(Some(Message::from_parts(raw, fields)))
    }

    fn need_more_or_too_long(&mut self) -> Result<Option<Message>, DecodeError> {
        if self.buf.len() > 64 {
            return self.bad_header("no SOH in the first fields");
        }
        Ok(None)
    }

    fn bad_header(&mut self, why: &'static str) -> Result<Option<Message>, DecodeError> {
        self.skip_one();
        Err(DecodeError::Header(why))
    }

    /// Drops the current "8=" so the next call resynchronises on the following message.
    fn skip_one(&mut self) {
        let next = find(&self.buf[2..], b"8=FIX").map(|i| i + 2).unwrap_or(self.buf.len());
        self.buf.advance(next);
    }
}

fn parse_fields(raw: &[u8]) -> Result<Vec<FieldRef>, usize> {
    let mut out = Vec::with_capacity(32);
    let mut i = 0;
    let mut pending_data_len: Option<(Tag, usize)> = None;
    while i < raw.len() {
        let eq = memchr(b'=', &raw[i..]).ok_or(i)? + i;
        let tag: Tag = std::str::from_utf8(&raw[i..eq]).ok().and_then(|s| s.parse().ok()).ok_or(i)?;
        let vstart = eq + 1;
        let vend = match pending_data_len.take() {
            Some((data_tag, len)) if data_tag == tag => {
                let end = vstart + len;
                if end >= raw.len() || raw[end] != SOH {
                    return Err(i);
                }
                end
            }
            _ => memchr(SOH, &raw[vstart..]).ok_or(i)? + vstart,
        };
        if let Some((_, data_tag)) = tags::DATA_FIELDS.iter().find(|(len_tag, _)| *len_tag == tag) {
            let len = std::str::from_utf8(&raw[vstart..vend]).ok().and_then(|s| s.parse().ok()).ok_or(i)?;
            pending_data_len = Some((*data_tag, len));
        }
        out.push(FieldRef::new(tag, vstart, vend));
        i = vend + 1;
    }
    Ok(out)
}

fn memchr(needle: u8, hay: &[u8]) -> Option<usize> {
    hay.iter().position(|b| *b == needle)
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(s: &str) -> Vec<u8> {
        s.replace('|', "\x01").into_bytes()
    }

    // Logon answer from the Binance docs: zero-padded BodyLength would come in other messages.
    const BINANCE_NEWS: &str = "8=FIX.4.4|9=0000113|35=B|49=SPOT|56=OE|34=4|52=20240924-21:07:35.773537|148=Your connection is about to be closed. Please reconnect.|10=165|";

    #[test]
    fn decodes_binance_zero_padded_body_length() {
        let mut d = Decoder::new(DecodeOptions::default());
        d.feed(&wire(BINANCE_NEWS));
        let m = d.next_message().unwrap().unwrap();
        assert_eq!(m.msg_type(), "B");
        assert_eq!(m.get(148), Some("Your connection is about to be closed. Please reconnect."));
        assert_eq!(m.seq_num(), Some(4));
        assert_eq!(d.buffered(), 0);
    }

    #[test]
    fn decodes_byte_by_byte_and_back_to_back() {
        let one =
            wire("8=FIX.4.4|9=73|35=A|49=LMXBDM|56=gecube|34=1|52=20261217-04:34:25.660|98=0|108=30|141=Y|10=095|");
        let mut stream = one.clone();
        stream.extend_from_slice(&one);
        let mut d = Decoder::new(DecodeOptions::default());
        let mut got = 0;
        for b in stream {
            d.feed(&[b]);
            while let Some(m) = d.next_message().unwrap() {
                assert_eq!(m.get(56), Some("gecube"));
                got += 1;
            }
        }
        assert_eq!(got, 2);
    }

    #[test]
    fn rejects_bad_checksum_and_recovers() {
        let mut bad =
            wire("8=FIX.4.4|9=73|35=A|49=LMXBDM|56=gecube|34=1|52=20261217-04:34:25.660|98=0|108=30|141=Y|10=000|");
        bad.extend(wire(
            "8=FIX.4.4|9=73|35=A|49=LMXBDM|56=gecube|34=1|52=20261217-04:34:25.660|98=0|108=30|141=Y|10=095|",
        ));
        let mut d = Decoder::new(DecodeOptions::default());
        d.feed(&bad);
        assert!(matches!(d.next_message(), Err(DecodeError::CheckSum { declared: 0, computed: 95 })));
        assert_eq!(d.next_message().unwrap().unwrap().msg_type(), "A");
    }

    #[test]
    fn resyncs_after_garbage_and_wrong_body_length() {
        let mut s = b"junk".to_vec();
        s.extend(wire("8=FIX.4.4|9=5|35=0|49=X|56=Y|34=2|10=000|"));
        s.extend(wire(
            "8=FIX.4.4|9=73|35=A|49=LMXBDM|56=gecube|34=1|52=20261217-04:34:25.660|98=0|108=30|141=Y|10=095|",
        ));
        let mut d = Decoder::new(DecodeOptions::default());
        d.feed(&s);
        let mut errors = 0;
        let msg = loop {
            match d.next_message() {
                Ok(Some(m)) => break m,
                Ok(None) => panic!("stalled"),
                Err(_) => errors += 1,
            }
        };
        assert_eq!(msg.get(49), Some("LMXBDM"));
        assert!(errors >= 2);
    }

    #[test]
    fn reads_length_prefixed_raw_data_containing_soh() {
        let m =
            crate::message::message_from_pipes("8=FIX.4.4|35=A|49=A|56=B|34=1|52=20240101-00:00:00|95=3|96=a=b|98=0|");
        // message_from_pipes cannot express SOH inside data; build the bytes by hand.
        let body = b"35=A\x0149=A\x0156=B\x0134=1\x0195=3\x0196=a\x01b\x0198=0\x01";
        let mut w = format!("8=FIX.4.4\x019={}\x01", body.len()).into_bytes();
        w.extend_from_slice(body);
        let cs = checksum(&w);
        w.extend(format!("10={cs:03}\x01").bytes());
        let mut d = Decoder::new(DecodeOptions::default());
        d.feed(&w);
        let got = d.next_message().unwrap().unwrap();
        assert_eq!(got.get_bytes(96), Some(&b"a\x01b"[..]));
        assert_eq!(got.get(98), Some("0"));
        assert_eq!(m.get(96), Some("a=b"));
    }

    #[test]
    fn groups_split_market_data_entries() {
        let m = crate::message::message_from_pipes(
            "8=FIX.4.3|35=W|34=2945|49=VENUE|56=CLIENT|55=EUR/ILS|262=18|268=2|269=0|270=3.62014|15=EUR|271=93449000|276=A|269=1|270=3.62110|15=EUR|271=1000000|276=A|",
        );
        let g = m.groups(268, 269);
        assert_eq!(g.len(), 2);
        assert_eq!(g[0].get(270), Some("3.62014"));
        assert_eq!(g[1].get(269), Some("1"));
        assert_eq!(g[1].get(271), Some("1000000"));
        assert_eq!(g[1].get(10), None, "trailer is not part of the group");
    }

    #[test]
    fn masks_credentials_in_display() {
        let m = crate::message::message_from_pipes("8=FIX.4.4|35=A|49=gecube|56=LMXBD|34=1|553=gecube|554=secret|");
        let s = m.to_string();
        assert!(s.contains("553=***") && s.contains("554=***") && !s.contains("secret"));
    }
}
