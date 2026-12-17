use bytes::Bytes;

use crate::{SOH, Tag, checksum, tags};

/// A message under construction: MsgType plus body fields in order.
/// The session adds the standard header (49/56/34/52 and venue extras) when it sends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutMsg {
    pub msg_type: String,
    pub fields: Vec<(Tag, Vec<u8>)>,
}

impl OutMsg {
    pub fn new(msg_type: impl Into<String>) -> Self {
        Self { msg_type: msg_type.into(), fields: Vec::new() }
    }

    /// Appends a field; chainable.
    pub fn with(mut self, tag: Tag, value: impl ToString) -> Self {
        self.push(tag, value);
        self
    }

    pub fn push(&mut self, tag: Tag, value: impl ToString) -> &mut Self {
        self.fields.push((tag, value.to_string().into_bytes()));
        self
    }

    pub fn push_bytes(&mut self, tag: Tag, value: impl Into<Vec<u8>>) -> &mut Self {
        self.fields.push((tag, value.into()));
        self
    }

    pub fn get(&self, tag: Tag) -> Option<&str> {
        self.fields.iter().find(|(t, _)| *t == tag).and_then(|(_, v)| std::str::from_utf8(v).ok())
    }

    pub fn is_admin(&self) -> bool {
        matches!(self.msg_type.as_str(), "0" | "1" | "2" | "3" | "4" | "5" | "A")
    }
}

#[derive(Clone, Debug, Default)]
pub struct EncodeOptions {
    /// Zero-pad BodyLength to this many digits. No venue we know requires it on input;
    /// it exists so we can mirror a venue byte for byte when debugging.
    pub body_length_width: Option<usize>,
}

/// Serialises `8=begin|9=len|35=type|<header...>|<body...>|10=cs|`.
pub fn encode(begin_string: &str, header: &[(Tag, Vec<u8>)], msg: &OutMsg, opts: &EncodeOptions) -> Bytes {
    let mut body = Vec::with_capacity(256);
    push_field(&mut body, tags::MSG_TYPE, msg.msg_type.as_bytes());
    for (t, v) in header.iter().chain(msg.fields.iter()) {
        push_field(&mut body, *t, v);
    }
    let len = match opts.body_length_width {
        Some(w) => format!("{:0w$}", body.len()),
        None => body.len().to_string(),
    };
    let mut out = Vec::with_capacity(body.len() + 32);
    out.extend_from_slice(b"8=");
    out.extend_from_slice(begin_string.as_bytes());
    out.push(SOH);
    out.extend_from_slice(b"9=");
    out.extend_from_slice(len.as_bytes());
    out.push(SOH);
    out.extend_from_slice(&body);
    let cs = checksum(&out);
    out.extend_from_slice(format!("10={cs:03}").as_bytes());
    out.push(SOH);
    Bytes::from(out)
}

fn push_field(buf: &mut Vec<u8>, tag: Tag, value: &[u8]) {
    let mut itoa = [0u8; 10];
    let mut n = tag;
    let mut i = itoa.len();
    loop {
        i -= 1;
        itoa[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    buf.extend_from_slice(&itoa[i..]);
    buf.push(b'=');
    buf.extend_from_slice(value);
    buf.push(SOH);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DecodeOptions, Decoder};

    #[test]
    fn matches_the_binance_documented_logon_checksum() {
        // From the Binance FIX docs: same fields, same order => same BodyLength and CheckSum.
        let header = vec![
            (34, b"1".to_vec()),
            (49, b"EXAMPLE".to_vec()),
            (52, b"20240627-11:17:25.223".to_vec()),
            (56, b"SPOT".to_vec()),
        ];
        let msg = OutMsg::new("A")
            .with(95, 88)
            .with(96, "4MHXelVVcpkdwuLbl6n73HQUXUf1dse2PCgT1DYqW9w8AVZ1RACFGM+5UdlGPrQHrgtS3CvsRURC1oj73j8gCA==")
            .with(98, 0)
            .with(108, 30)
            .with(141, "Y")
            .with(553, "sBRXrJx2DsOraMXOaUovEhgVRcjOvCtQwnWj8VxkOh1xqboS02SPGfKi2h8spZJb")
            .with(25035, 2);
        let wire = encode("FIX.4.4", &header, &msg, &EncodeOptions::default());
        let text = String::from_utf8(wire.to_vec()).unwrap().replace('\x01', "|");
        assert!(text.starts_with("8=FIX.4.4|9=247|35=A|34=1|49=EXAMPLE|"), "{text}");
        assert!(text.ends_with("|25035=2|10=227|"), "{text}");
    }

    #[test]
    fn padded_body_length_round_trips() {
        let msg = OutMsg::new("0");
        let wire = encode("FIX.4.4", &[(34, b"7".to_vec())], &msg, &EncodeOptions { body_length_width: Some(7) });
        assert!(wire.starts_with(b"8=FIX.4.4\x019=0000010\x01"));
        let mut d = Decoder::new(DecodeOptions::default());
        d.feed(&wire);
        assert_eq!(d.next_message().unwrap().unwrap().seq_num(), Some(7));
    }
}
