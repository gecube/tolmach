use std::fmt;

use bytes::Bytes;

use crate::{SOH, Tag, tags};

/// Position of one field's value inside [`Message::raw`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FieldRef {
    pub tag: Tag,
    start: u32,
    end: u32,
}

impl FieldRef {
    pub(crate) fn new(tag: Tag, start: usize, end: usize) -> Self {
        Self { tag, start: start as u32, end: end as u32 }
    }
}

/// A decoded FIX message: the original bytes plus field offsets, in wire order.
///
/// Cloning is cheap (one reference-counted buffer and a small vector), so a message can
/// be fanned out or logged without copying the payload.
#[derive(Clone, PartialEq, Eq)]
pub struct Message {
    raw: Bytes,
    fields: Vec<FieldRef>,
}

impl Message {
    pub(crate) fn from_parts(raw: Bytes, fields: Vec<FieldRef>) -> Self {
        Self { raw, fields }
    }

    /// The message exactly as it came off the wire, from `8=` to the trailing SOH after `10=`.
    pub fn raw(&self) -> &Bytes {
        &self.raw
    }

    /// All fields, header and trailer included, in wire order.
    pub fn fields(&self) -> impl Iterator<Item = (Tag, &[u8])> + '_ {
        self.fields.iter().map(|f| (f.tag, self.value(f)))
    }

    fn value(&self, f: &FieldRef) -> &[u8] {
        &self.raw[f.start as usize..f.end as usize]
    }

    /// First occurrence of `tag` as raw bytes.
    pub fn get_bytes(&self, tag: Tag) -> Option<&[u8]> {
        self.fields.iter().find(|f| f.tag == tag).map(|f| self.value(f))
    }

    /// First occurrence of `tag` as text. Non-UTF-8 values read as `None`.
    pub fn get(&self, tag: Tag) -> Option<&str> {
        self.get_bytes(tag).and_then(|b| std::str::from_utf8(b).ok())
    }

    /// Every occurrence of `tag`, in wire order.
    pub fn get_all(&self, tag: Tag) -> impl Iterator<Item = &str> + '_ {
        self.fields.iter().filter(move |f| f.tag == tag).filter_map(|f| std::str::from_utf8(self.value(f)).ok())
    }

    pub fn get_u64(&self, tag: Tag) -> Option<u64> {
        self.get(tag).and_then(|s| s.parse().ok())
    }

    /// FIX boolean: `Y` is true, anything else (or absent) is false.
    pub fn get_flag(&self, tag: Tag) -> bool {
        self.get(tag) == Some("Y")
    }

    pub fn has(&self, tag: Tag) -> bool {
        self.fields.iter().any(|f| f.tag == tag)
    }

    pub fn begin_string(&self) -> &str {
        self.get(tags::BEGIN_STRING).unwrap_or("")
    }

    pub fn msg_type(&self) -> &str {
        self.get(tags::MSG_TYPE).unwrap_or("")
    }

    pub fn seq_num(&self) -> Option<u64> {
        self.get_u64(tags::MSG_SEQ_NUM)
    }

    pub fn is_poss_dup(&self) -> bool {
        self.get_flag(tags::POSS_DUP_FLAG)
    }

    /// Splits a repeating group into its instances.
    ///
    /// The group starts after `count_tag`; every occurrence of `delimiter` starts a new
    /// instance, which runs until the next delimiter or the end of the body. Nested groups
    /// are not modelled: callers that need them read the instance fields themselves. This
    /// matches how market data and execution messages put their groups last.
    pub fn groups(&self, count_tag: Tag, delimiter: Tag) -> Vec<Group<'_>> {
        let Some(pos) = self.fields.iter().position(|f| f.tag == count_tag) else {
            return Vec::new();
        };
        let body = &self.fields[pos + 1..];
        let body = match body.last() {
            Some(last) if last.tag == tags::CHECK_SUM => &body[..body.len() - 1],
            _ => body,
        };
        let mut out = Vec::new();
        let mut start = None;
        for (i, f) in body.iter().enumerate() {
            if f.tag == delimiter {
                if let Some(s) = start {
                    out.push(Group { msg: self, fields: &body[s..i] });
                }
                start = Some(i);
            }
        }
        if let Some(s) = start {
            out.push(Group { msg: self, fields: &body[s..] });
        }
        out
    }

    /// Renders the message with `|` for SOH and the given tags' values replaced by `***`.
    pub fn display_masked(&self, secret_tags: &[Tag]) -> String {
        let mut s = String::with_capacity(self.raw.len());
        for f in &self.fields {
            s.push_str(&f.tag.to_string());
            s.push('=');
            if secret_tags.contains(&f.tag) {
                s.push_str("***");
            } else {
                s.push_str(&String::from_utf8_lossy(self.value(f)));
            }
            s.push('|');
        }
        s
    }
}

impl fmt::Debug for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.display_masked(tags::SECRET_TAGS))
    }
}

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.display_masked(tags::SECRET_TAGS))
    }
}

/// One instance of a repeating group.
#[derive(Clone, Copy)]
pub struct Group<'a> {
    msg: &'a Message,
    fields: &'a [FieldRef],
}

impl<'a> Group<'a> {
    pub fn get(&self, tag: Tag) -> Option<&'a str> {
        self.fields.iter().find(|f| f.tag == tag).and_then(|f| std::str::from_utf8(self.msg.value(f)).ok())
    }

    pub fn fields(&self) -> impl Iterator<Item = (Tag, &'a [u8])> + 'a {
        let msg = self.msg;
        self.fields.iter().map(move |f| (f.tag, msg.value(f)))
    }
}

impl fmt::Debug for Group<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut l = f.debug_list();
        for (t, v) in self.fields() {
            l.entry(&format_args!("{t}={}", String::from_utf8_lossy(v)));
        }
        l.finish()
    }
}

/// Builds a [`Message`] from `tag=value|...` text with `|` as SOH. For tests and fixtures:
/// BodyLength and CheckSum are recomputed, so captured logs can be replayed as is.
pub fn message_from_pipes(s: &str) -> Message {
    let mut fields: Vec<(Tag, Vec<u8>)> = Vec::new();
    for part in s.split('|').filter(|p| !p.is_empty()) {
        let (t, v) = part.split_once('=').expect("tag=value");
        let tag: Tag = t.parse().expect("numeric tag");
        if matches!(tag, tags::BODY_LENGTH | tags::CHECK_SUM) {
            continue;
        }
        fields.push((tag, v.as_bytes().to_vec()));
    }
    let begin = fields.iter().position(|(t, _)| *t == tags::BEGIN_STRING).map(|i| fields.remove(i));
    let begin = begin.map(|(_, v)| String::from_utf8(v).unwrap()).unwrap_or_else(|| "FIX.4.4".into());
    let mut body = Vec::new();
    for (t, v) in &fields {
        body.extend_from_slice(t.to_string().as_bytes());
        body.push(b'=');
        body.extend_from_slice(v);
        body.push(SOH);
    }
    let mut wire = format!("8={begin}\x019={}\x01", body.len()).into_bytes();
    wire.extend_from_slice(&body);
    let cs = crate::checksum(&wire);
    wire.extend_from_slice(format!("10={cs:03}\x01").as_bytes());
    let mut d = crate::Decoder::new(crate::DecodeOptions::default());
    d.feed(&wire);
    d.next_message().expect("valid fixture").expect("complete fixture")
}
