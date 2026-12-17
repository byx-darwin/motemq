//! Bounded MQTT 3.1.1 and 5.0 codec. Unsupported features fail closed.
use std::io::{self, ErrorKind};
use tokio::io::{AsyncRead, AsyncReadExt};

pub const MAX_PACKET: usize = 65_536;
pub const MALFORMED: u8 = 0x81;
pub const PROTOCOL_ERROR: u8 = 0x82;
pub const NOT_AUTHORIZED: u8 = 0x87;
pub const ADMINISTRATIVE_ACTION: u8 = 0x98;
pub const SERVER_SHUTTING_DOWN: u8 = 0x8b;
pub const IDENTIFIER_IN_USE: u8 = 0x91;
pub const IDENTIFIER_NOT_FOUND: u8 = 0x92;
pub const RECEIVE_EXCEEDED: u8 = 0x93;
pub const RECEIVE_MAXIMUM: u16 = 32;
pub const SUBSCRIPTION_IDENTIFIERS_AVAILABLE: bool = true;
pub const TOPIC_ALIAS_MAXIMUM: u16 = 32;
pub const TOPIC_ALIAS_INVALID: u8 = 0x94;
pub const MESSAGE_RATE_TOO_HIGH: u8 = 0x96;
pub const QUOTA_EXCEEDED: u8 = 0x97;
pub const CONNECTION_RATE_EXCEEDED: u8 = 0x9f;
pub const PAYLOAD_FORMAT_INVALID: u8 = 0x99;
type Parsed<T> = Result<T, u8>;

/// A concrete topic for publication, a Will or a Response Topic.
pub fn valid_topic_name(topic: &str) -> bool {
    !topic.is_empty() && topic.len() <= 512 && !topic.contains(['#', '+', '\0'])
}

pub struct Will {
    pub forwarded_properties: Vec<u8>,
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub retain: bool,
    pub delay: u32,
    pub expiry: Option<u32>,
}

pub const CONTINUE_AUTH: u8 = 0x18;
pub const REAUTHENTICATE: u8 = 0x19;
pub const BAD_AUTH_METHOD: u8 = 0x8c;

pub struct Authentication {
    pub method: String,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    V311,
    V5,
}

impl Version {
    pub fn connack_reason(self, reason: u8) -> u8 {
        if self == Self::V5 {
            return reason;
        }
        match reason {
            0 => 0,
            0x84 => 1,
            0x85 => 2,
            0x86 => 4,
            NOT_AUTHORIZED | 0x8a => 5,
            _ => 3,
        }
    }

    pub fn suback_reason(self, reason: u8, unsubscribe: bool) -> Option<u8> {
        match self {
            Self::V5 => Some(reason),
            Self::V311 if unsubscribe => None,
            Self::V311 if reason <= 2 => Some(reason),
            Self::V311 => Some(0x80),
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::V311 => "3.1.1",
            Self::V5 => "5.0",
        }
    }
}

pub struct Connect {
    pub will: Option<Will>,
    pub id: String,
    pub username: Option<String>,
    pub auth: Option<Authentication>,
    pub password: Vec<u8>,
    pub keep_alive: u16,
    pub clean: bool,
    pub expiry: u32,
    pub receive_max: u16,
    pub max_packet: u32,
    pub topic_alias_maximum: u16,
}

#[derive(Default)]
pub struct IncomingProperties {
    pub forwarded_properties: Vec<u8>,
    pub expiry: Option<u32>,
    pub topic_alias: Option<u16>,
}

pub enum Packet {
    Auth(u8, Authentication),
    Subscribe {
        id: u16,
        identifier: Option<u32>,
        filters: Vec<(String, u8)>,
    },
    Unsubscribe(u16, Vec<String>),
    Publish {
        qos: u8,
        topic: String,
        id: Option<u16>,
        payload: Vec<u8>,
        properties: IncomingProperties,
        retain: bool,
    },
    PubAck(u16, u8),
    PubRec(u16, u8),
    PubRel(u16, u8),
    PubComp(u16, u8),
    Ping,
    Disconnect {
        reason: u8,
        expiry: Option<u32>,
    },
}

pub struct Frame(u8, Vec<u8>);

/// Peek at a complete, non-retained QoS 1 PUBLISH without consuming a
/// fragment or skipping a protocol error. Use the ordinary packet parser.
pub fn buffered_publish(bytes: &[u8], version: Version) -> Option<(Packet, usize)> {
    let [0x32, rest @ ..] = bytes else {
        return None;
    };
    let mut cursor = Cursor(rest);
    let length = cursor.variable().ok()? as usize;
    let body = cursor.take(length).ok()?;
    let used = bytes.len() - cursor.0.len();
    if used > MAX_PACKET {
        return None;
    }
    Some((Frame(0x32, body.to_vec()).packet(version).ok()?, used))
}

/// Only the complete, four-byte success form shared by MQTT 3.1.1 and 5.
/// All other packets, including malformed ACKs, stay with the normal decoder.
pub fn compact_puback(bytes: &[u8]) -> Option<u16> {
    let [0x40, 2, hi, lo, ..] = bytes else {
        return None;
    };
    let id = u16::from_be_bytes([*hi, *lo]);
    (id != 0).then_some(id)
}

/// Keep the future alive until it completes. Cancelling after a partial read loses framing.
pub async fn read(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Frame> {
    let kind = reader.read_u8().await?;
    let mut length = 0;
    for i in 0..4 {
        let byte = reader.read_u8().await?;
        length |= usize::from(byte & 127) << (7 * i);
        if length + i + 2 > MAX_PACKET || (i > 0 && byte == 0) {
            return Err(ErrorKind::InvalidData.into());
        }
        if byte < 128 {
            let mut body = vec![0; length];
            reader.read_exact(&mut body).await?;
            return Ok(Frame(kind, body));
        }
    }
    Err(ErrorKind::InvalidData.into())
}

#[derive(Default)]
struct ForwardedFields {
    payload_format: Option<u8>,
    content_type: bool,
    response_topic: bool,
    correlation_data: bool,
}

impl ForwardedFields {
    fn validate_payload(&self, payload: &[u8]) -> Parsed<()> {
        // Character Data may contain NUL. MQTT's stricter UTF-8 String rules
        // apply to the Content Type, not to the application payload.
        if self.payload_format == Some(1) && std::str::from_utf8(payload).is_err() {
            return Err(PAYLOAD_FORMAT_INVALID);
        }
        Ok(())
    }
}

struct Cursor<'a>(&'a [u8]);
impl<'a> Cursor<'a> {
    fn take(&mut self, len: usize) -> Parsed<&'a [u8]> {
        let (value, rest) = self.0.split_at_checked(len).ok_or(MALFORMED)?;
        self.0 = rest;
        Ok(value)
    }
    fn byte(&mut self) -> Parsed<u8> {
        Ok(self.take(1)?[0])
    }
    fn short(&mut self) -> Parsed<u16> {
        Ok(u16::from_be_bytes(
            self.take(2)?.try_into().map_err(|_| MALFORMED)?,
        ))
    }
    fn id(&mut self) -> Parsed<u16> {
        match self.short()? {
            0 => Err(PROTOCOL_ERROR),
            n => Ok(n),
        }
    }
    fn long(&mut self) -> Parsed<u32> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().map_err(|_| MALFORMED)?,
        ))
    }
    fn binary(&mut self) -> Parsed<&'a [u8]> {
        let len = self.short()?;
        self.take(len.into())
    }
    fn utf8(&mut self) -> Parsed<&'a str> {
        let text = std::str::from_utf8(self.binary()?).map_err(|_| MALFORMED)?;
        if text.contains('\0') {
            return Err(MALFORMED);
        }
        Ok(text)
    }
    fn string(&mut self) -> Parsed<String> {
        self.utf8().map(str::to_owned)
    }

    fn user_pair(&mut self) -> Parsed<()> {
        self.utf8()?;
        self.utf8()?;
        Ok(())
    }

    // Preserve the exact encoded value. Correlation Data is opaque, and
    // an empty binary field is distinct from a missing field.
    fn forwarded_value(&mut self, key: u32, seen: &mut ForwardedFields) -> Parsed<&'a [u8]> {
        let start = self.0;
        match key {
            0x01 if seen.payload_format.is_none() => {
                let format = self.byte()?;
                if format > 1 {
                    return Err(PROTOCOL_ERROR);
                }
                seen.payload_format = Some(format);
            }
            0x03 if !seen.content_type => {
                self.utf8()?;
                seen.content_type = true;
            }
            0x08 if !seen.response_topic => {
                if !valid_topic_name(self.utf8()?) {
                    return Err(0x90);
                }
                seen.response_topic = true;
            }
            0x09 if !seen.correlation_data => {
                self.binary()?;
                seen.correlation_data = true;
            }
            0x01 | 0x03 | 0x08 | 0x09 => return Err(PROTOCOL_ERROR),
            0x26 => self.user_pair()?,
            _ => return Err(MALFORMED),
        }
        Ok(&start[..start.len() - self.0.len()])
    }

    fn collect_forwarded(
        &mut self,
        key: u32,
        seen: &mut ForwardedFields,
        out: &mut Vec<u8>,
    ) -> Parsed<()> {
        let value = self.forwarded_value(key, seen)?;
        out.push(key as u8);
        out.extend_from_slice(value);
        Ok(())
    }

    // Validate control-packet metadata without retaining or forwarding it.
    fn next_control_property(&mut self) -> Parsed<Option<u8>> {
        while !self.0.is_empty() {
            let key = u8::try_from(self.variable()?).map_err(|_| MALFORMED)?;
            // Assigned Client Identifier and Server Keep Alive are CONNACK-only.
            if matches!(key, 0x12 | 0x13) {
                return Err(MALFORMED);
            }
            if key != 0x26 {
                return Ok(Some(key));
            }
            self.user_pair()?;
        }
        Ok(None)
    }

    fn auth(&mut self) -> Parsed<Packet> {
        // An empty AUTH implies Success, which clients cannot send.
        if self.0.is_empty() {
            return Err(PROTOCOL_ERROR);
        }
        let reason = self.byte()?;
        if !matches!(reason, CONTINUE_AUTH | REAUTHENTICATE) {
            return Err(PROTOCOL_ERROR);
        }
        let mut props = self.properties()?;
        let (mut method, mut data) = (None, None);
        let mut reason_string = false;
        while let Some(key) = props.next_control_property()? {
            match key {
                0x15 if method.is_none() => method = Some(props.string()?),
                0x16 if data.is_none() => data = Some(props.binary()?.to_vec()),
                0x1f if !reason_string => {
                    props.utf8()?;
                    reason_string = true;
                }
                0x15 | 0x16 | 0x1f => return Err(PROTOCOL_ERROR),
                _ => return Err(MALFORMED),
            }
        }
        Ok(Packet::Auth(
            reason,
            Authentication {
                method: method.ok_or(PROTOCOL_ERROR)?,
                data: data.unwrap_or_default(),
            },
        ))
    }

    fn disconnect_expiry(&mut self) -> Parsed<Option<u32>> {
        let mut props = self.properties()?;
        let mut expiry = None;
        while let Some(key) = props.next_control_property()? {
            match key {
                0x11 if expiry.is_none() => expiry = Some(props.long()?),
                0x11 => return Err(PROTOCOL_ERROR),
                0x01 | 0x03 | 0x08 | 0x09 | 0x0b | 0x15 | 0x16 => return Err(MALFORMED),
                _ => return Err(0x83),
            }
        }
        Ok(expiry)
    }

    // MQTT variable byte integers use at most four bytes and the shortest encoding.
    fn variable(&mut self) -> Parsed<u32> {
        let mut result = 0;
        for shift in [0, 7, 14, 21] {
            let byte = self.byte()?;
            if shift != 0 && byte == 0 {
                return Err(MALFORMED);
            }
            result |= u32::from(byte & 127) << shift;
            if byte < 128 {
                return Ok(result);
            }
        }
        Err(MALFORMED)
    }

    fn properties(&mut self) -> Parsed<Cursor<'a>> {
        let length = self.variable()? as usize;
        Ok(Cursor(self.take(length)?))
    }

    fn subscription_identifier(&mut self) -> Parsed<Option<u32>> {
        let mut props = self.properties()?;
        let mut identifier = None;
        while let Some(key) = props.next_control_property()? {
            if key != 0x0b {
                return Err(MALFORMED);
            }
            let value = props.variable()?;
            if identifier.is_some() || value == 0 {
                return Err(PROTOCOL_ERROR);
            }
            identifier = Some(value);
        }
        Ok(identifier)
    }

    fn publish_properties(&mut self) -> Parsed<IncomingProperties> {
        let mut props = self.properties()?;
        let mut result = IncomingProperties::default();
        let mut seen = ForwardedFields::default();
        while !props.0.is_empty() {
            match props.variable()? {
                key @ (0x01 | 0x03 | 0x08 | 0x09 | 0x26) => {
                    props.collect_forwarded(key, &mut seen, &mut result.forwarded_properties)?;
                }
                0x02 if result.expiry.is_none() => result.expiry = Some(props.long()?),
                0x23 if result.topic_alias.is_none() => result.topic_alias = Some(props.short()?),
                // Subscription identifiers are only allowed in server PUBLISH.
                0x0b => {
                    props.variable()?;
                    return Err(PROTOCOL_ERROR);
                }
                0x12 | 0x13 | 0x15 | 0x16 => return Err(MALFORMED),
                0x02 | 0x23 => return Err(PROTOCOL_ERROR),
                _ => return Err(0x83),
            }
        }
        Ok(result)
    }

    fn versioned_properties(&mut self, version: Version) -> Parsed<Cursor<'a>> {
        match version {
            Version::V311 => Ok(Cursor(&[])),
            Version::V5 => self.properties(),
        }
    }

    fn will(&mut self, flags: u8, version: Version) -> Parsed<Will> {
        let mut props = self.versioned_properties(version)?;
        let mut forwarded_properties = Vec::new();
        let mut seen = ForwardedFields::default();
        let (mut delay, mut expiry) = (None, None);
        while !props.0.is_empty() {
            match props.variable()? {
                key @ (0x01 | 0x03 | 0x08 | 0x09 | 0x26) => {
                    props.collect_forwarded(key, &mut seen, &mut forwarded_properties)?;
                }
                0x18 if delay.is_none() => delay = Some(props.long()?),
                0x02 if expiry.is_none() => expiry = Some(props.long()?),
                0x18 | 0x02 => return Err(PROTOCOL_ERROR),
                0x0b | 0x12 | 0x13 | 0x15 | 0x16 => return Err(MALFORMED),
                _ => return Err(0x83),
            }
        }
        let topic = self.string()?;
        if !valid_topic_name(&topic) {
            return Err(0x90);
        }
        let payload = self.binary()?;
        seen.validate_payload(payload)?;
        Ok(Will {
            forwarded_properties,
            topic,
            payload: payload.to_vec(),
            qos: (flags >> 3) & 3,
            retain: flags & 0x20 != 0,
            delay: delay.unwrap_or(0),
            expiry,
        })
    }
    fn control_metadata(&mut self) -> Parsed<()> {
        match self.properties()?.next_control_property()? {
            None => Ok(()),
            Some(0x01 | 0x03 | 0x08 | 0x09 | 0x0b | 0x15 | 0x16) => Err(MALFORMED),
            _ => Err(0x83),
        }
    }
    fn finish(self) -> Parsed<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(MALFORMED)
        }
    }
}

/// Recovery accepts only forwardable fields. Connection-local properties
/// such as Topic Alias must never enter the persisted message prefix.
pub fn validate_forwarded_body(bytes: &[u8], payload: &[u8]) -> Parsed<()> {
    if bytes.len().saturating_add(payload.len()) > MAX_PACKET {
        return Err(MALFORMED);
    }
    let mut props = Cursor(bytes);
    let mut seen = ForwardedFields::default();
    while !props.0.is_empty() {
        let key = props.variable()?;
        props.forwarded_value(key, &mut seen)?;
    }
    seen.validate_payload(payload)
}

pub fn valid_forwarded_properties(bytes: &[u8]) -> bool {
    validate_forwarded_body(bytes, &[]).is_ok()
}

#[derive(Debug, PartialEq, Eq)]
pub enum ForwardedFormat {
    UserProperties,
    RequestResponse,
    PayloadFormat,
}

/// Find the minimum reader version for a validated, nonempty prefix.
/// A request field can precede a newer property. Skip its length-delimited
/// value so opaque correlation bytes never look like property identifiers.
pub fn forwarded_format(bytes: &[u8]) -> ForwardedFormat {
    let mut props = Cursor(bytes);
    let mut format = ForwardedFormat::UserProperties;
    loop {
        match props.next_control_property() {
            Ok(None) => return format,
            Ok(Some(0x08 | 0x09)) if props.binary().is_ok() => {
                format = ForwardedFormat::RequestResponse;
            }
            // Only 0x01 and 0x03 remain. Never mark an unknown prefix as legacy.
            _ => return ForwardedFormat::PayloadFormat,
        }
    }
}

impl Frame {
    pub fn encoded_len(&self) -> usize {
        1 + variable_size(self.1.len()) + self.1.len()
    }

    /// Keep the wire version even when the body fails validation. Before
    /// level negotiation only a legacy unsupported-level refusal is possible.
    pub fn connect(self) -> (Version, Parsed<Connect>) {
        let mut c = Cursor(&self.1);
        if self.0 != 0x10 || c.binary() != Ok(b"MQTT".as_slice()) {
            return (Version::V311, Err(MALFORMED));
        }
        let version = match c.byte() {
            Ok(4) => Version::V311,
            Ok(5) => Version::V5,
            Ok(_) => return (Version::V311, Err(0x84)),
            Err(reason) => return (Version::V311, Err(reason)),
        };
        (version, Self::connect_fields(c, version))
    }

    fn connect_fields(mut c: Cursor<'_>, version: Version) -> Parsed<Connect> {
        let flags = c.byte()?;
        if flags & 1 != 0 || (version == Version::V311 && flags & 0xc0 == 0x40) {
            return Err(MALFORMED);
        }
        let has_will = flags & 4 != 0;
        if (!has_will && flags & 0x38 != 0) || flags & 0x18 == 0x18 {
            return Err(MALFORMED);
        }
        let keep_alive = c.short()?;
        let mut props = c.versioned_properties(version)?;
        let mut seen = [false; 256];
        let clean = flags & 2 != 0;
        let mut expiry = if version == Version::V311 && !clean {
            u32::MAX
        } else {
            0
        };
        let mut receive_max = u16::MAX;
        let mut max_packet = u32::MAX;
        let mut topic_alias_maximum = 0;
        let (mut method, mut data) = (None, None);
        while let Some(key) = props.next_control_property()? {
            if std::mem::replace(&mut seen[usize::from(key)], true) {
                return Err(PROTOCOL_ERROR);
            }
            match key {
                0x11 => expiry = props.long()?,
                0x15 => method = Some(props.string()?),
                0x16 => data = Some(props.binary()?.to_vec()),
                0x21 => receive_max = props.id()?,
                0x27 => {
                    max_packet = props.long()?;
                    if max_packet == 0 {
                        return Err(PROTOCOL_ERROR);
                    }
                }
                0x22 => topic_alias_maximum = props.short()?,
                0x01 | 0x03 | 0x08 | 0x09 | 0x0b => return Err(MALFORMED),
                // Response Information is optional. Clients choose their own reply topics.
                0x17 | 0x19 => {
                    if props.byte()? > 1 {
                        return Err(PROTOCOL_ERROR);
                    }
                }
                _ => return Err(0x83),
            }
        }
        let id = c.string()?;
        if id.len() > 128 || (version == Version::V311 && !clean && id.is_empty()) {
            return Err(0x85);
        }
        let will = has_will.then(|| c.will(flags, version)).transpose()?;
        let auth = match method {
            Some(method) if flags & 0x40 == 0 => Some(Authentication {
                method,
                data: data.unwrap_or_default(),
            }),
            Some(_) => return Err(PROTOCOL_ERROR),
            None if data.is_some() => return Err(PROTOCOL_ERROR),
            None if flags & 0xc0 != 0xc0 => return Err(0x86),
            None => None,
        };
        let username = (flags & 0x80 != 0).then(|| c.string()).transpose()?;
        let password = if flags & 0x40 != 0 {
            c.binary()?.to_vec()
        } else {
            Vec::new()
        };
        c.finish()?;
        Ok(Connect {
            will,
            id,
            username,
            auth,
            password,
            keep_alive,
            clean,
            expiry,
            receive_max,
            max_packet,
            topic_alias_maximum,
        })
    }

    pub fn packet(self, version: Version) -> Parsed<Packet> {
        let mut c = Cursor(&self.1);
        let legacy = version == Version::V311;
        if legacy
            && match self.0 {
                0xf0 => true,
                0xe0 => !c.0.is_empty(),
                0x40 | 0x50 | 0x62 | 0x70 => c.0.len() != 2,
                _ => false,
            }
        {
            return Err(MALFORMED);
        }
        let packet = match self.0 {
            0xf0 => c.auth()?,
            0xf1..=0xff => return Err(MALFORMED),
            0xc0 => Packet::Ping,
            0xe0 => {
                let reason = if c.0.is_empty() { 0 } else { c.byte()? };
                if !matches!(reason, 0 | 4 | 0x80..=0x83 | 0x90 | 0x93..=0x99) {
                    return Err(PROTOCOL_ERROR);
                }
                let expiry = if c.0.is_empty() {
                    None
                } else {
                    c.disconnect_expiry()?
                };
                Packet::Disconnect { reason, expiry }
            }
            0x82 | 0xa2 => {
                let id = c.id()?;
                let identifier = if legacy {
                    None
                } else if self.0 == 0x82 {
                    c.subscription_identifier()?
                } else {
                    c.control_metadata()?;
                    None
                };
                if c.0.is_empty() {
                    return Err(MALFORMED);
                }
                let mut subscriptions = Vec::new();
                let mut filters = Vec::new();
                while !c.0.is_empty() {
                    let filter = c.string()?;
                    if filter.is_empty() {
                        return Err(PROTOCOL_ERROR);
                    }
                    if self.0 == 0x82 {
                        let options = c.byte()?;
                        if (legacy && options > 2)
                            || options & 0xc0 != 0
                            || options & 3 == 3
                            || options & 0x30 == 0x30
                        {
                            return Err(MALFORMED);
                        }
                        // No Local is forbidden on shared subscriptions. Reject
                        // the whole packet before applying any preceding filters.
                        if options & 4 != 0 && filter.starts_with("$share/") {
                            return Err(PROTOCOL_ERROR);
                        }
                        subscriptions.push((filter, options));
                    } else {
                        filters.push(filter);
                    }
                }
                if self.0 == 0x82 {
                    Packet::Subscribe {
                        id,
                        identifier,
                        filters: subscriptions,
                    }
                } else {
                    Packet::Unsubscribe(id, filters)
                }
            }
            0x30..=0x3f => {
                let qos = (self.0 >> 1) & 3;
                if qos == 3 {
                    return Err(MALFORMED);
                }
                if qos == 0 && self.0 & 8 != 0 {
                    return Err(MALFORMED);
                }
                let topic = c.string()?;
                if !topic.is_empty() && !valid_topic_name(&topic) {
                    return Err(0x90);
                }
                let id = if qos > 0 { Some(c.id()?) } else { None };
                let properties = if legacy {
                    IncomingProperties::default()
                } else {
                    c.publish_properties()?
                };
                if topic.is_empty() && properties.topic_alias.is_none() {
                    return Err(PROTOCOL_ERROR);
                }
                return Ok(Packet::Publish {
                    qos,
                    retain: self.0 & 1 != 0,
                    properties,
                    topic,
                    id,
                    payload: c.0.to_vec(),
                });
            }
            0x40 | 0x50 | 0x62 | 0x70 => {
                let id = c.id()?;
                let reason = if c.0.is_empty() { 0 } else { c.byte()? };
                let packet = match self.0 {
                    0x40 | 0x50
                        if matches!(
                            reason,
                            0 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
                        ) =>
                    {
                        if self.0 == 0x40 {
                            Packet::PubAck(id, reason)
                        } else {
                            Packet::PubRec(id, reason)
                        }
                    }
                    0x62 if matches!(reason, 0 | IDENTIFIER_NOT_FOUND) => {
                        Packet::PubRel(id, reason)
                    }
                    0x70 if matches!(reason, 0 | IDENTIFIER_NOT_FOUND) => {
                        Packet::PubComp(id, reason)
                    }
                    _ => return Err(PROTOCOL_ERROR),
                };
                if !c.0.is_empty() {
                    c.control_metadata()?;
                }
                packet
            }
            _ => return Err(PROTOCOL_ERROR),
        };
        c.finish()?;
        Ok(packet)
    }
}

fn variable_size(n: usize) -> usize {
    match n {
        0..=127 => 1,
        128..=16_383 => 2,
        16_384..=2_097_151 => 3,
        _ => 4,
    }
}

fn put_variable(out: &mut Vec<u8>, mut n: usize) {
    while n >= 128 {
        out.push((n as u8 & 127) | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

fn encode(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(kind);
    put_variable(&mut out, body.len());
    out.extend_from_slice(body);
    out
}

pub fn connack(version: Version, reason: u8, present: bool) -> Vec<u8> {
    if version == Version::V311 {
        let code = version.connack_reason(reason);
        return encode(0x20, &[u8::from(present && code == 0), code]);
    }
    if reason != 0 {
        return encode(0x20, &[0, reason, 0]);
    }
    accepted_connack(present, usize::MAX, None, None, None).0
}

impl Authentication {
    fn append_to(&self, props: &mut Vec<u8>) {
        for (key, value) in [(0x15, self.method.as_bytes()), (0x16, self.data.as_slice())] {
            props.push(key);
            props.extend_from_slice(&(value.len() as u16).to_be_bytes());
            props.extend_from_slice(value);
        }
    }

    pub fn packet(&self, reason: u8) -> Vec<u8> {
        let mut body = vec![reason];
        put_variable(&mut body, 6 + self.method.len() + self.data.len());
        self.append_to(&mut body);
        encode(0xf0, &body)
    }
}

fn connack_properties(server_keep_alive: Option<u16>, auth: Option<&Authentication>) -> Vec<u8> {
    // Maximum QoS must be omitted to advertise QoS 2.
    let mut props = vec![0x21];
    props.extend_from_slice(&RECEIVE_MAXIMUM.to_be_bytes());
    props.extend([
        0x25,
        1,
        0x28,
        1,
        0x29,
        u8::from(SUBSCRIPTION_IDENTIFIERS_AVAILABLE),
        0x2a,
        1,
        0x27,
    ]);
    props.extend_from_slice(&(MAX_PACKET as u32).to_be_bytes());
    if let Some(seconds) = server_keep_alive {
        props.push(0x13);
        props.extend_from_slice(&seconds.to_be_bytes());
    }
    if let Some(auth) = auth {
        auth.append_to(&mut props);
    }
    props
}

fn connack_size(properties: usize) -> usize {
    let body = 2 + variable_size(properties) + properties;
    1 + variable_size(body) + body
}

/// Check the required reply before registering a session or arming a Will.
pub fn minimum_connack_size(
    assigned_len: Option<usize>,
    server_keep_alive: Option<u16>,
    auth: Option<&Authentication>,
) -> usize {
    connack_size(
        connack_properties(server_keep_alive, auth).len() + assigned_len.map_or(0, |n| 3 + n),
    )
}

pub fn accepted_connack(
    present: bool,
    max_packet: usize,
    assigned_id: Option<&str>,
    server_keep_alive: Option<u16>,
    auth: Option<&Authentication>,
) -> (Vec<u8>, u16) {
    let mut props = connack_properties(server_keep_alive, auth);
    if let Some(id) = assigned_id {
        props.push(0x12);
        props.extend_from_slice(&(id.len() as u16).to_be_bytes());
        props.extend_from_slice(id.as_bytes());
    }
    // Preserve the configured interval and any assigned ID before adding optional aliases.
    let alias_max = if connack_size(props.len() + 3) <= max_packet {
        props.push(0x22);
        props.extend_from_slice(&TOPIC_ALIAS_MAXIMUM.to_be_bytes());
        TOPIC_ALIAS_MAXIMUM
    } else {
        0
    };
    let mut body = vec![u8::from(present), 0];
    put_variable(&mut body, props.len());
    body.extend(props);
    (encode(0x20, &body), alias_max)
}

pub fn suback(version: Version, id: u16, reasons: &[u8], unsubscribe: bool) -> Vec<u8> {
    let mut body = id.to_be_bytes().to_vec();
    if version == Version::V5 {
        body.push(0);
    }
    body.extend(
        reasons
            .iter()
            .filter_map(|&code| version.suback_reason(code, unsubscribe)),
    );
    encode(if unsubscribe { 0xb0 } else { 0x90 }, &body)
}

pub fn success_puback(id: u16) -> [u8; 4] {
    let [hi, lo] = id.to_be_bytes();
    [0x40, 2, hi, lo]
}

pub fn puback(id: u16, reason: u8) -> Vec<u8> {
    if reason == 0 {
        return success_puback(id).to_vec();
    }
    acknowledgement(0x40, id, reason)
}

pub fn pubrec(id: u16, reason: u8) -> Vec<u8> {
    acknowledgement(0x50, id, reason)
}

pub fn pubrel(id: u16, reason: u8) -> Vec<u8> {
    acknowledgement(0x62, id, reason)
}

pub fn pubcomp(id: u16, reason: u8) -> Vec<u8> {
    acknowledgement(0x70, id, reason)
}

fn acknowledgement(kind: u8, id: u16, reason: u8) -> Vec<u8> {
    let mut body = id.to_be_bytes().to_vec();
    if reason != 0 {
        body.extend([reason, 0]);
    }
    encode(kind, &body)
}

/// Server-side properties borrow the identifiers of this exact delivery.
#[derive(Default, Clone, Copy)]
pub struct PublishProperties<'a> {
    pub expiry: Option<u32>,
    pub topic_alias: Option<u16>,
    pub subscription_ids: &'a [u32],
    pub forwarded_properties: &'a [u8],
}

impl PublishProperties<'_> {
    fn encoded_len(self) -> usize {
        self.forwarded_properties.len()
            + 5 * usize::from(self.expiry.is_some())
            + 3 * usize::from(self.topic_alias.is_some())
            + self
                .subscription_ids
                .iter()
                .map(|&id| 1 + variable_size(id as usize))
                .sum::<usize>()
    }

    // Both Property Length and Remaining Length can grow at their boundaries.
    pub fn packet_size(self, topic: &str, payload: &[u8], with_id: bool) -> usize {
        let props = self.encoded_len();
        let body = 2
            + topic.len()
            + 2 * usize::from(with_id)
            + variable_size(props)
            + props
            + payload.len();
        1 + variable_size(body) + body
    }
}

pub fn publish(
    topic: &str,
    payload: &[u8],
    id: Option<u16>,
    qos2: bool,
    dup: bool,
    retain: bool,
    // None means MQTT 3.1.1, which omits even the property length byte.
    properties: Option<PublishProperties<'_>>,
) -> io::Result<Vec<u8>> {
    let alias = properties.and_then(|p| p.topic_alias);
    if alias == Some(0) || (topic.is_empty() && alias.is_none()) {
        return Err(ErrorKind::InvalidInput.into());
    }
    let len = u16::try_from(topic.len()).map_err(|_| ErrorKind::InvalidInput)?;
    let mut body = len.to_be_bytes().to_vec();
    body.extend_from_slice(topic.as_bytes());
    if let Some(id) = id {
        body.extend(id.to_be_bytes());
    }
    if let Some(properties) = properties {
        put_variable(&mut body, properties.encoded_len());
        if let Some(seconds) = properties.expiry {
            body.push(0x02);
            body.extend(seconds.to_be_bytes());
        }
        if let Some(alias) = properties.topic_alias {
            body.push(0x23);
            body.extend(alias.to_be_bytes());
        }
        for &identifier in properties.subscription_ids {
            if !(1..=268_435_455).contains(&identifier) {
                return Err(ErrorKind::InvalidInput.into());
            }
            body.push(0x0b);
            put_variable(&mut body, identifier as usize);
        }
        body.extend_from_slice(properties.forwarded_properties);
    }
    body.extend_from_slice(payload);
    let kind = match (id, qos2) {
        (Some(_), true) => 0x34,
        (Some(_), false) => 0x32,
        (None, false) if !dup => 0x30,
        _ => return Err(ErrorKind::InvalidInput.into()),
    } | (u8::from(dup) << 3);
    Ok(encode(kind | u8::from(retain), &body))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restored_properties_preserve_format_and_reject_corrupt_prefixes() {
        // The user's value can itself contain bytes 0x08 and 0x09.
        let pair = b"\x26\0\x01k\0\x02\x08\x09";
        assert!(valid_forwarded_properties(pair));
        assert_eq!(forwarded_format(pair), ForwardedFormat::UserProperties);
        for field in [b"\x08\0\x01r".as_slice(), b"\x09\0\0", b"\x09\0\x02\xff\0"] {
            let valid = [pair.as_slice(), field, pair].concat();
            assert!(valid_forwarded_properties(&valid));
            assert_eq!(forwarded_format(&valid), ForwardedFormat::RequestResponse);
            assert!(!valid_forwarded_properties(&[&valid[..], field].concat()));
            assert!(!valid_forwarded_properties(&field[..field.len() - 1]));
        }
        for invalid in [
            b"\x08\0\x01+".as_slice(), // wildcard
            b"\x08\0\0",               // empty topic
            b"\x09\0\x02x",            // truncated binary
            b"\x23\0\x01",             // connection-local alias
            b"\x0b\x01",               // recipient-specific subscription identifier
        ] {
            assert!(!valid_forwarded_properties(invalid));
        }
    }

    #[test]
    fn recovered_payload_must_match_its_own_properties() {
        let request = b"\x09\0\x04\x01\x01\x03\0";
        assert_eq!(forwarded_format(request), ForwardedFormat::RequestResponse);
        let text = [request.as_slice(), b"\x01\x01"].concat();
        let media = [request.as_slice(), b"\x03\0\0"].concat();
        assert_eq!(forwarded_format(&text), ForwardedFormat::PayloadFormat);
        assert_eq!(forwarded_format(&media), ForwardedFormat::PayloadFormat);
        assert_eq!(validate_forwarded_body(&media, b"\xff"), Ok(()));
        assert_eq!(validate_forwarded_body(&text, b"\0"), Ok(()));
        assert_eq!(
            validate_forwarded_body(&text, b"\xff"),
            Err(PAYLOAD_FORMAT_INVALID)
        );
        assert_eq!(
            validate_forwarded_body(b"\x01\x02", b""),
            Err(PROTOCOL_ERROR)
        );
        assert_eq!(
            validate_forwarded_body(b"\x03\0\x01\0", b""),
            Err(MALFORMED)
        );
    }

    #[test]
    fn buffered_publish_leaves_fragments_controls_and_invalid_lengths_untouched() -> io::Result<()>
    {
        for version in [Version::V311, Version::V5] {
            let mut bytes = publish(
                "local/data",
                &[7; 240],
                Some(23),
                false,
                false,
                false,
                (version == Version::V5).then_some(PublishProperties::default()),
            )?;
            let length = bytes.len();
            for end in 0..length {
                assert!(buffered_publish(&bytes[..end], version).is_none());
            }
            bytes.extend_from_slice(&[0xc0, 0]);
            assert!(matches!(buffered_publish(&bytes, version),
                Some((Packet::Publish { id: Some(23), .. }, used)) if used == length));
            assert!(buffered_publish(&bytes[length..], version).is_none());
            for kind in [0x30, 0x33, 0x34, 0x3a] {
                bytes[0] = kind;
                assert!(buffered_publish(&bytes, version).is_none());
            }
            bytes[0] = 0x32;
            bytes[2] |= 0x80;
            bytes.insert(3, 0);
            assert!(buffered_publish(&bytes, version).is_none());
        }
        Ok(())
    }

    #[test]
    fn publish_size_matches_wire_header_boundaries() -> io::Result<()> {
        let pairs = [0x26, 0, 0, 0, 0].repeat(25);
        for len in (112..=125).chain(16368..=16381).chain([0, 64000]) {
            let payload = vec![0; len];
            for id in [None, Some(42)] {
                for expiry in [None, Some(60)] {
                    for (topic, topic_alias) in [("a", None), ("a", Some(1)), ("", Some(32))] {
                        for subscription_ids in [
                            &[][..],
                            &[127, 128, 16_384, 268_435_455],
                            &[1; 64],
                            &[268_435_455; 128],
                        ] {
                            for forwarded_properties in [&[][..], pairs.as_slice()] {
                                let props = PublishProperties {
                                    expiry,
                                    topic_alias,
                                    subscription_ids,
                                    forwarded_properties,
                                };
                                let bytes =
                                    publish(topic, &payload, id, false, false, false, Some(props))?;
                                assert_eq!(
                                    bytes.len(),
                                    props.packet_size(topic, &payload, id.is_some())
                                );
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn multi_byte_lengths_round_trip() -> io::Result<()> {
        for version in [Version::V311, Version::V5] {
            for size in [0, 123, 124, 125, 16383, 64000] {
                let bytes = publish(
                    "a",
                    &vec![42; size],
                    None,
                    false,
                    false,
                    false,
                    (version == Version::V5).then(PublishProperties::default),
                )?;
                let frame = read(&mut bytes.as_slice()).await?;
                assert_eq!(frame.encoded_len(), bytes.len());
                assert!(
                    matches!(frame.packet(version), Ok(Packet::Publish {payload,..}) if payload == vec![42;size])
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn invalid_or_oversized_lengths_fail_before_payload_allocation() {
        for bytes in [&[0x30, 0x80, 0][..], &[0x30, 0x80, 0x80, 4]] {
            assert!(
                matches!(read(&mut &bytes[..]).await, Err(e) if e.kind() == ErrorKind::InvalidData)
            );
        }
    }
}
