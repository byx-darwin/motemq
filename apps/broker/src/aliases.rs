//! Topic aliases are directional and scoped to one network connection.
//! Router, ACL and storage only ever see the full topic.
use mqtt_protocol::{PROTOCOL_ERROR, PublishProperties, TOPIC_ALIAS_INVALID, TOPIC_ALIAS_MAXIMUM};
use std::collections::VecDeque;

pub struct Inbound {
    maximum: u16,
    slots: Vec<Option<String>>,
}

impl Inbound {
    pub fn new(maximum: u16) -> Self {
        Self {
            maximum,
            slots: Vec::new(),
        }
    }

    pub fn resolve(&mut self, topic: String, alias: Option<u16>) -> Result<String, u8> {
        let Some(alias) = alias else {
            return Ok(topic);
        };
        if alias == 0 || alias > self.maximum {
            return Err(TOPIC_ALIAS_INVALID);
        }
        let index = usize::from(alias - 1);
        if topic.is_empty() {
            return self
                .slots
                .get(index)
                .cloned()
                .flatten()
                .ok_or(PROTOCOL_ERROR);
        }
        if index >= self.slots.len() {
            self.slots.resize(index + 1, None);
        }
        // A valid rebind replaces the old name even if this particular
        // publication is denied. The router checks each resolved topic.
        self.slots[index] = Some(topic.clone());
        Ok(topic)
    }
}

pub struct Outbound {
    maximum: u16,
    // Least recently used first. Keep alias numbers stable when moving entries.
    entries: VecDeque<(u16, String)>,
}

impl Outbound {
    pub fn new(requested: u16) -> Self {
        Self {
            maximum: requested.min(TOPIC_ALIAS_MAXIMUM),
            entries: VecDeque::new(),
        }
    }

    /// Only the wire representation changes. A skipped or denied delivery must
    /// never introduce a binding the client hasn't received.
    pub fn plan<'a>(
        &self,
        topic: &'a str,
        payload: &[u8],
        with_id: bool,
        plain: PublishProperties<'a>,
        limit: usize,
    ) -> (&'a str, PublishProperties<'a>) {
        if self.maximum == 0 || topic.len() <= 3 {
            return (topic, plain);
        }
        if let Some((alias, _)) = self.entries.iter().find(|(_, name)| name == topic) {
            return (
                "",
                PublishProperties {
                    topic_alias: Some(*alias),
                    ..plain
                },
            );
        }
        let alias = if self.entries.len() < usize::from(self.maximum) {
            self.entries.len() as u16 + 1
        } else {
            self.entries[0].0
        };
        let binding = PublishProperties {
            topic_alias: Some(alias),
            ..plain
        };
        if binding.packet_size(topic, payload, with_id) <= limit {
            (topic, binding)
        } else {
            (topic, plain)
        }
    }

    pub fn sent(&mut self, topic: &str, alias: Option<u16>) {
        let Some(alias) = alias else { return };
        let mut name = self
            .entries
            .iter()
            .position(|(id, _)| *id == alias)
            .and_then(|i| self.entries.remove(i))
            .map(|(_, name)| name)
            .unwrap_or_default();
        if name != topic {
            topic.clone_into(&mut name);
        }
        self.entries.push_back((alias, name));
    }
}
