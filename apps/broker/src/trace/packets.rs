use super::{Hub, TraceEvent};
use std::collections::HashMap;

/// Direction is relative to the broker. IDs in the two directions are independent.
pub struct Session<'a> {
    hub: &'a Hub,
    pub client: String,
    topics: HashMap<(bool, u16), String>,
}

impl<'a> Session<'a> {
    pub fn new(hub: &'a Hub) -> Self {
        Self {
            hub,
            client: String::new(),
            topics: HashMap::new(),
        }
    }

    pub fn enabled(&self) -> bool {
        self.hub.enabled()
    }

    fn packet(
        &self,
        inbound: bool,
        op: &str,
        topic: &str,
        id: Option<u16>,
        qos: Option<u8>,
        reason: Option<u8>,
    ) {
        let filter = matches!(op, "SUBSCRIBE" | "SUBACK" | "UNSUBSCRIBE" | "UNSUBACK");
        self.hub.record(&self.client, topic, filter, || TraceEvent {
            category: "protocol".into(),
            operation: op.into(),
            direction: if inbound { "in" } else { "out" }.into(),
            packet_id: id.map(u32::from),
            qos: qos.map(u32::from),
            reason: reason.map(u32::from),
            ..Default::default()
        });
    }

    pub fn denied(&self, op: &str, topic: &str, id: Option<u16>, reason: u8) {
        self.hub.record(
            &self.client,
            topic,
            matches!(op, "SUBSCRIBE" | "UNSUBSCRIBE"),
            || TraceEvent {
                category: "authorization".into(),
                operation: op.into(),
                packet_id: id.map(u32::from),
                reason: Some(reason.into()),
                result: "denied".into(),
                ..Default::default()
            },
        );
    }

    pub fn control(&self, inbound: bool, op: &str, reason: Option<u8>) {
        self.packet(inbound, op, "", None, None, reason);
    }

    pub fn subscriptions<'b>(
        &self,
        op: &str,
        id: u16,
        filters: impl Iterator<Item = (&'b String, Option<u8>)>,
    ) -> Vec<String> {
        if !self.enabled() {
            return Vec::new();
        }
        filters
            .map(|(topic, qos)| {
                self.packet(true, op, topic, Some(id), qos, None);
                topic.clone()
            })
            .collect()
    }

    pub fn suback(
        &self,
        version: mqtt_protocol::Version,
        op: &str,
        id: u16,
        filters: &[String],
        reasons: &[u8],
    ) {
        for (topic, reason) in filters.iter().zip(reasons) {
            if *reason == mqtt_protocol::NOT_AUTHORIZED {
                self.denied(
                    if op == "SUBACK" {
                        "SUBSCRIBE"
                    } else {
                        "UNSUBSCRIBE"
                    },
                    topic,
                    Some(id),
                    *reason,
                );
            }
            self.packet(
                false,
                op,
                topic,
                Some(id),
                None,
                version.suback_reason(*reason, op == "UNSUBACK"),
            );
        }
    }

    pub fn publish(&mut self, inbound: bool, topic: &str, id: Option<u16>, qos: u8) {
        if !self.enabled() {
            self.topics.clear();
            return;
        }
        self.packet(inbound, "PUBLISH", topic, id, Some(qos), None);
        if !inbound && let Some(id) = id {
            self.topics.insert((false, id), topic.to_owned());
        }
    }

    pub fn confirmed(&mut self, topic: String, id: u16, qos: u8, reason: u8) {
        self.packet(
            false,
            if qos == 2 { "PUBREC" } else { "PUBACK" },
            &topic,
            Some(id),
            None,
            Some(reason),
        );
        if qos == 2 && reason == 0 {
            self.topics.insert((true, id), topic);
        }
    }

    pub fn ack(&mut self, inbound: bool, op: &str, id: u16, reason: u8) {
        let key = (if op == "PUBREL" { inbound } else { !inbound }, id);
        let topic = self.topics.get(&key).map_or("", String::as_str);
        self.packet(inbound, op, topic, Some(id), None, Some(reason));
        if matches!(op, "PUBACK" | "PUBCOMP") || (op == "PUBREC" && reason >= 0x80) {
            self.topics.remove(&key);
        }
    }
}
