//! Both the live path and operator previews use this side-effect-free evaluator.
use super::{Publication, RuleDefinition};
use mqtt_protocol::{MAX_PACKET, PublishProperties};
use prost::bytes::{BufMut, Bytes};
use serde_json::Value;
use std::{cell::OnceCell, cmp::Ordering, collections::BTreeMap};

pub(super) struct Input<'a> {
    source: &'a Publication,
    json: OnceCell<Option<Value>>,
}

impl<'a> Input<'a> {
    pub fn new(source: &'a Publication) -> Self {
        Self {
            source,
            json: OnceCell::new(),
        }
    }

    fn parse(&self) -> Result<&Value, &'static str> {
        self.json
            .get_or_init(|| serde_json::from_slice(&self.source.payload).ok())
            .as_ref()
            .ok_or("invalid_json")
    }
}

fn lookup<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.').try_fold(value, |node, key| match node {
        Value::Array(list) => list.get(key.parse::<usize>().ok()?),
        Value::Object(map) => map.get(key),
        _ => None,
    })
}

fn compare(left: &Value, right: &Value) -> Option<Ordering> {
    let integer = |v: &Value| {
        v.as_i64()
            .map(i128::from)
            .or_else(|| v.as_u64().map(i128::from))
    };
    if let (Some(a), Some(b)) = (integer(left), integer(right)) {
        return Some(a.cmp(&b));
    }
    left.as_f64()?.partial_cmp(&right.as_f64()?)
}

impl RuleDefinition {
    fn matches(&self, value: &Value) -> bool {
        if self.op == "exists" {
            return true;
        }
        let Ok(rhs) = serde_json::from_str::<Value>(&self.operand) else {
            return false;
        };
        let order = compare(value, &rhs);
        let equal = order.map_or_else(|| value == &rhs, Ordering::is_eq);
        match self.op.as_str() {
            "eq" => equal,
            "ne" => !equal,
            "gt" => order.is_some_and(Ordering::is_gt),
            "gte" => order.is_some_and(Ordering::is_ge),
            "lt" => order.is_some_and(Ordering::is_lt),
            "lte" => order.is_some_and(Ordering::is_le),
            _ => false,
        }
    }

    pub(super) fn evaluate(&self, input: &Input<'_>) -> Result<Bytes, &'static str> {
        if !self.enabled {
            return Err("disabled");
        }
        let source = input.source;
        if !mqtt_auth::covers(&self.filter, &source.topic) {
            return Err("topic_miss");
        }
        if self.target == source.topic {
            return Err("same_topic");
        }
        if !self.op.is_empty()
            && !lookup(input.parse()?, &self.path).is_some_and(|v| self.matches(v))
        {
            return Err("condition_miss");
        }
        let payload = if self.fields.is_empty() {
            source.payload.clone()
        } else {
            let root = input.parse()?;
            let mut output = BTreeMap::new();
            for (alias, path) in &self.fields {
                output.insert(alias, lookup(root, path).ok_or("missing_field")?);
            }
            // Repeated paths can expand a small input many times. Stop
            // serializing once the result alone exceeds the packet budget.
            let mut encoded = Vec::new();
            let writer = (&mut encoded).limit(MAX_PACKET).writer();
            serde_json::to_writer(writer, &output).map_err(|_| "too_large")?;
            Bytes::from(encoded)
        };
        if self.webhook.is_some() {
            return Ok(payload);
        }
        let props = PublishProperties {
            expiry: source.expiry,
            ..Default::default()
        };
        if props.packet_size(&self.target, &payload, source.qos != 0) > MAX_PACKET {
            return Err("too_large");
        }
        Ok(payload)
    }
}
