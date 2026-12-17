//! Single-hop, node-local rules. Definitions and revisions survive a broker restart.
mod eval;
pub mod webhooks;
use super::{Publication, Router, new_version};
use anyhow::{Result, ensure};
use mqtt_auth::{Action, Policy};
use mqtt_storage::Batch;
use prost::Message;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use webhooks::{Job, WebhookTarget};

const MAX_RULES: usize = 16;
const MAX_FIELDS: usize = 16;

#[derive(Clone, PartialEq, Message)]
pub struct RuleDefinition {
    #[prost(bool, tag = "1")]
    pub enabled: bool,
    #[prost(string, tag = "2")]
    pub filter: String,
    #[prost(string, tag = "3")]
    pub target: String,
    #[prost(string, tag = "4")]
    pub path: String,
    #[prost(string, tag = "5")]
    pub op: String,
    #[prost(string, tag = "6")]
    pub operand: String,
    #[prost(btree_map = "string, string", tag = "7")]
    pub fields: BTreeMap<String, String>,
    #[prost(string, optional, tag = "8")]
    pub webhook: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct Stored {
    #[prost(string, tag = "1")]
    version: String,
    #[prost(message, required, tag = "2")]
    definition: RuleDefinition,
    #[prost(bytes = "vec", tag = "3")]
    fingerprint: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct Book {
    #[prost(btree_map = "string, message", tag = "1")]
    rules: BTreeMap<String, Stored>,
}

#[derive(Default)]
pub(super) struct Engine {
    book: Book,
    counts: BTreeMap<String, Counts>,
    targets: BTreeMap<String, WebhookTarget>,
    outbox: BTreeMap<String, Job>,
}

#[derive(Default)]
pub(super) struct Plan {
    pub mqtt: Vec<Publication>,
    names: Vec<String>,
    hooks: Vec<Job>,
}

#[derive(Default, Clone, Copy)]
struct Counts {
    forwarded: u64,
    blocked: u64,
    errors: u64,
    rejected: u64,
}

fn valid_name(name: &str) -> bool {
    (1..=80).contains(&name.len()) && name.trim() == name && !name.chars().any(char::is_control)
}

fn valid_path(path: &str) -> bool {
    path.len() <= 128
        && path.split('.').count() <= 16
        && path.split('.').all(|part| {
            !part.is_empty() && !part.chars().any(|c| c.is_control() || c.is_whitespace())
        })
}

impl RuleDefinition {
    pub fn preview(&self, topic: &str, text: String) -> Value {
        if !self.valid() || !mqtt_protocol::valid_topic_name(topic) || text.len() > 8192 {
            return json!({"result":"invalid"});
        }
        let sample = Publication {
            topic: topic.to_owned(),
            payload: text.into(),
            ..Default::default()
        };
        match self.evaluate(&eval::Input::new(&sample)) {
            Ok(output) => json!({"result":"matched","payload":String::from_utf8_lossy(&output)}),
            Err(status) => json!({"result":status}),
        }
    }

    fn valid(&self) -> bool {
        if self.filter.len() > 512
            || !mqtt_auth::valid_filter(&self.filter)
            || self.filter.starts_with("$share/")
            || match &self.webhook {
                Some(key) => !self.target.is_empty() || !webhooks::valid_key(key),
                None => !mqtt_protocol::valid_topic_name(&self.target),
            }
            || self.filter == self.target
            || self.encoded_len() > 4096
            || self.operand.len() > 256
            || self.fields.len() > MAX_FIELDS
            || !self
                .fields
                .iter()
                .all(|(key, path)| valid_name(key) && valid_path(path))
        {
            return false;
        }
        if self.op.is_empty() {
            return self.path.is_empty() && self.operand.is_empty();
        }
        if !valid_path(&self.path) {
            return false;
        }
        if self.op == "exists" {
            return self.operand.is_empty();
        }
        let Ok(rhs) = serde_json::from_str::<Value>(&self.operand) else {
            return false;
        };
        match self.op.as_str() {
            "eq" | "ne" => !rhs.is_object() && !rhs.is_array(),
            "gt" | "gte" | "lt" | "lte" => rhs.is_number(),
            _ => false,
        }
    }
}

impl Engine {
    pub fn load(bytes: Option<Vec<u8>>, records: Vec<(String, Vec<u8>)>) -> Result<Self> {
        let outbox = webhooks::restore(records)?;
        let Some(bytes) = bytes else {
            return Ok(Self {
                outbox,
                ..Default::default()
            });
        };
        let book = Book::decode(bytes.as_slice())?;
        ensure!(
            (1..=MAX_RULES).contains(&book.rules.len())
                && book.rules.iter().all(|(name, entry)| {
                    valid_name(name)
                        && entry.version.len() == 32
                        && entry.version.bytes().all(|c| c.is_ascii_hexdigit())
                        && entry.fingerprint.len()
                            == if entry.definition.webhook.is_some() {
                                32
                            } else {
                                0
                            }
                        && entry.definition.valid()
                }),
            "invalid MQTT rule configuration"
        );
        Ok(Self {
            book,
            outbox,
            ..Default::default()
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.book.rules.is_empty()
    }

    fn bound(&self, rule: &Stored) -> bool {
        match &rule.definition.webhook {
            None => true,
            Some(key) => self.targets.get(key).is_some_and(|t| {
                t.fingerprint == rule.fingerprint
                    && mqtt_auth::covers(&t.filter, &rule.definition.filter)
            }),
        }
    }

    pub fn evaluate(
        &mut self,
        policy: &Policy,
        source: &str,
        user: &str,
        message: &Publication,
        now: u64,
    ) -> Result<Plan> {
        let input = eval::Input::new(message);
        let mut plan = Plan::default();
        for (name, rule) in &self.book.rules {
            let d = &rule.definition;
            let payload = match d.evaluate(&input) {
                Ok(bytes) => bytes,
                Err("disabled" | "topic_miss" | "condition_miss" | "same_topic") => continue,
                Err(_) => {
                    self.counts.entry(name.clone()).or_default().errors += 1;
                    continue;
                }
            };
            if let Some(key) = &d.webhook {
                if !self.bound(rule) {
                    self.counts.entry(name.clone()).or_default().blocked += 1;
                    continue;
                }
                plan.hooks.push(webhooks::Job::new(
                    name,
                    &rule.version,
                    key,
                    message,
                    now,
                    payload,
                    (source, user),
                )?);
            } else {
                if !policy.allows(user, Action::Pub, &d.target) {
                    self.counts.entry(name.clone()).or_default().blocked += 1;
                    continue;
                }
                plan.mqtt.push(Publication {
                    topic: d.target.clone(),
                    payload,
                    qos: message.qos,
                    expiry: message.expiry,
                    ..Default::default()
                });
            }
            plan.names.push(name.clone());
        }
        Ok(plan)
    }

    pub fn record(&mut self, plan: Plan, accepted: bool) {
        for name in plan.names {
            let counts = self.counts.entry(name).or_default();
            if accepted {
                counts.forwarded += 1;
            } else {
                counts.rejected += 1;
            }
        }
        if accepted {
            for job in plan.hooks {
                self.outbox.insert(job.id.clone(), job);
            }
        }
    }

    fn list(&self) -> Value {
        let rules: Vec<_> = self
            .book
            .rules
            .iter()
            .map(|(name, rule)| {
                let d = &rule.definition;
                let stats = self.counts.get(name).copied().unwrap_or_default();
                json!({"name":name, "version":rule.version,"unavailable":!self.bound(rule),
                    "forwarded":stats.forwarded.to_string(),"blocked":stats.blocked.to_string(),
                    "errors":stats.errors.to_string(),"rejected":stats.rejected.to_string(),
                    "definition":{
                    "enabled":d.enabled,"filter":d.filter,"target":d.target,
                    "path":d.path,"op":d.op,"operand":d.operand,"fields":d.fields,"webhook":d.webhook,
                }})
            })
            .collect();
        let targets: Vec<_> = self
            .targets
            .iter()
            .map(|(name, t)| json!({"name":name,"filter":t.filter}))
            .collect();
        json!({"result":"ok", "rules":rules,"targets":targets})
    }
}

impl Router {
    pub async fn list_rules(&self) -> Value {
        self.state.lock().await.rules.list()
    }

    pub async fn change_rule(
        &self,
        name: &str,
        expected: &str,
        action: &str,
        input: Option<RuleDefinition>,
    ) -> Result<Value> {
        let create = expected == "new";
        if !valid_name(name)
            || !(create || expected.len() == 32 && expected.bytes().all(|b| b.is_ascii_hexdigit()))
            || !matches!(action, "save" | "enable" | "disable" | "delete")
            || (action == "save") != input.is_some()
            || (create && action != "save")
            || input.as_ref().is_some_and(|d| !d.valid())
        {
            return Ok(json!({"result":"invalid"}));
        }
        let mut state = self.state.lock().await;
        let before = state.rules.book.rules.get(name);
        if before.map_or("new", |r| r.version.as_str()) != expected {
            return Ok(json!({"result":"conflict"}));
        }
        if create && state.rules.book.rules.len() >= MAX_RULES {
            return Ok(json!({"result":"limit"}));
        }
        let mut next = state.rules.book.clone();
        if action == "delete" {
            next.rules.remove(name);
        } else {
            let definition = if let Some(d) = input {
                d
            } else {
                let Some(old) = before else {
                    return Ok(json!({"result":"conflict"}));
                };
                let mut d = old.definition.clone();
                d.enabled = action == "enable";
                d
            };
            let fingerprint = if let Some(key) = &definition.webhook {
                if action == "disable" {
                    before.map(|r| r.fingerprint.clone()).unwrap_or_default()
                } else {
                    let Some(target) = state.rules.targets.get(key) else {
                        return Ok(json!({"result":"invalid"}));
                    };
                    if !mqtt_auth::covers(&target.filter, &definition.filter)
                        || (action == "enable" && before.is_some_and(|r| !state.rules.bound(r)))
                    {
                        return Ok(json!({"result":"invalid"}));
                    }
                    target.fingerprint.clone()
                }
            } else {
                Vec::new()
            };
            next.rules.insert(
                name.into(),
                Stored {
                    fingerprint,
                    definition,
                    version: format!("{:032x}", new_version()?),
                },
            );
        }
        let mut batch = Batch::default();
        batch.rules((!next.rules.is_empty()).then(|| next.encode_to_vec()));
        state.commit(batch).await?;
        if matches!(action, "save" | "delete") {
            state.rules.counts.remove(name);
        }
        state.rules.book = next;
        Ok(state.rules.list())
    }
}
