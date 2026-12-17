//! Short-lived, bounded diagnostics. No payload, properties or authentication inputs.
mod packets;
pub use packets::Session;

use motemq_core::{
    ClientCommand, TraceOperation, TraceReply,
    admin::{TraceChange, TraceEvent, TraceSnapshot, TraceTask},
};
use mqtt_auth::Command;
#[cfg(unix)]
use mqtt_auth::control::Request;
use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const LIFETIME: Duration = Duration::from_secs(15 * 60);
const HISTORY: usize = 100;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

struct Task {
    owner: String,
    info: TraceTask,
    deadline: Instant,
    events: VecDeque<TraceEvent>,
}

impl Task {
    fn matches(&self, client: &str, topic: &str) -> bool {
        if self.info.kind == "client" {
            return self.info.value == client;
        }
        !topic.is_empty() && mqtt_auth::covers(&self.info.value, topic)
    }
}

#[derive(Default)]
pub struct Hub {
    enabled: AtomicBool,
    tasks: Mutex<Vec<Task>>,
}

impl Hub {
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    fn update(&self, tasks: &mut Vec<Task>) {
        let now = Instant::now();
        tasks.retain(|task| task.deadline > now);
        self.enabled
            .store(tasks.iter().any(|t| t.info.active), Ordering::Release);
    }

    pub fn expire(&self) {
        if let Ok(mut tasks) = self.tasks.try_lock() {
            self.update(&mut tasks);
        }
    }

    pub fn handle(&self, workspace: String, operation: TraceOperation) -> TraceReply {
        let mut tasks = self.tasks.lock().unwrap_or_else(|err| err.into_inner());
        self.update(&mut tasks);
        let selected_id = match operation {
            TraceOperation::Purge => {
                tasks.retain(|task| task.owner != workspace);
                String::new()
            }
            TraceOperation::List(query) => query.id,
            TraceOperation::Change { input, new_id } => {
                match change(&mut tasks, &workspace, input, new_id) {
                    Ok(id) => id,
                    Err(reply) => return reply,
                }
            }
        };
        self.update(&mut tasks);
        let mut snapshot = TraceSnapshot {
            workspace_id: workspace,
            selected_id,
            ..Default::default()
        };
        for task in tasks.iter().filter(|t| t.owner == snapshot.workspace_id) {
            snapshot.tasks.push(task.info.clone());
            if snapshot.selected_id == task.info.id {
                snapshot.events.extend(task.events.iter().rev().cloned());
            }
        }
        if !snapshot.selected_id.is_empty()
            && !snapshot.tasks.iter().any(|t| t.id == snapshot.selected_id)
        {
            return TraceReply::Missing;
        }
        TraceReply::State(snapshot)
    }

    // No task lock or String allocation on the normal path. Never hold the lock over I/O.
    fn record(&self, client: &str, topic: &str, filter: bool, make: impl Fn() -> TraceEvent) {
        if !self.enabled() || client.len() > 128 || topic.len() > 512 {
            return;
        }
        // Strip the group only for subscription operations. A publication may
        // have a literal topic beginning with $share/.
        let target = if filter {
            topic
                .strip_prefix("$share/")
                .and_then(|s| s.split_once('/'))
                .map_or(topic, |(_, f)| f)
        } else {
            topic
        };
        let Ok(mut tasks) = self.tasks.lock() else {
            return;
        };
        let now = Instant::now();
        for task in tasks.iter_mut() {
            if !task.info.active || task.deadline <= now || !task.matches(client, target) {
                continue;
            }
            let mut event = make();
            event.client_id = client.to_owned();
            event.topic = topic.to_owned();
            event.time_ms = now_ms();
            task.info.total += 1;
            event.sequence = task.info.total;
            if task.events.len() == HISTORY {
                task.events.pop_front();
            }
            task.events.push_back(event);
        }
    }

    // Capture only an allowlist of command metadata, never serialize a policy command.
    #[cfg(unix)]
    pub fn management(&self, request: &Request<ClientCommand>) -> Option<TraceEvent> {
        if !self.enabled() {
            return None;
        }
        let (actor, cmd) = match request {
            Request::Console { console } => ("admin", console),
            Request::Clients(cmd) => ("local", cmd),
            Request::Checked(change) => return ban("admin", &change.change),
            Request::Policy(cmd) => return ban("local", cmd),
        };
        let mut entry = TraceEvent {
            category: "management".into(),
            actor: actor.into(),
            ..Default::default()
        };
        let (op, client, topic) = match cmd {
            ClientCommand::KickClient(r) => ("KICK", r.client_id.as_str(), ""),
            ClientCommand::SetSubscription(r) => {
                entry.qos = r.qos;
                ("SET_SUBSCRIPTION", r.client_id.as_str(), r.filter.as_str())
            }
            ClientCommand::RemoveSubscription(r) => (
                "REMOVE_SUBSCRIPTION",
                r.client_id.as_str(),
                r.filter.as_str(),
            ),
            ClientCommand::PublishRetained(r) => {
                entry.qos = r.qos;
                ("SET_RETAINED", "", r.topic.as_str())
            }
            ClientCommand::DeleteRetained(r) => ("DELETE_RETAINED", "", r.topic.as_str()),
            _ => return None,
        };
        entry.operation = op.into();
        entry.client_id = client.into();
        entry.topic = topic.into();
        Some(entry)
    }

    pub fn revoked(&self, actor: &str, client: &str, key: &str, qos: u32) {
        self.record(client, key, true, || TraceEvent {
            category: "authorization".into(),
            actor: actor.into(),
            operation: "REVOKE_SUBSCRIPTION".into(),
            previous_qos: Some(qos),
            result: "removed".into(),
            ..Default::default()
        });
    }

    pub fn outcome(&self, mut entry: TraceEvent, reply: &anyhow::Result<serde_json::Value>) {
        entry.result = match reply {
            Err(_) => "error",
            Ok(value) if value["requested"] == false => "conflict",
            Ok(value) => value["result"].as_str().unwrap_or("ok"),
        }
        .into();
        let filter = matches!(
            entry.operation.as_str(),
            "SET_SUBSCRIPTION" | "REMOVE_SUBSCRIPTION"
        );
        if let Ok(value) = reply {
            entry.previous_qos = value["previousQos"].as_u64().map(|n| n as u32);
        }
        self.record(&entry.client_id, &entry.topic, filter, || entry.clone());
    }
}

fn ban(actor: &str, cmd: &Command) -> Option<TraceEvent> {
    let Command::Ban(id, active) = cmd else {
        return None;
    };
    Some(TraceEvent {
        category: "authorization".into(),
        actor: actor.into(),
        client_id: id.clone(),
        operation: if *active { "BAN" } else { "UNBAN" }.into(),
        ..Default::default()
    })
}

fn change(
    tasks: &mut Vec<Task>,
    owner: &str,
    input: TraceChange,
    new_id: String,
) -> Result<String, TraceReply> {
    let TraceChange {
        action,
        id,
        name,
        kind,
        value,
    } = input;
    if action == "start" {
        let name = name.trim();
        let valid = match kind.as_str() {
            "client" => (1..=128).contains(&value.len()) && !value.contains('\0'),
            "topic" => {
                value.len() <= 512
                    && mqtt_auth::valid_filter(&value)
                    && !value.starts_with("$share/")
            }
            _ => false,
        };
        if !valid
            || !id.is_empty()
            || name.is_empty()
            || name.len() > 80
            || name.chars().any(char::is_control)
        {
            return Err(TraceReply::Invalid);
        }
        let owned = tasks.iter().filter(|t| t.owner == owner);
        if owned.clone().any(|t| t.info.name == name) {
            return Err(TraceReply::Conflict);
        }
        if tasks.len() >= 32 || owned.count() >= 4 {
            return Err(TraceReply::Full);
        }
        tasks.push(Task {
            owner: owner.into(),
            info: TraceTask {
                id: new_id.clone(),
                name: name.into(),
                kind,
                value,
                active: true,
                expires_ms: now_ms() + LIFETIME.as_millis() as u64,
                total: 0,
            },
            deadline: Instant::now() + LIFETIME,
            events: VecDeque::new(),
        });
        return Ok(new_id);
    }
    if id.is_empty() || !value.is_empty() || !kind.is_empty() || !name.is_empty() {
        return Err(TraceReply::Invalid);
    }
    let index = tasks
        .iter()
        .position(|t| t.owner == owner && t.info.id == id)
        .ok_or(TraceReply::Missing)?;
    let task = &mut tasks[index];
    match action.as_str() {
        "pause" => task.info.active = false,
        "resume" => task.info.active = true,
        "clear" => {
            task.events.clear();
            task.info.total = 0;
        }
        "delete" => {
            tasks.remove(index);
            return Ok(String::new());
        }
        _ => return Err(TraceReply::Invalid),
    }
    Ok(id)
}
