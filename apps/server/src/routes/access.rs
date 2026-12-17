//! Adapt the broker's owner-only policy view to the public console schema.
//! Never forward credential material, certificate pins or raw control errors.
use super::{Format, PolicyAction, Request, Response, StatusCode as S, admin, valid_id};
use mqtt_auth::{Action, Command, Credential, Rule, control};
use serde::Deserialize;
use std::collections::BTreeMap;
use tokio::sync::Semaphore;
use zeroize::Zeroizing;

#[derive(Deserialize)]
struct Snapshot {
    version: u64,
    updated_ms: u64,
    users: BTreeMap<String, Account>,
    banned: Vec<String>,
}

#[derive(Deserialize)]
struct Account {
    enabled: bool,
    authentication_method: Option<String>,
    certificates: Option<Vec<String>>,
    rules: Vec<admin::MqttRule>,
}

pub(super) async fn get(format: Format, request: &Request) -> Response {
    if format
        .body::<admin::GetMqttPolicyRequest>(request)
        .is_none()
    {
        return format.error(S::BAD_REQUEST, "invalid request");
    }
    let reply = control::request(&motemq_core::data_dir(), &Command::List).await;
    let Some(snapshot) = reply
        .ok()
        .and_then(|v| serde_json::from_value::<Snapshot>(v).ok())
    else {
        return format.error(S::SERVICE_UNAVAILABLE, "MQTT policy unavailable");
    };
    let accounts = snapshot
        .users
        .into_iter()
        .map(|(username, account)| admin::MqttAccount {
            local: username == mqtt_auth::LOCAL,
            username,
            enabled: account.enabled,
            scram: account.authentication_method.as_deref() == Some(mqtt_auth::scram::METHOD),
            certificate_required: account.certificates.is_some(),
            certificate_count: account.certificates.map_or(0, |pins| pins.len() as u32),
            rules: account.rules,
        })
        .collect();
    format.success(admin::MqttPolicy {
        version: snapshot.version,
        updated_ms: snapshot.updated_ms,
        accounts,
        banned: snapshot.banned,
    })
}

// Password derivation never runs on an HTTP worker or under a broker lock.
static HASHERS: Semaphore = Semaphore::const_new(2);

pub(super) async fn change(format: Format, request: &Request, op: PolicyAction) -> Response {
    let invalid = || format.error(S::BAD_REQUEST, "invalid MQTT policy change");
    let unavailable = || format.error(S::SERVICE_UNAVAILABLE, "MQTT policy change unconfirmed");
    let (expected_version, change) = match op {
        PolicyAction::Create | PolicyAction::Reset => {
            let Some(input) = format.body::<admin::MqttCredentialRequest>(request) else {
                return invalid();
            };
            let password = Zeroizing::new(input.password);
            let (Some(version), Some(scram)) = (input.expected_version, input.scram) else {
                return invalid();
            };
            if !valid_id(&input.username)
                || input.username.trim().is_empty()
                || input.username == mqtt_auth::LOCAL
                || password.trim().is_empty()
            {
                return invalid();
            }
            let Ok(permit) = HASHERS.try_acquire() else {
                return format.error(S::TOO_MANY_REQUESTS, "MQTT credential processing busy");
            };
            let hash = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                if scram {
                    Credential::new_scram(password.as_bytes())
                } else {
                    Credential::new(password.as_bytes())
                }
            })
            .await;
            let credential = match hash {
                Ok(Ok(credential)) => credential,
                Ok(Err(_)) => return invalid(),
                Err(_) => return unavailable(),
            };
            let command = if op == PolicyAction::Create {
                Command::Add(input.username, credential)
            } else {
                Command::Password(input.username, credential)
            };
            (version, command)
        }
        PolicyAction::Acl => {
            let Some(input) = format.bounded_body::<admin::MqttAclRequest>(request, 128 * 1024)
            else {
                return invalid();
            };
            let Some(version) = input.expected_version else {
                return invalid();
            };
            if !valid_id(&input.username)
                || input.rules.len() > 128
                || input.rules.is_empty() != input.clear
            {
                return invalid();
            }
            let mut rules = Vec::with_capacity(input.rules.len());
            for rule in input.rules {
                let Some(allow) = rule.allow else {
                    return invalid();
                };
                let action = match rule.action.as_str() {
                    "pub" => Action::Pub,
                    "sub" => Action::Sub,
                    _ => return invalid(),
                };
                if rule.filter.len() > 512
                    || !mqtt_auth::valid_filter(&rule.filter)
                    || rule.filter.starts_with("$share/")
                {
                    return invalid();
                }
                rules.push(Rule {
                    action,
                    allow,
                    filter: rule.filter,
                });
            }
            (version, Command::Acl(input.username, rules))
        }
        PolicyAction::Ban => {
            let Some(input) = format.body::<admin::MqttBanRequest>(request) else {
                return invalid();
            };
            let (Some(version), Some(banned)) = (input.expected_version, input.banned) else {
                return invalid();
            };
            if !valid_id(&input.client_id) {
                return invalid();
            }
            (version, Command::Ban(input.client_id, banned))
        }
        PolicyAction::Enabled => {
            let Some(input) = format.body::<admin::MqttEnabledRequest>(request) else {
                return invalid();
            };
            let (Some(version), Some(enabled)) = (input.expected_version, input.enabled) else {
                return invalid();
            };
            if !valid_id(&input.username) {
                return invalid();
            }
            (version, Command::Enabled(input.username, enabled))
        }
    };
    let command = control::CheckedChange {
        expected_version,
        change,
    };
    let Ok(reply) = control::request(&motemq_core::data_dir(), &command).await else {
        return unavailable();
    };
    match reply.get("result").and_then(|value| value.as_str()) {
        Some("conflict") => format.error(S::CONFLICT, "MQTT policy changed"),
        Some("invalid") => invalid(),
        _ => match serde_json::from_value::<admin::MqttPolicyChange>(reply) {
            Ok(result) if result.version > expected_version => format.success(result),
            _ => unavailable(),
        },
    }
}
