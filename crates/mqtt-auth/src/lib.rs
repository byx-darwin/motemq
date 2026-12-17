//! Broker-local identities and ordered MQTT topic rules. The management API
//! and the read-only status token are separate trust domains.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use zeroize::Zeroizing;

#[cfg(unix)]
pub mod control;
pub mod scram;

pub const LOCAL: &str = "local";
const MAX_BYTES: usize = 512 * 1024;
static VERIFIERS: Semaphore = Semaphore::const_new(4);

// Format 1 fixes Argon2id v19 at 19 MiB, 2 iterations, one lane.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Credential(Kind);

// Preserve format 1/2 JSON and reject ambiguous credentials with both key types.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Kind {
    Password { salt: [u8; 16], digest: [u8; 32] },
    Scram(scram::Verifier),
}

fn derive(password: &[u8], salt: &[u8; 16]) -> Result<[u8; 32]> {
    let mut digest = [0; 32];
    let params = argon2::Params::new(19 * 1024, 2, 1, Some(32))
        .map_err(|_| anyhow::anyhow!("invalid Argon2 parameters"))?;
    argon2::Argon2::new(argon2::Algorithm::Argon2id, argon2::Version::V0x13, params)
        .hash_password_into(password, salt, &mut digest)
        .map_err(|_| anyhow::anyhow!("password hashing failed"))?;
    Ok(digest)
}

impl Credential {
    pub fn new(password: &[u8]) -> Result<Self> {
        Self::create(password, false)
    }

    pub fn new_scram(password: &[u8]) -> Result<Self> {
        Self::create(password, true)
    }

    fn create(password: &[u8], scram: bool) -> Result<Self> {
        ensure!(
            (12..=256).contains(&password.len()) && !password.iter().all(u8::is_ascii_whitespace),
            "password must contain 12–256 bytes and cannot be blank"
        );
        let mut salt = [0; 16];
        getrandom::fill(&mut salt).map_err(|_| anyhow::anyhow!("cannot generate salt"))?;
        Ok(Self(if scram {
            Kind::Scram(scram::Verifier::derive(password, salt)?)
        } else {
            Kind::Password {
                digest: derive(password, &salt)?,
                salt,
            }
        }))
    }

    fn is_scram(&self) -> bool {
        matches!(self.0, Kind::Scram(_))
    }

    pub async fn verify(&self, password: Vec<u8>) -> Result<bool> {
        let secret = Zeroizing::new(password);
        if !(12..=256).contains(&secret.len()) {
            return Ok(false);
        }
        let Kind::Password { salt, digest } = self.0 else {
            return Ok(false);
        };
        let permit = VERIFIERS
            .try_acquire()
            .map_err(|_| anyhow::anyhow!("password verification busy"))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let actual = Zeroizing::new(derive(&secret, &salt)?);
            Ok(bool::from(actual.ct_eq(&digest)))
        })
        .await?
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Pub,
    Sub,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Rule {
    pub allow: bool,
    pub action: Action,
    pub filter: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct Account {
    // None is a password-only account. An empty set must still require a
    // certificate, even if the listener is later switched to plain TCP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    certificates: Option<BTreeSet<String>>,
    enabled: bool,
    rules: Vec<Rule>,
}

#[derive(Clone, Serialize, Deserialize)]
struct View {
    version: u64,
    updated_ms: u64,
    users: BTreeMap<String, Account>,
    banned: BTreeSet<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Policy {
    format: u8,
    view: View,
    credentials: BTreeMap<String, Credential>,
}

#[derive(Serialize, Deserialize)]
pub enum Command {
    List,
    Add(String, Credential),
    Password(String, Credential),
    Enabled(String, bool),
    Acl(String, Vec<Rule>),
    Ban(String, bool),
    BindCert(String, String),
    UnbindCert(String, String),
}

impl Default for Policy {
    fn default() -> Self {
        let rules = [Action::Pub, Action::Sub]
            .into_iter()
            .map(|action| Rule {
                action,
                allow: true,
                filter: "local/#".into(),
            })
            .collect();
        Self {
            format: 1,
            view: View {
                version: 0,
                updated_ms: 0,
                users: BTreeMap::from([(
                    LOCAL.into(),
                    Account {
                        certificates: None,
                        enabled: true,
                        rules,
                    },
                )]),
                banned: BTreeSet::new(),
            },
            credentials: BTreeMap::new(),
        }
    }
}

pub fn valid_filter(filter: &str) -> bool {
    let mut levels = filter.split('/').peekable();
    while let Some(level) = levels.next() {
        if level == "#" {
            return levels.peek().is_none();
        }
        if level != "+" && level.contains(['#', '+']) {
            return false;
        }
    }
    !filter.is_empty() && !filter.contains('\0')
}

// The requested filter must be a subset of the rule, not just intersect it.
// Concrete topics are the special case where the request has no wildcards.
pub fn covers(rule: &str, requested: &str) -> bool {
    if requested.starts_with('$') && rule.starts_with(['+', '#']) {
        return false;
    }
    let mut parts = requested.split('/');
    for level in rule.split('/') {
        if level == "#" {
            return true;
        }
        let Some(value) = parts.next() else {
            return false;
        };
        if value == "#" || (level != "+" && level != value) {
            return false;
        }
    }
    parts.next().is_none()
}

pub fn fingerprint(der: &[u8]) -> String {
    hex::encode(Sha256::digest(der))
}

fn valid_id(id: &str) -> bool {
    (1..=128).contains(&id.len()) && !id.contains('\0')
}

impl Policy {
    pub fn decode(data: &[u8]) -> Result<Self> {
        ensure!(data.len() <= MAX_BYTES, "oversized MQTT policy");
        let policy: Self =
            serde_json::from_slice(data).map_err(|_| anyhow::anyhow!("invalid MQTT policy"))?;
        policy.validate()?;
        Ok(policy)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            matches!(self.format, 1..=3) && self.view.version > 0,
            "unsupported MQTT policy"
        );
        ensure!(
            self.view.users.contains_key(LOCAL)
                && !self.credentials.contains_key(LOCAL)
                && self.credentials.len() + 1 == self.view.users.len(),
            "invalid credential set"
        );
        ensure!(
            self.view.users.len() <= 1024 && self.view.banned.len() <= 4096,
            "MQTT policy capacity exceeded"
        );
        ensure!(
            self.view.banned.iter().all(|id| valid_id(id)),
            "invalid client ID"
        );
        let mut seen = BTreeSet::new();
        for (name, user) in &self.view.users {
            if self.credential(name).is_some_and(Credential::is_scram) {
                ensure!(
                    self.format == 3 && scram::canonical(name),
                    "invalid SCRAM policy or non-canonical username"
                );
            }
            if let Some(pins) = &user.certificates {
                ensure!(
                    self.format >= 2 && pins.len() <= 32,
                    "invalid MQTT certificate policy"
                );
                for pin in pins {
                    ensure!(
                        pin.len() == 64
                            && pin
                                .bytes()
                                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
                        "invalid SHA-256 certificate fingerprint"
                    );
                    ensure!(
                        seen.insert(pin),
                        "client certificate already bound to another account"
                    );
                }
            }
            ensure!(
                valid_id(name)
                    && !name.trim().is_empty()
                    && (name == LOCAL || self.credentials.contains_key(name)),
                "invalid MQTT username or missing credential"
            );
            ensure!(user.rules.len() <= 128, "too many rules");
            for rule in &user.rules {
                ensure!(
                    rule.filter.len() <= 512
                        && valid_filter(&rule.filter)
                        && !rule.filter.starts_with("$share/"),
                    "invalid MQTT ACL filter"
                );
            }
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let bytes = serde_json::to_vec(self)?;
        ensure!(bytes.len() <= MAX_BYTES, "MQTT policy too large");
        Ok(bytes)
    }

    pub fn version(&self) -> u64 {
        self.view.version
    }

    pub fn summary(&self) -> serde_json::Value {
        serde_json::json!({"version":self.view.version, "updated_ms":self.view.updated_ms})
    }

    pub fn list(&self) -> Result<serde_json::Value> {
        let mut view = serde_json::to_value(&self.view)?;
        for (name, credential) in &self.credentials {
            if credential.is_scram() {
                view["users"][name]["authentication_method"] = scram::METHOD.into();
            }
        }
        Ok(view)
    }
    pub fn accepts_certificate(&self, name: &str, presented: Option<&str>) -> bool {
        let Some(account) = self.view.users.get(name) else {
            return false;
        };
        match (&account.certificates, presented) {
            (None, None) => true,
            (Some(pins), Some(pin)) => pins.contains(pin),
            _ => false,
        }
    }

    pub fn credential(&self, name: &str) -> Option<&Credential> {
        self.credentials.get(name)
    }
    pub fn known(&self, name: &str) -> bool {
        self.view.users.contains_key(name)
    }
    pub fn enabled(&self, name: &str) -> bool {
        self.view.users.get(name).is_some_and(|u| u.enabled)
    }
    pub fn banned(&self, id: &str) -> bool {
        self.view.banned.contains(id)
    }

    // Account suspension and client bans block access without rewriting rules.
    pub fn allows(&self, name: &str, action: Action, request: &str) -> bool {
        if request.len() > 512 || (name == LOCAL && !request.starts_with("local/")) {
            return false;
        }
        self.view
            .users
            .get(name)
            .and_then(|user| {
                user.rules
                    .iter()
                    .find(|r| r.action == action && covers(&r.filter, request))
            })
            .is_some_and(|r| r.allow)
    }

    pub fn updated(&self, command: Command, now_ms: u64) -> Result<Self> {
        let mut next = self.clone();
        let users = &mut next.view.users;
        match command {
            Command::List => anyhow::bail!("list is read-only"),
            Command::Add(name, credential) => {
                ensure!(!users.contains_key(&name), "MQTT account already exists");
                users.insert(
                    name.clone(),
                    Account {
                        certificates: None,
                        enabled: true,
                        rules: Vec::new(),
                    },
                );
                next.credentials.insert(name, credential);
            }
            Command::Password(name, credential) => {
                let current = next
                    .credentials
                    .get_mut(&name)
                    .ok_or_else(|| anyhow::anyhow!("unknown account or development account"))?;
                ensure!(
                    !current.is_scram() || credential.is_scram(),
                    "SCRAM accounts require passwd USER --scram"
                );
                *current = credential;
            }
            Command::Enabled(name, enabled) => {
                users
                    .get_mut(&name)
                    .ok_or_else(|| anyhow::anyhow!("unknown MQTT account"))?
                    .enabled = enabled;
            }
            Command::Acl(name, rules) => {
                users
                    .get_mut(&name)
                    .ok_or_else(|| anyhow::anyhow!("unknown MQTT account"))?
                    .rules = rules;
            }
            Command::BindCert(name, pin) => {
                let account = users
                    .get_mut(&name)
                    .ok_or_else(|| anyhow::anyhow!("unknown MQTT account"))?;
                ensure!(
                    account
                        .certificates
                        .get_or_insert_with(BTreeSet::new)
                        .insert(pin),
                    "certificate already bound"
                );
                // Single-factor brokers must refuse a policy they cannot enforce.
                next.format = next.format.max(2);
            }
            Command::UnbindCert(name, pin) => {
                ensure!(
                    users
                        .get_mut(&name)
                        .and_then(|u| u.certificates.as_mut())
                        .is_some_and(|pins| pins.remove(&pin)),
                    "certificate not bound to this account"
                );
            }
            Command::Ban(id, true) => {
                next.view.banned.insert(id);
            }
            Command::Ban(id, false) => {
                ensure!(next.view.banned.remove(&id), "client ID not banned");
            }
        }
        if next.credentials.values().any(Credential::is_scram) {
            next.format = 3;
        }
        next.view.version = self
            .view
            .version
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("policy version exhausted"))?;
        next.view.updated_ms = now_ms;
        next.validate()?;
        Ok(next)
    }
}
