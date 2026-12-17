//! Temporary, single-operator identity source for the loopback development console.
use motemq_core::{Secret, admin::LoginRequest};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};
use uuid::Uuid;

const LIFETIME: Duration = Duration::from_secs(30 * 60);

pub struct LocalAdmin {
    password: Secret,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    sessions: HashMap<String, (Instant, Uuid)>,
    failures: Vec<Instant>,
}

pub enum Denied {
    Invalid,
    Limited,
}

impl LocalAdmin {
    pub fn new(password: Secret) -> Self {
        Self {
            password,
            state: Mutex::default(),
        }
    }

    pub fn login(&self, request: &LoginRequest) -> Result<String, Denied> {
        let mut state = self.state.lock().map_err(|_| Denied::Limited)?;
        let now = Instant::now();
        state
            .failures
            .retain(|t| now.duration_since(*t) < Duration::from_secs(60));
        if state.failures.len() >= 8 {
            return Err(Denied::Limited);
        }
        if request.username != "admin" || !self.password.matches(request.password.as_bytes()) {
            state.failures.push(now);
            return Err(Denied::Invalid);
        }
        state.sessions.retain(|_, (expiry, _)| *expiry > now);
        if state.sessions.len() >= 32 {
            return Err(Denied::Limited);
        }
        let credential = Uuid::new_v4().simple().to_string();
        state
            .sessions
            .insert(credential.clone(), (now + LIFETIME, Uuid::new_v4()));
        Ok(credential)
    }

    pub fn workspace(&self, token: &str) -> Option<Uuid> {
        let state = self.state.lock().ok()?;
        let (expiry, workspace) = state.sessions.get(token)?;
        (*expiry > Instant::now()).then_some(*workspace)
    }

    pub fn logout(&self, token: &str) {
        if let Ok(mut state) = self.state.lock() {
            state.sessions.remove(token);
        }
    }
}
