//! Laravel JSON and binary Protobuf handlers share one authentication and status path.
#[cfg(unix)]
mod access;
mod traces;
use axum::http::StatusCode;
use laravel::{
    cookie::{Cookie, SameSite},
    http::{IntoResponse, Json, Request, Response},
    routing::Router,
};
use motemq_core::{
    ClientCommand, StatusClient, admin,
    admin::{LoginRequest, LogoutRequest, LogoutResponse, Session},
};
use motemq_server_support::protobuf::{CONTENT_TYPE, decode_body, encode_status};
use prost::Message;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;
use std::sync::Arc;

use crate::auth::{Denied, LocalAdmin};

pub struct AppState {
    pub admin: LocalAdmin,
    pub allow_rule_read: bool,
    pub allow_rule_write: bool,
    pub allow_auth_write: bool,
    pub allow_auth_read: bool,
    pub allow_diagnostic: bool,
    pub allow_kick: bool,
    pub allow_retained_read: bool,
    pub allow_retained_write: bool,
    pub allow_subscription_write: bool,
    pub broker: StatusClient,
}

#[derive(Clone, Copy)]
pub enum Format {
    Json,
    Protobuf,
}

impl Format {
    fn success(self, message: impl Message + Serialize) -> Response {
        match self {
            Self::Json => Json(json!({"code":200,"msg":"ok","data":message})).into_response(),
            Self::Protobuf => {
                Response::new(message.encode_to_vec()).with_header("content-type", CONTENT_TYPE)
            }
        }
    }

    fn error(self, status: StatusCode, message: &'static str) -> Response {
        let code = match status {
            StatusCode::UNAUTHORIZED => 16,
            StatusCode::NOT_FOUND => 5,
            StatusCode::CONFLICT => 10,
            StatusCode::FORBIDDEN => 7,
            StatusCode::TOO_MANY_REQUESTS => 8,
            StatusCode::SERVICE_UNAVAILABLE => 14,
            _ => 3,
        };
        let response = match self {
            Self::Json => Json(json!({"code": u32::from(status.as_u16())*100+1,"msg":message}))
                .into_response(),
            Self::Protobuf => Response::new(encode_status(code, message, vec![]))
                .with_header("content-type", CONTENT_TYPE),
        };
        response.with_status(status)
    }

    fn body<T: DeserializeOwned + Message + Default>(self, request: &Request) -> Option<T> {
        self.bounded_body(request, 4096)
    }

    fn bounded_body<T: DeserializeOwned + Message + Default>(
        self,
        request: &Request,
        limit: usize,
    ) -> Option<T> {
        let bytes = request.content().map_or(&[][..], |b| b.as_ref());
        if bytes.len() > limit {
            return None;
        }
        let mime = request.header("content-type")?.split(';').next()?;
        match self {
            Self::Json if mime == "application/json" => serde_json::from_slice(bytes).ok(),
            Self::Protobuf if mime == CONTENT_TYPE => decode_body(bytes).ok(),
            _ => None,
        }
    }
}

const COOKIE: &str = "motemq_session";
fn cookie(value: &str) -> Cookie {
    Cookie::new(COOKIE, value)
        .path("/")
        .http_only(true)
        .same_site(SameSite::Strict)
}

impl AppState {
    fn session(&self) -> Session {
        let mut permissions = vec!["monitor:read".into()];
        if self.allow_rule_read {
            permissions.push("rule:read".into());
        }
        if self.allow_rule_write {
            permissions.push("rule:write".into());
        }
        if self.allow_diagnostic {
            permissions.push("diagnostic:use".into());
        }
        if self.allow_auth_write {
            permissions.push("mqtt-auth:write".into());
        }
        if self.allow_auth_read {
            permissions.push("mqtt-auth:read".into());
        }
        if self.allow_retained_read {
            permissions.push("retained:read".into());
        }
        if self.allow_retained_write {
            permissions.push("retained:write".into());
        }
        if self.allow_kick {
            permissions.push("client:kick".into());
        }
        if self.allow_subscription_write {
            permissions.push("subscription:write".into());
        }
        Session {
            username: "admin".into(),
            permissions,
        }
    }
}

#[cfg(unix)]
async fn client_request<T: DeserializeOwned>(command: ClientCommand) -> Option<T> {
    let root = motemq_core::data_dir();
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        mqtt_auth::control::request(&root, &json!({"console": command})),
    )
    .await
    .ok()?
    .ok()?;
    serde_json::from_value(reply).ok()
}

#[cfg(not(unix))]
async fn client_request<T: DeserializeOwned>(_: ClientCommand) -> Option<T> {
    None
}

fn valid_id(id: &str) -> bool {
    (1..=128).contains(&id.len()) && !id.contains('\0')
}

#[derive(Clone, Copy, PartialEq)]
enum PolicyAction {
    Ban,
    Acl,
    Create,
    Reset,
    Enabled,
}

#[derive(Clone, Copy, PartialEq)]
enum Action {
    Login,
    Logout,
    Session,
    Overview,
    ListAlarms,
    ListRules,
    ListDeliveries,
    ChangeRule,
    TestRule,
    Diagnostic,
    ListTraces,
    ChangeTrace,
    GetPolicy,
    ChangePolicy(PolicyAction),
    ListClients,
    GetClient,
    KickClient,
    ListRetained,
    GetRetained,
    PublishRetained,
    DeleteRetained,
    ListSubscriptions,
    SetSubscription,
    RemoveSubscription,
}

impl Action {
    fn post(self) -> bool {
        !matches!(self, Self::Session | Self::Overview)
    }
}

fn valid_subscription(id: &str, version: &str, filter: &str) -> bool {
    valid_id(id)
        && version.len() == 32
        && version.bytes().all(|b| b.is_ascii_hexdigit())
        && (1..=512).contains(&filter.len())
        && !filter.contains('\0')
}

async fn subscription_change(format: Format, command: ClientCommand) -> Response {
    use StatusCode as S;
    let Some(response) = client_request::<admin::SubscriptionChangeResponse>(command).await else {
        return format.error(S::SERVICE_UNAVAILABLE, "subscription control unavailable");
    };
    match response.result.as_str() {
        "added" | "updated" | "unchanged" | "removed" => format.success(response),
        "invalid" => format.error(S::BAD_REQUEST, "invalid subscription"),
        "denied" => format.error(S::FORBIDDEN, "MQTT subscription denied"),
        "missing" => format.error(S::NOT_FOUND, "session or subscription no longer present"),
        "conflict" | "offline" => {
            format.error(S::CONFLICT, "subscription state changed or client offline")
        }
        "limit" => format.error(
            S::TOO_MANY_REQUESTS,
            "subscription or replay capacity reached",
        ),
        _ => format.error(S::SERVICE_UNAVAILABLE, "unknown subscription result"),
    }
}

fn valid_topic(topic: &str) -> bool {
    (1..=512).contains(&topic.len()) && !topic.contains(['#', '+', '\0'])
}

async fn retained_change(format: Format, command: ClientCommand) -> Response {
    use StatusCode as S;
    let Some(response) = client_request::<admin::RetainedChangeResponse>(command).await else {
        return format.error(S::SERVICE_UNAVAILABLE, "retained control unavailable");
    };
    match response.result.as_str() {
        "created" | "replaced" | "deleted" => format.success(response),
        "invalid" => format.error(S::BAD_REQUEST, "invalid retained publication"),
        "denied" => format.error(S::FORBIDDEN, "retained publication denied"),
        "conflict" => format.error(S::CONFLICT, "retained message changed"),
        "capacity" | "limited" => format.error(S::TOO_MANY_REQUESTS, "publication limit reached"),
        _ => format.error(S::SERVICE_UNAVAILABLE, "unknown publication result"),
    }
}

async fn dispatch(
    state: Arc<AppState>,
    request: Request,
    format: Format,
    action: Action,
) -> Response {
    use StatusCode as S;
    let unauthorized = || format.error(S::UNAUTHORIZED, "authentication required");
    let unavailable = || format.error(S::SERVICE_UNAVAILABLE, "client control unavailable");
    let invalid = || format.error(S::BAD_REQUEST, "invalid request");
    let token = request.cookie(COOKIE).unwrap_or_default();
    if action.post() {
        // Reject cross-site browser form posts, including requests sent through the dev proxy.
        if request.header("x-motemq-console") != Some("1")
            || request.header("origin").is_some_and(|origin| {
                origin != format!("http://{}", request.header("host").unwrap_or_default())
            })
        {
            return format.error(S::FORBIDDEN, "same-origin request required");
        }
    }
    if action == Action::Login {
        let Some(input) = format.body::<LoginRequest>(&request) else {
            return invalid();
        };
        return match state.admin.login(&input) {
            Ok(new_token) => {
                let previous = state.admin.workspace(&token);
                state.admin.logout(&token);
                if let Some(previous) = previous.filter(|_| state.allow_diagnostic) {
                    traces::purge(previous).await;
                }
                format
                    .success(state.session())
                    .with_cookie(cookie(&new_token))
            }
            Err(Denied::Invalid) => unauthorized(),
            Err(Denied::Limited) => format
                .error(S::TOO_MANY_REQUESTS, "login limited")
                .with_header("retry-after", "60"),
        };
    }
    let Some(workspace) = state.admin.workspace(&token) else {
        return unauthorized();
    };
    match action {
        Action::Logout => {
            if format.body::<LogoutRequest>(&request).is_none() {
                return invalid();
            }
            state.admin.logout(&token);
            if state.allow_diagnostic {
                traces::purge(workspace).await;
            }
            format
                .success(LogoutResponse {})
                .with_cookie(cookie("").max_age(std::time::Duration::ZERO))
        }
        Action::Session => format.success(state.session()),
        Action::TestRule => {
            if !state.allow_rule_read {
                return format.error(S::FORBIDDEN, "rule:read required");
            }
            let Some(input) = format.bounded_body(&request, 32 * 1024) else {
                return invalid();
            };
            match client_request::<admin::TestRuleResponse>(ClientCommand::TestRule(input)).await {
                Some(output) if output.result == "invalid" => invalid(),
                Some(output) => format.success(output),
                None => format.error(S::SERVICE_UNAVAILABLE, "rule preview unavailable"),
            }
        }
        Action::ListDeliveries => {
            if !state.allow_rule_read {
                return format.error(S::FORBIDDEN, "rule:read required");
            }
            let Some(input) = format.body(&request) else {
                return invalid();
            };
            match client_request::<admin::WebhookHistory>(ClientCommand::ListDeliveries(input))
                .await
            {
                Some(output) => format.success(output),
                None => format.error(S::SERVICE_UNAVAILABLE, "webhook history unavailable"),
            }
        }
        Action::ListRules | Action::ChangeRule => {
            if !state.allow_rule_read {
                return format.error(S::FORBIDDEN, "rule:read required");
            }
            let command = if action == Action::ListRules {
                let Some(input) = format.body(&request) else {
                    return invalid();
                };
                ClientCommand::ListRules(input)
            } else {
                if !state.allow_rule_write {
                    return format.error(S::FORBIDDEN, "rule:write required");
                }
                let Some(input) = format.bounded_body(&request, 16 * 1024) else {
                    return invalid();
                };
                ClientCommand::ChangeRule(input)
            };
            let Some(data) = client_request::<admin::RuleList>(command).await else {
                return format.error(S::SERVICE_UNAVAILABLE, "rule control unavailable");
            };
            match data.result.as_str() {
                "ok" => format.success(data),
                "invalid" => format.error(S::BAD_REQUEST, "invalid rule"),
                "conflict" => format.error(S::CONFLICT, "rule changed"),
                "limit" => format.error(S::TOO_MANY_REQUESTS, "rule limit reached"),
                _ => format.error(S::SERVICE_UNAVAILABLE, "rule change unavailable"),
            }
        }
        Action::ListAlarms => {
            let Some(input) = format
                .body::<admin::ListAlarmsRequest>(&request)
                .filter(|r| r.valid())
            else {
                return invalid();
            };
            match client_request::<admin::ListAlarmsResponse>(ClientCommand::ListAlarms(input))
                .await
            {
                Some(page) => format.success(page),
                None => format.error(S::SERVICE_UNAVAILABLE, "alarm monitor unavailable"),
            }
        }
        Action::ListTraces | Action::ChangeTrace => {
            if !state.allow_diagnostic {
                return format.error(S::FORBIDDEN, "diagnostic:use required");
            }
            traces::handle(format, action, &request, workspace).await
        }
        Action::Diagnostic => {
            if !state.allow_diagnostic {
                return format.error(S::FORBIDDEN, "diagnostic:use required");
            }
            if format
                .body::<admin::GetDiagnosticContextRequest>(&request)
                .is_none()
            {
                return invalid();
            }
            let Ok(snapshot) = state.broker.overview().await else {
                return format.error(S::SERVICE_UNAVAILABLE, "broker unavailable");
            };
            let listeners = snapshot
                .mqtt_listeners
                .into_iter()
                .filter(|item| {
                    matches!(item.transport.as_str(), "WS" | "WSS")
                        && (1..=65535).contains(&item.port)
                        && item.path == "/mqtt"
                })
                .collect();
            format.success(admin::DiagnosticContext {
                workspace_id: workspace.to_string(),
                listeners,
            })
        }
        Action::ChangePolicy(operation) => {
            if !state.allow_auth_write {
                return format.error(S::FORBIDDEN, "mqtt-auth:write required");
            }
            #[cfg(unix)]
            {
                access::change(format, &request, operation).await
            }
            #[cfg(not(unix))]
            {
                let _ = operation;
                unavailable()
            }
        }
        Action::GetPolicy => {
            if !state.allow_auth_read {
                return format.error(S::FORBIDDEN, "mqtt-auth:read required");
            }
            #[cfg(unix)]
            {
                access::get(format, &request).await
            }
            #[cfg(not(unix))]
            {
                unavailable()
            }
        }
        Action::ListRetained => {
            let Some(input) = format.body::<admin::ListRetainedRequest>(&request) else {
                return invalid();
            };
            if input.query.len() > 512 || input.query.contains('\0') {
                return invalid();
            }
            match client_request::<admin::ListRetainedResponse>(ClientCommand::ListRetained(input))
                .await
            {
                Some(response) => format.success(response),
                None => unavailable(),
            }
        }
        Action::GetRetained => {
            if !state.allow_retained_read {
                return format.error(S::FORBIDDEN, "retained:read required");
            }
            let Some(input) = format.body::<admin::GetRetainedRequest>(&request) else {
                return invalid();
            };
            if !valid_topic(&input.topic) {
                return invalid();
            }
            match client_request::<admin::GetRetainedResponse>(ClientCommand::GetRetained(input))
                .await
            {
                Some(response) if response.message.is_some() => format.success(response),
                Some(_) => format.error(S::NOT_FOUND, "retained message absent or expired"),
                None => unavailable(),
            }
        }
        Action::PublishRetained | Action::DeleteRetained if !state.allow_retained_write => {
            format.error(S::FORBIDDEN, "retained:write required")
        }
        Action::PublishRetained => {
            // The JSON envelope includes a Base64 encoded MQTT payload.
            let Some(input) =
                format.bounded_body::<admin::PublishRetainedRequest>(&request, 96 * 1024)
            else {
                return invalid();
            };
            if !valid_topic(&input.topic)
                || !matches!(input.qos, Some(0..=2))
                || input.expiry_seconds == Some(0)
                || !(1..=65536).contains(&input.payload.len())
                || (input.expected_version != "new" && input.expected_version.len() != 32)
            {
                return invalid();
            }
            retained_change(format, ClientCommand::PublishRetained(input)).await
        }
        Action::DeleteRetained => {
            let Some(input) = format.body::<admin::DeleteRetainedRequest>(&request) else {
                return invalid();
            };
            if !valid_topic(&input.topic) || input.expected_version.len() != 32 {
                return invalid();
            }
            retained_change(format, ClientCommand::DeleteRetained(input)).await
        }
        Action::ListSubscriptions => {
            let Some(input) = format.body::<admin::ListSubscriptionsRequest>(&request) else {
                return invalid();
            };
            if input.client_id.len() > 128
                || input.filter.len() > 512
                || input.group.len() > 512
                || input.client_id.contains('\0')
                || input.filter.contains('\0')
                || input.group.contains(['/', '+', '#', '\0'])
                || input.qos.is_some_and(|q| q > 2)
            {
                return invalid();
            }
            match client_request::<admin::ListSubscriptionsResponse>(
                ClientCommand::ListSubscriptions(input),
            )
            .await
            {
                Some(response) => format.success(response),
                None => unavailable(),
            }
        }
        Action::SetSubscription | Action::RemoveSubscription if !state.allow_subscription_write => {
            format.error(S::FORBIDDEN, "subscription:write required")
        }
        Action::SetSubscription => {
            let Some(input) = format.body::<admin::SetSubscriptionRequest>(&request) else {
                return invalid();
            };
            if !valid_subscription(&input.client_id, &input.subscription_version, &input.filter)
                || !matches!(input.qos, Some(0..=2))
            {
                return invalid();
            }
            subscription_change(format, ClientCommand::SetSubscription(input)).await
        }
        Action::RemoveSubscription => {
            let Some(input) = format.body::<admin::RemoveSubscriptionRequest>(&request) else {
                return invalid();
            };
            if !valid_subscription(&input.client_id, &input.subscription_version, &input.filter) {
                return invalid();
            }
            subscription_change(format, ClientCommand::RemoveSubscription(input)).await
        }
        Action::ListClients => {
            let Some(input) = format.body::<admin::ListClientsRequest>(&request) else {
                return invalid();
            };
            if input.query.len() > 128
                || input.query.contains('\0')
                || !matches!(
                    input.status.as_str(),
                    "" | "online" | "offline" | "all" | "slow"
                )
                || input
                    .queue_threshold
                    .is_some_and(|n| !(1..=32).contains(&n))
                || input
                    .ack_timeout_ms
                    .is_some_and(|n| !(100..=3_600_000).contains(&n))
            {
                return invalid();
            }
            match client_request::<admin::ListClientsResponse>(ClientCommand::ListClients(input))
                .await
            {
                Some(response) => format.success(response),
                None => unavailable(),
            }
        }
        Action::GetClient => {
            let Some(input) = format.body::<admin::GetClientRequest>(&request) else {
                return invalid();
            };
            if !valid_id(&input.client_id) {
                return invalid();
            }
            match client_request::<admin::GetClientResponse>(ClientCommand::GetClient(input)).await
            {
                Some(response) if response.client.is_some() => format.success(response),
                Some(_) => format.error(S::NOT_FOUND, "client no longer present"),
                None => unavailable(),
            }
        }
        Action::KickClient => {
            if !state.allow_kick {
                return format.error(S::FORBIDDEN, "client:kick required");
            }
            let Some(input) = format.body::<admin::KickClientRequest>(&request) else {
                return invalid();
            };
            if !valid_id(&input.client_id)
                || input.connection_id.len() != 32
                || !input.connection_id.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return invalid();
            }
            match client_request::<admin::KickClientResponse>(ClientCommand::KickClient(input))
                .await
            {
                Some(response) if response.requested => format.success(response),
                Some(_) => format.error(S::CONFLICT, "connection changed or offline"),
                None => unavailable(),
            }
        }
        Action::Overview => match state.broker.overview().await {
            Ok(snapshot) => format.success(snapshot),
            Err(_) => format.error(S::SERVICE_UNAVAILABLE, "broker unavailable"),
        },
        Action::Login => invalid(),
    }
}

pub fn register(routes: &mut Router, state: Arc<AppState>, format: Format) {
    let prefix = match format {
        Format::Json => "/admin/v1",
        Format::Protobuf => "/pb/admin/v1",
    };
    for (name, action) in [
        ("AuthService/Login", Action::Login),
        ("AuthService/Logout", Action::Logout),
        ("AuthService/GetSession", Action::Session),
        ("DiagnosticService/GetContext", Action::Diagnostic),
        ("TraceService/ListTraces", Action::ListTraces),
        ("TraceService/ChangeTrace", Action::ChangeTrace),
        ("MonitorService/GetOverview", Action::Overview),
        ("MonitorService/ListAlarms", Action::ListAlarms),
        ("RuleService/ListRules", Action::ListRules),
        ("RuleService/ListDeliveries", Action::ListDeliveries),
        ("RuleService/ChangeRule", Action::ChangeRule),
        ("RuleService/TestRule", Action::TestRule),
        (
            "MqttAuthService/SetBan",
            Action::ChangePolicy(PolicyAction::Ban),
        ),
        (
            "MqttAuthService/SetAcl",
            Action::ChangePolicy(PolicyAction::Acl),
        ),
        ("MqttAuthService/GetPolicy", Action::GetPolicy),
        (
            "MqttAuthService/CreateAccount",
            Action::ChangePolicy(PolicyAction::Create),
        ),
        (
            "MqttAuthService/ResetPassword",
            Action::ChangePolicy(PolicyAction::Reset),
        ),
        (
            "MqttAuthService/SetAccountEnabled",
            Action::ChangePolicy(PolicyAction::Enabled),
        ),
        ("ClientService/ListClients", Action::ListClients),
        ("ClientService/GetClient", Action::GetClient),
        ("ClientService/KickClient", Action::KickClient),
        ("RetainedService/ListRetained", Action::ListRetained),
        ("RetainedService/GetRetained", Action::GetRetained),
        ("RetainedService/PublishRetained", Action::PublishRetained),
        ("RetainedService/DeleteRetained", Action::DeleteRetained),
        (
            "SubscriptionService/ListSubscriptions",
            Action::ListSubscriptions,
        ),
        (
            "SubscriptionService/SetSubscription",
            Action::SetSubscription,
        ),
        (
            "SubscriptionService/RemoveSubscription",
            Action::RemoveSubscription,
        ),
    ] {
        let path = format!("{prefix}/{name}");
        let state = state.clone();
        let handler = move |request: Request| {
            let state = state.clone();
            async move {
                dispatch(state, request, format, action)
                    .await
                    .with_header("cache-control", "no-store")
            }
        };
        if action.post() {
            routes.post(&path, handler);
        } else {
            routes.get(&path, handler);
        }
    }
}
