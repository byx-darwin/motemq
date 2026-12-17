//! MoteMQ management process, adapted from WearBase's Laravel + Volo-HTTP entry point.
mod auth;
mod console;
mod routes;
mod volo_adapter;

use anyhow::Result;
use laravel::{Application, config::Env};
use motemq_core::{Secret, StatusClient, port};
use routes::{AppState, Format};
use std::{process::ExitCode, sync::Arc};

fn local_grant(name: &str) -> Result<bool> {
    match std::env::var_os(name).as_deref() {
        None => Ok(false),
        Some(value) if value == "0" => Ok(false),
        Some(value) if value == "1" && cfg!(unix) => Ok(true),
        _ => anyhow::bail!("{name} must be 0 or 1 and requires Unix for 1"),
    }
}

fn main() -> Result<ExitCode> {
    let api = port("MOTEMQ_API_PORT", 18083)?;
    let broker = StatusClient::from_env()?;
    anyhow::ensure!(api != broker.port, "API and status ports must be distinct");
    let password = Secret::read("MOTEMQ_ADMIN_PASSWORD")?;
    password.ensure_distinct(&broker.token)?;
    let allow_auth_write = local_grant("MOTEMQ_ALLOW_MQTT_AUTH_WRITE")?;
    let allow_rule_write = local_grant("MOTEMQ_ALLOW_RULE_WRITE")?;
    let state = Arc::new(AppState {
        allow_rule_read: local_grant("MOTEMQ_ALLOW_RULE_READ")? || allow_rule_write,
        allow_rule_write,
        allow_auth_read: local_grant("MOTEMQ_ALLOW_MQTT_AUTH_READ")? || allow_auth_write,
        allow_auth_write,
        allow_diagnostic: local_grant("MOTEMQ_ALLOW_DIAGNOSTIC")?,
        allow_retained_read: local_grant("MOTEMQ_ALLOW_RETAINED_READ")?,
        allow_retained_write: local_grant("MOTEMQ_ALLOW_RETAINED_WRITE")?,
        allow_kick: local_grant("MOTEMQ_ALLOW_CLIENT_KICK")?,
        allow_subscription_write: local_grant("MOTEMQ_ALLOW_SUBSCRIPTION_WRITE")?,
        admin: auth::LocalAdmin::new(password),
        broker,
    });
    let env = Env::from_process();
    env.validate()?;
    Ok(Application::configure()
        .replace_env(env)
        .with_env("APP_NAME", "motemq")
        .with_env("APP_URL", format!("http://127.0.0.1:{api}"))
        .with_config(move |config, _| {
            config.server.host = "127.0.0.1".into();
            config.server.port = api;
        })
        .with_commands(|commands, _| {
            commands.add::<console::VoloServe>();
        })
        .with_routing(move |routing, _| {
            let pb = state.clone();
            routing.routes(move |routes| {
                routes.get("/health", || async { "ok" });
                routes::register(routes, pb.clone(), Format::Protobuf);
            });
            let json = state.clone();
            routing.api(move |routes| routes::register(routes, json.clone(), Format::Json));
        })
        .run())
}
