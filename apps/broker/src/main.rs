//! The broker owns the MQTT listeners and live session state, independently of HTTP.
mod alarms;
mod aliases;
mod limits;
mod session;
mod trace;
mod transport;
mod webhooks;
mod websocket;

use anyhow::Result;
use motemq_core::{
    LOCAL, STATUS_HEADER, Secret, admin::GetOverviewResponse, authorize_status, status_port,
};
use mqtt_router::Router;
use prost::Message;
use std::{
    future::poll_fn,
    sync::Arc,
    task::Poll,
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpSocket, TcpStream},
    sync::{Semaphore, watch},
    time::timeout,
};

struct Broker {
    alarms: alarms::Center,
    traces: trace::Hub,
    limits: limits::Limits,
    router: Router,
    started: Instant,
    endpoints: Vec<transport::Endpoint>,
    password: Secret,
    token: Secret,
    server_keep_alive: Option<u16>,
}

impl Broker {
    async fn status(&self, mut socket: TcpStream) -> Result<()> {
        socket.write_all(STATUS_HEADER).await?;
        authorize_status(&mut socket, &self.token).await?;
        let metrics = self.router.metrics().await;
        let snapshot = GetOverviewResponse {
            version: env!("CARGO_PKG_VERSION").into(),
            mqtt_port: self.endpoints[0].port.into(),
            mqtt_listeners: self
                .endpoints
                .iter()
                .map(transport::Endpoint::info)
                .collect(),
            mqtt_transport: self.endpoints[0].transport.label().into(),
            connections: metrics.connections,
            active_alarms: Some(self.alarms.active()),
            subscriptions: metrics.subscriptions,
            published: metrics.published,
            delivered: metrics.delivered,
            dropped: metrics.dropped,
            retained_messages: Some(metrics.retained_messages),
            pending_wills: Some(metrics.pending_wills),
            maximum_qos: Some(2),
            subscription_identifiers_available: Some(
                mqtt_protocol::SUBSCRIPTION_IDENTIFIERS_AVAILABLE,
            ),
            topic_alias_maximum: Some(u32::from(mqtt_protocol::TOPIC_ALIAS_MAXIMUM)),
            mqtt_limits: Some(self.limits.snapshot()),
            mqtt_storage: metrics
                .storage
                .map(|stats| motemq_core::admin::MqttStorage {
                    commits: stats.commits,
                    write_buffer_bytes: stats.write_buffer_bytes,
                    cache_bytes: stats.cache_bytes,
                    pending_deliveries: metrics.pending_deliveries,
                }),
            server_keep_alive_seconds: self.server_keep_alive.map(u32::from),
            shared_subscriptions: Some(metrics.shared_subscriptions),
            shared_consumers: Some(metrics.shared_consumers),
            uptime_seconds: self.started.elapsed().as_secs(),
        };
        socket.write_all(&snapshot.encode_to_vec()).await?;
        Ok(())
    }
}

// Reserve the ports before opening the data directory. A successful TCP
// connection is also the readiness signal for the local control client.
fn reserve(address: std::net::Ipv4Addr, port: u16) -> std::io::Result<TcpSocket> {
    let socket = TcpSocket::new_v4()?;
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind((address, port).into())?;
    Ok(socket)
}

// Rotate the first polled socket so a busy listener cannot starve the others.
async fn accept_mqtt(
    listeners: &[TcpListener],
    next: &mut usize,
) -> std::io::Result<(usize, TcpStream)> {
    poll_fn(|cx| {
        for offset in 0..listeners.len() {
            let index = (*next + offset) % listeners.len();
            if let Poll::Ready(result) = listeners[index].poll_accept(cx) {
                *next = (index + 1) % listeners.len();
                return Poll::Ready(result.map(|(socket, _)| (index, socket)));
            }
        }
        Poll::Pending
    })
    .await
}

fn server_keep_alive() -> Result<Option<u16>> {
    const KEY: &str = "MOTEMQ_SERVER_KEEP_ALIVE";
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("MOTEMQ_SERVER_KEEP") && key != KEY {
            anyhow::bail!("unknown MQTT keep-alive setting, use {KEY}");
        }
    }
    let Some(value) = std::env::var_os(KEY) else {
        return Ok(None);
    };
    let seconds = value
        .to_str()
        .filter(|s| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| anyhow::anyhow!("{KEY} must be an integer from 0 to 65535 seconds"))?;
    Ok(Some(seconds))
}

fn main() -> Result<()> {
    // Poll I/O more frequently when a large commit wakes many sockets.
    // Keep Tokio's normal CPU sizing and TOKIO_WORKER_THREADS override.
    tokio::runtime::Builder::new_multi_thread()
        .event_interval(31)
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> Result<()> {
    let limits = limits::Limits::from_env()?;
    let quiet = limits::setting("MOTEMQ_ALARM_QUIET_SECONDS", 30, 1, 3600)?;
    let server_keep_alive = server_keep_alive()?;
    let endpoints = transport::Endpoint::from_env()?;
    let status_port = status_port()?;
    for (i, endpoint) in endpoints.iter().enumerate() {
        anyhow::ensure!(
            endpoint.port != status_port
                && !endpoints[..i]
                    .iter()
                    .any(|e| e.address == endpoint.address && e.port == endpoint.port),
            "MQTT and status ports must be distinct"
        );
    }
    let data = motemq_core::data_dir();
    let password = Secret::read("MOTEMQ_MQTT_PASSWORD")?;
    let token = Secret::read("MOTEMQ_STATUS_TOKEN")?;
    password.ensure_distinct(&token)?;
    let mqtt = endpoints
        .iter()
        .map(|e| reserve(e.address, e.port))
        .collect::<std::io::Result<Vec<_>>>()?;
    let status = reserve(LOCAL, status_port)?;
    let router = Router::open_with_connection_limit(&data, limits.max_connections as usize).await?;
    let sender = webhooks::Sender::configure(&router).await?;
    let broker = Arc::new(Broker {
        alarms: alarms::Center::open(&router, quiet).await,
        traces: trace::Hub::default(),
        limits,
        router,
        started: Instant::now(),
        endpoints,
        server_keep_alive,
        password,
        token,
    });
    #[cfg(unix)]
    let control = mqtt_auth::control::bind(&data)?;
    let status = status.listen(128)?;
    let mqtt = mqtt
        .into_iter()
        .map(|socket| socket.listen(1024))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut next = 0;
    let mut clock = tokio::time::interval(Duration::from_millis(250));
    clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let (stopping, _) = watch::channel(());
    let mut dispatch = tokio::spawn(webhooks::run(
        sender,
        broker.router.clone(),
        stopping.subscribe(),
    ));
    #[cfg(not(unix))]
    let control = ();
    {
        let broker = broker.clone();
        let mut stop = stopping.subscribe();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(500));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = stop.changed() => return,
                    _ = tick.tick() => {
                        broker.alarms.sample(broker.router.subscriber_pressure().await, broker.limits.snapshot());
                        broker.alarms.flush().await;
                    }
                }
            }
        });
    }
    let controls = Arc::new(Semaphore::new(8));
    let probes = Arc::new(Semaphore::new(16));
    for endpoint in &broker.endpoints {
        let info = endpoint.info();
        println!(
            "MQTT 3.1.1/5.0 listening on {}:{}{}, transport={}, client_certificate={}",
            info.address, info.port, info.path, info.transport, info.mutual_tls
        );
    }
    println!("Local status on {LOCAL}:{status_port}, storage=Fjall");
    loop {
        tokio::select! {
            incoming = accept_mqtt(&mqtt, &mut next) => {
                let (index, socket) = incoming?;
                let Some(permit) = broker.limits.try_connection() else { continue; };
                let broker = broker.clone();
                let stop = stopping.subscribe();
                tokio::spawn(async move {
                    let _permit = permit;
                    let Ok(remote) = socket.peer_addr() else { return; };
                    let context = session::Context {
                        traces: &broker.traces,
                        alarms: &broker.alarms,
                        remote,
                        listener: &broker.endpoints[index],
                        limits: &broker.limits,
                        router: &broker.router,
                        password: &broker.password,
                        server_keep_alive: broker.server_keep_alive,
                    };
                    if let Err(error) = broker.endpoints[index].serve(socket, context, stop).await
                        && error.kind() == std::io::ErrorKind::Other {
                        eprintln!("MQTT session unavailable: {error}");
                    }
                });
            }
            incoming = accept_control(&control) => {
                let socket = incoming?;
                let Ok(permit) = controls.clone().try_acquire_owned() else { continue; };
                let broker = broker.clone();
                let stopping = stopping.subscribe();
                tokio::spawn(async move {
                    let _permit = permit;
                    let _stopping = stopping;
                    handle_control(socket, broker).await;
                });
            }
            incoming = status.accept() => {
                let (socket, _) = incoming?;
                let Ok(permit) = probes.clone().try_acquire_owned() else { continue; };
                let broker = broker.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let _ = timeout(Duration::from_secs(1), broker.status(socket)).await;
                });
            }
            _ = clock.tick() => { broker.traces.expire(); broker.router.checkpoint().await?; },
            result = &mut dispatch => return result?,
            signal = &mut shutdown => {
                signal?;
                drop(mqtt);
                drop(status);
                // Keep the blocking pool alive until all session commits have finished.
                stopping.send_replace(());
                dispatch.await??;
                stopping.closed().await;
                return broker.router.checkpoint().await;
            }
        }
    }
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

#[cfg(unix)]
async fn accept_control(
    listener: &tokio::net::UnixListener,
) -> std::io::Result<tokio::net::UnixStream> {
    listener.accept().await.map(|(socket, _)| socket)
}

#[cfg(unix)]
fn rule_definition(d: motemq_core::admin::RuleDefinition) -> mqtt_router::RuleDefinition {
    mqtt_router::RuleDefinition {
        enabled: d.enabled,
        filter: d.filter,
        target: d.target,
        path: d.path,
        op: d.op,
        operand: d.operand,
        fields: d.fields.into_iter().collect(),
        webhook: d.webhook,
    }
}

#[cfg(unix)]
async fn handle_control(mut socket: tokio::net::UnixStream, broker: Arc<Broker>) {
    let router = &broker.router;
    use mqtt_auth::control;
    if let Ok(command) = control::receive(&mut socket).await {
        // Never cancel an in-progress commit when the CLI exits early.
        use motemq_core::ClientCommand;
        let event = broker.traces.management(&command);
        let response = match command {
            control::Request::Policy(command) => {
                router
                    .control_observed(command, None, |id, key, qos| {
                        broker.traces.revoked("local", id, key, qos)
                    })
                    .await
            }
            control::Request::Checked(input) => {
                router
                    .control_observed(
                        input.change,
                        Some(input.expected_version),
                        |id, key, qos| broker.traces.revoked("admin", id, key, qos),
                    )
                    .await
            }
            control::Request::Clients(cmd) | control::Request::Console { console: cmd } => {
                match cmd {
                    ClientCommand::ListRules(_) => Ok(router.list_rules().await),
                    ClientCommand::ListDeliveries(_) => Ok(router.list_deliveries().await),
                    ClientCommand::TestRule(input) => Ok(match input.definition {
                        Some(d) => rule_definition(d).preview(&input.topic, input.payload),
                        None => serde_json::json!({"result":"invalid"}),
                    }),
                    ClientCommand::ChangeRule(input) => {
                        router
                            .change_rule(
                                &input.name,
                                &input.expected_version,
                                &input.action,
                                input.definition.map(rule_definition),
                            )
                            .await
                    }
                    ClientCommand::ListAlarms(input) => {
                        if input.valid() {
                            serde_json::to_value(broker.alarms.list(input)).map_err(Into::into)
                        } else {
                            Err(anyhow::anyhow!("invalid alarm query"))
                        }
                    }
                    ClientCommand::Trace {
                        workspace,
                        operation,
                    } => serde_json::to_value(broker.traces.handle(workspace, operation))
                        .map_err(Into::into),
                    ClientCommand::ListRetained(input) => {
                        router.list_retained(&input.query, input.page).await
                    }
                    ClientCommand::GetRetained(input) => {
                        use base64::{Engine, engine::general_purpose::STANDARD};
                        let mut reply = serde_json::json!({});
                        if let Some((message, payload)) = router.get_retained(&input.topic).await {
                            reply["message"] = message;
                            reply["payload"] = STANDARD.encode(payload).into();
                        }
                        Ok(reply)
                    }
                    ClientCommand::PublishRetained(input) => {
                        let publication = mqtt_router::Publication {
                            topic: input.topic,
                            payload: input.payload.into(),
                            retain: true,
                            qos: input.qos.unwrap_or(u32::MAX),
                            expiry: input.expiry_seconds,
                            forwarded_properties: Default::default(),
                        };
                        router
                            .publish_retained(publication, &input.expected_version, |name| {
                                broker.limits.publish(name)
                            })
                            .await
                    }
                    ClientCommand::DeleteRetained(input) => {
                        router
                            .delete_retained(&input.topic, &input.expected_version, |name| {
                                broker.limits.publish(name)
                            })
                            .await
                    }
                    ClientCommand::SetSubscription(input) => {
                        let qos = input.qos.unwrap_or(u32::MAX);
                        router
                            .manage_subscription(
                                &input.client_id,
                                &input.subscription_version,
                                &input.filter,
                                Some(qos),
                            )
                            .await
                    }
                    ClientCommand::RemoveSubscription(input) => {
                        router
                            .manage_subscription(
                                &input.client_id,
                                &input.subscription_version,
                                &input.filter,
                                None,
                            )
                            .await
                    }
                    ClientCommand::ListSubscriptions(input) => {
                        router
                            .list_subscriptions(
                                &input.client_id,
                                &input.filter,
                                &input.group,
                                input.qos,
                                input.page,
                            )
                            .await
                    }
                    ClientCommand::ListClients(input) => {
                        router
                            .list_clients(
                                &input.query,
                                &input.status,
                                input.page,
                                input.queue_threshold,
                                input.ack_timeout_ms,
                            )
                            .await
                    }
                    ClientCommand::KickClient(input) => {
                        Ok(router.kick(&input.client_id, &input.connection_id).await)
                    }
                    ClientCommand::GetClient(input) => Ok(router.client(&input.client_id).await),
                }
            }
        };
        if let Some(event) = event {
            broker.traces.outcome(event, &response);
        }
        let _ = control::reply(&mut socket, response).await;
    }
}

#[cfg(not(unix))]
async fn accept_control(_: &()) -> std::io::Result<()> {
    std::future::pending().await
}

#[cfg(not(unix))]
async fn handle_control(_: (), _: Arc<Broker>) {}
