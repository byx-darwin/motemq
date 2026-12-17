//! MQTT 3.1.1 and MQTT 5 share authentication, routing and durable sessions.
mod authentication;
use crate::aliases::{Inbound, Outbound};
use authentication::{Reauthentication, scram_data};
use futures_util::FutureExt;
use motemq_core::Secret;
use mqtt_auth::scram;
use mqtt_protocol::{
    self as wire, Authentication, NOT_AUTHORIZED, Packet, QUOTA_EXCEEDED, Version,
};
use mqtt_router::{
    Admission, Decision, Login, Proof, Publication, PublishResult, Registration, Router,
    Subscription, WaitingFor,
};
use std::{
    collections::{HashSet, VecDeque},
    io,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::watch,
    time::timeout,
};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const INITIAL_PUBLISH_BUFFER: usize = 1024;
// Use the advertised QoS window for frames already available on a stream.
// Keep the byte limit independent and never wait to fill a publisher batch.
const MAX_BURST: usize = wire::RECEIVE_MAXIMUM as usize;
const ACK_READ_BUDGET: Duration = Duration::from_millis(1);

// The first publish often bypasses the tiny ACK reader. Poll exactly once.
// Don't keep a large read buffer for a publisher waiting on its first ACK.
fn prime_reader<R: AsyncRead + Unpin>(
    reader: BufReader<R>,
    size: usize,
) -> (BufReader<R>, usize, Option<io::Error>) {
    debug_assert!(reader.buffer().is_empty());
    let mut reader = BufReader::with_capacity(size, reader.into_inner());
    let error = reader.fill_buf().now_or_never().and_then(Result::err);
    if reader.buffer().is_empty() && size > INITIAL_PUBLISH_BUFFER {
        let small = BufReader::with_capacity(INITIAL_PUBLISH_BUFFER, reader.into_inner());
        (small, INITIAL_PUBLISH_BUFFER, error)
    } else {
        (reader, size, error)
    }
}

fn publish_reason(result: PublishResult, qos: u8) -> u8 {
    match result {
        PublishResult::Accepted => 0,
        PublishResult::Denied => NOT_AUTHORIZED,
        PublishResult::RateLimited if qos == 0 => wire::MESSAGE_RATE_TOO_HIGH,
        PublishResult::Rejected | PublishResult::RateLimited => QUOTA_EXCEEDED,
        PublishResult::IdentifierInUse => wire::IDENTIFIER_IN_USE,
        PublishResult::InvalidPayload => wire::PAYLOAD_FORMAT_INVALID,
    }
}

// Offsets are relative to the first unread byte. The leading PUBLISH has
// already been read. Never mutate the alias table or consume a speculative ID.
fn publish_prefix(
    bytes: &[u8],
    version: Version,
    id: u16,
    first: &Publication,
) -> (Vec<(u16, Publication)>, [usize; MAX_BURST]) {
    let mut offsets = [0; MAX_BURST];
    let mut packets = vec![(id, first.clone())];
    let mut used = 0;
    while packets.len() < MAX_BURST
        && let Some((
            Packet::Publish {
                topic,
                id: Some(next),
                payload,
                properties,
                ..
            },
            length,
        )) = wire::buffered_publish(&bytes[used..], version)
        && properties.topic_alias.is_none()
        && !packets.iter().any(|(seen, _)| *seen == next)
    {
        used += length;
        offsets[packets.len()] = used;
        packets.push((
            next,
            Publication {
                topic,
                payload: payload.into(),
                forwarded_properties: properties.forwarded_properties.into(),
                qos: 1,
                expiry: properties.expiry,
                retain: false,
            },
        ));
    }
    (packets, offsets)
}

struct Writer<'a, W> {
    version: Version,
    trace: crate::trace::Session<'a>,
    socket: W,
    close_reason: Option<u8>,
    max_packet: usize,
}

impl<W: AsyncWrite + Unpin> Writer<'_, W> {
    // Only combine successful replies on byte streams. A rejection must
    // retain its reason code (or close a 3.1.1 connection after the prefix).
    async fn send_successes(
        &mut self,
        packets: &[(u16, Publication)],
        results: &[PublishResult],
    ) -> io::Result<bool> {
        // Maximum Packet Size applies to each independent four-byte PUBACK,
        // even when we concatenate several of them in one TCP/TLS write.
        if self.max_packet < 4 || !results.iter().all(|r| matches!(r, PublishResult::Accepted)) {
            return Ok(false);
        }
        let mut replies = [[0; 4]; MAX_BURST];
        let accepted = &mut replies[..results.len()];
        for (dst, (id, _)) in accepted.iter_mut().zip(packets) {
            *dst = wire::success_puback(*id);
        }
        self.write_stream(accepted.as_flattened()).await?;
        Ok(true)
    }

    async fn send(&mut self, packet: &[u8]) -> io::Result<()> {
        if packet.len() > self.max_packet {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.write_stream(packet).await
    }

    async fn write_stream(&mut self, bytes: &[u8]) -> io::Result<()> {
        timeout(IO_TIMEOUT, async {
            self.socket.write_all(bytes).await?;
            self.socket.flush().await
        })
        .await?
    }

    async fn reject(&mut self, reason: u8) -> io::Result<()> {
        if matches!(reason, 0x86 | NOT_AUTHORIZED | 0x8a) {
            self.trace.denied("CONNECT", "", None, reason);
        }
        self.send(&wire::connack(self.version, reason, false))
            .await?;
        self.trace
            .control(false, "CONNACK", Some(self.version.connack_reason(reason)));
        Ok(())
    }

    async fn close(&mut self, reason: u8) -> io::Result<()> {
        self.close_reason = Some(reason);
        if self.version == Version::V311 {
            return Ok(());
        }
        self.send(&[0xe0, 2, reason, 0]).await?;
        self.trace.control(false, "DISCONNECT", Some(reason));
        Ok(())
    }

    async fn release(&mut self, id: u16, reason: u8) -> io::Result<()> {
        let reason = if self.version == Version::V311 {
            0
        } else {
            reason
        };
        self.send(&wire::pubrel(id, reason)).await?;
        self.trace.ack(false, "PUBREL", id, reason);
        Ok(())
    }

    async fn suback(
        &mut self,
        id: u16,
        topics: &[String],
        reasons: &[u8],
        unsubscribe: bool,
    ) -> io::Result<()> {
        self.send(&wire::suback(self.version, id, reasons, unsubscribe))
            .await?;
        self.trace.suback(
            self.version,
            if unsubscribe { "UNSUBACK" } else { "SUBACK" },
            id,
            topics,
            reasons,
        );
        Ok(())
    }
}

async fn subscribe(
    peer: &Registration,
    topic: String,
    options: u8,
    identifier: Option<u32>,
) -> io::Result<u8> {
    if !mqtt_router::valid_filter(&topic) {
        return Ok(0x8f);
    }
    let qos = options & 3;
    let result = peer
        .subscribe(
            topic,
            Subscription {
                qos: qos.into(),
                no_local: options & 4 != 0,
                retain_as_published: options & 8 != 0,
                identifier,
            },
            (options >> 4) & 3,
        )
        .await
        .map_err(io::Error::other)?;
    Ok(match result {
        Decision::Allowed => qos,
        Decision::Denied => NOT_AUTHORIZED,
        Decision::Rejected => QUOTA_EXCEEDED,
    })
}

// A stream write may contain several complete MQTT packets. Keep the first
// incompatible notification in order, including when a stale entry forces
// us to fall back to the original single-packet path.
async fn try_downlink_burst(
    peer: &mut Registration,
    writer: &mut Writer<'_, impl AsyncWrite + Unpin>,
    buffered: &mut VecDeque<Box<mqtt_router::Delivery>>,
    first: &mqtt_router::Delivery,
    bytes: &mut Vec<u8>,
    quota: usize,
) -> io::Result<usize> {
    let limit = writer.max_packet.min(mqtt_router::MAX_BURST_BYTES);
    let original = bytes.len();
    let mut count = 1;
    while count < quota.min(MAX_BURST) && bytes.len() < limit {
        if buffered.len() < count {
            // A direct write already has all its attempts persisted. Never
            // append a later notification to that write.
            if first.sent {
                break;
            }
            let Ok(next) = peer.inbox.try_recv() else {
                break;
            };
            buffered.push_back(next);
        }
        let next = &buffered[count - 1];
        if next.sent != first.sent
            || next.qos2
            || next.id().is_none()
            || next.remaining().is_some()
            || next.payload().len() > limit - bytes.len()
        {
            break;
        }
        let packet = wire::publish(
            &next.topic,
            next.payload(),
            next.id(),
            false,
            false,
            next.retain,
            (writer.version == Version::V5).then(|| next.properties()),
        )?;
        if bytes.len() + packet.len() > limit {
            break;
        }
        bytes.extend_from_slice(&packet);
        count += 1;
    }
    if count == 1 {
        return Ok(0);
    }
    let messages: Vec<_> = std::iter::once(first)
        .chain(buffered.iter().take(count - 1).map(Box::as_ref))
        .collect();
    let Some(permit) = peer
        .prepare_qos1_burst(&messages)
        .await
        .map_err(io::Error::other)?
    else {
        bytes.truncate(original);
        return Ok(0);
    };
    let result = writer.send(bytes).await;
    drop(permit);
    for message in messages {
        if result.is_ok()
            && let Some(id) = message.id()
        {
            peer.acks.sent(id, WaitingFor::Ack);
            // Tracing may have started while the attempt was committing.
            writer.trace.publish(false, &message.topic, Some(id), 1);
        }
        peer.record_write(result.is_ok()).await;
    }
    result?;
    buffered.drain(..count - 1);
    Ok(count)
}

pub struct Context<'a> {
    pub remote: std::net::SocketAddr,
    pub listener: &'a crate::transport::Endpoint,
    pub limits: &'a crate::limits::Limits,
    pub traces: &'a crate::trace::Hub,
    pub alarms: &'a crate::alarms::Center,
    pub router: &'a Router,
    pub password: &'a Secret,
    pub server_keep_alive: Option<u16>,
}

pub async fn serve(
    socket: impl AsyncRead + AsyncWrite + Unpin,
    mut context: Context<'_>,
    certificate: Option<String>,
    mut stop: watch::Receiver<()>,
) -> io::Result<()> {
    let (mut input, output) = tokio::io::split(socket);
    let first = tokio::select! {
        _ = stop.changed() => return Ok(()),
        packet = timeout(IO_TIMEOUT, wire::read(&mut input)) => packet??,
    };
    let (version, request) = first.connect();
    if version == Version::V311 {
        context.server_keep_alive = None;
    }
    let Context {
        limits,
        router,
        password,
        server_keep_alive,
        remote,
        listener,
        traces,
        alarms,
    } = context;
    let mut writer = Writer {
        version,
        trace: crate::trace::Session::new(traces),
        socket: output,
        close_reason: None,
        max_packet: usize::MAX,
    };
    let mut connect = match request {
        Ok(request) => request,
        Err(reason) if version == Version::V311 && !matches!(reason, 0x84..=0x86) => return Ok(()),
        Err(reason) => return writer.reject(reason).await,
    };
    writer.trace.client.clone_from(&connect.id);
    writer.trace.control(true, "CONNECT", None);
    writer.max_packet = connect.max_packet as usize;
    if !limits.connect() {
        return writer.reject(wire::CONNECTION_RATE_EXCEEDED).await;
    }
    // Do not register, restore a session or arm a Will before authentication.
    let (username, proof, final_auth, attempt) = if let Some(auth) = connect.auth.take() {
        if auth.method != scram::METHOD {
            return writer.reject(wire::BAD_AUTH_METHOD).await;
        }
        let Some(challenge) = router.start_scram(&auth.data, certificate.as_deref()).await else {
            // No usable SCRAM identity (including unbound certificates).
            let Some(attempt) = limits.reserve("") else {
                return writer.reject(QUOTA_EXCEEDED).await;
            };
            attempt.fail();
            return writer.reject(NOT_AUTHORIZED).await;
        };
        let Some(check) = limits.reserve(challenge.username()) else {
            return writer.reject(QUOTA_EXCEEDED).await;
        };
        if connect
            .username
            .as_deref()
            .is_some_and(|name| name != challenge.username())
        {
            check.fail();
            return writer.reject(NOT_AUTHORIZED).await;
        }
        // Do not reserve a verification slot while waiting on an untrusted socket.
        drop(check);
        let question = scram_data(challenge.server_first().to_vec()).packet(wire::CONTINUE_AUTH);
        if question.len() > writer.max_packet {
            return writer.reject(0x95).await;
        }
        writer.send(&question).await?;
        writer
            .trace
            .control(false, "AUTH", Some(wire::CONTINUE_AUTH));
        let next = tokio::select! {
            _ = stop.changed() => return Ok(()),
            packet = timeout(IO_TIMEOUT, wire::read(&mut input)) => packet??,
        };
        let response = match next.packet(version) {
            Ok(Packet::Auth(wire::CONTINUE_AUTH, response)) if response.method == scram::METHOD => {
                writer
                    .trace
                    .control(true, "AUTH", Some(wire::CONTINUE_AUTH));
                response
            }
            Ok(Packet::Disconnect { reason, .. }) => {
                writer.trace.control(true, "DISCONNECT", Some(reason));
                return Ok(());
            }
            Ok(_) => return writer.reject(wire::PROTOCOL_ERROR).await,
            Err(reason) => return writer.reject(reason).await,
        };
        let Some(attempt) = limits.reserve(challenge.username()) else {
            return writer.reject(QUOTA_EXCEEDED).await;
        };
        let Some((verified, signature)) = challenge.finish(&response.data) else {
            attempt.fail();
            return writer.reject(NOT_AUTHORIZED).await;
        };
        (
            verified.username().to_owned(),
            Proof::Scram(verified),
            Some(scram_data(signature)),
            attempt,
        )
    } else {
        let username = connect.username.take().unwrap_or_default();
        let Some(attempt) = limits.authenticate(router, &username).await else {
            return writer.reject(QUOTA_EXCEEDED).await;
        };
        let proof = Proof::Password {
            local_ok: username == mqtt_auth::LOCAL && password.matches(&connect.password),
            password: std::mem::take(&mut connect.password),
        };
        (username, proof, None, attempt)
    };
    let endpoint = listener.info();
    let login = Login {
        connection: mqtt_router::Connection {
            version,
            remote,
            transport: endpoint.transport,
            port: endpoint.port,
            keep_alive: server_keep_alive.unwrap_or(connect.keep_alive),
            receive_maximum: connect.receive_max,
            max_packet_size: connect.max_packet,
            scram: final_auth.is_some(),
            clean_start: connect.clean,
        },
        username,
        proof,
        certificate,
    };
    let assigned_len = connect
        .id
        .is_empty()
        .then_some(mqtt_router::ASSIGNED_ID_LEN);
    if version == Version::V5
        && wire::minimum_connack_size(assigned_len, server_keep_alive, final_auth.as_ref())
            > writer.max_packet
    {
        return writer.reject(0x95).await;
    }
    let max_packet = writer.max_packet;
    let admission = router
        .register(
            login,
            std::mem::take(&mut connect.id),
            connect.clean,
            connect.expiry,
            connect.will.take().map(|will| mqtt_router::Will {
                delay: will.delay,
                publication: mqtt_router::Publication {
                    topic: will.topic,
                    payload: will.payload.into(),
                    forwarded_properties: will.forwarded_properties.into(),
                    qos: will.qos.into(),
                    expiry: will.expiry,
                    retain: will.retain,
                },
            }),
            move |m, with_id| {
                version == Version::V311
                    || m.properties().packet_size(&m.topic, m.payload(), with_id) <= max_packet
            },
        )
        .await
        .map_err(io::Error::other)?;
    if matches!(
        admission,
        Admission::InvalidCredentials | Admission::AuthenticationDenied
    ) {
        attempt.fail();
    } else {
        drop(attempt);
    }
    let mut peer = match admission {
        Admission::Connected(peer) => peer,
        Admission::InvalidCredentials => return writer.reject(0x86).await,
        Admission::Banned => return writer.reject(0x8a).await,
        Admission::AuthenticationDenied | Admission::Forbidden => {
            return writer.reject(NOT_AUTHORIZED).await;
        }
        Admission::Busy => return writer.reject(0x89).await,
        Admission::DuplicateId => return writer.reject(0x85).await,
        Admission::Capacity => return writer.reject(QUOTA_EXCEEDED).await,
        Admission::CannotResume => {
            eprintln!("MQTT resume refused: queued packet exceeds the new Maximum Packet Size");
            return writer.reject(0x95).await;
        }
    };
    let result = run(
        input,
        &mut writer,
        connect,
        final_auth,
        context,
        &mut peer,
        &mut stop,
    )
    .await;
    // Count only established sessions. Operator/ACL disconnects, server stop
    // and protocol refusals are separate from a lost transport or heartbeat.
    if writer.close_reason == Some(0x8d)
        || (writer.close_reason.is_none()
            && peer.revoked.borrow().is_none()
            && !stop.has_changed().unwrap_or(true)
            && result.as_ref().is_err_and(|err| {
                matches!(
                    err.kind(),
                    io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::NotConnected
                )
            }))
    {
        alarms.connection_lost();
    }
    peer.disconnect().await.map_err(io::Error::other)?;
    result
}

async fn run(
    input: impl AsyncRead + Unpin,
    writer: &mut Writer<'_, impl AsyncWrite + Unpin>,
    connect: wire::Connect,
    final_auth: Option<Authentication>,
    context: Context<'_>,
    peer: &mut Registration,
    stop: &mut watch::Receiver<()>,
) -> io::Result<()> {
    let Context {
        limits,
        server_keep_alive,
        ..
    } = context;
    let mut reauth = if final_auth.is_some() {
        Reauthentication::Ready
    } else {
        Reauthentication::Disabled
    };
    let version = writer.version;
    let (ack, alias_max) = if version == Version::V311 {
        (wire::connack(version, 0, peer.present), 0)
    } else {
        wire::accepted_connack(
            peer.present,
            writer.max_packet,
            peer.assigned_client_id(),
            server_keep_alive,
            final_auth.as_ref(),
        )
    };
    if let Some(id) = peer.assigned_client_id() {
        writer.trace.client = id.to_owned();
    }
    writer.send(&ack).await?;
    writer.trace.control(false, "CONNACK", Some(0));
    let mut inbound = Inbound::new(alias_max);
    let mut outbound = Outbound::new(connect.topic_alias_maximum);
    let window = usize::from(connect.receive_max).min(32);
    let mut quota = window;
    let stream_bursts = connect.expiry > 0
        && connect.topic_alias_maximum == 0
        && context.listener.upgrade.is_none();
    let mut buffered = VecDeque::new();
    let mut direct = VecDeque::new();
    // PUBREL is a control packet. Resume all in original PUBREC order, even
    // when the peer reconnects with a smaller Receive Maximum.
    for &id in &peer.releases {
        writer.release(id, 0).await?;
        peer.acks
            .sent(id, WaitingFor::Completion { uses_slot: false });
    }
    let mut incoming = HashSet::new();
    // Look ahead at most one window of compact PUBACKs on durable sockets.
    // A one-byte buffer passes nonempty reads through on transient sockets.
    let mut capacity = if connect.expiry > 0 { window * 4 } else { 1 };
    let mut input = BufReader::with_capacity(capacity, input);
    let mut wanted = capacity;
    let mut rejected_tail = 0;

    let seconds = server_keep_alive.unwrap_or(connect.keep_alive);
    let keep_alive = Duration::from_millis(u64::from(seconds) * 1500);
    let deadline = tokio::time::sleep(keep_alive);
    tokio::pin!(deadline);
    loop {
        // Never discard a partial frame by replacing a nonempty reader.
        if capacity < wanted && input.buffer().is_empty() {
            capacity = wanted;
            input = BufReader::with_capacity(capacity, input.into_inner());
        }
        let frame = {
            // Preserve partially read MQTT headers when a routed message arrives.
            let read = wire::read(&mut input);
            tokio::pin!(read);
            loop {
                let revoked = *peer.revoked.borrow();
                if let Some(reason) = revoked {
                    return writer.close(reason).await;
                }
                let first_attempt = !direct.is_empty();
                tokio::select! {
                    _ = peer.revoked.changed() => {
                        let reason = peer.revoked.borrow().unwrap_or(NOT_AUTHORIZED);
                        return writer.close(reason).await;
                    },
                    _ = stop.changed() => return writer.close(wire::SERVER_SHUTTING_DOWN).await,
                    _ = reauth.expired() => return writer.close(NOT_AUTHORIZED).await,
                    _ = &mut deadline, if !keep_alive.is_zero() => return writer.close(0x8d).await,
                    result = &mut read, if !first_attempt => break result?,
                    Some(message) = async {
                        match direct.pop_front().or_else(|| buffered.pop_front()) {
                            Some(message) => Some(message),
                            None => {
                                let _offer = if stream_bursts && quota == window && peer.inbox.is_empty() && !writer.trace.enabled() {
                                    peer.acks.offer_write()
                                } else {
                                    None
                                };
                                peer.inbox.recv().await
                            }
                        }
                    }, if quota > 0 => {
                        let id = message.id();
                        let plain = message.properties();
                        if plain.expiry == Some(0) && !message.sent {
                            if let Some(id) = id { peer.complete(id).await.map_err(io::Error::other)?; }
                            peer.record_write(false).await;
                            continue;
                        }
                        let (topic, properties) = outbound.plan(
                            &message.topic, message.payload(), id.is_some(), plain, writer.max_packet,
                        );
                        // A direct handoff already persisted its attempt with
                        // the enqueue. Only replay on a new socket uses DUP.
                        let reserved = message.sent && !first_attempt && id.is_some_and(|id| peer.acks.take_attempt(id));
                        let dup = message.sent && !first_attempt && !reserved;
                        let mut bytes = wire::publish(topic, message.payload(), id, message.qos2, dup, message.retain, (version == Version::V5).then_some(properties))?;
                        if bytes.len() > writer.max_packet {
                            if let Some(id) = id {peer.complete(id).await.map_err(io::Error::other)?;}
                            peer.record_write(false).await;
                            continue;
                        }
                        let batch = if first_attempt { &mut direct } else { &mut buffered };
                        if stream_bursts && !reserved && quota > 1 && id.is_some() && !dup && !message.qos2
                            && plain.expiry.is_none() && (first_attempt || !writer.trace.enabled())
                            && (!batch.is_empty() || (!first_attempt && !peer.inbox.is_empty()))
                        {
                            let sent = try_downlink_burst(peer, writer, batch, &message, &mut bytes, quota).await?;
                            if sent > 0 {
                                quota -= sent;
                                continue;
                            }
                        }
                        let Some(permit) = peer.prepare_delivery(&message).await.map_err(io::Error::other)? else {
                            continue;
                        };
                        let result = writer.send(&bytes).await;
                        drop(permit);
                        if result.is_ok() && let Some(id) = id {
                            peer.acks.sent(id, if message.qos2 { WaitingFor::Receipt } else { WaitingFor::Ack });
                            quota -= 1;
                        }
                        peer.record_write(result.is_ok()).await;
                        result?;
                        writer.trace.publish(false, &message.topic, id, if message.qos2 { 2 } else { u8::from(id.is_some()) });
                        outbound.sent(&message.topic, properties.topic_alias);
                    }
                }
            }
        };
        let revoked = *peer.revoked.borrow();
        if let Some(reason) = revoked {
            return writer.close(reason).await;
        }
        // Only a complete inbound MQTT packet refreshes the timer. Time spent
        // dispatching it or writing replies must not extend the next interval.
        if !keep_alive.is_zero() {
            deadline
                .as_mut()
                .reset(tokio::time::Instant::now() + keep_alive);
        }
        let frame_len = frame.encoded_len();
        match frame.packet(version) {
            Err(reason) => return writer.close(reason).await,
            Ok(Packet::Disconnect { reason, expiry }) => {
                writer.trace.control(true, "DISCONNECT", Some(reason));
                if connect.expiry == 0 && expiry.is_some_and(|n| n > 0) {
                    return writer.close(wire::PROTOCOL_ERROR).await;
                }
                peer.normal_disconnect = reason == 0;
                peer.disconnect_expiry = expiry;
                return Ok(());
            }
            Ok(Packet::Auth(reason, auth)) => {
                writer.trace.control(true, "AUTH", Some(reason));
                match reauth.exchange(peer, limits, reason, auth).await {
                    Ok((code, reply)) if reply.len() <= writer.max_packet => {
                        writer.send(&reply).await?;
                        writer.trace.control(false, "AUTH", Some(code));
                    }
                    Ok(_) => return writer.close(0x95).await,
                    Err(reason) => return writer.close(reason).await,
                }
            }
            Ok(Packet::Ping) => {
                writer.trace.control(true, "PINGREQ", None);
                writer.send(&[0xd0, 0]).await?;
                writer.trace.control(false, "PINGRESP", None);
            }
            Ok(Packet::Subscribe {
                id,
                identifier,
                filters,
            }) => {
                // Validate all filters before mutating a persistent v3 session.
                if version == Version::V311
                    && filters.iter().any(|(key, _)| !mqtt_auth::valid_filter(key))
                {
                    return writer.close(wire::PROTOCOL_ERROR).await;
                }
                let traced = writer.trace.subscriptions(
                    "SUBSCRIBE",
                    id,
                    filters.iter().map(|(topic, opts)| (topic, Some(opts & 3))),
                );
                if peer.incoming_in_use(id).await {
                    if version == Version::V311 {
                        return writer.close(wire::IDENTIFIER_IN_USE).await;
                    }
                    writer
                        .suback(
                            id,
                            &traced,
                            &vec![wire::IDENTIFIER_IN_USE; filters.len()],
                            false,
                        )
                        .await?;
                    continue;
                }
                let mut reasons = Vec::new();
                for (topic, opts) in filters {
                    reasons.push(subscribe(peer, topic, opts, identifier).await?);
                }
                writer.suback(id, &traced, &reasons, false).await?;
            }
            Ok(Packet::Unsubscribe(id, filters)) => {
                if version == Version::V311
                    && filters.iter().any(|key| !mqtt_auth::valid_filter(key))
                {
                    return writer.close(wire::PROTOCOL_ERROR).await;
                }
                let traced = writer.trace.subscriptions(
                    "UNSUBSCRIBE",
                    id,
                    filters.iter().map(|topic| (topic, None)),
                );
                if peer.incoming_in_use(id).await {
                    if version == Version::V311 {
                        return writer.close(wire::IDENTIFIER_IN_USE).await;
                    }
                    writer
                        .suback(
                            id,
                            &traced,
                            &vec![wire::IDENTIFIER_IN_USE; filters.len()],
                            true,
                        )
                        .await?;
                    continue;
                }
                let mut reasons = Vec::new();
                for topic in filters {
                    reasons.push(if !mqtt_router::valid_filter(&topic) {
                        0x8f
                    } else {
                        match peer.unsubscribe(&topic).await.map_err(io::Error::other)? {
                            Decision::Allowed => 0,
                            Decision::Denied => NOT_AUTHORIZED,
                            Decision::Rejected => 0x11,
                        }
                    });
                }
                writer.suback(id, &traced, &reasons, true).await?;
            }
            Ok(Packet::Publish {
                topic,
                id,
                payload,
                properties,
                retain,
                qos,
            }) => {
                let topic = match inbound.resolve(topic, properties.topic_alias) {
                    Ok(topic) => topic,
                    Err(reason) => return writer.close(reason).await,
                };
                if id.is_some_and(|n| !incoming.contains(&n))
                    && incoming.len() >= usize::from(wire::RECEIVE_MAXIMUM)
                {
                    return writer.close(wire::RECEIVE_EXCEEDED).await;
                }
                writer.trace.publish(true, &topic, id, qos);
                let traced = writer.trace.enabled().then(|| topic.clone());
                let publication = Publication {
                    topic,
                    payload: payload.into(),
                    forwarded_properties: properties.forwarded_properties.into(),
                    qos: qos.into(),
                    expiry: properties.expiry,
                    retain,
                };
                if qos == 1 && !retain {
                    wanted = wanted.max(INITIAL_PUBLISH_BUFFER);
                }
                let mut read_error = None;
                if rejected_tail > 0 {
                    // The rest of a rejected prefix is already buffered. Try
                    // each packet normally without waiting again for capacity.
                    rejected_tail -= 1;
                } else if let Some(id) = id
                    && qos == 1
                    && !retain
                    && traced.is_none()
                    && incoming.is_empty()
                    && writer.max_packet >= 6
                {
                    let burst_bytes = (frame_len * MAX_BURST)
                        .clamp(INITIAL_PUBLISH_BUFFER, mqtt_router::MAX_BURST_BYTES);
                    // Handle the complete first packet even on a subsequent read error.
                    if capacity < INITIAL_PUBLISH_BUFFER && input.buffer().is_empty() {
                        (input, capacity, read_error) = prime_reader(input, burst_bytes);
                    }
                    if input.buffer().first() == Some(&0x32) {
                        let (packets, offsets) =
                            publish_prefix(input.buffer(), version, id, &publication);
                        // A new size or a partial frame may require more room.
                        if packets.len() < MAX_BURST
                            && input.buffer().get(offsets[packets.len() - 1]) == Some(&0x32)
                        {
                            wanted = wanted
                                .max(burst_bytes)
                                .max((capacity * 2).min(mqtt_router::MAX_BURST_BYTES));
                        }
                        let results = peer
                            .publish_qos1_prefix(&packets, |name| limits.publish(name))
                            .await
                            .map_err(io::Error::other)?;
                        if !results.is_empty() {
                            if matches!(results.last(), Some(PublishResult::Rejected)) {
                                rejected_tail = packets.len() - results.len();
                            }
                            input.consume(offsets[results.len() - 1]);
                            if context.listener.upgrade.is_none()
                                && writer.send_successes(&packets, &results).await?
                            {
                                continue;
                            }
                            for ((packet_id, _), result) in packets.iter().zip(results) {
                                let reason = publish_reason(result, 1);
                                if version == Version::V311 && reason != 0 {
                                    return writer.close(reason).await;
                                }
                                writer.send(&wire::puback(*packet_id, reason)).await?;
                            }
                            continue;
                        }
                    }
                }
                let result = peer
                    .publish_if(publication, id, |name| limits.publish(name))
                    .await
                    .map_err(io::Error::other)?;
                let reason = publish_reason(result, qos);
                if reason == NOT_AUTHORIZED
                    && let Some(topic) = &traced
                {
                    writer.trace.denied("PUBLISH", topic, id, reason);
                }
                // MQTT 3.1.1 has no negative publish acknowledgements.
                if version == Version::V311 && reason != 0 {
                    return writer.close(reason).await;
                }
                match id {
                    Some(id) if qos == 2 => {
                        if reason == 0 {
                            incoming.insert(id);
                        }
                        writer.send(&wire::pubrec(id, reason)).await?;
                    }
                    Some(id) if reason == 0 => writer.send(&wire::success_puback(id)).await?,
                    Some(id) => writer.send(&wire::puback(id, reason)).await?,
                    None if reason != 0 => return writer.close(reason).await,
                    None => (),
                }
                if let (Some(topic), Some(id)) = (traced, id) {
                    writer.trace.confirmed(topic, id, qos, reason);
                }
                if let Some(error) = read_error {
                    return Err(error);
                }
            }
            Ok(Packet::PubRel(id, code)) => {
                writer.trace.ack(true, "PUBREL", id, code);
                let known = peer.finish_incoming(id).await.map_err(io::Error::other)?;
                incoming.remove(&id);
                let reason = if known || version == Version::V311 {
                    0
                } else {
                    wire::IDENTIFIER_NOT_FOUND
                };
                writer.send(&wire::pubcomp(id, reason)).await?;
                writer.trace.ack(false, "PUBCOMP", id, reason);
            }
            Ok(Packet::PubAck(id, code)) => {
                writer.trace.ack(true, "PUBACK", id, code);
                if peer.acks.remove(id) != Some(WaitingFor::Ack) {
                    return writer.close(wire::PROTOCOL_ERROR).await;
                }
                // A single downlink write often gets a series of small TCP writes
                // back. Share one deadline across the run, never per PUBACK.
                let mut ids = [0; 32];
                ids[0] = id;
                let mut count = 1;
                let mut read_error = None;
                let mut read_until = None;
                let can_batch =
                    stream_bursts && code == 0 && buffered.is_empty() && !writer.trace.enabled();
                while count < window {
                    if can_batch
                        && input.buffer().is_empty()
                        && quota + count < window
                        && peer.inbox.is_empty()
                    {
                        let until = *read_until
                            .get_or_insert_with(|| tokio::time::Instant::now() + ACK_READ_BUDGET);
                        match tokio::time::timeout_at(until, input.fill_buf()).await {
                            Ok(Ok([])) => read_error = Some(io::ErrorKind::UnexpectedEof.into()),
                            Ok(Err(error)) => read_error = Some(error),
                            _ => {}
                        }
                    }
                    // Leave fragments, control packets and invalid IDs untouched.
                    let Some(next) = wire::compact_puback(input.buffer()) else {
                        break;
                    };
                    if peer.acks.get(next) != Some(WaitingFor::Ack) {
                        break;
                    }
                    peer.acks.remove(next);
                    input.consume(4);
                    writer.trace.ack(true, "PUBACK", next, 0);
                    ids[count] = next;
                    count += 1;
                }
                if code == 0 && input.buffer().is_empty() && read_error.is_none() {
                    let slots = if can_batch {
                        (quota + count).min(window).min(MAX_BURST)
                    } else {
                        0
                    };
                    direct = peer
                        .complete_idle_acks(&ids[..count], slots)
                        .await
                        .map_err(io::Error::other)?;
                } else {
                    peer.complete_many(&ids[..count])
                        .await
                        .map_err(io::Error::other)?;
                }
                if let Some(error) = read_error {
                    return Err(error);
                }
                quota = (quota + count).min(window);
            }
            Ok(Packet::PubRec(id, reason)) => {
                writer.trace.ack(true, "PUBREC", id, reason);
                match peer.acks.get(id) {
                    Some(WaitingFor::Receipt) if reason >= 0x80 => {
                        peer.acks.remove(id);
                        peer.complete(id).await.map_err(io::Error::other)?;
                        quota = (quota + 1).min(window);
                    }
                    Some(WaitingFor::Receipt) => {
                        peer.acks.remove(id);
                        peer.begin_release(id).await.map_err(io::Error::other)?;
                        writer.release(id, 0).await?;
                        peer.acks
                            .sent(id, WaitingFor::Completion { uses_slot: true });
                    }
                    Some(WaitingFor::Completion { .. }) if reason < 0x80 => {
                        writer.release(id, 0).await?;
                    }
                    None if reason < 0x80 => {
                        writer.release(id, wire::IDENTIFIER_NOT_FOUND).await?;
                    }
                    None => (),
                    _ => return writer.close(wire::PROTOCOL_ERROR).await,
                }
            }
            Ok(Packet::PubComp(id, code)) => {
                writer.trace.ack(true, "PUBCOMP", id, code);
                let Some(WaitingFor::Completion { uses_slot }) = peer.acks.remove(id) else {
                    return writer.close(wire::PROTOCOL_ERROR).await;
                };
                peer.finish_release(id).await.map_err(io::Error::other)?;
                // A replayed PUBREL did not consume this connection's PUBLISH slot.
                if uses_slot {
                    quota = (quota + 1).min(window);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn puback_stream_checks_the_size_of_each_packet() -> io::Result<()> {
        let traces = crate::trace::Hub::default();
        let mut writer = Writer {
            version: Version::V5,
            trace: crate::trace::Session::new(&traces),
            socket: Vec::new(),
            close_reason: None,
            max_packet: 16,
        };
        let packets: Vec<_> = (1..=wire::RECEIVE_MAXIMUM)
            .map(|id| (id, Publication::default()))
            .collect();
        let mut results: Vec<_> = packets.iter().map(|_| PublishResult::Accepted).collect();
        assert!(writer.send_successes(&packets, &results).await?);
        let expected: Vec<_> = packets
            .iter()
            .flat_map(|(id, _)| wire::success_puback(*id))
            .collect();
        assert_eq!(writer.socket, expected);

        writer.socket.clear();
        results[17] = PublishResult::Rejected;
        assert!(!writer.send_successes(&packets, &results).await?);
        writer.max_packet = 3;
        assert!(!writer.send_successes(&packets, &results[..1]).await?);
        assert!(writer.socket.is_empty());
        Ok(())
    }
}
