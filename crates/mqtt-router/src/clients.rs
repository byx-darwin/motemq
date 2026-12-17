//! Bounded operator views. Never serialize Session or Delivery: they include payloads.
use super::acks::Oldest;
use super::{Peer, QUEUE_SIZE, Router, now_ms};
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::{cmp::Reverse, net::SocketAddr, time::Instant};

pub(super) const PAGE_SIZE: usize = 20;

pub const DEFAULT_QUEUE_THRESHOLD: u32 = 8;
pub const DEFAULT_ACK_TIMEOUT_MS: u32 = 5000;

pub struct SubscriberPressure {
    pub client_id: String,
    pub connection_id: String,
    pub queued: usize,
    pub oldest: Option<Oldest>,
}

pub struct Connection {
    pub version: mqtt_protocol::Version,
    pub remote: SocketAddr,
    pub transport: String,
    pub port: u32,
    pub keep_alive: u16,
    pub receive_maximum: u16,
    pub max_packet_size: u32,
    pub scram: bool,
    pub clean_start: bool,
}

// Sample once so filtering, ranking and the returned row agree.
struct Downlink {
    queued: usize,
    oldest: Option<Oldest>,
}

impl Downlink {
    fn wait_ms(&self) -> u64 {
        self.oldest.map_or(0, |ack| ack.elapsed_ms)
    }
}

impl Peer {
    fn downlink(&self, now: u64, sampled: Instant) -> Downlink {
        let queued = self
            .session
            .queue
            .iter()
            .filter(|m| !m.sent && !m.expired(now))
            .count();
        let oldest = self.online.as_ref().and_then(|o| o.acks.oldest(sampled));
        Downlink { queued, oldest }
    }

    fn summary(&self, id: &str, downlink: Downlink, has_will: bool) -> Value {
        let session = &self.session;
        let connection = self.online.as_ref().map(|online| {
            let net = &online.connection;
            json!({
                "connectionId": online.connection_id,
                "ip": net.remote.ip().to_string(),
                "peerPort": net.remote.port(),
                "transport": net.transport,
                "protocolVersion": net.version.label(),
                "port": net.port,
                "connectedAtMs": online.connected_at_ms.to_string(),
                "keepAlive": net.keep_alive,
                "receiveMaximum": net.receive_maximum,
                "maxPacketSize": net.max_packet_size,
                "cleanStart": net.clean_start,
                "authentication": if net.scram { mqtt_auth::scram::METHOD } else { "password" },
                "mutualTls": self.certificate.is_some(),
            })
        });
        json!({
            "clientId": id, "username": session.owner,
            "sessionExpiry": session.ttl, "expiresAtMs": session.deadline.map(|t| t.to_string()),
            "subscriptionCount": session.filters.len(),
            "subscriptionVersion": self.subscription_version(),
            "queued":downlink.queued,
            "oldestAck":downlink.oldest.map(|ack| json!({
                "packetId":ack.packet_id, "expected":ack.expected, "elapsedMs":ack.elapsed_ms.to_string(),
            })),
            "inflight":session.queue.iter().filter(|m| m.sent).count() + session.releases.len(),
            "incomingQos2": session.incoming.len(), "connection":connection, "hasWill":has_will,
        })
    }
}

impl Router {
    // Collect across the whole node, independent of management filters and pagination.
    pub async fn subscriber_pressure(&self) -> Vec<SubscriberPressure> {
        let state = self.state.lock().await;
        let now = now_ms();
        let sampled = Instant::now();
        state
            .peers
            .iter()
            .filter_map(|(id, peer)| {
                let online = peer.online.as_ref()?;
                let downlink = peer.downlink(now, sampled);
                Some(SubscriberPressure {
                    client_id: id.clone(),
                    connection_id: online.connection_id.clone(),
                    queued: downlink.queued,
                    oldest: downlink.oldest,
                })
            })
            .collect()
    }

    /// Check the exact connection under the admission lock. The session task
    /// owns cleanup, including Will scheduling and persistence of unsent work.
    pub async fn kick(&self, id: &str, connection_id: &str) -> Value {
        // As with ACL revocation, wait for any authorized write already in progress.
        let _policy = self.policy.write().await;
        let state = self.state.lock().await;
        let requested = state.peers.get(id).is_some_and(|peer| {
            let (Some(online), Some(signal)) = (&peer.online, &peer.revoke) else {
                return false;
            };
            if online.connection_id != connection_id || signal.borrow().is_some() {
                return false;
            }
            signal
                .send(Some(mqtt_protocol::ADMINISTRATIVE_ACTION))
                .is_ok()
        });
        eprintln!("MQTT kick client={id:?} requested={requested}");
        json!({"requested":requested})
    }

    pub async fn list_clients(
        &self,
        query: &str,
        status: &str,
        page: u32,
        queue_threshold: Option<u32>,
        ack_timeout_ms: Option<u32>,
    ) -> Result<Value> {
        let threshold = queue_threshold.unwrap_or(DEFAULT_QUEUE_THRESHOLD) as usize;
        let timeout = ack_timeout_ms.unwrap_or(DEFAULT_ACK_TIMEOUT_MS);
        ensure!(
            query.len() <= 128
                && matches!(status, "" | "all" | "online" | "offline" | "slow")
                && (1..=QUEUE_SIZE).contains(&threshold)
                && (100..=3_600_000).contains(&timeout),
            "invalid client filter"
        );
        let state = self.state.lock().await;
        let now = now_ms();
        let mut rows = Vec::new();
        let sampled = Instant::now();
        let (mut backlogged, mut overdue) = (0usize, 0usize);
        let (mut online, mut offline, mut slow) = (0usize, 0usize, 0usize);
        for (id, peer) in &state.peers {
            if peer.session.expired(now)
                || !(id.contains(query)
                    || peer.session.owner.contains(query)
                    || peer
                        .online
                        .as_ref()
                        .is_some_and(|o| o.connection.remote.ip().to_string().contains(query)))
            {
                continue;
            }
            let downlink = peer.downlink(now, sampled);
            if peer.online.is_some() {
                online += 1;
                let full = downlink.queued >= threshold;
                let late = downlink.wait_ms() >= u64::from(timeout);
                backlogged += usize::from(full);
                overdue += usize::from(late);
                let delayed = full || late;
                slow += usize::from(delayed);
                if status == "offline" || (status == "slow" && !delayed) {
                    continue;
                }
            } else {
                offline += 1;
                if matches!(status, "online" | "slow") {
                    continue;
                }
            }
            rows.push((id, peer, downlink));
        }
        if status == "slow" {
            rows.sort_unstable_by_key(|(id, _, d)| (Reverse(d.wait_ms()), Reverse(d.queued), *id));
        } else {
            rows.sort_unstable_by_key(|(id, _, _)| *id);
        }
        let total = rows.len();
        let page = (page as usize).clamp(1, total.div_ceil(PAGE_SIZE).max(1));
        let clients: Vec<_> = rows
            .into_iter()
            .skip((page - 1) * PAGE_SIZE)
            .take(PAGE_SIZE)
            .map(|(id, peer, downlink)| peer.summary(id, downlink, state.wills.contains_key(id)))
            .collect();
        Ok(
            json!({"clients":clients, "total":total, "online":online, "offline":offline,
            "page":page, "pageSize":PAGE_SIZE, "slow":slow, "queueThreshold":threshold,
            "ackTimeoutMs":timeout, "backlogged":backlogged, "overdue":overdue}),
        )
    }

    pub async fn client(&self, id: &str) -> Value {
        let state = self.state.lock().await;
        let now = now_ms();
        let Some(peer) = state.peers.get(id).filter(|p| !p.session.expired(now)) else {
            return json!({"client":null,"subscriptions":[]});
        };
        let mut filters: Vec<_> = peer.session.filters.iter().collect();
        filters.sort_unstable_by_key(|(key, _)| *key);
        let subscriptions: Vec<_> = filters
            .into_iter()
            .map(|(filter, sub)| {
                json!({
                    "filter":filter,"qos":sub.qos, "noLocal":sub.no_local,
                    "retainAsPublished":sub.retain_as_published,"identifier":sub.identifier,
                })
            })
            .collect();
        json!({"client":peer.summary(id,peer.downlink(now, Instant::now()),state.wills.contains_key(id)),"subscriptions":subscriptions})
    }
}
