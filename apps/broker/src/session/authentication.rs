//! SCRAM exchanges belong to a network connection, never to a durable session.
use super::IO_TIMEOUT;
use mqtt_auth::scram::{self, Challenge};
use mqtt_protocol::{self as wire, Authentication, NOT_AUTHORIZED, PROTOCOL_ERROR};
use mqtt_router::Registration;
use tokio::time::Instant;

pub(super) fn scram_data(data: Vec<u8>) -> Authentication {
    Authentication {
        method: scram::METHOD.into(),
        data,
    }
}

pub(super) enum Reauthentication {
    Disabled,
    Ready,
    Waiting(Box<Challenge>, Instant),
}

impl Reauthentication {
    pub(super) async fn expired(&self) {
        match self {
            Self::Waiting(_, deadline) => tokio::time::sleep_until(*deadline).await,
            _ => std::future::pending().await,
        }
    }

    pub(super) async fn exchange(
        &mut self,
        peer: &Registration,
        limits: &crate::limits::Limits,
        reason: u8,
        auth: Authentication,
    ) -> Result<(u8, Vec<u8>), u8> {
        if auth.method != scram::METHOD {
            return Err(PROTOCOL_ERROR);
        }
        if matches!(self, Self::Disabled) {
            return Err(PROTOCOL_ERROR);
        }
        let attempt = limits
            .reserve(peer.username())
            .ok_or(wire::QUOTA_EXCEEDED)?;
        let result = self.step(peer, reason, auth).await;
        if matches!(result, Err(NOT_AUTHORIZED)) {
            attempt.fail();
        }
        result
    }

    async fn step(
        &mut self,
        peer: &Registration,
        reason: u8,
        auth: Authentication,
    ) -> Result<(u8, Vec<u8>), u8> {
        match (reason, std::mem::replace(self, Self::Disabled)) {
            (wire::REAUTHENTICATE, Self::Ready) => {
                let challenge = peer
                    .start_reauthentication(&auth.data)
                    .await
                    .ok_or(NOT_AUTHORIZED)?;
                let reply =
                    scram_data(challenge.server_first().to_vec()).packet(wire::CONTINUE_AUTH);
                *self = Self::Waiting(Box::new(challenge), Instant::now() + IO_TIMEOUT);
                Ok((wire::CONTINUE_AUTH, reply))
            }
            (wire::CONTINUE_AUTH, Self::Waiting(challenge, deadline)) => {
                if Instant::now() >= deadline {
                    return Err(NOT_AUTHORIZED);
                }
                let (verified, signature) = challenge.finish(&auth.data).ok_or(NOT_AUTHORIZED)?;
                if !peer.accepts_reauthentication(verified).await {
                    return Err(NOT_AUTHORIZED);
                }
                *self = Self::Ready;
                Ok((0, scram_data(signature).packet(0)))
            }
            _ => Err(PROTOCOL_ERROR),
        }
    }
}
