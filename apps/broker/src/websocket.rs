//! RFC 6455 transport for the existing MQTT byte-stream codec.
use crate::session;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{Sink, SinkExt, Stream};
use prost::bytes::Bytes;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::watch,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config,
    tungstenite::{
        Error, Message,
        handshake::server::{Callback, ErrorResponse, Request, Response},
        http::{HeaderValue, StatusCode, header},
        protocol::{CloseFrame, WebSocketConfig, frame::coding::CloseCode},
    },
};

const MESSAGE_LIMIT: usize = 256 * 1024;
pub const PATH: &str = "/mqtt";

pub struct Upgrade {
    origins: Vec<String>,
}

fn reject(status: StatusCode) -> ErrorResponse {
    let mut response = ErrorResponse::new(None);
    *response.status_mut() = status;
    response
}

impl Callback for &Upgrade {
    fn on_request(
        self,
        request: &Request,
        mut response: Response,
    ) -> Result<Response, ErrorResponse> {
        if request.uri() != PATH {
            return Err(reject(StatusCode::NOT_FOUND));
        }
        let headers = request.headers();
        let key = headers.get(header::SEC_WEBSOCKET_KEY);
        if headers.get_all(header::HOST).iter().count() != 1
            || headers.get_all(header::SEC_WEBSOCKET_KEY).iter().count() != 1
            || !key.is_some_and(|k| STANDARD.decode(k).is_ok_and(|raw| raw.len() == 16))
        {
            return Err(reject(StatusCode::BAD_REQUEST));
        }
        // Native clients can omit Origin. Browser clients must match an
        // explicit trusted origin, independently of MQTT authentication.
        let mut origins = headers.get_all(header::ORIGIN).iter();
        if let Some(origin) = origins.next()
            && (origins.next().is_some()
                || !self
                    .origins
                    .iter()
                    .any(|s| s.as_bytes() == origin.as_bytes()))
        {
            return Err(reject(StatusCode::FORBIDDEN));
        }
        if !headers
            .get_all(header::SEC_WEBSOCKET_PROTOCOL)
            .iter()
            .any(|h| {
                h.to_str()
                    .is_ok_and(|s| s.split(',').any(|token| token.trim() == "mqtt"))
            })
        {
            return Err(reject(StatusCode::BAD_REQUEST));
        }
        response.headers_mut().insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("mqtt"),
        );
        Ok(response)
    }
}

fn socket_error(error: Error) -> io::Error {
    match error {
        Error::Io(e) => e,
        _ => io::ErrorKind::InvalidData.into(),
    }
}

impl Upgrade {
    pub fn from_env(port: u16, secure: bool) -> anyhow::Result<Self> {
        let origins = match std::env::var("MOTEMQ_WS_ORIGINS") {
            Ok(list) => {
                let mut origins = Vec::new();
                for item in list.split(',').map(str::trim) {
                    let uri: tokio_tungstenite::tungstenite::http::Uri = item
                        .parse()
                        .map_err(|_| anyhow::anyhow!("invalid MOTEMQ_WS_ORIGINS"))?;
                    anyhow::ensure!(
                        matches!(uri.scheme_str(), Some("http" | "https"))
                            && uri.host().is_some()
                            && !item.contains(['*', '@', '?', '#'])
                            && item
                                .split_once("://")
                                .is_some_and(|(_, authority)| !authority.contains('/')),
                        "expected exact HTTP origins in MOTEMQ_WS_ORIGINS"
                    );
                    origins.push(item.to_owned());
                }
                origins
            }
            Err(std::env::VarError::NotPresent) => {
                let api = motemq_core::port("MOTEMQ_API_PORT", 18083)?;
                let scheme = if secure { "https" } else { "http" };
                ["localhost", "127.0.0.1"]
                    .into_iter()
                    .flat_map(|host| {
                        [
                            format!("http://{host}:{api}"),
                            format!("{scheme}://{host}:{port}"),
                        ]
                    })
                    .collect()
            }
            Err(_) => anyhow::bail!("invalid MOTEMQ_WS_ORIGINS"),
        };
        Ok(Self { origins })
    }

    pub async fn serve(
        &self,
        socket: impl AsyncRead + AsyncWrite + Unpin,
        context: session::Context<'_>,
        certificate: Option<String>,
        mut stop: watch::Receiver<()>,
    ) -> io::Result<()> {
        let limits = WebSocketConfig::default()
            .read_buffer_size(8192)
            .write_buffer_size(0)
            .max_write_buffer_size(MESSAGE_LIMIT)
            .max_frame_size(Some(MESSAGE_LIMIT))
            .max_message_size(Some(MESSAGE_LIMIT));
        let handshake = accept_hdr_async_with_config(socket, self, Some(limits));
        let stream = tokio::select! {
            _ = stop.changed() => return Ok(()),
            result = timeout(Duration::from_secs(5), handshake) => result?.map_err(socket_error)?,
        };
        let mut io = BinaryStream {
            stream,
            pending: Bytes::new(),
            close: None,
            peer_closed: false,
        };
        // Never cancel a session during a router commit. The normal session
        // lifecycle owns DISCONNECT, Will scheduling and durable recovery.
        let result = session::serve(&mut io, context, certificate, stop).await;
        let _ = timeout(Duration::from_secs(1), async {
            if io.peer_closed {
                io.stream.flush().await
            } else {
                io.stream.close(io.close).await
            }
        })
        .await;
        result
    }
}

// MQTT 5 §6: a WebSocket message can carry a partial MQTT packet or
// several packets. Keep the unread remainder across MQTT read operations.
struct BinaryStream<S> {
    stream: WebSocketStream<S>,
    pending: Bytes,
    close: Option<CloseFrame>,
    peer_closed: bool,
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for BinaryStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        while this.pending.is_empty() {
            match ready!(Pin::new(&mut this.stream).poll_next(cx)) {
                Some(Ok(Message::Binary(bytes))) => this.pending = bytes,
                // Tungstenite queues PONG and flushes on the next read.
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                None | Some(Ok(Message::Close(_))) => {
                    this.peer_closed = true;
                    return Poll::Ready(Ok(()));
                }
                Some(Ok(_)) => {
                    this.close = Some(CloseFrame {
                        code: CloseCode::Unsupported,
                        reason: "binary MQTT required".into(),
                    });
                    return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
                }
                Some(Err(error)) => {
                    let code = if matches!(error, Error::Capacity(_)) {
                        CloseCode::Size
                    } else {
                        CloseCode::Protocol
                    };
                    this.close = Some(CloseFrame {
                        code,
                        reason: Default::default(),
                    });
                    return Poll::Ready(Err(socket_error(error)));
                }
            }
        }
        buf.put_slice(
            &this
                .pending
                .split_to(buf.remaining().min(this.pending.len())),
        );
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for BinaryStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut ws = Pin::new(&mut self.get_mut().stream);
        ready!(ws.as_mut().poll_ready(cx)).map_err(socket_error)?;
        ws.start_send(Message::Binary(Bytes::copy_from_slice(bytes)))
            .map_err(socket_error)?;
        Poll::Ready(Ok(bytes.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream)
            .poll_flush(cx)
            .map_err(socket_error)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream)
            .poll_close(cx)
            .map_err(socket_error)
    }
}
