//! Forwards Volo HTTP requests to the Laravel router without buffering bodies.

use std::{
    convert::Infallible,
    pin::Pin,
    sync::{Mutex, PoisonError},
    task::{Context, Poll},
};

use axum::{
    Router,
    body::{Body as AxumBody, Bytes},
    extract::ConnectInfo,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use motore::Service;
use tower::ServiceExt;
use volo::{context::Context as _, net::Address};
use volo_http::{
    body::Body as VoloBody, context::ServerContext, request::Request, response::Response,
};

/// Volo listener service forwarding into the application router.
#[derive(Debug)]
pub struct LaravelService(pub Router);

impl Service<ServerContext, Request> for LaravelService {
    type Response = Response;
    type Error = Infallible;

    async fn call(
        &self,
        context: &mut ServerContext,
        mut request: Request,
    ) -> Result<Response, Infallible> {
        if let Some(Address::Ip(peer)) = context.rpc_info().caller().address() {
            request.extensions_mut().insert(ConnectInfo(peer));
        }

        let response = self.0.clone().oneshot(request.map(AxumBody::new)).await?;
        Ok(response.map(|body| VoloBody::from_body(SyncBody(Mutex::new(body)))))
    }
}

// Volo requires a Sync body. Hyper polls through an exclusive borrow without locking.
struct SyncBody(Mutex<AxumBody>);

impl HttpBody for SyncBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let body = self
            .get_mut()
            .0
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        Pin::new(body).poll_frame(context)
    }

    fn is_end_stream(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .size_hint()
    }
}
