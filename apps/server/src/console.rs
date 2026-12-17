//! Volo-HTTP implementation of the Laravel serve command.

use crate::volo_adapter;
use anyhow::{Context, Error};
use laravel::{Application, console::Console};
use tokio::net::TcpListener;
use tower_http::services::{ServeDir, ServeFile};
use volo::net::DefaultIncoming;
use volo_http::server::Server;

fn web_router(app: Application) -> axum::Router {
    let root = std::path::Path::new("apps/web/dist");
    let index = ServeFile::new(root.join("index.html"));
    // An explicit SPA allowlist keeps unknown management paths and assets at 404.
    axum::Router::new()
        .route_service("/", index.clone())
        .route_service("/overview", index.clone())
        .route_service("/nodes", index.clone())
        .route_service("/clients", index.clone())
        .route_service("/rules", index.clone())
        .route_service("/webhooks", index.clone())
        .route_service("/alarms", index.clone())
        .route_service("/subscriptions", index.clone())
        .route_service("/retained", index.clone())
        .route_service("/authentication", index.clone())
        .route_service("/authorization", index.clone())
        .route_service("/banned-clients", index.clone())
        .route_service("/log-trace", index.clone())
        .route_service("/websocket", index)
        .nest_service("/assets", ServeDir::new(root.join("assets")))
        .fallback_service(app.into_router())
}

/// Run the local management API.
#[derive(clap::Parser)]
#[command(name = "serve")]
pub(crate) struct VoloServe {}

#[laravel::console::command(long_running)]
impl VoloServe {
    async fn handle(self, app: &Application, console: &mut Console) -> laravel::Result<()> {
        let port = app.config().server.port;
        let host = "127.0.0.1";
        let listener = TcpListener::bind((host, port))
            .await
            .with_context(|| format!("failed to listen on {host} port {port}"))?;
        console.line(format!("Listening on {}", listener.local_addr()?));

        let result = Server::new(volo_adapter::LaravelService(web_router(app.clone())))
            .run(DefaultIncoming::from(listener))
            .await;
        result
            .map_err(Error::from_boxed)
            .context("Volo-HTTP server failed")?;
        Ok(())
    }
}
