mod browser;
mod queue;
mod source;
mod web;

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Context;
use clap::Parser;
use tokio::sync::{mpsc, watch};
use tracing::info;
use tracing_subscriber::EnvFilter;

use crate::browser::spawn_controller;
use crate::queue::AppSnapshot;
use crate::web::{build_router, AppState};

#[derive(Debug, Parser)]
#[command(name = "view-server", about = "Video view-queue server controlled via Chrome DevTools Protocol")]
struct Args {
    /// Address and port to bind the HTTP/WebSocket server to.
    #[arg(long, env = "BIND_ADDR", default_value = "0.0.0.0:3000")]
    bind: SocketAddr,

    /// Chrome/Chromium remote debugging URL (HTTP or WebSocket endpoint).
    #[arg(long, env = "CDP_URL", default_value = "http://127.0.0.1:9222")]
    cdp_url: String,

    /// Path to a Chrome/Chromium DevToolsActivePort file (useful when remote debugging is enabled via chrome://inspect/#remote-debugging).
    #[arg(long, env = "DEVTOOLS_ACTIVE_PORT")]
    devtools_active_port: Option<PathBuf>,

    /// Base URL the controlled browser uses to load the local /player page for direct video links.
    /// Defaults to http://127.0.0.1:<bind_port>.
    #[arg(long, env = "PLAYER_BASE_URL")]
    player_base_url: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("view_server=info,chromiumoxide=warn")),
        )
        .init();

    let args = Args::parse();
    let player_base_url = args
        .player_base_url
        .unwrap_or_else(|| format!("http://127.0.0.1:{}", args.bind.port()));

    let (cmd_tx, cmd_rx) = mpsc::channel(64);
    let (snapshot_tx, snapshot_rx) = watch::channel(AppSnapshot::default());

    let controller = spawn_controller(
        args.cdp_url.clone(),
        args.devtools_active_port.clone(),
        player_base_url.clone(),
        cmd_rx,
        snapshot_tx,
    );

    let app = build_router(AppState {
        cmd_tx,
        snapshot_rx,
    });

    let listener = tokio::net::TcpListener::bind(args.bind)
        .await
        .with_context(|| format!("Failed to bind to {}", args.bind))?;

    info!(
        bind = %args.bind,
        cdp_url = %args.cdp_url,
        player_base_url = %player_base_url,
        "view-server listening"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("Server error")?;

    controller.abort();
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    info!("Received Ctrl-C; shutting down");
}
