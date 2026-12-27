mod browser;
mod jellyfin;
mod queue;
mod source;
mod web;

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{anyhow, Context};
use clap::Parser;
use tokio::sync::{mpsc, watch};
use tracing::info;
use tracing_subscriber::EnvFilter;

use crate::browser::spawn_controller;
use crate::jellyfin::{spawn_jellyfin_client, JellyfinConfig};
use crate::queue::AppSnapshot;
use crate::web::{build_router, AppState};

#[derive(Debug, Parser)]
#[command(
    name = "view-server",
    about = "Video view-queue server controlled via Chrome DevTools Protocol"
)]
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

    /// Disable adopting a suitable already-open browser tab on startup.
    #[arg(long, env = "NO_ADOPT_TAB", default_value_t = false)]
    no_adopt_tab: bool,

    /// Jellyfin server base URL (e.g. http://192.168.1.10:8096). Enables acting as a Jellyfin remote control target.
    #[arg(long, env = "JELLYFIN_URL")]
    jellyfin_url: Option<String>,

    /// Jellyfin access token or API key.
    #[arg(long, env = "JELLYFIN_TOKEN")]
    jellyfin_token: Option<String>,

    /// Jellyfin username (used with /Users/AuthenticateByName when --jellyfin-token is not provided).
    #[arg(long, env = "JELLYFIN_USERNAME")]
    jellyfin_username: Option<String>,

    /// Jellyfin password (used with --jellyfin-username).
    #[arg(long, env = "JELLYFIN_PASSWORD")]
    jellyfin_password: Option<String>,

    /// Optional Jellyfin user ID (auto-resolved via /Users/Me or authentication response if omitted).
    #[arg(long, env = "JELLYFIN_USER_ID")]
    jellyfin_user_id: Option<String>,

    /// Device name shown in Jellyfin's Cast / Play On menu.
    #[arg(long, env = "JELLYFIN_DEVICE_NAME", default_value = "view-server")]
    jellyfin_device_name: String,

    /// Persistent device identifier registered with Jellyfin.
    #[arg(
        long,
        env = "JELLYFIN_DEVICE_ID",
        default_value = "view-server-cdp-client"
    )]
    jellyfin_device_id: String,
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

    let jellyfin_config = if let Some(server_url) = args.jellyfin_url.clone() {
        let has_token = args
            .jellyfin_token
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        let has_username = args
            .jellyfin_username
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if !has_token && !has_username {
            return Err(anyhow!(
                "--jellyfin-url requires either --jellyfin-token or --jellyfin-username"
            ));
        }
        Some(JellyfinConfig {
            server_url,
            token: args.jellyfin_token,
            username: args.jellyfin_username,
            password: args.jellyfin_password,
            user_id: args.jellyfin_user_id,
            device_name: args.jellyfin_device_name,
            device_id: args.jellyfin_device_id,
        })
    } else {
        None
    };

    let (cmd_tx, cmd_rx) = mpsc::channel(64);
    let (snapshot_tx, snapshot_rx) = watch::channel(AppSnapshot::default());

    let (jellyfin_event_tx, jellyfin_event_rx) = if jellyfin_config.is_some() {
        let (tx, rx) = mpsc::unbounded_channel();
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };

    let controller = spawn_controller(
        args.cdp_url.clone(),
        args.devtools_active_port.clone(),
        player_base_url.clone(),
        !args.no_adopt_tab,
        jellyfin_config.is_some(),
        jellyfin_event_tx,
        cmd_rx,
        snapshot_tx,
    );

    let jellyfin_task = match (jellyfin_config, jellyfin_event_rx) {
        (Some(cfg), Some(rx)) => {
            info!(
                server = %cfg.server_url,
                device = %cfg.device_name,
                "Jellyfin remote control client enabled"
            );
            Some(spawn_jellyfin_client(cfg, cmd_tx.clone(), rx))
        }
        _ => None,
    };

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

    if let Some(task) = jellyfin_task {
        task.abort();
    }
    controller.abort();
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    info!("Received Ctrl-C; shutting down");
}
