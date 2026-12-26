use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use chromiumoxide::cdp::browser_protocol::input::{
    DispatchKeyEventParams, DispatchKeyEventType,
};
use chromiumoxide::cdp::js_protocol::runtime::EvaluateParams;
use chromiumoxide::{Browser, Page};
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use url::{form_urlencoded, Url};

use crate::queue::{
    AppSnapshot, JellyfinPlaybackEvent, PlaybackPhase, PlaybackStatus, PlayerCommand, QueueItem,
    QueueState,
};
use crate::source::VideoSource;

const LOAD_GRACE_PERIOD: Duration = Duration::from_secs(3);
const FULLSCREEN_RETRY_WINDOW: Duration = Duration::from_secs(5);
const STARTUP_WAIT_TIMEOUT: Duration = Duration::from_secs(12);
const STARTUP_POLL_INTERVAL: Duration = Duration::from_millis(300);
const JELLYFIN_PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

fn secs_to_ticks(secs: f64) -> i64 {
    if !secs.is_finite() || secs <= 0.0 {
        return 0;
    }
    (secs * 10_000_000.0).round() as i64
}

fn ticks_to_secs(ticks: i64) -> f64 {
    if ticks <= 0 {
        0.0
    } else {
        ticks as f64 / 10_000_000.0
    }
}

struct JellyfinTracking {
    last_report_at: Instant,
    last_paused: bool,
    last_muted: bool,
    last_volume: u8,
    last_position_secs: f64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PollTelemetry {
    #[serde(default)]
    has_video: bool,
    #[serde(default)]
    paused: bool,
    #[serde(default)]
    ended: bool,
    current_time: Option<f64>,
    duration: Option<f64>,
    #[serde(default)]
    is_fullscreen: bool,
    #[serde(default)]
    is_ad: bool,
    volume: Option<f64>,
    #[serde(default)]
    muted: bool,
    title: Option<String>,
    error: Option<String>,
}

pub struct BrowserController {
    cdp_url: String,
    devtools_active_port: Option<PathBuf>,
    local_player_base_url: String,
    browser: Option<Browser>,
    handler_task: Option<JoinHandle<()>>,
    connected_flag: Arc<AtomicBool>,
    page: Option<Page>,
}

impl BrowserController {
    pub fn new(
        cdp_url: String,
        devtools_active_port: Option<PathBuf>,
        local_player_base_url: String,
    ) -> Self {
        Self {
            cdp_url,
            devtools_active_port,
            local_player_base_url: local_player_base_url.trim_end_matches('/').to_string(),
            browser: None,
            handler_task: None,
            connected_flag: Arc::new(AtomicBool::new(false)),
            page: None,
        }
    }

    pub fn is_connected(&self) -> bool {
        self.browser.is_some() && self.connected_flag.load(Ordering::SeqCst)
    }

    fn mark_disconnected(&mut self) {
        self.connected_flag.store(false, Ordering::SeqCst);
        self.browser = None;
        self.page = None;
        if let Some(task) = self.handler_task.take() {
            task.abort();
        }
    }

    pub async fn ensure_connected(&mut self) -> Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        self.mark_disconnected();

        let (active_url, (browser, mut handler)) = if self.devtools_active_port.is_some() {
            let Some((ws_url, path)) = resolve_ws_from_active_port(
                &self.cdp_url,
                self.devtools_active_port.as_deref(),
                &[],
            )?
            else {
                return Err(anyhow!("Could not resolve WebSocket URL from DevToolsActivePort"));
            };
            info!(
                active_port_file = %path.display(),
                ws_url = %ws_url,
                "Connecting via DevToolsActivePort (if Chrome shows an Allow Remote Debugging dialog, approve it)"
            );
            let pair = Browser::connect(&ws_url).await.with_context(|| {
                format!(
                    "Failed to connect to Chrome CDP via DevToolsActivePort {} ({ws_url})",
                    path.display()
                )
            })?;
            (ws_url, pair)
        } else {
            match Browser::connect(&self.cdp_url).await {
                Ok(pair) => (self.cdp_url.clone(), pair),
                Err(direct_err) if self.cdp_url.starts_with("http") => {
                    let candidates = default_devtools_active_port_candidates();
                    match resolve_ws_from_active_port(&self.cdp_url, None, &candidates) {
                        Ok(Some((ws_url, path))) => {
                            info!(
                                cdp_url = %self.cdp_url,
                                active_port_file = %path.display(),
                                ws_url = %ws_url,
                                "HTTP discovery failed ({direct_err}); connecting via DevToolsActivePort (if Chrome shows an Allow Remote Debugging dialog, approve it)"
                            );
                            let pair = Browser::connect(&ws_url).await.with_context(|| {
                                format!(
                                    "Failed to connect to Chrome CDP at {} (HTTP error: {direct_err}) and via DevToolsActivePort {} ({ws_url})",
                                    self.cdp_url,
                                    path.display()
                                )
                            })?;
                            (ws_url, pair)
                        }
                        Ok(None) => {
                            return Err(direct_err).with_context(|| {
                                format!("Failed to connect to Chrome CDP at {}", self.cdp_url)
                            });
                        }
                        Err(fallback_err) => {
                            return Err(direct_err).with_context(|| {
                                format!(
                                    "Failed to connect to Chrome CDP at {} (DevToolsActivePort fallback error: {fallback_err:#})",
                                    self.cdp_url
                                )
                            });
                        }
                    }
                }
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("Failed to connect to Chrome CDP at {}", self.cdp_url)
                    });
                }
            }
        };

        let connected_flag = Arc::new(AtomicBool::new(true));
        let task_flag = Arc::clone(&connected_flag);
        let log_url = active_url.clone();

        let handler_task = tokio::spawn(async move {
            while let Some(event) = handler.next().await {
                if let Err(err) = event {
                    warn!(cdp_url = %log_url, error = %err, "CDP handler error; marking disconnected");
                    break;
                }
            }
            task_flag.store(false, Ordering::SeqCst);
            info!(cdp_url = %log_url, "CDP handler stream ended");
        });

        self.connected_flag = connected_flag;
        self.browser = Some(browser);
        self.handler_task = Some(handler_task);
        info!(cdp_url = %active_url, "Connected to Chrome CDP");
        Ok(())
    }

    async fn ensure_page(&mut self) -> Result<Page> {
        self.ensure_connected().await?;

        if let Some(page) = self.page.clone() {
            if page.url().await.is_ok() {
                return Ok(page);
            }
            warn!("Controlled page is no longer reachable; opening a new tab");
            self.page = None;
        }

        let browser = self
            .browser
            .as_ref()
            .ok_or_else(|| anyhow!("CDP browser handle unavailable"))?;
        let page = browser
            .new_page("about:blank")
            .await
            .context("Failed to open new controlled browser tab")?;
        if let Err(err) = page.bring_to_front().await {
            debug!(error = %err, "bring_to_front returned error");
        }
        self.page = Some(page.clone());
        Ok(page)
    }

    fn player_url_for(&self, item: &QueueItem) -> String {
        match item.source {
            VideoSource::YouTube | VideoSource::Twitch => item.url.clone(),
            VideoSource::DirectVideo => {
                let query = form_urlencoded::Serializer::new(String::new())
                    .append_pair("src", &item.url)
                    .append_pair("id", &item.id.to_string())
                    .finish();
                format!("{}/player?{}", self.local_player_base_url, query)
            }
            VideoSource::Jellyfin => {
                if let Some(meta) = &item.jellyfin {
                    let mut serializer = form_urlencoded::Serializer::new(String::new());
                    serializer.append_pair("src", &meta.stream_url);
                    serializer.append_pair("id", &item.id.to_string());
                    if meta.start_position_ticks > 0 {
                        serializer.append_pair(
                            "start",
                            &format!("{:.3}", ticks_to_secs(meta.start_position_ticks)),
                        );
                    }
                    if let Some(sub) = &meta.subtitle_url {
                        serializer.append_pair("sub", sub);
                    }
                    if let Some(title) = &item.title {
                        serializer.append_pair("title", title);
                    }
                    format!("{}/player?{}", self.local_player_base_url, serializer.finish())
                } else {
                    let query = form_urlencoded::Serializer::new(String::new())
                        .append_pair("src", &item.url)
                        .append_pair("id", &item.id.to_string())
                        .finish();
                    format!("{}/player?{}", self.local_player_base_url, query)
                }
            }
        }
    }

    pub async fn open_item(&mut self, item: &QueueItem) -> Result<()> {
        let page = self.ensure_page().await?;
        let target_url = self.player_url_for(item);

        info!(
            id = %item.id,
            source = ?item.source,
            target_url = %target_url,
            "Navigating controlled browser tab"
        );

        page.goto(&target_url)
            .await
            .with_context(|| format!("Failed to navigate to {target_url}"))?;

        if let Err(err) = page.bring_to_front().await {
            debug!(error = %err, "bring_to_front returned error after navigation");
        }

        self.prepare_playback(&page, item.source).await?;
        Ok(())
    }

    async fn prepare_playback(&self, page: &Page, source: VideoSource) -> Result<()> {
        let deadline = Instant::now() + STARTUP_WAIT_TIMEOUT;
        let selector = match source {
            VideoSource::DirectVideo | VideoSource::Jellyfin => "#player",
            VideoSource::YouTube | VideoSource::Twitch => "video",
        };

        let probe_js = format!("Boolean(document.querySelector('{selector}'))");
        let mut found = false;
        while Instant::now() < deadline {
            if let Ok(Some(val)) = eval_with_gesture(page, &probe_js).await {
                if val.as_bool() == Some(true) {
                    found = true;
                    break;
                }
            }
            tokio::time::sleep(STARTUP_POLL_INTERVAL).await;
        }

        if !found {
            warn!(source = ?source, "Timed out waiting for video element; continuing to poll");
        }

        let start_js = start_playback_script(source);
        if let Err(err) = eval_with_gesture(page, start_js).await {
            warn!(source = ?source, error = %err, "Initial playback script failed");
        }

        if matches!(source, VideoSource::YouTube | VideoSource::Twitch) && !is_fullscreen(page).await
        {
            if let Err(err) = dispatch_key_f(page).await {
                debug!(source = ?source, error = %err, "Fallback 'f' key dispatch failed");
            }
        }

        Ok(())
    }

    async fn poll_playback(&mut self, source: VideoSource) -> Result<PollTelemetry> {
        let Some(page) = self.page.clone() else {
            return Err(anyhow!("No active controlled tab"));
        };
        let js = telemetry_script(source);
        let value = eval_with_gesture(&page, js).await?;
        let Some(val) = value else {
            return Ok(PollTelemetry::default());
        };
        serde_json::from_value(val).context("Failed to deserialize playback telemetry")
    }

    pub async fn toggle_play_pause(&mut self) -> Result<()> {
        let Some(page) = self.page.clone() else {
            return Err(anyhow!("No active controlled tab"));
        };
        let js = r#"(() => {
            const v = document.querySelector('video');
            if (!v) return false;
            if (v.paused) {
                v.play().catch(() => {});
            } else {
                v.pause();
            }
            return true;
        })()"#;
        eval_with_gesture(&page, js).await?;
        Ok(())
    }

    pub async fn set_paused(&mut self, paused: bool) -> Result<()> {
        let Some(page) = self.page.clone() else {
            return Err(anyhow!("No active controlled tab"));
        };
        let js = if paused {
            "(() => { const v = document.querySelector('video'); if (!v) return false; v.pause(); return true; })()"
        } else {
            "(() => { const v = document.querySelector('video'); if (!v) return false; v.play().catch(() => {}); return true; })()"
        };
        eval_with_gesture(&page, js).await?;
        Ok(())
    }

    pub async fn seek(&mut self, position_secs: f64) -> Result<()> {
        let Some(page) = self.page.clone() else {
            return Err(anyhow!("No active controlled tab"));
        };
        let target = position_secs.max(0.0);
        let js = format!(
            "(() => {{ const v = document.querySelector('video'); if (!v) return false; v.currentTime = {target:.3}; return true; }})()"
        );
        eval_with_gesture(&page, &js).await?;
        Ok(())
    }

    pub async fn set_volume(&mut self, level: u8) -> Result<()> {
        let Some(page) = self.page.clone() else {
            return Err(anyhow!("No active controlled tab"));
        };
        let vol = (level.min(100) as f64) / 100.0;
        let js = format!(
            "(() => {{ const v = document.querySelector('video'); if (!v) return false; v.volume = {vol:.3}; v.muted = false; return true; }})()"
        );
        eval_with_gesture(&page, &js).await?;
        Ok(())
    }

    pub async fn adjust_volume(&mut self, delta: i8) -> Result<()> {
        let Some(page) = self.page.clone() else {
            return Err(anyhow!("No active controlled tab"));
        };
        let step = (delta as f64) / 100.0;
        let js = format!(
            "(() => {{ const v = document.querySelector('video'); if (!v) return false; v.volume = Math.min(1, Math.max(0, v.volume + ({step:.3}))); v.muted = false; return true; }})()"
        );
        eval_with_gesture(&page, &js).await?;
        Ok(())
    }

    pub async fn set_muted(&mut self, muted: Option<bool>) -> Result<()> {
        let Some(page) = self.page.clone() else {
            return Err(anyhow!("No active controlled tab"));
        };
        let js = match muted {
            Some(true) => {
                "(() => { const v = document.querySelector('video'); if (!v) return false; v.muted = true; return true; })()"
            }
            Some(false) => {
                "(() => { const v = document.querySelector('video'); if (!v) return false; v.muted = false; return true; })()"
            }
            None => {
                "(() => { const v = document.querySelector('video'); if (!v) return false; v.muted = !v.muted; return true; })()"
            }
        };
        eval_with_gesture(&page, js).await?;
        Ok(())
    }

    pub async fn request_fullscreen(&mut self, source: VideoSource, toggle: bool) -> Result<()> {
        let Some(page) = self.page.clone() else {
            return Err(anyhow!("No active controlled tab"));
        };

        if toggle && is_fullscreen(&page).await {
            let exit_js = "document.exitFullscreen && document.exitFullscreen().catch(() => {})";
            eval_with_gesture(&page, exit_js).await?;
            return Ok(());
        }

        let js = fullscreen_script(source);
        eval_with_gesture(&page, js).await?;

        if matches!(source, VideoSource::YouTube | VideoSource::Twitch) {
            tokio::time::sleep(Duration::from_millis(150)).await;
            if !is_fullscreen(&page).await {
                dispatch_key_f(&page).await?;
            }
        }

        Ok(())
    }

    pub async fn stop(&mut self) -> Result<()> {
        let Some(page) = self.page.clone() else {
            return Ok(());
        };
        if let Err(err) = page.goto("about:blank").await {
            warn!(error = %err, "Failed to navigate controlled tab to about:blank");
            return Err(err.into());
        }
        Ok(())
    }
}

async fn eval_with_gesture(page: &Page, expression: &str) -> Result<Option<serde_json::Value>> {
    let params = EvaluateParams::builder()
        .expression(expression)
        .user_gesture(true)
        .await_promise(true)
        .return_by_value(true)
        .build()
        .map_err(anyhow::Error::msg)?;

    let res = page.execute(params).await?;
    Ok(res.result.result.value)
}

async fn is_fullscreen(page: &Page) -> bool {
    eval_with_gesture(page, "Boolean(document.fullscreenElement)")
        .await
        .ok()
        .flatten()
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

async fn dispatch_key_f(page: &Page) -> Result<()> {
    let key_down = DispatchKeyEventParams::builder()
        .r#type(DispatchKeyEventType::KeyDown)
        .key("f")
        .code("KeyF")
        .windows_virtual_key_code(70)
        .native_virtual_key_code(70)
        .build()
        .map_err(anyhow::Error::msg)?;
    page.execute(key_down).await?;

    let key_up = DispatchKeyEventParams::builder()
        .r#type(DispatchKeyEventType::KeyUp)
        .key("f")
        .code("KeyF")
        .windows_virtual_key_code(70)
        .native_virtual_key_code(70)
        .build()
        .map_err(anyhow::Error::msg)?;
    page.execute(key_up).await?;
    Ok(())
}

fn start_playback_script(source: VideoSource) -> &'static str {
    match source {
        VideoSource::YouTube => {
            r#"(() => {
                const autonav = document.querySelector('.ytp-autonav-toggle-button[aria-checked="true"]');
                if (autonav) autonav.click();
                const v = document.querySelector('video');
                if (v) { v.play().catch(() => {}); }
                if (!document.fullscreenElement) {
                    const fsBtn = document.querySelector('.ytp-fullscreen-button');
                    if (fsBtn) {
                        fsBtn.click();
                    } else {
                        const target = document.querySelector('#movie_player') || v;
                        if (target && target.requestFullscreen) {
                            target.requestFullscreen().catch(() => {});
                        }
                    }
                }
                return true;
            })()"#
        }
        VideoSource::Twitch => {
            r#"(() => {
                const gate = document.querySelector(
                    'button[data-a-target="player-overlay-mature-accept"], button[data-a-target="content-classification-gate-overlay-start-watching-button"]'
                );
                if (gate) gate.click();
                const v = document.querySelector('video');
                if (v) { v.play().catch(() => {}); }
                if (!document.fullscreenElement) {
                    const fsBtn = document.querySelector('button[data-a-target="player-fullscreen-button"]');
                    if (fsBtn) {
                        fsBtn.click();
                    } else {
                        const target = document.querySelector('.video-player__container') || v;
                        if (target && target.requestFullscreen) {
                            target.requestFullscreen().catch(() => {});
                        }
                    }
                }
                return true;
            })()"#
        }
        VideoSource::DirectVideo | VideoSource::Jellyfin => {
            r#"(() => {
                const v = document.querySelector('#player');
                if (!v) return false;
                v.play().catch(() => {});
                if (!document.fullscreenElement && v.requestFullscreen) {
                    v.requestFullscreen().catch(() => {});
                }
                return true;
            })()"#
        }
    }
}

fn fullscreen_script(source: VideoSource) -> &'static str {
    match source {
        VideoSource::YouTube => {
            r#"(() => {
                if (document.fullscreenElement) return true;
                const fsBtn = document.querySelector('.ytp-fullscreen-button');
                if (fsBtn) { fsBtn.click(); return true; }
                const target = document.querySelector('#movie_player') || document.querySelector('video');
                if (target && target.requestFullscreen) {
                    target.requestFullscreen().catch(() => {});
                    return true;
                }
                return false;
            })()"#
        }
        VideoSource::Twitch => {
            r#"(() => {
                if (document.fullscreenElement) return true;
                const fsBtn = document.querySelector('button[data-a-target="player-fullscreen-button"]');
                if (fsBtn) { fsBtn.click(); return true; }
                const target = document.querySelector('.video-player__container') || document.querySelector('video');
                if (target && target.requestFullscreen) {
                    target.requestFullscreen().catch(() => {});
                    return true;
                }
                return false;
            })()"#
        }
        VideoSource::DirectVideo | VideoSource::Jellyfin => {
            r#"(() => {
                if (document.fullscreenElement) return true;
                const v = document.querySelector('#player') || document.querySelector('video');
                if (v && v.requestFullscreen) {
                    v.requestFullscreen().catch(() => {});
                    return true;
                }
                return false;
            })()"#
        }
    }
}

fn telemetry_script(source: VideoSource) -> &'static str {
    match source {
        VideoSource::YouTube => {
            r#"(() => {
                const v = document.querySelector('video');
                const isAd = Boolean(document.querySelector('#movie_player.ad-showing'));
                const rawTitle = document.title || '';
                const title = rawTitle.endsWith(' - YouTube') ? rawTitle.slice(0, -10) : rawTitle;
                return {
                    hasVideo: Boolean(v),
                    paused: v ? v.paused : false,
                    ended: v ? v.ended : false,
                    currentTime: v && Number.isFinite(v.currentTime) ? v.currentTime : null,
                    duration: v && Number.isFinite(v.duration) ? v.duration : null,
                    isFullscreen: Boolean(document.fullscreenElement),
                    isAd,
                    volume: v && Number.isFinite(v.volume) ? v.volume : null,
                    muted: v ? Boolean(v.muted) : false,
                    title: title || null,
                    error: null
                };
            })()"#
        }
        VideoSource::Twitch => {
            r#"(() => {
                const v = document.querySelector('video');
                const rawTitle = document.title || '';
                const title = rawTitle.endsWith(' - Twitch') ? rawTitle.slice(0, -9) : rawTitle;
                return {
                    hasVideo: Boolean(v),
                    paused: v ? v.paused : false,
                    ended: v ? v.ended : false,
                    currentTime: v && Number.isFinite(v.currentTime) ? v.currentTime : null,
                    duration: v && Number.isFinite(v.duration) ? v.duration : null,
                    isFullscreen: Boolean(document.fullscreenElement),
                    isAd: false,
                    volume: v && Number.isFinite(v.volume) ? v.volume : null,
                    muted: v ? Boolean(v.muted) : false,
                    title: title || null,
                    error: null
                };
            })()"#
        }
        VideoSource::DirectVideo | VideoSource::Jellyfin => {
            r#"(() => {
                const v = document.querySelector('#player') || document.querySelector('video');
                return {
                    hasVideo: Boolean(v),
                    paused: v ? v.paused : false,
                    ended: v ? v.ended : false,
                    currentTime: v && Number.isFinite(v.currentTime) ? v.currentTime : null,
                    duration: v && Number.isFinite(v.duration) ? v.duration : null,
                    isFullscreen: Boolean(document.fullscreenElement),
                    isAd: false,
                    volume: v && Number.isFinite(v.volume) ? v.volume : null,
                    muted: v ? Boolean(v.muted) : false,
                    title: null,
                    error: window.__playerError || null
                };
            })()"#
        }
    }
}

fn parse_devtools_active_port(contents: &str) -> Result<(u16, String)> {
    let mut lines = contents.lines();
    let port_line = lines
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("DevToolsActivePort is missing port on line 1"))?;
    let port: u16 = port_line
        .parse()
        .with_context(|| format!("Invalid port '{port_line}' in DevToolsActivePort"))?;

    let ws_path = lines
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("DevToolsActivePort is missing WebSocket path on line 2"))?;
    if !ws_path.starts_with('/') {
        return Err(anyhow!(
            "Invalid WebSocket path '{ws_path}' in DevToolsActivePort (expected leading '/')"
        ));
    }

    Ok((port, ws_path.to_string()))
}

fn default_devtools_active_port_candidates() -> Vec<PathBuf> {
    let config_root = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")));

    let Some(root) = config_root else {
        return Vec::new();
    };

    [
        "google-chrome",
        "google-chrome-beta",
        "google-chrome-unstable",
        "chromium",
        "BraveSoftware/Brave-Browser",
        "vivaldi",
        "microsoft-edge",
    ]
    .into_iter()
    .map(|dir| root.join(dir).join("DevToolsActivePort"))
    .collect()
}

fn is_loopback_host(host: &str) -> bool {
    matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]")
}

fn resolve_ws_from_active_port(
    cdp_url: &str,
    explicit_path: Option<&Path>,
    candidates: &[PathBuf],
) -> Result<Option<(String, PathBuf)>> {
    if let Some(path) = explicit_path {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read DevToolsActivePort at {}", path.display()))?;
        let (port, ws_path) = parse_devtools_active_port(&contents)
            .with_context(|| format!("Failed to parse {}", path.display()))?;
        let host = Url::parse(cdp_url)
            .ok()
            .and_then(|u| u.host_str().map(str::to_owned))
            .unwrap_or_else(|| "127.0.0.1".to_string());
        return Ok(Some((format!("ws://{host}:{port}{ws_path}"), path.to_path_buf())));
    }

    let Ok(parsed) = Url::parse(cdp_url) else {
        return Ok(None);
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return Ok(None);
    }
    let Some(host) = parsed.host_str() else {
        return Ok(None);
    };
    if !is_loopback_host(host) {
        return Ok(None);
    }
    let Some(target_port) = parsed.port_or_known_default() else {
        return Ok(None);
    };

    for candidate in candidates {
        let Ok(contents) = std::fs::read_to_string(candidate) else {
            continue;
        };
        let Ok((port, ws_path)) = parse_devtools_active_port(&contents) else {
            continue;
        };
        if port == target_port {
            return Ok(Some((
                format!("ws://{host}:{port}{ws_path}"),
                candidate.clone(),
            )));
        }
    }

    Ok(None)
}

pub fn spawn_controller(
    cdp_url: String,
    devtools_active_port: Option<PathBuf>,
    local_player_base_url: String,
    jellyfin_enabled: bool,
    jellyfin_event_tx: Option<mpsc::UnboundedSender<JellyfinPlaybackEvent>>,
    mut cmd_rx: mpsc::Receiver<PlayerCommand>,
    snapshot_tx: watch::Sender<AppSnapshot>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut queue = QueueState::default();
        let mut browser = BrowserController::new(cdp_url, devtools_active_port, local_player_base_url);
        let mut status = PlaybackStatus {
            jellyfin_enabled,
            ..PlaybackStatus::default()
        };
        let mut item_started_at: Option<Instant> = None;
        let mut jf_tracking: Option<JellyfinTracking> = None;

        // Initial connection attempt (non-fatal if browser isn't up yet).
        if let Err(err) = browser.ensure_connected().await {
            warn!(error = format!("{err:#}"), "Initial CDP connection failed; will retry in background");
        }
        status.cdp_connected = browser.is_connected();
        publish(&snapshot_tx, &status, &queue);

        let mut poll_tick = tokio::time::interval(Duration::from_secs(1));
        poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let mut reconnect_tick = tokio::time::interval(Duration::from_secs(3));
        reconnect_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                maybe_cmd = cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        info!("Command channel closed; shutting down controller");
                        break;
                    };
                    match cmd {
                        PlayerCommand::Enqueue { url, title, reply } => {
                            let res = queue.enqueue(&url, title);
                            let should_autostart = res.is_ok()
                                && status.current.is_none()
                                && matches!(status.phase, PlaybackPhase::Idle | PlaybackPhase::Error);
                            let _ = reply.send(res);
                            if should_autostart {
                                if let Some(next) = queue.take_next() {
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx, next).await;
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::EnqueueItems { items } => {
                            let should_autostart = !items.is_empty()
                                && status.current.is_none()
                                && matches!(status.phase, PlaybackPhase::Idle | PlaybackPhase::Error);
                            queue.push_back_items(items);
                            if should_autostart {
                                if let Some(next) = queue.take_next() {
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx, next).await;
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::EnqueueFront { items } => {
                            let should_autostart = !items.is_empty()
                                && status.current.is_none()
                                && matches!(status.phase, PlaybackPhase::Idle | PlaybackPhase::Error);
                            queue.push_front_items(items);
                            if should_autostart {
                                if let Some(next) = queue.take_next() {
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx, next).await;
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::PlayItemsNow { items } => {
                            if !items.is_empty() {
                                queue.push_front_items(items);
                                if let Some(next) = queue.take_next() {
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx, next).await;
                                }
                                publish(&snapshot_tx, &status, &queue);
                            }
                        }
                        PlayerCommand::Remove { id, reply } => {
                            let removed = queue.remove(id);
                            let _ = reply.send(removed);
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::Move { id, new_index, reply } => {
                            let moved = queue.move_item(id, new_index);
                            let _ = reply.send(moved);
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::PlayNow { id, reply } => {
                            if let Some(item) = queue.take_by_id(id) {
                                let _ = reply.send(true);
                                start_item(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx, item).await;
                            } else {
                                let _ = reply.send(false);
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::PlayPause => {
                            if status.current.is_some() {
                                if let Err(err) = browser.toggle_play_pause().await {
                                    warn!(error = %err, "Failed to toggle play/pause");
                                    status.error = Some(err.to_string());
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::SetPaused(paused) => {
                            if status.current.is_some() {
                                if let Err(err) = browser.set_paused(paused).await {
                                    warn!(error = %err, "Failed to set paused state");
                                    status.error = Some(err.to_string());
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::Seek(position_secs) => {
                            if status.current.is_some() {
                                if let Err(err) = browser.seek(position_secs).await {
                                    warn!(error = %err, "Failed to seek");
                                    status.error = Some(err.to_string());
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::SetVolume(level) => {
                            if status.current.is_some() {
                                if let Err(err) = browser.set_volume(level).await {
                                    warn!(error = %err, "Failed to set volume");
                                }
                            }
                        }
                        PlayerCommand::AdjustVolume(delta) => {
                            if status.current.is_some() {
                                if let Err(err) = browser.adjust_volume(delta).await {
                                    warn!(error = %err, "Failed to adjust volume");
                                }
                            }
                        }
                        PlayerCommand::SetMuted(muted) => {
                            if status.current.is_some() {
                                if let Err(err) = browser.set_muted(muted).await {
                                    warn!(error = %err, "Failed to update mute state");
                                }
                            }
                        }
                        PlayerCommand::SetJellyfinConnected(connected) => {
                            if status.jellyfin_connected != connected {
                                status.jellyfin_connected = connected;
                                publish(&snapshot_tx, &status, &queue);
                            }
                        }
                        PlayerCommand::Skip => {
                            if let Some(next) = queue.take_next() {
                                start_item(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx, next).await;
                            } else {
                                stop_playback(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx).await;
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::ToggleFullscreen => {
                            if let Some(current) = status.current.clone() {
                                if let Err(err) = browser.request_fullscreen(current.source, true).await {
                                    warn!(error = %err, "Failed to toggle fullscreen");
                                    status.error = Some(err.to_string());
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::Stop => {
                            stop_playback(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx).await;
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::ClearQueue => {
                            queue.clear();
                            publish(&snapshot_tx, &status, &queue);
                        }
                    }
                }
                _ = poll_tick.tick() => {
                    let was_connected = status.cdp_connected;
                    status.cdp_connected = browser.is_connected();

                    let Some(current) = status.current.clone() else {
                        if was_connected != status.cdp_connected {
                            publish(&snapshot_tx, &status, &queue);
                        }
                        continue;
                    };

                    if !status.cdp_connected {
                        if was_connected {
                            publish(&snapshot_tx, &status, &queue);
                        }
                        continue;
                    }

                    match browser.poll_playback(current.source).await {
                        Ok(telemetry) => {
                            let elapsed = item_started_at
                                .map(|t| t.elapsed())
                                .unwrap_or(Duration::ZERO);

                            status.current_time_secs = telemetry.current_time;
                            status.duration_secs = telemetry.duration;
                            status.is_fullscreen = telemetry.is_fullscreen;

                            if let Some(ref mut cur) = status.current {
                                if cur.title.is_none() {
                                    if let Some(ref t) = telemetry.title {
                                        let trimmed = t.trim();
                                        if !trimmed.is_empty() {
                                            cur.title = Some(trimmed.to_string());
                                        }
                                    }
                                }
                            }

                            if let Some(err) = telemetry.error {
                                status.phase = PlaybackPhase::Error;
                                status.error = Some(err);
                                publish(&snapshot_tx, &status, &queue);
                                continue;
                            }

                            if telemetry.has_video {
                                status.phase = if telemetry.paused {
                                    PlaybackPhase::Paused
                                } else {
                                    PlaybackPhase::Playing
                                };
                                status.error = None;

                                if let (Some(meta), Some(tx), Some(track)) = (
                                    current.jellyfin.as_ref(),
                                    jellyfin_event_tx.as_ref(),
                                    jf_tracking.as_mut(),
                                ) {
                                    let vol_u8 = telemetry
                                        .volume
                                        .map(|v| (v.clamp(0.0, 1.0) * 100.0).round() as u8)
                                        .unwrap_or(track.last_volume);
                                    let pos_secs = telemetry
                                        .current_time
                                        .unwrap_or(track.last_position_secs);
                                    let changed = track.last_paused != telemetry.paused
                                        || track.last_muted != telemetry.muted
                                        || track.last_volume != vol_u8;
                                    track.last_position_secs = pos_secs;
                                    if changed || track.last_report_at.elapsed() >= JELLYFIN_PROGRESS_INTERVAL {
                                        track.last_paused = telemetry.paused;
                                        track.last_muted = telemetry.muted;
                                        track.last_volume = vol_u8;
                                        track.last_report_at = Instant::now();
                                        let _ = tx.send(JellyfinPlaybackEvent::Progress {
                                            meta: meta.clone(),
                                            position_ticks: secs_to_ticks(pos_secs),
                                            is_paused: telemetry.paused,
                                            is_muted: telemetry.muted,
                                            volume_level: vol_u8,
                                        });
                                    }
                                }
                            }

                            // Retry fullscreen automatically only during the initial window.
                            if elapsed < FULLSCREEN_RETRY_WINDOW && !telemetry.is_fullscreen {
                                if let Err(err) = browser.request_fullscreen(current.source, false).await {
                                    debug!(error = %err, "Fullscreen retry failed");
                                }
                            }

                            // Auto-advance once the video finishes (ignoring YouTube ads & initial load grace).
                            if elapsed >= LOAD_GRACE_PERIOD && telemetry.ended && !telemetry.is_ad {
                                info!(id = %current.id, "Current video ended; advancing queue");
                                if let Some(next) = queue.take_next() {
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx, next).await;
                                } else {
                                    stop_playback(&mut browser, &mut status, &mut item_started_at, &mut jf_tracking, &jellyfin_event_tx).await;
                                }
                            }

                            publish(&snapshot_tx, &status, &queue);
                        }
                        Err(err) => {
                            debug!(error = %err, "Playback poll failed");
                            if !browser.is_connected() {
                                status.cdp_connected = false;
                                browser.mark_disconnected();
                                publish(&snapshot_tx, &status, &queue);
                            }
                        }
                    }
                }
                _ = reconnect_tick.tick() => {
                    if !browser.is_connected() {
                        match browser.ensure_connected().await {
                            Ok(()) => {
                                status.cdp_connected = true;
                                if status.error.as_deref().is_some_and(|e| e.contains("CDP")) {
                                    status.error = None;
                                }
                                publish(&snapshot_tx, &status, &queue);
                            }
                            Err(err) => {
                                debug!(error = format!("{err:#}"), "CDP reconnect attempt failed");
                                if status.cdp_connected {
                                    status.cdp_connected = false;
                                    publish(&snapshot_tx, &status, &queue);
                                }
                            }
                        }
                    }
                }
            }
        }
    })
}

fn emit_jf_stopped(
    jellyfin_event_tx: &Option<mpsc::UnboundedSender<JellyfinPlaybackEvent>>,
    status: &PlaybackStatus,
    jf_tracking: &mut Option<JellyfinTracking>,
) {
    let Some(track) = jf_tracking.take() else {
        return;
    };
    if let (Some(cur), Some(tx)) = (&status.current, jellyfin_event_tx) {
        if let Some(meta) = &cur.jellyfin {
            let _ = tx.send(JellyfinPlaybackEvent::Stopped {
                meta: meta.clone(),
                position_ticks: secs_to_ticks(track.last_position_secs),
                is_paused: track.last_paused,
                is_muted: track.last_muted,
                volume_level: track.last_volume,
            });
        }
    }
}

async fn start_item(
    browser: &mut BrowserController,
    status: &mut PlaybackStatus,
    item_started_at: &mut Option<Instant>,
    jf_tracking: &mut Option<JellyfinTracking>,
    jellyfin_event_tx: &Option<mpsc::UnboundedSender<JellyfinPlaybackEvent>>,
    item: QueueItem,
) {
    emit_jf_stopped(jellyfin_event_tx, status, jf_tracking);

    status.current = Some(item.clone());
    status.phase = PlaybackPhase::Loading;
    status.current_time_secs = None;
    status.duration_secs = None;
    status.is_fullscreen = false;
    status.error = None;
    *item_started_at = Some(Instant::now());

    match browser.open_item(&item).await {
        Ok(()) => {
            status.cdp_connected = browser.is_connected();
            if let Some(meta) = &item.jellyfin {
                let start_secs = ticks_to_secs(meta.start_position_ticks);
                *jf_tracking = Some(JellyfinTracking {
                    last_report_at: Instant::now(),
                    last_paused: false,
                    last_muted: false,
                    last_volume: 100,
                    last_position_secs: start_secs,
                });
                if let Some(tx) = jellyfin_event_tx {
                    let _ = tx.send(JellyfinPlaybackEvent::Started {
                        meta: meta.clone(),
                        position_ticks: meta.start_position_ticks,
                        is_paused: false,
                        is_muted: false,
                        volume_level: 100,
                    });
                }
            }
        }
        Err(err) => {
            warn!(id = %item.id, error = format!("{err:#}"), "Failed to start playback");
            status.phase = PlaybackPhase::Error;
            status.error = Some(format!("{err:#}"));
            status.cdp_connected = browser.is_connected();
        }
    }
}

async fn stop_playback(
    browser: &mut BrowserController,
    status: &mut PlaybackStatus,
    item_started_at: &mut Option<Instant>,
    jf_tracking: &mut Option<JellyfinTracking>,
    jellyfin_event_tx: &Option<mpsc::UnboundedSender<JellyfinPlaybackEvent>>,
) {
    emit_jf_stopped(jellyfin_event_tx, status, jf_tracking);

    if browser.is_connected() {
        let _ = browser.stop().await;
    }
    status.phase = PlaybackPhase::Idle;
    status.current = None;
    status.current_time_secs = None;
    status.duration_secs = None;
    status.is_fullscreen = false;
    status.error = None;
    *item_started_at = None;
}

fn publish(tx: &watch::Sender<AppSnapshot>, status: &PlaybackStatus, queue: &QueueState) {
    let _ = tx.send(AppSnapshot {
        status: status.clone(),
        queue: queue.items(),
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn write_temp_active_port(contents: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("view-server-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("DevToolsActivePort");
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn parses_valid_devtools_active_port() {
        let (port, path) =
            parse_devtools_active_port("9222\n/devtools/browser/abc-123\n").unwrap();
        assert_eq!(port, 9222);
        assert_eq!(path, "/devtools/browser/abc-123");

        let (port, path) =
            parse_devtools_active_port("45678\r\n/devtools/browser/def-456\r\n").unwrap();
        assert_eq!(port, 45678);
        assert_eq!(path, "/devtools/browser/def-456");
    }

    #[test]
    fn rejects_invalid_devtools_active_port() {
        assert!(parse_devtools_active_port("").is_err());
        assert!(parse_devtools_active_port("9222").is_err());
        assert!(parse_devtools_active_port("notaport\n/devtools/browser/abc").is_err());
        assert!(parse_devtools_active_port("9222\ndevtools/browser/abc").is_err());
    }

    #[test]
    fn resolves_explicit_and_matching_loopback_active_port() {
        let explicit = write_temp_active_port("9333\n/devtools/browser/explicit-id");
        let resolved = resolve_ws_from_active_port(
            "http://127.0.0.1:9222",
            Some(&explicit),
            &[],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            resolved.0,
            "ws://127.0.0.1:9333/devtools/browser/explicit-id"
        );
        assert_eq!(resolved.1, explicit);

        let wrong_port = write_temp_active_port("9444\n/devtools/browser/wrong");
        let matching_port = write_temp_active_port("9222\n/devtools/browser/match");
        let candidates = vec![wrong_port.clone(), matching_port.clone()];

        let matched =
            resolve_ws_from_active_port("http://127.0.0.1:9222", None, &candidates)
                .unwrap()
                .unwrap();
        assert_eq!(matched.0, "ws://127.0.0.1:9222/devtools/browser/match");
        assert_eq!(matched.1, matching_port);

        // Non-loopback URLs must not read local DevToolsActivePort automatically.
        let remote =
            resolve_ws_from_active_port("http://192.168.1.50:9222", None, &candidates).unwrap();
        assert!(remote.is_none());

        // Mismatched port returns None.
        let mismatch =
            resolve_ws_from_active_port("http://localhost:9999", None, &candidates).unwrap();
        assert!(mismatch.is_none());

        for p in [explicit, wrong_port, matching_port] {
            if let Some(dir) = p.parent() {
                let _ = std::fs::remove_dir_all(dir);
            }
        }
    }
}
