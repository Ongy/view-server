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
use url::form_urlencoded;

use crate::queue::{
    AppSnapshot, PlaybackPhase, PlaybackStatus, PlayerCommand, QueueItem, QueueState,
};
use crate::source::VideoSource;

const LOAD_GRACE_PERIOD: Duration = Duration::from_secs(3);
const FULLSCREEN_RETRY_WINDOW: Duration = Duration::from_secs(5);
const STARTUP_WAIT_TIMEOUT: Duration = Duration::from_secs(12);
const STARTUP_POLL_INTERVAL: Duration = Duration::from_millis(300);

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
    title: Option<String>,
    error: Option<String>,
}

pub struct BrowserController {
    cdp_url: String,
    local_player_base_url: String,
    browser: Option<Browser>,
    handler_task: Option<JoinHandle<()>>,
    connected_flag: Arc<AtomicBool>,
    page: Option<Page>,
}

impl BrowserController {
    pub fn new(cdp_url: String, local_player_base_url: String) -> Self {
        Self {
            cdp_url,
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

        let (browser, mut handler) = Browser::connect(&self.cdp_url)
            .await
            .with_context(|| format!("Failed to connect to Chrome CDP at {}", self.cdp_url))?;

        let connected_flag = Arc::new(AtomicBool::new(true));
        let task_flag = Arc::clone(&connected_flag);
        let cdp_url = self.cdp_url.clone();

        let handler_task = tokio::spawn(async move {
            while let Some(event) = handler.next().await {
                if let Err(err) = event {
                    warn!(cdp_url = %cdp_url, error = %err, "CDP handler error; marking disconnected");
                    break;
                }
            }
            task_flag.store(false, Ordering::SeqCst);
            info!(cdp_url = %cdp_url, "CDP handler stream ended");
        });

        self.connected_flag = connected_flag;
        self.browser = Some(browser);
        self.handler_task = Some(handler_task);
        info!(cdp_url = %self.cdp_url, "Connected to Chrome CDP");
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
            VideoSource::DirectVideo => "#player",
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
        VideoSource::DirectVideo => {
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
        VideoSource::DirectVideo => {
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
                    title: title || null,
                    error: null
                };
            })()"#
        }
        VideoSource::DirectVideo => {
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
                    title: null,
                    error: window.__playerError || null
                };
            })()"#
        }
    }
}

pub fn spawn_controller(
    cdp_url: String,
    local_player_base_url: String,
    mut cmd_rx: mpsc::Receiver<PlayerCommand>,
    snapshot_tx: watch::Sender<AppSnapshot>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut queue = QueueState::default();
        let mut browser = BrowserController::new(cdp_url, local_player_base_url);
        let mut status = PlaybackStatus::default();
        let mut item_started_at: Option<Instant> = None;

        // Initial connection attempt (non-fatal if browser isn't up yet).
        if let Err(err) = browser.ensure_connected().await {
            warn!(error = %err, "Initial CDP connection failed; will retry in background");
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
                                    start_item(&mut browser, &mut status, &mut item_started_at, next).await;
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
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
                                start_item(&mut browser, &mut status, &mut item_started_at, item).await;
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
                        PlayerCommand::Skip => {
                            if let Some(next) = queue.take_next() {
                                start_item(&mut browser, &mut status, &mut item_started_at, next).await;
                            } else {
                                stop_playback(&mut browser, &mut status, &mut item_started_at).await;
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
                            stop_playback(&mut browser, &mut status, &mut item_started_at).await;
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
                                    start_item(&mut browser, &mut status, &mut item_started_at, next).await;
                                } else {
                                    stop_playback(&mut browser, &mut status, &mut item_started_at).await;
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
                                debug!(error = %err, "CDP reconnect attempt failed");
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

async fn start_item(
    browser: &mut BrowserController,
    status: &mut PlaybackStatus,
    item_started_at: &mut Option<Instant>,
    item: QueueItem,
) {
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
        }
        Err(err) => {
            warn!(id = %item.id, error = %err, "Failed to start playback");
            status.phase = PlaybackPhase::Error;
            status.error = Some(err.to_string());
            status.cdp_connected = browser.is_connected();
        }
    }
}

async fn stop_playback(
    browser: &mut BrowserController,
    status: &mut PlaybackStatus,
    item_started_at: &mut Option<Instant>,
) {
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
