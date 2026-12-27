use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use chromiumoxide::cdp::browser_protocol::input::{
    DispatchKeyEventParams, DispatchKeyEventType,
};
use chromiumoxide::cdp::js_protocol::runtime::EvaluateParams;
use chromiumoxide::layout::Point;
use chromiumoxide::{Browser, Page};
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use url::{form_urlencoded, Url};
use uuid::Uuid;

use crate::queue::{
    AppSnapshot, JellyfinPlaybackEvent, PlaybackPhase, PlaybackStatus, PlayerCommand, QueueItem,
    QueueState,
};
use crate::source::{classify_url, VideoSource};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdoptedTab {
    Playing(Box<QueueItem>),
    BlankTab,
}

const TWITCH_RESERVED_PATHS: &[&str] = &[
    "directory",
    "downloads",
    "jobs",
    "p",
    "products",
    "search",
    "settings",
    "subscriptions",
    "inventory",
    "wallet",
    "drops",
    "turbo",
    "login",
    "signup",
    "videos",
];

const DIRECT_VIDEO_EXTENSIONS: &[&str] = &[".mp4", ".webm", ".mkv", ".ogg", ".ogv", ".mov", ".m4v"];

fn non_empty_trimmed(s: &str) -> Option<String> {
    let t = s.trim();
    if t.is_empty() {
        None
    } else {
        Some(t.to_string())
    }
}

fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn is_host_or_subdomain(host: &str, domain: &str) -> bool {
    host == domain || host.ends_with(&format!(".{domain}"))
}

fn extract_youtube_video_id(raw: &str) -> Option<String> {
    let parsed = Url::parse(raw.trim()).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    let segments: Vec<&str> = parsed
        .path_segments()
        .map(|it| it.filter(|s| !s.is_empty()).collect())
        .unwrap_or_default();

    if host == "youtu.be" {
        segments.first().and_then(|s| non_empty_trimmed(s))
    } else if is_host_or_subdomain(&host, "youtube.com") {
        if parsed.path() == "/watch" {
            parsed
                .query_pairs()
                .find(|(k, _)| k == "v")
                .and_then(|(_, v)| non_empty_trimmed(&v))
        } else if segments.len() >= 2 && matches!(segments[0], "shorts" | "live") {
            non_empty_trimmed(segments[1])
        } else {
            None
        }
    } else {
        None
    }
}

fn hosts_match_local(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b) || (is_loopback_host(a) && is_loopback_host(b))
}

fn classify_adoptable_target(
    raw_url: &str,
    tab_title: &str,
    local_player_base_url: &str,
) -> Option<(u8, AdoptedTab)> {
    let trimmed = raw_url.trim();
    if trimmed.eq_ignore_ascii_case("about:blank") {
        return Some((20, AdoptedTab::BlankTab));
    }
    if trimmed.eq_ignore_ascii_case("chrome://newtab")
        || trimmed.eq_ignore_ascii_case("chrome://newtab/")
    {
        return Some((10, AdoptedTab::BlankTab));
    }

    let parsed = Url::parse(trimmed).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }

    // Priority 100: local self-hosted /player tab with a valid `src` query param.
    if let Ok(local_base) = Url::parse(local_player_base_url.trim_end_matches('/')) {
        if let (Some(h), Some(lh)) = (parsed.host_str(), local_base.host_str()) {
            let same_port = parsed.port_or_known_default() == local_base.port_or_known_default();
            let expected_path = format!("{}/player", local_base.path().trim_end_matches('/'));
            if parsed.scheme() == local_base.scheme()
                && same_port
                && hosts_match_local(h, lh)
                && parsed.path() == expected_path
            {
                let mut src_param = None;
                let mut title_param = None;
                for (k, v) in parsed.query_pairs() {
                    if k == "src" {
                        src_param = Some(v.into_owned());
                    } else if k == "title" {
                        title_param = non_empty_trimmed(&v);
                    }
                }
                let src_raw = src_param?;
                let (valid_src, _) = classify_url(&src_raw).ok()?;
                let fallback_title = non_empty_trimmed(tab_title)
                    .filter(|t| t != "Direct Video Player");
                return Some((
                    100,
                    AdoptedTab::Playing(Box::new(QueueItem {
                        id: Uuid::new_v4(),
                        url: valid_src,
                        title: title_param.or(fallback_title),
                        source: VideoSource::DirectVideo,
                        added_at_epoch_ms: current_epoch_ms(),
                        jellyfin: None,
                    })),
                ));
            }
        }
    }

    let host = parsed.host_str()?.to_ascii_lowercase();
    let segments: Vec<&str> = parsed
        .path_segments()
        .map(|it| it.filter(|s| !s.is_empty()).collect())
        .unwrap_or_default();

    // Priority 90: playable YouTube watch/shorts/live/youtu.be tab.
    let is_yt_playable = if host == "youtu.be" {
        !segments.is_empty()
    } else if is_host_or_subdomain(&host, "youtube.com") {
        match parsed.path() {
            "/watch" => parsed
                .query_pairs()
                .any(|(k, v)| k == "v" && !v.trim().is_empty()),
            _ => {
                segments.len() >= 2
                    && matches!(segments[0], "shorts" | "live")
                    && !segments[1].is_empty()
            }
        }
    } else {
        false
    };
    if is_yt_playable {
        let cleaned = tab_title
            .trim()
            .strip_suffix(" - YouTube")
            .unwrap_or(tab_title.trim());
        return Some((
            90,
            AdoptedTab::Playing(Box::new(QueueItem {
                id: Uuid::new_v4(),
                url: trimmed.to_string(),
                title: non_empty_trimmed(cleaned),
                source: VideoSource::YouTube,
                added_at_epoch_ms: current_epoch_ms(),
                jellyfin: None,
            })),
        ));
    }

    // Priority 80: playable Twitch clip, VOD, or channel tab.
    let is_twitch_playable = if host == "clips.twitch.tv" {
        !segments.is_empty()
    } else if is_host_or_subdomain(&host, "twitch.tv") {
        (segments.len() >= 2 && segments[0].eq_ignore_ascii_case("videos"))
            || (segments.len() >= 3 && segments[1].eq_ignore_ascii_case("clip"))
            || (segments.len() == 1
                && !TWITCH_RESERVED_PATHS.contains(&segments[0].to_ascii_lowercase().as_str()))
    } else {
        false
    };
    if is_twitch_playable {
        let cleaned = tab_title
            .trim()
            .strip_suffix(" - Twitch")
            .unwrap_or(tab_title.trim());
        return Some((
            80,
            AdoptedTab::Playing(Box::new(QueueItem {
                id: Uuid::new_v4(),
                url: trimmed.to_string(),
                title: non_empty_trimmed(cleaned),
                source: VideoSource::Twitch,
                added_at_epoch_ms: current_epoch_ms(),
                jellyfin: None,
            })),
        ));
    }

    // Priority 70: direct video file URL.
    let path_lower = parsed.path().to_ascii_lowercase();
    if DIRECT_VIDEO_EXTENSIONS
        .iter()
        .any(|ext| path_lower.ends_with(ext))
    {
        return Some((
            70,
            AdoptedTab::Playing(Box::new(QueueItem {
                id: Uuid::new_v4(),
                url: trimmed.to_string(),
                title: non_empty_trimmed(tab_title),
                source: VideoSource::DirectVideo,
                added_at_epoch_ms: current_epoch_ms(),
                jellyfin: None,
            })),
        ));
    }

    None
}

const LOAD_GRACE_PERIOD: Duration = Duration::from_secs(3);
const STARTUP_WAIT_TIMEOUT: Duration = Duration::from_secs(12);
const YOUTUBE_STARTUP_WAIT_TIMEOUT: Duration = Duration::from_secs(3);
const STARTUP_POLL_INTERVAL: Duration = Duration::from_millis(300);
const JELLYFIN_PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

const YT_IS_FULLSCREEN_JS: &str = r#"(() => {
    if (!document.fullscreenElement) return false;
    const player = document.querySelector('#movie_player');
    if (!player) return false;
    const v = player.querySelector('video');
    if (!v) return false;
    const winW = window.innerWidth;
    const winH = window.innerHeight;
    if (winW <= 0 || winH <= 0) return false;
    const pr = player.getBoundingClientRect();
    const vr = v.getBoundingClientRect();
    const ytFsFlag = player.classList.contains('ytp-fullscreen') ||
        Boolean(document.querySelector('ytd-watch-flexy[fullscreen]')) ||
        (typeof player.isFullscreen === 'function' && Boolean(player.isFullscreen()));
    const playerFills = pr.width >= winW * 0.95 && pr.height >= winH * 0.95;
    const videoFills = vr.width >= winW * 0.90 || vr.height >= winH * 0.90;
    return Boolean(ytFsFlag && playerFills && videoFills);
})()"#;

const YT_RESIZE_JS: &str = r#"(() => {
    window.dispatchEvent(new Event('resize'));
    const p = document.querySelector('#movie_player');
    if (p && typeof p.setSize === 'function') p.setSize();
    return true;
})()"#;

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
    #[serde(default)]
    yt_ended: bool,
    #[serde(default)]
    page_url: Option<String>,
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

    pub async fn adopt_existing_tab(&mut self) -> Result<Option<AdoptedTab>> {
        if self.page.is_some() {
            return Ok(None);
        }
        let Some(browser) = self.browser.as_mut() else {
            return Ok(None);
        };

        let targets = browser
            .fetch_targets()
            .await
            .context("Failed to fetch existing Chrome targets for tab adoption")?;

        let mut candidates: Vec<(u8, String, String, chromiumoxide::cdp::browser_protocol::target::TargetId, AdoptedTab)> = targets
            .into_iter()
            .filter(|t| t.r#type == "page")
            .filter_map(|t| {
                let (prio, adopted) =
                    classify_adoptable_target(&t.url, &t.title, &self.local_player_base_url)?;
                Some((prio, t.url, t.title, t.target_id, adopted))
            })
            .collect();

        if candidates.is_empty() {
            debug!("No suitable existing browser tab found to adopt");
            return Ok(None);
        }

        candidates.sort_by_key(|a| std::cmp::Reverse(a.0));

        // chromiumoxide attaches fetched targets asynchronously, so retry briefly.
        let mut attached_playing: Vec<(u8, String, Page, Box<QueueItem>)> = Vec::new();
        let mut attached_blank: Option<(u8, String, Page)> = None;

        for (prio, url, _title, target_id, adopted) in candidates {
            let mut page_opt = None;
            for _ in 0..15 {
                if let Ok(p) = browser.get_page(target_id.clone()).await {
                    page_opt = Some(p);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let Some(page) = page_opt else {
                debug!(url = %url, "Timed out attaching to existing target");
                continue;
            };

            match adopted {
                AdoptedTab::Playing(item) => {
                    attached_playing.push((prio, url, page, item));
                }
                AdoptedTab::BlankTab => {
                    if attached_blank.is_none() {
                        attached_blank = Some((prio, url, page));
                    }
                }
            }
        }

        if !attached_playing.is_empty() {
            struct BestCandidate {
                score: (bool, bool, bool, u8),
                url: String,
                page: Page,
                item: Box<QueueItem>,
            }
            let mut best: Option<BestCandidate> = None;
            for (prio, url, page, item) in attached_playing {
                let score = if attached_playing_needs_probe(&page).await {
                    let probe = eval_with_gesture(
                        &page,
                        r#"(() => {
                            const v = document.querySelector('video');
                            return {
                                visible: document.visibilityState === 'visible',
                                playing: Boolean(v && !v.paused && !v.ended),
                                fullscreen: Boolean(document.fullscreenElement)
                            };
                        })()"#,
                    )
                    .await
                    .ok()
                    .flatten();
                    let visible = probe
                        .as_ref()
                        .and_then(|v| v.get("visible"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let playing = probe
                        .as_ref()
                        .and_then(|v| v.get("playing"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let fullscreen = probe
                        .as_ref()
                        .and_then(|v| v.get("fullscreen"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    (fullscreen, playing, visible, prio)
                } else {
                    (false, false, false, prio)
                };

                if best.as_ref().is_none_or(|b| score > b.score) {
                    best = Some(BestCandidate {
                        score,
                        url,
                        page,
                        item,
                    });
                }
            }

            if let Some(chosen) = best {
                info!(url = %chosen.url, source = ?chosen.item.source, title = ?chosen.item.title, "Adopted existing playing browser tab");
                self.page = Some(chosen.page);
                return Ok(Some(AdoptedTab::Playing(chosen.item)));
            }
        }

        if let Some((_prio, url, page)) = attached_blank {
            info!(url = %url, "Adopted existing blank browser tab");
            self.page = Some(page);
            return Ok(Some(AdoptedTab::BlankTab));
        }

        Ok(None)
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

        navigate_non_blocking(&page, &target_url).await?;

        if let Err(err) = page.bring_to_front().await {
            debug!(error = %err, "bring_to_front returned error after navigation");
        }

        // For YouTube, avoid blocking the controller loop waiting for DOM teardown/load;
        // the 1s poll loop triggers playback, autoplay suppression, and fullscreen once the
        // target video ID is actually loaded.
        if item.source != VideoSource::YouTube {
            self.prepare_playback(&page, item.source).await?;
        }
        Ok(())
    }

    async fn kickoff_youtube_playback(&mut self) {
        let Some(page) = self.page.clone() else {
            return;
        };
        if let Err(err) = eval_with_gesture(&page, start_playback_script(VideoSource::YouTube)).await
        {
            debug!(error = %err, "YouTube playback kickoff script failed");
        }
    }

    async fn prepare_playback(&self, page: &Page, source: VideoSource) -> Result<()> {
        let wait_timeout = Duration::from_secs(2).min(match source {
            VideoSource::YouTube => YOUTUBE_STARTUP_WAIT_TIMEOUT,
            _ => STARTUP_WAIT_TIMEOUT,
        });
        let deadline = Instant::now() + wait_timeout;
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

        if source == VideoSource::Twitch && !is_fullscreen(page, source).await {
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

    async fn trigger_youtube_fullscreen(&self, page: &Page, attempt: u32) -> Result<bool> {
        let probe_js = r#"(() => {
            const player = document.querySelector('#movie_player');
            if (!player) return { state: 'not_ready', reason: 'no_player' };
            const v = player.querySelector('video');
            const winW = window.innerWidth;
            const winH = window.innerHeight;
            const pr = player.getBoundingClientRect();
            const vr = v ? v.getBoundingClientRect() : { width: 0, height: 0 };
            const ytFsFlag = player.classList.contains('ytp-fullscreen') ||
                Boolean(document.querySelector('ytd-watch-flexy[fullscreen]')) ||
                (typeof player.isFullscreen === 'function' && Boolean(player.isFullscreen()));
            const playerFills = winW > 0 && winH > 0 && pr.width >= winW * 0.95 && pr.height >= winH * 0.95;
            const videoFills = winW > 0 && winH > 0 && (vr.width >= winW * 0.90 || vr.height >= winH * 0.90);
            const hasDocFs = Boolean(document.fullscreenElement);

            if (hasDocFs && ytFsFlag && playerFills && videoFills) {
                return { state: 'fullscreen' };
            }

            if (hasDocFs) {
                return {
                    state: 'partial_fullscreen',
                    winW,
                    winH,
                    playerW: Math.round(pr.width),
                    playerH: Math.round(pr.height),
                    videoW: Math.round(vr.width),
                    videoH: Math.round(vr.height),
                    ytFsFlag,
                    playerFills,
                    videoFills,
                    fsTag: document.fullscreenElement ? document.fullscreenElement.tagName : null
                };
            }

            if (document.readyState !== 'complete') return { state: 'not_ready', reason: 'doc_loading' };
            if (typeof player.getPlayerState !== 'function') return { state: 'not_ready', reason: 'no_player_api' };
            if (!v || v.readyState < 2 || v.videoWidth <= 0 || v.videoHeight <= 0 || vr.width <= 0 || vr.height <= 0) {
                return { state: 'not_ready', reason: 'video_not_sized' };
            }
            const fsBtn = player.querySelector('.ytp-fullscreen-button');
            if (!fsBtn) return { state: 'not_ready', reason: 'no_fs_button' };
            let rect = fsBtn.getBoundingClientRect();
            if (rect.width <= 0 || rect.height <= 0) return { state: 'not_ready', reason: 'fs_button_hidden' };
            if (rect.bottom <= 0 || rect.top >= window.innerHeight || rect.right <= 0 || rect.left >= window.innerWidth) {
                player.scrollIntoView({ block: 'center', behavior: 'instant' });
                rect = fsBtn.getBoundingClientRect();
            }
            const inViewport = rect.width > 0 && rect.height > 0 &&
                rect.bottom > 0 && rect.top < window.innerHeight &&
                rect.right > 0 && rect.left < window.innerWidth;
            return {
                state: 'ready',
                x: rect.left + rect.width / 2,
                y: rect.top + rect.height / 2,
                inViewport
            };
        })()"#;

        let Some(val) = eval_with_gesture(page, probe_js).await? else {
            return Ok(false);
        };
        let state = val.get("state").and_then(|v| v.as_str()).unwrap_or("not_ready");
        if state == "fullscreen" {
            return Ok(true);
        }
        if state == "partial_fullscreen" {
            let yt_fs_flag = val.get("ytFsFlag").and_then(|v| v.as_bool()).unwrap_or(false);
            let player_fills = val.get("playerFills").and_then(|v| v.as_bool()).unwrap_or(false);
            let video_fills = val.get("videoFills").and_then(|v| v.as_bool()).unwrap_or(false);
            info!(
                attempt,
                win_w = val.get("winW").and_then(|v| v.as_f64()).unwrap_or(0.0),
                win_h = val.get("winH").and_then(|v| v.as_f64()).unwrap_or(0.0),
                player_w = val.get("playerW").and_then(|v| v.as_i64()).unwrap_or(0),
                player_h = val.get("playerH").and_then(|v| v.as_i64()).unwrap_or(0),
                video_w = val.get("videoW").and_then(|v| v.as_i64()).unwrap_or(0),
                video_h = val.get("videoH").and_then(|v| v.as_i64()).unwrap_or(0),
                yt_fs_flag,
                player_fills,
                video_fills,
                fs_tag = val.get("fsTag").and_then(|v| v.as_str()).unwrap_or("none"),
                "Detected partial YouTube fullscreen; recovering"
            );

            if yt_fs_flag && player_fills && !video_fills && attempt % 2 == 1 {
                debug!(attempt, "Dispatching resize/setSize to fix partial YouTube video size");
                eval_with_gesture(page, YT_RESIZE_JS).await?;
                tokio::time::sleep(Duration::from_millis(250)).await;
                if is_fullscreen(page, VideoSource::YouTube).await {
                    return Ok(true);
                }
            }

            info!(attempt, "Exiting partial fullscreen so next tick can re-enter cleanly");
            eval_with_gesture(
                page,
                "document.exitFullscreen && document.exitFullscreen().catch(() => {})",
            )
            .await?;
            return Ok(false);
        }
        if state != "ready" {
            debug!(
                attempt,
                state,
                reason = val.get("reason").and_then(|v| v.as_str()).unwrap_or("unknown"),
                "YouTube player not ready for fullscreen yet"
            );
            return Ok(false);
        }

        let in_viewport = val
            .get("inViewport")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let coords = match (
            val.get("x").and_then(|v| v.as_f64()),
            val.get("y").and_then(|v| v.as_f64()),
        ) {
            (Some(x), Some(y)) if x.is_finite() && y.is_finite() && in_viewport => Some((x, y)),
            _ => None,
        };

        if attempt % 3 != 2 {
            if let Some((x, y)) = coords {
                debug!(attempt, x, y, "Clicking YouTube fullscreen button via CDP mouse input");
                page.click(Point { x, y }).await?;
            } else {
                debug!(attempt, "Triggering YouTube fullscreen button via player JS");
                eval_with_gesture(page, fullscreen_script(VideoSource::YouTube)).await?;
            }
        } else {
            debug!(attempt, "Triggering YouTube fullscreen via player button/API JS fallback");
            eval_with_gesture(page, fullscreen_script(VideoSource::YouTube)).await?;
        }

        tokio::time::sleep(Duration::from_millis(300)).await;
        if eval_with_gesture(page, "Boolean(document.fullscreenElement)")
            .await
            .ok()
            .flatten()
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            let _ = eval_with_gesture(page, YT_RESIZE_JS).await;
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        Ok(is_fullscreen(page, VideoSource::YouTube).await)
    }

    pub async fn request_fullscreen(
        &mut self,
        source: VideoSource,
        toggle: bool,
        attempt: u32,
    ) -> Result<bool> {
        let Some(page) = self.page.clone() else {
            return Err(anyhow!("No active controlled tab"));
        };

        if toggle && is_fullscreen(&page, source).await {
            let exit_js = if source == VideoSource::YouTube {
                r#"(() => {
                    const fsBtn = document.querySelector('#movie_player .ytp-fullscreen-button');
                    if (fsBtn) { fsBtn.click(); return true; }
                    if (document.exitFullscreen) { document.exitFullscreen().catch(() => {}); return true; }
                    return false;
                })()"#
            } else {
                "document.exitFullscreen && document.exitFullscreen().catch(() => {})"
            };
            eval_with_gesture(&page, exit_js).await?;
            return Ok(false);
        }

        if source == VideoSource::YouTube {
            return self.trigger_youtube_fullscreen(&page, attempt).await;
        }

        let js = fullscreen_script(source);
        eval_with_gesture(&page, js).await?;

        if source == VideoSource::Twitch {
            tokio::time::sleep(Duration::from_millis(150)).await;
            if !is_fullscreen(&page, source).await {
                dispatch_key_f(&page).await?;
            }
        }

        Ok(is_fullscreen(&page, source).await)
    }

    pub async fn stop(&mut self) -> Result<()> {
        let Some(page) = self.page.clone() else {
            return Ok(());
        };
        if let Err(err) = navigate_non_blocking(&page, "about:blank").await {
            warn!(error = format!("{err:#}"), "Failed to navigate controlled tab to about:blank");
            return Err(err);
        }
        Ok(())
    }
}

async fn navigate_non_blocking(page: &Page, target_url: &str) -> Result<()> {
    let url_json = serde_json::to_string(target_url).context("Failed to encode target URL")?;
    let js = format!("window.location.assign({url_json}); true");
    if eval_with_gesture(page, &js).await.is_ok() {
        return Ok(());
    }

    // Fallback for restricted pages like chrome://newtab where script navigation is blocked.
    // chromiumoxide's page.goto() waits for Page.loadEventFired (up to 30s), which can stall on
    // heavy SPAs like YouTube; cap the wait because Chrome has already received Page.navigate.
    match tokio::time::timeout(Duration::from_secs(3), page.goto(target_url)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(err)) => Err(err).with_context(|| format!("Failed to navigate to {target_url}")),
        Err(_) => {
            debug!(
                target_url = %target_url,
                "Navigation load wait exceeded 3s; continuing via polling"
            );
            Ok(())
        }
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
    if let Some(ex) = res.result.exception_details {
        return Err(anyhow!("JS evaluation exception: {}", ex.text));
    }
    Ok(res.result.result.value)
}

async fn is_fullscreen(page: &Page, source: VideoSource) -> bool {
    let expr = match source {
        VideoSource::YouTube => YT_IS_FULLSCREEN_JS,
        _ => "Boolean(document.fullscreenElement)",
    };
    eval_with_gesture(page, expr)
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
                const v = document.querySelector('#movie_player video') || document.querySelector('video');
                if (v) { v.play().catch(() => {}); }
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
                const player = document.querySelector('#movie_player');
                if (!player) return false;
                const v = player.querySelector('video');
                const winW = window.innerWidth;
                const winH = window.innerHeight;
                const pr = player.getBoundingClientRect();
                const vr = v ? v.getBoundingClientRect() : { width: 0, height: 0 };
                const ytFsFlag = player.classList.contains('ytp-fullscreen') ||
                    Boolean(document.querySelector('ytd-watch-flexy[fullscreen]')) ||
                    (typeof player.isFullscreen === 'function' && Boolean(player.isFullscreen()));
                const playerFills = winW > 0 && winH > 0 && pr.width >= winW * 0.95 && pr.height >= winH * 0.95;
                const videoFills = winW > 0 && winH > 0 && (vr.width >= winW * 0.90 || vr.height >= winH * 0.90);
                if (document.fullscreenElement && ytFsFlag && playerFills && videoFills) return true;
                const fsBtn = player.querySelector('.ytp-fullscreen-button');
                if (fsBtn) { fsBtn.click(); return true; }
                if (typeof player.toggleFullscreen === 'function') {
                    player.toggleFullscreen();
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
                // Keep YouTube autoplay-next disabled on both newly opened and adopted tabs.
                const autonavToggle = document.querySelector(
                    '.ytp-autonav-toggle-button[aria-checked="true"], button[data-tooltip-target-id="ytp-autonav-toggle-button"][aria-checked="true"]'
                );
                if (autonavToggle) {
                    const btn = autonavToggle.closest('button') || autonavToggle;
                    btn.click();
                }
                const cancelBtn = document.querySelector('.ytp-autonav-endscreen-upnext-cancel-button');
                if (cancelBtn && cancelBtn.offsetParent !== null) {
                    cancelBtn.click();
                }

                const player = document.querySelector('#movie_player');
                const v = (player && player.querySelector('video')) || document.querySelector('video');
                const isAd = Boolean(document.querySelector('#movie_player.ad-showing'));
                let playerState = null;
                try {
                    if (player && typeof player.getPlayerState === 'function') {
                        playerState = player.getPlayerState();
                    }
                } catch (_) {}
                let playerApiFs = false;
                try {
                    if (player && typeof player.isFullscreen === 'function') {
                        playerApiFs = Boolean(player.isFullscreen());
                    }
                } catch (_) {}
                const countdown = document.querySelector('.ytp-autonav-endscreen-countdown-overlay');
                const countdownVisible = Boolean(
                    countdown &&
                    countdown.offsetParent !== null &&
                    countdown.getBoundingClientRect().width > 0
                );
                const endscreen = document.querySelector('.html5-endscreen');
                const endscreenStyle = endscreen ? window.getComputedStyle(endscreen) : null;
                const endscreenRect = endscreen ? endscreen.getBoundingClientRect() : null;
                const endscreenVisible = Boolean(
                    endscreen &&
                    endscreenStyle &&
                    endscreenStyle.display !== 'none' &&
                    endscreenStyle.visibility !== 'hidden' &&
                    endscreenRect &&
                    endscreenRect.width > 0 &&
                    endscreenRect.height > 0 &&
                    endscreen.querySelector('.ytp-videowall-still')
                );
                const nearEndPaused = Boolean(
                    v &&
                    v.paused &&
                    Number.isFinite(v.duration) &&
                    v.duration > 0 &&
                    v.currentTime >= v.duration - 0.75
                );
                const ytEnded = Boolean(
                    (v && v.ended) ||
                    playerState === 0 ||
                    (player && player.classList.contains('ended-mode')) ||
                    countdownVisible ||
                    (v && v.paused && endscreenVisible) ||
                    nearEndPaused
                );
                const winW = window.innerWidth;
                const winH = window.innerHeight;
                const pr = player ? player.getBoundingClientRect() : { width: 0, height: 0 };
                const vr = v ? v.getBoundingClientRect() : { width: 0, height: 0 };
                const ytFsFlag = Boolean(player && (
                    player.classList.contains('ytp-fullscreen') ||
                    Boolean(document.querySelector('ytd-watch-flexy[fullscreen]')) ||
                    playerApiFs
                ));
                const playerFills = winW > 0 && winH > 0 && pr.width >= winW * 0.95 && pr.height >= winH * 0.95;
                const videoFills = winW > 0 && winH > 0 && (vr.width >= winW * 0.90 || vr.height >= winH * 0.90);
                const isFullscreen = Boolean(document.fullscreenElement) && ytFsFlag && playerFills && videoFills;
                const rawTitle = document.title || '';
                const title = rawTitle.endsWith(' - YouTube') ? rawTitle.slice(0, -10) : rawTitle;
                return {
                    hasVideo: Boolean(v),
                    paused: v ? v.paused : false,
                    ended: v ? v.ended : false,
                    ytEnded,
                    pageUrl: window.location.href || null,
                    currentTime: v && Number.isFinite(v.currentTime) ? v.currentTime : null,
                    duration: v && Number.isFinite(v.duration) ? v.duration : null,
                    isFullscreen,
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

async fn attached_playing_needs_probe(page: &Page) -> bool {
    page.url().await.is_ok()
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_controller(
    cdp_url: String,
    devtools_active_port: Option<PathBuf>,
    local_player_base_url: String,
    adopt_tab: bool,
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
        let mut fullscreen_achieved = false;
        let mut fullscreen_attempts: u32 = 0;
        let mut expected_yt_video_seen = false;
        let mut adoption_attempted = false;
        let mut jf_tracking: Option<JellyfinTracking> = None;

        // Initial connection attempt (non-fatal if browser isn't up yet).
        if let Err(err) = browser.ensure_connected().await {
            warn!(error = format!("{err:#}"), "Initial CDP connection failed; will retry in background");
        }
        status.cdp_connected = browser.is_connected();
        try_adopt_on_connect(
            adopt_tab,
            &mut adoption_attempted,
            &mut browser,
            &mut status,
            &mut item_started_at,
            &mut fullscreen_achieved,
            &mut expected_yt_video_seen,
        )
        .await;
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
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx, next).await;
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
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx, next).await;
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
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx, next).await;
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::PlayItemsNow { items } => {
                            if !items.is_empty() {
                                queue.push_front_items(items);
                                if let Some(next) = queue.take_next() {
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx, next).await;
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
                                start_item(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx, item).await;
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
                                start_item(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx, next).await;
                            } else {
                                stop_playback(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx).await;
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::ToggleFullscreen => {
                            if let Some(current) = status.current.clone() {
                                match browser.request_fullscreen(current.source, true, 0).await {
                                    Ok(is_fs) => {
                                        status.is_fullscreen = is_fs;
                                        fullscreen_achieved = true;
                                    }
                                    Err(err) => {
                                        warn!(error = %err, "Failed to toggle fullscreen");
                                        status.error = Some(err.to_string());
                                    }
                                }
                            }
                            publish(&snapshot_tx, &status, &queue);
                        }
                        PlayerCommand::Stop => {
                            stop_playback(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx).await;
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
                            // Gate YouTube telemetry, fullscreen, and end detection on actually
                            // reaching the requested video ID so a tearing-down previous page
                            // can't overwrite state or false-trigger skipping the new video.
                            let mut yt_navigated_away = false;
                            if current.source == VideoSource::YouTube {
                                let expected_id = extract_youtube_video_id(&current.url);
                                let page_id = telemetry
                                    .page_url
                                    .as_deref()
                                    .and_then(extract_youtube_video_id);
                                if !expected_yt_video_seen && expected_id.is_some() {
                                    if page_id == expected_id {
                                        expected_yt_video_seen = true;
                                        item_started_at = Some(Instant::now());
                                        browser.kickoff_youtube_playback().await;
                                    } else {
                                        debug!(
                                            id = %current.id,
                                            expected_video = ?expected_id,
                                            actual_video = ?page_id,
                                            "Waiting for YouTube tab to finish navigating to queued video"
                                        );
                                        continue;
                                    }
                                } else if expected_yt_video_seen
                                    && !telemetry.is_ad
                                    && expected_id.is_some()
                                    && page_id.is_some()
                                    && page_id != expected_id
                                {
                                    info!(
                                        id = %current.id,
                                        expected_video = ?expected_id,
                                        actual_video = ?page_id,
                                        "YouTube navigated away from queued video (autoplay-next?); advancing queue"
                                    );
                                    yt_navigated_away = true;
                                }
                            }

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

                            let elapsed = item_started_at
                                .map(|t| t.elapsed())
                                .unwrap_or(Duration::ZERO);

                            // Retry fullscreen until the player confirms it entered fullscreen.
                            // Once achieved, stop auto-forcing so pressing Esc is respected.
                            if telemetry.is_fullscreen {
                                fullscreen_achieved = true;
                            } else if !fullscreen_achieved {
                                fullscreen_attempts = fullscreen_attempts.saturating_add(1);
                                match browser
                                    .request_fullscreen(current.source, false, fullscreen_attempts)
                                    .await
                                {
                                    Ok(true) => {
                                        fullscreen_achieved = true;
                                        status.is_fullscreen = true;
                                    }
                                    Ok(false) => {}
                                    Err(err) => {
                                        debug!(attempt = fullscreen_attempts, error = %err, "Fullscreen retry failed");
                                    }
                                }
                            }

                            // Auto-advance once the video finishes (ignoring YouTube ads & initial load grace)
                            // or if YouTube already auto-advanced to a different video ID.
                            let ended = (elapsed >= LOAD_GRACE_PERIOD
                                && (telemetry.ended || telemetry.yt_ended)
                                && !telemetry.is_ad)
                                || yt_navigated_away;
                            if ended {
                                info!(
                                    id = %current.id,
                                    video_ended = telemetry.ended,
                                    yt_ended = telemetry.yt_ended,
                                    yt_navigated_away,
                                    "Current video ended; advancing queue"
                                );
                                if let Some(next) = queue.take_next() {
                                    start_item(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx, next).await;
                                } else {
                                    stop_playback(&mut browser, &mut status, &mut item_started_at, &mut fullscreen_achieved, &mut fullscreen_attempts, &mut expected_yt_video_seen, &mut jf_tracking, &jellyfin_event_tx).await;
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
                                try_adopt_on_connect(
                                    adopt_tab,
                                    &mut adoption_attempted,
                                    &mut browser,
                                    &mut status,
                                    &mut item_started_at,
                                    &mut fullscreen_achieved,
                                    &mut expected_yt_video_seen,
                                )
                                .await;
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

async fn try_adopt_on_connect(
    adopt_tab: bool,
    adoption_attempted: &mut bool,
    browser: &mut BrowserController,
    status: &mut PlaybackStatus,
    item_started_at: &mut Option<Instant>,
    fullscreen_achieved: &mut bool,
    expected_yt_video_seen: &mut bool,
) {
    if !adopt_tab || *adoption_attempted || !browser.is_connected() || status.current.is_some() {
        return;
    }
    *adoption_attempted = true;

    match browser.adopt_existing_tab().await {
        Ok(Some(AdoptedTab::Playing(mut item))) => {
            if let Ok(telemetry) = browser.poll_playback(item.source).await {
                status.current_time_secs = telemetry.current_time;
                status.duration_secs = telemetry.duration;
                status.is_fullscreen = telemetry.is_fullscreen;
                if item.title.is_none() {
                    if let Some(ref t) = telemetry.title {
                        if let Some(cleaned) = non_empty_trimmed(t) {
                            item.title = Some(cleaned);
                        }
                    }
                }
                if telemetry.has_video {
                    status.phase = if telemetry.paused {
                        PlaybackPhase::Paused
                    } else {
                        PlaybackPhase::Playing
                    };
                }
            }
            *expected_yt_video_seen = item.source == VideoSource::YouTube;
            status.current = Some(*item);
            *item_started_at = Some(Instant::now());
            // Do not unexpectedly force fullscreen on an already-open tab; user can toggle it manually.
            *fullscreen_achieved = true;
        }
        Ok(Some(AdoptedTab::BlankTab)) | Ok(None) => {}
        Err(err) => {
            warn!(error = format!("{err:#}"), "Failed to adopt existing browser tab");
        }
    }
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

#[allow(clippy::too_many_arguments)]
async fn start_item(
    browser: &mut BrowserController,
    status: &mut PlaybackStatus,
    item_started_at: &mut Option<Instant>,
    fullscreen_achieved: &mut bool,
    fullscreen_attempts: &mut u32,
    expected_yt_video_seen: &mut bool,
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
    *item_started_at = None;
    *fullscreen_achieved = false;
    *fullscreen_attempts = 0;
    *expected_yt_video_seen = false;

    match browser.open_item(&item).await {
        Ok(()) => {
            status.cdp_connected = browser.is_connected();
            *item_started_at = Some(Instant::now());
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
            *item_started_at = Some(Instant::now());
            status.phase = PlaybackPhase::Error;
            status.error = Some(format!("{err:#}"));
            status.cdp_connected = browser.is_connected();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn stop_playback(
    browser: &mut BrowserController,
    status: &mut PlaybackStatus,
    item_started_at: &mut Option<Instant>,
    fullscreen_achieved: &mut bool,
    fullscreen_attempts: &mut u32,
    expected_yt_video_seen: &mut bool,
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
    *fullscreen_achieved = false;
    *fullscreen_attempts = 0;
    *expected_yt_video_seen = false;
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

    #[test]
    fn youtube_scripts_never_call_raw_request_fullscreen() {
        let start = start_playback_script(VideoSource::YouTube);
        assert!(!start.contains("requestFullscreen"));
        assert!(!start.contains("ytp-fullscreen-button"));

        let fs = fullscreen_script(VideoSource::YouTube);
        assert!(!fs.contains("requestFullscreen"));
        assert!(fs.contains(".ytp-fullscreen-button"));

        let telemetry = telemetry_script(VideoSource::YouTube);
        assert!(telemetry.contains("ytp-fullscreen"));
        assert!(telemetry.contains("ytd-watch-flexy[fullscreen]"));
        assert!(telemetry.contains("getBoundingClientRect"));
        assert!(telemetry.contains("innerWidth"));
        assert!(telemetry.contains("innerHeight"));
        assert!(telemetry.contains("ytp-autonav-toggle-button"));
        assert!(telemetry.contains("getPlayerState"));
        assert!(telemetry.contains("ended-mode"));
        assert!(telemetry.contains("ytp-autonav-endscreen-countdown-overlay"));
        assert!(telemetry.contains(".html5-endscreen"));
        assert!(telemetry.contains(".ytp-videowall-still"));
        assert!(!telemetry.contains(".ytp-ce-element"));
        assert!(telemetry.contains("window.location.href"));
    }

    #[test]
    fn extracts_youtube_video_ids() {
        assert_eq!(
            extract_youtube_video_id("https://www.youtube.com/watch?v=abc123&t=12s").as_deref(),
            Some("abc123")
        );
        assert_eq!(
            extract_youtube_video_id("https://www.youtube.com/watch?v=abc123&list=PLxyz").as_deref(),
            Some("abc123")
        );
        assert_eq!(
            extract_youtube_video_id("https://m.youtube.com/shorts/short99").as_deref(),
            Some("short99")
        );
        assert_eq!(
            extract_youtube_video_id("https://www.youtube.com/live/live42").as_deref(),
            Some("live42")
        );
        assert_eq!(
            extract_youtube_video_id("https://youtu.be/share7?t=5").as_deref(),
            Some("share7")
        );
        assert_eq!(extract_youtube_video_id("https://www.youtube.com/"), None);
        assert_eq!(
            extract_youtube_video_id("https://www.youtube.com/results?search_query=test"),
            None
        );
        assert_eq!(extract_youtube_video_id("https://example.com/watch?v=abc123"), None);
    }

    #[test]
    fn classifies_adoptable_targets() {
        let base = "http://127.0.0.1:3000";

        // Local /player tab adopted, queue UI rejected
        let (prio, adopted) = classify_adoptable_target(
            "http://127.0.0.1:3000/player?src=https%3A%2F%2Fexample.com%2Fv.mp4&title=Demo",
            "Direct Video Player",
            base,
        )
        .unwrap();
        assert_eq!(prio, 100);
        match adopted {
            AdoptedTab::Playing(item) => {
                assert_eq!(item.url, "https://example.com/v.mp4");
                assert_eq!(item.title.as_deref(), Some("Demo"));
                assert_eq!(item.source, VideoSource::DirectVideo);
            }
            other => panic!("expected Playing, got {other:?}"),
        }
        assert!(classify_adoptable_target("http://127.0.0.1:3000/", "view-server", base).is_none());

        // YouTube playable vs non-playable
        let (prio, yt) = classify_adoptable_target(
            "https://www.youtube.com/watch?v=abc123",
            "Cool Video - YouTube",
            base,
        )
        .unwrap();
        assert_eq!(prio, 90);
        match yt {
            AdoptedTab::Playing(item) => {
                assert_eq!(item.source, VideoSource::YouTube);
                assert_eq!(item.title.as_deref(), Some("Cool Video"));
            }
            other => panic!("expected Playing, got {other:?}"),
        }
        assert!(classify_adoptable_target("https://www.youtube.com/shorts/xyz", "Short", base).is_some());
        assert!(classify_adoptable_target("https://www.youtube.com/live/xyz", "Live", base).is_some());
        assert!(classify_adoptable_target("https://youtu.be/xyz", "Share", base).is_some());
        assert!(classify_adoptable_target("https://www.youtube.com/", "YouTube", base).is_none());
        assert!(classify_adoptable_target("https://www.youtube.com/results?search_query=rust", "Search", base).is_none());

        // Twitch playable vs non-playable
        let (prio, tw) = classify_adoptable_target(
            "https://www.twitch.tv/somechannel",
            "SomeChannel - Twitch",
            base,
        )
        .unwrap();
        assert_eq!(prio, 80);
        match tw {
            AdoptedTab::Playing(item) => {
                assert_eq!(item.source, VideoSource::Twitch);
                assert_eq!(item.title.as_deref(), Some("SomeChannel"));
            }
            other => panic!("expected Playing, got {other:?}"),
        }
        assert!(classify_adoptable_target("https://www.twitch.tv/videos/12345", "VOD", base).is_some());
        assert!(classify_adoptable_target("https://clips.twitch.tv/ClipSlug", "Clip", base).is_some());
        assert!(classify_adoptable_target("https://www.twitch.tv/somechannel/clip/ClipSlug", "Clip", base).is_some());
        assert!(classify_adoptable_target("https://www.twitch.tv/", "Twitch", base).is_none());
        assert!(classify_adoptable_target("https://www.twitch.tv/directory", "Browse", base).is_none());
        assert!(classify_adoptable_target("https://www.twitch.tv/settings", "Settings", base).is_none());

        // Direct video URL vs unrelated web page
        let (prio, dv) = classify_adoptable_target("https://cdn.example.com/movie.MP4", "Movie", base).unwrap();
        assert_eq!(prio, 70);
        assert!(matches!(dv, AdoptedTab::Playing(_)));
        assert!(classify_adoptable_target("https://cdn.example.com/clip.webm", "Clip", base).is_some());
        assert!(classify_adoptable_target("https://example.com/article", "Article", base).is_none());

        // Blank tabs vs internal Chrome pages
        assert_eq!(classify_adoptable_target("about:blank", "", base), Some((20, AdoptedTab::BlankTab)));
        assert_eq!(classify_adoptable_target("chrome://newtab/", "New Tab", base), Some((10, AdoptedTab::BlankTab)));
        assert!(classify_adoptable_target("chrome://settings", "Settings", base).is_none());
        assert!(classify_adoptable_target("devtools://devtools/bundled/inspector.html", "DevTools", base).is_none());
    }
}
