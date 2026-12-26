use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tracing::{debug, info, warn};
use url::{form_urlencoded, Url};
use uuid::Uuid;

use crate::queue::{JellyfinItemMeta, JellyfinPlaybackEvent, PlayerCommand, QueueItem};
use crate::source::VideoSource;

const CLIENT_NAME: &str = "view-server";
const CLIENT_VERSION: &str = env!("CARGO_PKG_VERSION");
const RECONNECT_DELAY: Duration = Duration::from_secs(5);
const DEFAULT_KEEPALIVE_SECS: u64 = 30;
const VOLUME_STEP: i8 = 10;

#[derive(Debug, Clone)]
pub struct JellyfinConfig {
    pub server_url: String,
    pub token: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub user_id: Option<String>,
    pub device_name: String,
    pub device_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundMessage {
    ForceKeepAlive(u64),
    KeepAlive,
    Play(PlayRequestData),
    Playstate(PlaystateRequestData),
    GeneralCommand(GeneralCommandData),
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct PlayRequestData {
    #[serde(default)]
    pub item_ids: Vec<String>,
    #[serde(default)]
    pub start_position_ticks: i64,
    #[serde(default)]
    pub play_command: String,
    #[serde(default)]
    pub media_source_id: Option<String>,
    #[serde(default)]
    pub audio_stream_index: Option<i32>,
    #[serde(default)]
    pub subtitle_stream_index: Option<i32>,
    #[serde(default)]
    pub start_index: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct PlaystateRequestData {
    #[serde(default)]
    pub command: String,
    #[serde(default)]
    pub seek_position_ticks: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct GeneralCommandData {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub arguments: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct WsEnvelope {
    message_type: String,
    #[serde(default)]
    data: Value,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AuthResponse {
    access_token: String,
    user: AuthUser,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AuthUser {
    id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct UserMeResponse {
    id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ItemSummary {
    name: Option<String>,
    series_name: Option<String>,
    index_number: Option<u32>,
    parent_index_number: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct PlaybackInfoResponse {
    #[serde(default)]
    pub media_sources: Vec<MediaSourceInfo>,
    #[serde(default)]
    pub play_session_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct MediaSourceInfo {
    pub id: Option<String>,
    #[serde(default)]
    pub supports_direct_play: bool,
    #[serde(default)]
    pub supports_direct_stream: bool,
    #[serde(default)]
    pub supports_transcoding: bool,
    #[serde(default)]
    pub direct_stream_url: Option<String>,
    #[serde(default)]
    pub transcoding_url: Option<String>,
    #[serde(default)]
    pub media_streams: Vec<MediaStreamInfo>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct MediaStreamInfo {
    #[serde(rename = "Type")]
    pub stream_type: Option<String>,
    pub index: Option<i32>,
    pub delivery_url: Option<String>,
    pub codec: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedStream {
    pub stream_url: String,
    pub play_method: String,
    pub media_source_id: Option<String>,
    pub play_session_id: String,
    pub subtitle_url: Option<String>,
}

fn sanitize_header_value(val: &str) -> String {
    val.replace(['"', '\r', '\n'], "")
}

pub fn build_auth_header(device_name: &str, device_id: &str, token: Option<&str>) -> String {
    let client = sanitize_header_value(CLIENT_NAME);
    let device = sanitize_header_value(device_name);
    let id = sanitize_header_value(device_id);
    let version = sanitize_header_value(CLIENT_VERSION);

    match token {
        Some(tok) if !tok.is_empty() => format!(
            r#"MediaBrowser Client="{client}", Device="{device}", DeviceId="{id}", Version="{version}", Token="{}""#,
            sanitize_header_value(tok)
        ),
        _ => format!(
            r#"MediaBrowser Client="{client}", Device="{device}", DeviceId="{id}", Version="{version}""#
        ),
    }
}

pub fn build_ws_url(base_url: &str, token: &str, device_id: &str) -> Result<String> {
    let mut url =
        Url::parse(base_url.trim()).with_context(|| format!("Invalid Jellyfin URL '{base_url}'"))?;
    let ws_scheme = match url.scheme() {
        "http" => "ws",
        "https" => "wss",
        other => return Err(anyhow!("Unsupported Jellyfin URL scheme '{other}'")),
    };
    url.set_scheme(ws_scheme)
        .map_err(|_| anyhow!("Failed to convert Jellyfin URL scheme to {ws_scheme}"))?;

    let prefix = url.path().trim_end_matches('/');
    url.set_path(&format!("{prefix}/socket"));
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("api_key", token)
        .append_pair("deviceId", device_id)
        .finish();
    url.set_query(Some(&query));
    url.set_fragment(None);
    Ok(url.to_string())
}

pub fn parse_ws_message(text: &str) -> Result<InboundMessage> {
    let env: WsEnvelope =
        serde_json::from_str(text).context("Failed to parse Jellyfin WS envelope")?;
    match env.message_type.as_str() {
        "ForceKeepAlive" => {
            let secs = env.data.as_u64().unwrap_or(DEFAULT_KEEPALIVE_SECS);
            Ok(InboundMessage::ForceKeepAlive(secs))
        }
        "KeepAlive" => Ok(InboundMessage::KeepAlive),
        "Play" => {
            let data: PlayRequestData =
                serde_json::from_value(env.data).context("Invalid Jellyfin Play payload")?;
            Ok(InboundMessage::Play(data))
        }
        "Playstate" => {
            let data: PlaystateRequestData =
                serde_json::from_value(env.data).context("Invalid Jellyfin Playstate payload")?;
            Ok(InboundMessage::Playstate(data))
        }
        "GeneralCommand" => {
            let data: GeneralCommandData = serde_json::from_value(env.data)
                .context("Invalid Jellyfin GeneralCommand payload")?;
            Ok(InboundMessage::GeneralCommand(data))
        }
        other => Ok(InboundMessage::Other(other.to_string())),
    }
}

pub fn chrome_device_profile() -> Value {
    json!({
        "Name": "view-server Chrome",
        "MaxStreamingBitrate": 120000000,
        "MaxStaticBitrate": 100000000,
        "DirectPlayProfiles": [
            {
                "Container": "mp4,m4v",
                "Type": "Video",
                "VideoCodec": "h264,vp8,vp9,av1",
                "AudioCodec": "aac,mp3,opus,flac"
            },
            {
                "Container": "webm",
                "Type": "Video",
                "VideoCodec": "vp8,vp9,av1",
                "AudioCodec": "vorbis,opus"
            },
            {
                "Container": "mp3,aac,m4a,flac,ogg,opus,wav",
                "Type": "Audio"
            }
        ],
        "TranscodingProfiles": [
            {
                "Container": "mp4",
                "Type": "Video",
                "VideoCodec": "h264",
                "AudioCodec": "aac,mp3",
                "Context": "Streaming",
                "Protocol": "http",
                "MaxAudioChannels": "2",
                "BreakOnNonKeyFrames": false
            },
            {
                "Container": "mp3",
                "Type": "Audio",
                "AudioCodec": "mp3",
                "Context": "Streaming",
                "Protocol": "http",
                "MaxAudioChannels": "2"
            }
        ],
        "SubtitleProfiles": [
            {
                "Format": "vtt",
                "Method": "External"
            }
        ]
    })
}

fn join_server_url(base_url: &str, path_and_query: &str, token: &str) -> String {
    let base = base_url.trim_end_matches('/');
    let full = if path_and_query.starts_with("http://") || path_and_query.starts_with("https://") {
        path_and_query.to_string()
    } else if path_and_query.starts_with('/') {
        format!("{base}{path_and_query}")
    } else {
        format!("{base}/{path_and_query}")
    };

    if full.contains("api_key=") || full.contains("ApiKey=") {
        return full;
    }

    if let Ok(mut parsed) = Url::parse(&full) {
        parsed.query_pairs_mut().append_pair("api_key", token);
        parsed.to_string()
    } else {
        let sep = if full.contains('?') { '&' } else { '?' };
        format!("{full}{sep}api_key={token}")
    }
}

pub fn resolve_playback_stream(
    base_url: &str,
    token: &str,
    item_id: &str,
    playback_info: &PlaybackInfoResponse,
    requested_media_source_id: Option<&str>,
    requested_subtitle_index: Option<i32>,
) -> Result<ResolvedStream> {
    let base = base_url.trim_end_matches('/');
    let play_session_id = playback_info
        .play_session_id
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| Uuid::new_v4().simple().to_string());

    let source = requested_media_source_id
        .and_then(|req_id| {
            playback_info
                .media_sources
                .iter()
                .find(|ms| ms.id.as_deref() == Some(req_id))
        })
        .or_else(|| playback_info.media_sources.first());

    let Some(ms) = source else {
        let mut qs = form_urlencoded::Serializer::new(String::new());
        qs.append_pair("static", "true").append_pair("api_key", token);
        return Ok(ResolvedStream {
            stream_url: format!("{base}/Videos/{item_id}/stream?{}", qs.finish()),
            play_method: "DirectPlay".to_string(),
            media_source_id: requested_media_source_id.map(str::to_owned),
            play_session_id,
            subtitle_url: None,
        });
    };

    let media_source_id = ms.id.clone();

    let (stream_url, play_method) = if ms.supports_direct_play {
        let mut qs = form_urlencoded::Serializer::new(String::new());
        qs.append_pair("static", "true");
        if let Some(ref ms_id) = media_source_id {
            qs.append_pair("mediaSourceId", ms_id);
        }
        qs.append_pair("api_key", token);
        (
            format!("{base}/Videos/{item_id}/stream?{}", qs.finish()),
            "DirectPlay".to_string(),
        )
    } else if ms.supports_direct_stream {
        if let Some(ref direct_url) = ms.direct_stream_url {
            (
                join_server_url(base, direct_url, token),
                "DirectStream".to_string(),
            )
        } else {
            let mut qs = form_urlencoded::Serializer::new(String::new());
            qs.append_pair("static", "true");
            if let Some(ref ms_id) = media_source_id {
                qs.append_pair("mediaSourceId", ms_id);
            }
            qs.append_pair("api_key", token);
            (
                format!("{base}/Videos/{item_id}/stream?{}", qs.finish()),
                "DirectStream".to_string(),
            )
        }
    } else if ms.supports_transcoding {
        if let Some(ref transcode_url) = ms.transcoding_url {
            (
                join_server_url(base, transcode_url, token),
                "Transcode".to_string(),
            )
        } else {
            let mut qs = form_urlencoded::Serializer::new(String::new());
            qs.append_pair("videoCodec", "h264")
                .append_pair("audioCodec", "aac")
                .append_pair("playSessionId", &play_session_id)
                .append_pair("api_key", token);
            if let Some(ref ms_id) = media_source_id {
                qs.append_pair("mediaSourceId", ms_id);
            }
            (
                format!("{base}/Videos/{item_id}/stream.mp4?{}", qs.finish()),
                "Transcode".to_string(),
            )
        }
    } else {
        let mut qs = form_urlencoded::Serializer::new(String::new());
        qs.append_pair("videoCodec", "h264")
            .append_pair("audioCodec", "aac")
            .append_pair("playSessionId", &play_session_id)
            .append_pair("api_key", token);
        if let Some(ref ms_id) = media_source_id {
            qs.append_pair("mediaSourceId", ms_id);
        }
        (
            format!("{base}/Videos/{item_id}/stream.mp4?{}", qs.finish()),
            "Transcode".to_string(),
        )
    };

    let subtitle_url = requested_subtitle_index.and_then(|idx| {
        if idx < 0 {
            return None;
        }
        ms.media_streams.iter().find_map(|st| {
            let is_sub = st.stream_type.as_deref() == Some("Subtitle");
            let matches_idx = st.index == Some(idx);
            let is_vtt = st.codec.as_deref().is_some_and(|c| c.eq_ignore_ascii_case("vtt") || c.eq_ignore_ascii_case("webvtt"));
            if is_sub && matches_idx {
                if let Some(ref del_url) = st.delivery_url {
                    return Some(join_server_url(base, del_url, token));
                }
                if is_vtt {
                    if let Some(ref ms_id) = media_source_id {
                        return Some(format!(
                            "{base}/Videos/{item_id}/{ms_id}/Subtitles/{idx}/0/Stream.vtt?api_key={token}"
                        ));
                    }
                }
            }
            None
        })
    });

    Ok(ResolvedStream {
        stream_url,
        play_method,
        media_source_id,
        play_session_id,
        subtitle_url,
    })
}

fn format_item_title(summary: &ItemSummary) -> Option<String> {
    let name = summary.name.as_deref().map(str::trim).filter(|s| !s.is_empty())?;
    if let Some(series) = summary
        .series_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let (Some(season), Some(ep)) = (summary.parent_index_number, summary.index_number) {
            return Some(format!("{series} S{season:02}E{ep:02} - {name}"));
        }
        return Some(format!("{series} - {name}"));
    }
    Some(name.to_string())
}

async fn authenticate(
    http: &reqwest::Client,
    config: &JellyfinConfig,
) -> Result<(String, Option<String>)> {
    let base = config.server_url.trim_end_matches('/');

    if let Some(token) = config.token.as_deref().filter(|s| !s.is_empty()) {
        let mut user_id = config.user_id.clone();
        if user_id.is_none() {
            let auth = build_auth_header(&config.device_name, &config.device_id, Some(token));
            if let Ok(resp) = http
                .get(format!("{base}/Users/Me"))
                .header("Authorization", auth)
                .send()
                .await
            {
                if resp.status().is_success() {
                    if let Ok(me) = resp.json::<UserMeResponse>().await {
                        user_id = Some(me.id);
                    }
                }
            }
        }
        return Ok((token.to_string(), user_id));
    }

    let username = config
        .username
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("Jellyfin requires either --jellyfin-token or --jellyfin-username"))?;
    let password = config.password.as_deref().unwrap_or("");

    let auth = build_auth_header(&config.device_name, &config.device_id, None);
    let resp = http
        .post(format!("{base}/Users/AuthenticateByName"))
        .header("Authorization", auth)
        .json(&json!({
            "Username": username,
            "Pw": password,
        }))
        .send()
        .await
        .context("Failed to call Jellyfin /Users/AuthenticateByName")?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(anyhow!(
            "Jellyfin authentication failed (HTTP {status}): {body}"
        ));
    }

    let auth_resp: AuthResponse = resp
        .json()
        .await
        .context("Failed to parse Jellyfin authentication response")?;
    Ok((auth_resp.access_token, Some(auth_resp.user.id)))
}

async fn register_capabilities(
    http: &reqwest::Client,
    config: &JellyfinConfig,
    token: &str,
) -> Result<()> {
    let base = config.server_url.trim_end_matches('/');
    let auth = build_auth_header(&config.device_name, &config.device_id, Some(token));

    let body = json!({
        "PlayableMediaTypes": ["Video", "Audio"],
        "SupportedCommands": [
            "Play",
            "PlayState",
            "PlayNext",
            "PlayMediaSource",
            "ToggleFullscreen",
            "Mute",
            "Unmute",
            "ToggleMute",
            "SetVolume",
            "VolumeUp",
            "VolumeDown",
            "DisplayMessage"
        ],
        "SupportsMediaControl": true,
        "SupportsPersistentIdentifier": true,
        "DeviceProfile": chrome_device_profile()
    });

    let resp = http
        .post(format!("{base}/Sessions/Capabilities/Full"))
        .header("Authorization", auth)
        .json(&body)
        .send()
        .await
        .context("Failed to register Jellyfin session capabilities")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(anyhow!(
            "Jellyfin /Sessions/Capabilities/Full returned HTTP {status}: {text}"
        ));
    }

    Ok(())
}

async fn fetch_item_title(
    http: &reqwest::Client,
    config: &JellyfinConfig,
    token: &str,
    user_id: Option<&str>,
    item_id: &str,
) -> Option<String> {
    let base = config.server_url.trim_end_matches('/');
    let auth = build_auth_header(&config.device_name, &config.device_id, Some(token));

    let url = if let Some(uid) = user_id {
        format!("{base}/Users/{uid}/Items/{item_id}")
    } else {
        format!("{base}/Items/{item_id}")
    };

    let resp = http.get(url).header("Authorization", auth).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let summary: ItemSummary = resp.json().await.ok()?;
    format_item_title(&summary)
}

async fn fetch_playback_info(
    http: &reqwest::Client,
    config: &JellyfinConfig,
    token: &str,
    user_id: Option<&str>,
    item_id: &str,
    play_req: &PlayRequestData,
) -> Result<PlaybackInfoResponse> {
    let base = config.server_url.trim_end_matches('/');
    let auth = build_auth_header(&config.device_name, &config.device_id, Some(token));

    let mut body = json!({
        "DeviceProfile": chrome_device_profile(),
        "StartTimeTicks": play_req.start_position_ticks.max(0),
        "AutoOpenLiveStream": true
    });
    if let Some(uid) = user_id {
        body["UserId"] = Value::String(uid.to_string());
    }
    if let Some(ref ms_id) = play_req.media_source_id {
        body["MediaSourceId"] = Value::String(ms_id.clone());
    }
    if let Some(idx) = play_req.audio_stream_index {
        body["AudioStreamIndex"] = json!(idx);
    }
    if let Some(idx) = play_req.subtitle_stream_index {
        body["SubtitleStreamIndex"] = json!(idx);
    }

    let resp = http
        .post(format!("{base}/Items/{item_id}/PlaybackInfo"))
        .header("Authorization", auth)
        .json(&body)
        .send()
        .await
        .with_context(|| format!("Failed to fetch Jellyfin PlaybackInfo for {item_id}"))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(anyhow!(
            "Jellyfin PlaybackInfo returned HTTP {status} for {item_id}: {text}"
        ));
    }

    resp.json::<PlaybackInfoResponse>()
        .await
        .context("Failed to parse Jellyfin PlaybackInfo response")
}

async fn build_queue_items_for_play(
    http: &reqwest::Client,
    config: &JellyfinConfig,
    token: &str,
    user_id: Option<&str>,
    play_req: &PlayRequestData,
) -> Vec<QueueItem> {
    let base = config.server_url.trim_end_matches('/');
    let start_idx = play_req.start_index.unwrap_or(0).min(play_req.item_ids.len());
    let mut items = Vec::new();

    for (i, item_id) in play_req.item_ids.iter().enumerate().skip(start_idx) {
        let is_first = i == start_idx;
        let item_start_ticks = if is_first {
            play_req.start_position_ticks.max(0)
        } else {
            0
        };
        let playback_info = match fetch_playback_info(
            http,
            config,
            token,
            user_id,
            item_id,
            play_req,
        )
        .await
        {
            Ok(info) => info,
            Err(err) => {
                warn!(item_id = %item_id, error = format!("{err:#}"), "Falling back to direct stream URL");
                PlaybackInfoResponse {
                    media_sources: Vec::new(),
                    play_session_id: None,
                }
            }
        };

        let resolved = match resolve_playback_stream(
            base,
            token,
            item_id,
            &playback_info,
            if is_first {
                play_req.media_source_id.as_deref()
            } else {
                None
            },
            if is_first {
                play_req.subtitle_stream_index
            } else {
                None
            },
        ) {
            Ok(r) => r,
            Err(err) => {
                warn!(item_id = %item_id, error = format!("{err:#}"), "Skipping unresolvable Jellyfin item");
                continue;
            }
        };

        let title = fetch_item_title(http, config, token, user_id, item_id).await;
        let added_at_epoch_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        items.push(QueueItem {
            id: Uuid::new_v4(),
            url: format!("{base}/web/index.html#!/details?id={item_id}"),
            title,
            source: VideoSource::Jellyfin,
            added_at_epoch_ms,
            jellyfin: Some(JellyfinItemMeta {
                item_id: item_id.clone(),
                media_source_id: resolved.media_source_id,
                play_session_id: resolved.play_session_id,
                play_method: resolved.play_method,
                start_position_ticks: item_start_ticks,
                stream_url: resolved.stream_url,
                subtitle_url: resolved.subtitle_url,
            }),
        });
    }

    items
}

async fn report_playback_event(
    http: &reqwest::Client,
    config: &JellyfinConfig,
    token: &str,
    event: JellyfinPlaybackEvent,
) {
    let base = config.server_url.trim_end_matches('/');
    let auth = build_auth_header(&config.device_name, &config.device_id, Some(token));

    let (endpoint, meta, position_ticks, is_paused, is_muted, volume_level) = match event {
        JellyfinPlaybackEvent::Started {
            meta,
            position_ticks,
            is_paused,
            is_muted,
            volume_level,
        } => (
            "/Sessions/Playing",
            meta,
            position_ticks,
            is_paused,
            is_muted,
            volume_level,
        ),
        JellyfinPlaybackEvent::Progress {
            meta,
            position_ticks,
            is_paused,
            is_muted,
            volume_level,
        } => (
            "/Sessions/Playing/Progress",
            meta,
            position_ticks,
            is_paused,
            is_muted,
            volume_level,
        ),
        JellyfinPlaybackEvent::Stopped {
            meta,
            position_ticks,
            is_paused,
            is_muted,
            volume_level,
        } => (
            "/Sessions/Playing/Stopped",
            meta,
            position_ticks,
            is_paused,
            is_muted,
            volume_level,
        ),
    };

    let mut body = json!({
        "ItemId": meta.item_id,
        "PlaySessionId": meta.play_session_id,
        "PositionTicks": position_ticks,
        "IsPaused": is_paused,
        "IsMuted": is_muted,
        "VolumeLevel": volume_level,
        "CanSeek": true,
        "PlayMethod": meta.play_method,
    });
    if let Some(ref ms_id) = meta.media_source_id {
        body["MediaSourceId"] = Value::String(ms_id.clone());
    }

    match http
        .post(format!("{base}{endpoint}"))
        .header("Authorization", auth)
        .json(&body)
        .send()
        .await
    {
        Ok(resp) if !resp.status().is_success() => {
            debug!(
                endpoint = endpoint,
                status = %resp.status(),
                "Jellyfin playback report returned non-success"
            );
        }
        Err(err) => {
            debug!(
                endpoint = endpoint,
                error = %err,
                "Failed to send Jellyfin playback report"
            );
        }
        Ok(_) => {}
    }
}

async fn handle_inbound_message(
    msg: InboundMessage,
    http: &reqwest::Client,
    config: &JellyfinConfig,
    token: &str,
    user_id: Option<&str>,
    cmd_tx: &mpsc::Sender<PlayerCommand>,
) -> Option<u64> {
    match msg {
        InboundMessage::ForceKeepAlive(secs) => return Some(secs),
        InboundMessage::KeepAlive => {}
        InboundMessage::Play(play_req) => {
            info!(
                command = %play_req.play_command,
                count = play_req.item_ids.len(),
                "Received Jellyfin Play command"
            );
            let items =
                build_queue_items_for_play(http, config, token, user_id, &play_req).await;
            if items.is_empty() {
                return None;
            }
            let cmd = match play_req.play_command.as_str() {
                "PlayNext" => PlayerCommand::EnqueueFront { items },
                "PlayLast" => PlayerCommand::EnqueueItems { items },
                _ => PlayerCommand::PlayItemsNow { items },
            };
            let _ = cmd_tx.send(cmd).await;
        }
        InboundMessage::Playstate(ps) => {
            info!(command = %ps.command, "Received Jellyfin Playstate command");
            let cmd = match ps.command.as_str() {
                "Stop" => Some(PlayerCommand::Stop),
                "Pause" => Some(PlayerCommand::SetPaused(true)),
                "Unpause" => Some(PlayerCommand::SetPaused(false)),
                "PlayPause" => Some(PlayerCommand::PlayPause),
                "NextTrack" => Some(PlayerCommand::Skip),
                "Seek" => ps
                    .seek_position_ticks
                    .map(|ticks| PlayerCommand::Seek(ticks as f64 / 10_000_000.0)),
                other => {
                    debug!(command = %other, "Ignoring unsupported Jellyfin Playstate command");
                    None
                }
            };
            if let Some(c) = cmd {
                let _ = cmd_tx.send(c).await;
            }
        }
        InboundMessage::GeneralCommand(gc) => {
            info!(command = %gc.name, "Received Jellyfin GeneralCommand");
            match gc.name.as_str() {
                "ToggleFullscreen" => {
                    let _ = cmd_tx.send(PlayerCommand::ToggleFullscreen).await;
                }
                "Mute" => {
                    let _ = cmd_tx.send(PlayerCommand::SetMuted(Some(true))).await;
                }
                "Unmute" => {
                    let _ = cmd_tx.send(PlayerCommand::SetMuted(Some(false))).await;
                }
                "ToggleMute" => {
                    let _ = cmd_tx.send(PlayerCommand::SetMuted(None)).await;
                }
                "SetVolume" => {
                    if let Some(level) = gc
                        .arguments
                        .get("Volume")
                        .and_then(|v| v.parse::<u8>().ok())
                    {
                        let _ = cmd_tx.send(PlayerCommand::SetVolume(level.min(100))).await;
                    }
                }
                "VolumeUp" => {
                    let _ = cmd_tx.send(PlayerCommand::AdjustVolume(VOLUME_STEP)).await;
                }
                "VolumeDown" => {
                    let _ = cmd_tx.send(PlayerCommand::AdjustVolume(-VOLUME_STEP)).await;
                }
                "DisplayMessage" => {
                    let header = gc.arguments.get("Header").map(String::as_str).unwrap_or("");
                    let text = gc.arguments.get("Text").map(String::as_str).unwrap_or("");
                    info!(header = %header, text = %text, "Jellyfin DisplayMessage");
                }
                other => {
                    debug!(command = %other, "Ignoring unsupported Jellyfin GeneralCommand");
                }
            }
        }
        InboundMessage::Other(other) => {
            debug!(message_type = %other, "Ignoring Jellyfin WebSocket message");
        }
    }
    None
}

pub fn spawn_jellyfin_client(
    config: JellyfinConfig,
    cmd_tx: mpsc::Sender<PlayerCommand>,
    mut event_rx: mpsc::UnboundedReceiver<JellyfinPlaybackEvent>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .expect("Failed to construct reqwest client");

        loop {
            let (token, user_id) = match authenticate(&http, &config).await {
                Ok(pair) => pair,
                Err(err) => {
                    warn!(error = format!("{err:#}"), "Jellyfin auth failed; retrying");
                    let _ = cmd_tx.send(PlayerCommand::SetJellyfinConnected(false)).await;
                    tokio::time::sleep(RECONNECT_DELAY).await;
                    continue;
                }
            };

            if let Err(err) = register_capabilities(&http, &config, &token).await {
                warn!(
                    error = format!("{err:#}"),
                    "Jellyfin capability registration failed; retrying"
                );
                let _ = cmd_tx.send(PlayerCommand::SetJellyfinConnected(false)).await;
                tokio::time::sleep(RECONNECT_DELAY).await;
                continue;
            }

            let ws_url = match build_ws_url(&config.server_url, &token, &config.device_id) {
                Ok(u) => u,
                Err(err) => {
                    warn!(error = format!("{err:#}"), "Invalid Jellyfin WebSocket URL");
                    let _ = cmd_tx.send(PlayerCommand::SetJellyfinConnected(false)).await;
                    return;
                }
            };

            info!(server = %config.server_url, device = %config.device_name, "Connecting to Jellyfin WebSocket");
            let ws_stream = match connect_async(&ws_url).await {
                Ok((stream, _)) => stream,
                Err(err) => {
                    warn!(error = %err, "Jellyfin WebSocket connect failed; retrying");
                    let _ = cmd_tx.send(PlayerCommand::SetJellyfinConnected(false)).await;
                    tokio::time::sleep(RECONNECT_DELAY).await;
                    continue;
                }
            };

            info!("Connected to Jellyfin WebSocket; registered as remote control target");
            let _ = cmd_tx.send(PlayerCommand::SetJellyfinConnected(true)).await;

            let (mut ws_write, mut ws_read) = ws_stream.split();
            let mut keepalive_secs = DEFAULT_KEEPALIVE_SECS;
            let mut keepalive_tick = tokio::time::interval(Duration::from_secs(keepalive_secs));
            keepalive_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    maybe_msg = ws_read.next() => {
                        match maybe_msg {
                            Some(Ok(WsMessage::Text(text))) => {
                                match parse_ws_message(&text) {
                                    Ok(parsed) => {
                                        if let Some(force_secs) = handle_inbound_message(
                                            parsed,
                                            &http,
                                            &config,
                                            &token,
                                            user_id.as_deref(),
                                            &cmd_tx,
                                        ).await {
                                            let half = (force_secs / 2).clamp(5, 60);
                                            if half != keepalive_secs {
                                                keepalive_secs = half;
                                                keepalive_tick = tokio::time::interval(Duration::from_secs(keepalive_secs));
                                                keepalive_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                                            }
                                            if ws_write.send(WsMessage::Text(r#"{"MessageType":"KeepAlive"}"#.into())).await.is_err() {
                                                break;
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        debug!(error = format!("{err:#}"), "Ignoring unparseable Jellyfin WS message");
                                    }
                                }
                            }
                            Some(Ok(WsMessage::Ping(payload))) => {
                                if ws_write.send(WsMessage::Pong(payload)).await.is_err() {
                                    break;
                                }
                            }
                            Some(Ok(WsMessage::Close(_))) | None => {
                                info!("Jellyfin WebSocket closed");
                                break;
                            }
                            Some(Ok(_)) => {}
                            Some(Err(err)) => {
                                warn!(error = %err, "Jellyfin WebSocket error");
                                break;
                            }
                        }
                    }
                    maybe_event = event_rx.recv() => {
                        let Some(event) = maybe_event else {
                            info!("Jellyfin event channel closed; stopping client");
                            return;
                        };
                        report_playback_event(&http, &config, &token, event).await;
                    }
                    _ = keepalive_tick.tick() => {
                        if ws_write.send(WsMessage::Text(r#"{"MessageType":"KeepAlive"}"#.into())).await.is_err() {
                            warn!("Failed to send Jellyfin KeepAlive");
                            break;
                        }
                    }
                }
            }

            let _ = cmd_tx.send(PlayerCommand::SetJellyfinConnected(false)).await;
            tokio::time::sleep(RECONNECT_DELAY).await;
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_mediabrowser_auth_header_and_sanitizes_quotes() {
        let without_tok = build_auth_header("living\"room", "dev-1", None);
        assert_eq!(
            without_tok,
            r#"MediaBrowser Client="view-server", Device="livingroom", DeviceId="dev-1", Version="0.1.0""#
        );

        let with_tok = build_auth_header("TV", "dev-2", Some("secret-tok"));
        assert!(with_tok.contains(r#"Token="secret-tok""#));
    }

    #[test]
    fn builds_ws_url_with_path_prefix() {
        let ws = build_ws_url("http://192.168.1.5:8096", "tok123", "dev-1").unwrap();
        assert_eq!(
            ws,
            "ws://192.168.1.5:8096/socket?api_key=tok123&deviceId=dev-1"
        );

        let wss = build_ws_url("https://media.example.com/jellyfin/", "tok", "dev").unwrap();
        assert_eq!(
            wss,
            "wss://media.example.com/jellyfin/socket?api_key=tok&deviceId=dev"
        );

        assert!(build_ws_url("ftp://media.example.com", "tok", "dev").is_err());
    }

    #[test]
    fn parses_inbound_ws_messages() {
        let ka = parse_ws_message(r#"{"MessageType":"ForceKeepAlive","Data":60}"#).unwrap();
        assert_eq!(ka, InboundMessage::ForceKeepAlive(60));

        let play = parse_ws_message(
            r#"{
                "MessageType":"Play",
                "Data":{
                    "ItemIds":["item-a","item-b"],
                    "StartPositionTicks":50000000,
                    "PlayCommand":"PlayNext",
                    "SubtitleStreamIndex":2
                }
            }"#,
        )
        .unwrap();
        match play {
            InboundMessage::Play(p) => {
                assert_eq!(p.item_ids, vec!["item-a", "item-b"]);
                assert_eq!(p.start_position_ticks, 50_000_000);
                assert_eq!(p.play_command, "PlayNext");
                assert_eq!(p.subtitle_stream_index, Some(2));
            }
            other => panic!("unexpected: {other:?}"),
        }

        let ps = parse_ws_message(
            r#"{"MessageType":"Playstate","Data":{"Command":"Seek","SeekPositionTicks":120000000}}"#,
        )
        .unwrap();
        assert_eq!(
            ps,
            InboundMessage::Playstate(PlaystateRequestData {
                command: "Seek".to_string(),
                seek_position_ticks: Some(120_000_000),
            })
        );

        let gc = parse_ws_message(
            r#"{"MessageType":"GeneralCommand","Data":{"Name":"SetVolume","Arguments":{"Volume":"42"}}}"#,
        )
        .unwrap();
        match gc {
            InboundMessage::GeneralCommand(c) => {
                assert_eq!(c.name, "SetVolume");
                assert_eq!(c.arguments.get("Volume").map(String::as_str), Some("42"));
            }
            other => panic!("unexpected: {other:?}"),
        }

        let other = parse_ws_message(r#"{"MessageType":"Sessions","Data":[]}"#).unwrap();
        assert_eq!(other, InboundMessage::Other("Sessions".to_string()));
    }

    #[test]
    fn resolves_direct_play_transcode_and_subtitles() {
        let direct_info = PlaybackInfoResponse {
            play_session_id: Some("sess-1".to_string()),
            media_sources: vec![MediaSourceInfo {
                id: Some("ms-1".to_string()),
                supports_direct_play: true,
                supports_direct_stream: true,
                supports_transcoding: true,
                direct_stream_url: None,
                transcoding_url: None,
                media_streams: vec![MediaStreamInfo {
                    stream_type: Some("Subtitle".to_string()),
                    index: Some(2),
                    delivery_url: Some("/Videos/item1/ms-1/Subtitles/2/0/Stream.vtt".to_string()),
                    codec: Some("vtt".to_string()),
                }],
            }],
        };

        let resolved = resolve_playback_stream(
            "http://jf.local:8096",
            "tok",
            "item1",
            &direct_info,
            None,
            Some(2),
        )
        .unwrap();
        assert_eq!(resolved.play_method, "DirectPlay");
        assert_eq!(
            resolved.stream_url,
            "http://jf.local:8096/Videos/item1/stream?static=true&mediaSourceId=ms-1&api_key=tok"
        );
        assert_eq!(
            resolved.subtitle_url.as_deref(),
            Some("http://jf.local:8096/Videos/item1/ms-1/Subtitles/2/0/Stream.vtt?api_key=tok")
        );

        let transcode_info = PlaybackInfoResponse {
            play_session_id: Some("sess-2".to_string()),
            media_sources: vec![MediaSourceInfo {
                id: Some("ms-2".to_string()),
                supports_direct_play: false,
                supports_direct_stream: false,
                supports_transcoding: true,
                direct_stream_url: None,
                transcoding_url: Some("/videos/item2/stream.mp4?VideoCodec=h264".to_string()),
                media_streams: Vec::new(),
            }],
        };
        let tr = resolve_playback_stream(
            "http://jf.local:8096/",
            "tok",
            "item2",
            &transcode_info,
            None,
            None,
        )
        .unwrap();
        assert_eq!(tr.play_method, "Transcode");
        assert_eq!(
            tr.stream_url,
            "http://jf.local:8096/videos/item2/stream.mp4?VideoCodec=h264&api_key=tok"
        );
    }

    #[test]
    fn formats_movie_and_episode_titles() {
        let movie = ItemSummary {
            name: Some("Inception".to_string()),
            series_name: None,
            index_number: None,
            parent_index_number: None,
        };
        assert_eq!(format_item_title(&movie).as_deref(), Some("Inception"));

        let ep = ItemSummary {
            name: Some("Pilot".to_string()),
            series_name: Some("Show".to_string()),
            index_number: Some(1),
            parent_index_number: Some(2),
        };
        assert_eq!(format_item_title(&ep).as_deref(), Some("Show S02E01 - Pilot"));
    }
}
