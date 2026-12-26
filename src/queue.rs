use std::collections::VecDeque;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::source::{classify_url, VideoSource};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JellyfinItemMeta {
    pub item_id: String,
    pub media_source_id: Option<String>,
    pub play_session_id: String,
    pub play_method: String,
    pub start_position_ticks: i64,
    #[serde(skip_serializing, default)]
    pub stream_url: String,
    #[serde(skip_serializing, default)]
    pub subtitle_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueueItem {
    pub id: Uuid,
    pub url: String,
    pub title: Option<String>,
    pub source: VideoSource,
    pub added_at_epoch_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jellyfin: Option<JellyfinItemMeta>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlaybackPhase {
    Idle,
    Loading,
    Playing,
    Paused,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaybackStatus {
    pub phase: PlaybackPhase,
    pub current: Option<QueueItem>,
    pub current_time_secs: Option<f64>,
    pub duration_secs: Option<f64>,
    pub is_fullscreen: bool,
    pub cdp_connected: bool,
    pub jellyfin_enabled: bool,
    pub jellyfin_connected: bool,
    pub error: Option<String>,
}

impl Default for PlaybackStatus {
    fn default() -> Self {
        Self {
            phase: PlaybackPhase::Idle,
            current: None,
            current_time_secs: None,
            duration_secs: None,
            is_fullscreen: false,
            cdp_connected: false,
            jellyfin_enabled: false,
            jellyfin_connected: false,
            error: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum JellyfinPlaybackEvent {
    Started {
        meta: JellyfinItemMeta,
        position_ticks: i64,
        is_paused: bool,
        is_muted: bool,
        volume_level: u8,
    },
    Progress {
        meta: JellyfinItemMeta,
        position_ticks: i64,
        is_paused: bool,
        is_muted: bool,
        volume_level: u8,
    },
    Stopped {
        meta: JellyfinItemMeta,
        position_ticks: i64,
        is_paused: bool,
        is_muted: bool,
        volume_level: u8,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AppSnapshot {
    pub status: PlaybackStatus,
    pub queue: Vec<QueueItem>,
}

#[derive(Debug)]
pub enum PlayerCommand {
    Enqueue {
        url: String,
        title: Option<String>,
        reply: oneshot::Sender<Result<QueueItem, String>>,
    },
    EnqueueItems {
        items: Vec<QueueItem>,
    },
    EnqueueFront {
        items: Vec<QueueItem>,
    },
    PlayItemsNow {
        items: Vec<QueueItem>,
    },
    Remove {
        id: Uuid,
        reply: oneshot::Sender<bool>,
    },
    Move {
        id: Uuid,
        new_index: usize,
        reply: oneshot::Sender<bool>,
    },
    PlayNow {
        id: Uuid,
        reply: oneshot::Sender<bool>,
    },
    PlayPause,
    SetPaused(bool),
    Seek(f64),
    SetVolume(u8),
    AdjustVolume(i8),
    SetMuted(Option<bool>),
    SetJellyfinConnected(bool),
    Skip,
    ToggleFullscreen,
    Stop,
    ClearQueue,
}

#[derive(Debug, Default)]
pub struct QueueState {
    items: VecDeque<QueueItem>,
}

impl QueueState {
    pub fn enqueue(&mut self, raw_url: &str, title: Option<String>) -> Result<QueueItem, String> {
        let (url, source) = classify_url(raw_url)?;
        let title = title
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());

        let added_at_epoch_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        let item = QueueItem {
            id: Uuid::new_v4(),
            url,
            title,
            source,
            added_at_epoch_ms,
            jellyfin: None,
        };
        self.items.push_back(item.clone());
        Ok(item)
    }

    pub fn push_back_items(&mut self, items: Vec<QueueItem>) {
        self.items.extend(items);
    }

    pub fn push_front_items(&mut self, items: Vec<QueueItem>) {
        for item in items.into_iter().rev() {
            self.items.push_front(item);
        }
    }

    pub fn remove(&mut self, id: Uuid) -> bool {
        if let Some(pos) = self.items.iter().position(|item| item.id == id) {
            self.items.remove(pos);
            true
        } else {
            false
        }
    }

    pub fn move_item(&mut self, id: Uuid, new_index: usize) -> bool {
        let Some(pos) = self.items.iter().position(|item| item.id == id) else {
            return false;
        };
        let Some(item) = self.items.remove(pos) else {
            return false;
        };
        let clamped = new_index.min(self.items.len());
        self.items.insert(clamped, item);
        true
    }

    pub fn take_next(&mut self) -> Option<QueueItem> {
        self.items.pop_front()
    }

    pub fn take_by_id(&mut self, id: Uuid) -> Option<QueueItem> {
        let pos = self.items.iter().position(|item| item.id == id)?;
        self.items.remove(pos)
    }

    pub fn clear(&mut self) {
        self.items.clear();
    }

    pub fn items(&self) -> Vec<QueueItem> {
        self.items.iter().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enqueue_and_take_next_preserve_fifo_order() {
        let mut q = QueueState::default();
        let first = q
            .enqueue("https://www.youtube.com/watch?v=1", Some("  First  ".into()))
            .unwrap();
        let second = q
            .enqueue("https://example.com/v.mp4", Some("   ".into()))
            .unwrap();

        assert_eq!(first.title.as_deref(), Some("First"));
        assert_eq!(first.source, VideoSource::YouTube);
        assert_eq!(second.title, None);
        assert_eq!(second.source, VideoSource::DirectVideo);

        assert_eq!(q.take_next().unwrap().id, first.id);
        assert_eq!(q.take_next().unwrap().id, second.id);
        assert!(q.take_next().is_none());
    }

    #[test]
    fn move_item_reorders_and_clamps() {
        let mut q = QueueState::default();
        let a = q.enqueue("https://example.com/a.mp4", None).unwrap();
        let b = q.enqueue("https://example.com/b.mp4", None).unwrap();
        let c = q.enqueue("https://example.com/c.mp4", None).unwrap();

        assert!(q.move_item(c.id, 0));
        let ids: Vec<Uuid> = q.items().into_iter().map(|i| i.id).collect();
        assert_eq!(ids, vec![c.id, a.id, b.id]);

        assert!(q.move_item(c.id, 99));
        let ids: Vec<Uuid> = q.items().into_iter().map(|i| i.id).collect();
        assert_eq!(ids, vec![a.id, b.id, c.id]);

        assert!(!q.move_item(Uuid::new_v4(), 0));
    }

    #[test]
    fn remove_take_by_id_and_clear() {
        let mut q = QueueState::default();
        let a = q.enqueue("https://example.com/a.mp4", None).unwrap();
        let b = q.enqueue("https://example.com/b.mp4", None).unwrap();
        let c = q.enqueue("https://example.com/c.mp4", None).unwrap();

        assert!(q.remove(b.id));
        assert!(!q.remove(b.id));

        let taken = q.take_by_id(c.id).unwrap();
        assert_eq!(taken.id, c.id);
        assert_eq!(q.items().len(), 1);
        assert_eq!(q.items()[0].id, a.id);

        q.clear();
        assert!(q.items().is_empty());
    }

    #[test]
    fn push_front_and_back_preserve_batch_order() {
        let mk = |label: &str| QueueItem {
            id: Uuid::new_v4(),
            url: format!("https://example.com/{label}.mp4"),
            title: Some(label.to_string()),
            source: VideoSource::DirectVideo,
            added_at_epoch_ms: 0,
            jellyfin: None,
        };

        let mut q = QueueState::default();
        let a = mk("a");
        let b = mk("b");
        let c = mk("c");
        let d = mk("d");

        q.push_back_items(vec![a.clone(), b.clone()]);
        q.push_front_items(vec![c.clone(), d.clone()]);

        let ids: Vec<Uuid> = q.items().into_iter().map(|i| i.id).collect();
        assert_eq!(ids, vec![c.id, d.id, a.id, b.id]);
    }
}
