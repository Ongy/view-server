use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, watch};
use uuid::Uuid;

use crate::queue::{AppSnapshot, PlayerCommand};

#[derive(Clone)]
pub struct AppState {
    pub cmd_tx: mpsc::Sender<PlayerCommand>,
    pub snapshot_rx: watch::Receiver<AppSnapshot>,
}

#[derive(Debug, Deserialize)]
pub struct EnqueueRequest {
    pub url: String,
    pub title: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct MoveRequest {
    pub index: usize,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index_handler))
        .route("/player", get(player_handler))
        .route("/ws", get(ws_handler))
        .route("/api/state", get(state_handler))
        .route("/api/queue", post(enqueue_handler))
        .route("/api/queue/clear", post(clear_handler))
        .route("/api/queue/{id}", delete(remove_handler))
        .route("/api/queue/{id}/play", post(play_now_handler))
        .route("/api/queue/{id}/move", post(move_handler))
        .route("/api/controls/play-pause", post(play_pause_handler))
        .route("/api/controls/skip", post(skip_handler))
        .route("/api/controls/fullscreen", post(fullscreen_handler))
        .route("/api/controls/stop", post(stop_handler))
        .with_state(state)
}

async fn index_handler() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn player_handler() -> Html<&'static str> {
    Html(include_str!("../static/player.html"))
}

async fn state_handler(State(state): State<AppState>) -> Json<AppSnapshot> {
    Json(state.snapshot_rx.borrow().clone())
}

async fn enqueue_handler(
    State(state): State<AppState>,
    Json(req): Json<EnqueueRequest>,
) -> Response {
    let (reply_tx, reply_rx) = oneshot::channel();
    if state
        .cmd_tx
        .send(PlayerCommand::Enqueue {
            url: req.url,
            title: req.title,
            reply: reply_tx,
        })
        .await
        .is_err()
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorBody {
                error: "Controller unavailable".to_string(),
            }),
        )
            .into_response();
    }

    match reply_rx.await {
        Ok(Ok(item)) => (StatusCode::CREATED, Json(item)).into_response(),
        Ok(Err(msg)) => (StatusCode::BAD_REQUEST, Json(ErrorBody { error: msg })).into_response(),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorBody {
                error: "Controller dropped reply".to_string(),
            }),
        )
            .into_response(),
    }
}

async fn remove_handler(State(state): State<AppState>, Path(id): Path<Uuid>) -> StatusCode {
    let (reply_tx, reply_rx) = oneshot::channel();
    if state
        .cmd_tx
        .send(PlayerCommand::Remove {
            id,
            reply: reply_tx,
        })
        .await
        .is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    match reply_rx.await {
        Ok(true) => StatusCode::NO_CONTENT,
        Ok(false) => StatusCode::NOT_FOUND,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

async fn play_now_handler(State(state): State<AppState>, Path(id): Path<Uuid>) -> StatusCode {
    let (reply_tx, reply_rx) = oneshot::channel();
    if state
        .cmd_tx
        .send(PlayerCommand::PlayNow {
            id,
            reply: reply_tx,
        })
        .await
        .is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    match reply_rx.await {
        Ok(true) => StatusCode::NO_CONTENT,
        Ok(false) => StatusCode::NOT_FOUND,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

async fn move_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(req): Json<MoveRequest>,
) -> StatusCode {
    let (reply_tx, reply_rx) = oneshot::channel();
    if state
        .cmd_tx
        .send(PlayerCommand::Move {
            id,
            new_index: req.index,
            reply: reply_tx,
        })
        .await
        .is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    match reply_rx.await {
        Ok(true) => StatusCode::NO_CONTENT,
        Ok(false) => StatusCode::NOT_FOUND,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

async fn clear_handler(State(state): State<AppState>) -> StatusCode {
    send_fire_and_forget(&state.cmd_tx, PlayerCommand::ClearQueue).await
}

async fn play_pause_handler(State(state): State<AppState>) -> StatusCode {
    send_fire_and_forget(&state.cmd_tx, PlayerCommand::PlayPause).await
}

async fn skip_handler(State(state): State<AppState>) -> StatusCode {
    send_fire_and_forget(&state.cmd_tx, PlayerCommand::Skip).await
}

async fn fullscreen_handler(State(state): State<AppState>) -> StatusCode {
    send_fire_and_forget(&state.cmd_tx, PlayerCommand::ToggleFullscreen).await
}

async fn stop_handler(State(state): State<AppState>) -> StatusCode {
    send_fire_and_forget(&state.cmd_tx, PlayerCommand::Stop).await
}

async fn send_fire_and_forget(tx: &mpsc::Sender<PlayerCommand>, cmd: PlayerCommand) -> StatusCode {
    if tx.send(cmd).await.is_ok() {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    }
}

async fn ws_handler(State(state): State<AppState>, ws: WebSocketUpgrade) -> impl IntoResponse {
    let rx = state.snapshot_rx.clone();
    ws.on_upgrade(move |socket| handle_socket(socket, rx))
}

async fn handle_socket(mut socket: WebSocket, mut rx: watch::Receiver<AppSnapshot>) {
    let initial = rx.borrow().clone();
    if let Ok(json) = serde_json::to_string(&initial) {
        if socket.send(Message::Text(json.into())).await.is_err() {
            return;
        }
    }

    loop {
        tokio::select! {
            changed = rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let snap = rx.borrow().clone();
                if let Ok(json) = serde_json::to_string(&snap) {
                    if socket.send(Message::Text(json.into())).await.is_err() {
                        break;
                    }
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::*;
    use crate::queue::{PlaybackStatus, QueueItem, QueueState};
    use crate::source::VideoSource;

    fn spawn_fake_controller() -> (AppState, tokio::task::JoinHandle<()>) {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(16);
        let (snapshot_tx, snapshot_rx) = watch::channel(AppSnapshot::default());

        let task = tokio::spawn(async move {
            let mut queue = QueueState::default();
            let status = PlaybackStatus::default();
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    PlayerCommand::Enqueue { url, title, reply } => {
                        let _ = reply.send(queue.enqueue(&url, title));
                    }
                    PlayerCommand::Remove { id, reply } => {
                        let _ = reply.send(queue.remove(id));
                    }
                    PlayerCommand::Move {
                        id,
                        new_index,
                        reply,
                    } => {
                        let _ = reply.send(queue.move_item(id, new_index));
                    }
                    PlayerCommand::PlayNow { id, reply } => {
                        let _ = reply.send(queue.take_by_id(id).is_some());
                    }
                    PlayerCommand::ClearQueue => queue.clear(),
                    PlayerCommand::EnqueueItems { items } => queue.push_back_items(items),
                    PlayerCommand::EnqueueFront { items } => queue.push_front_items(items),
                    PlayerCommand::PlayItemsNow { items } => {
                        let _ = items;
                    }
                    PlayerCommand::PlayPause
                    | PlayerCommand::SetPaused(_)
                    | PlayerCommand::Seek(_)
                    | PlayerCommand::SetVolume(_)
                    | PlayerCommand::AdjustVolume(_)
                    | PlayerCommand::SetMuted(_)
                    | PlayerCommand::SetJellyfinConnected(_)
                    | PlayerCommand::Skip
                    | PlayerCommand::ToggleFullscreen
                    | PlayerCommand::Stop => {}
                }
                let _ = snapshot_tx.send(AppSnapshot {
                    status: status.clone(),
                    queue: queue.items(),
                });
            }
        });

        (
            AppState {
                cmd_tx,
                snapshot_rx,
            },
            task,
        )
    }

    #[tokio::test]
    async fn serves_html_pages_and_state() {
        let (state, _task) = spawn_fake_controller();
        let app = build_router(state);

        let res = app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        assert!(String::from_utf8_lossy(&body).contains("view-server"));

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/player")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        assert!(String::from_utf8_lossy(&body).contains("<video id=\"player\""));

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/api/state")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let snap: AppSnapshot = serde_json::from_slice(&body).unwrap();
        assert!(snap.queue.is_empty());
    }

    #[tokio::test]
    async fn queue_crud_endpoints_work() {
        let (state, _task) = spawn_fake_controller();
        let app = build_router(state);

        // Invalid URL -> 400
        let bad = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/queue")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"url":"ftp://bad.example/file.mp4"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

        // Valid YouTube enqueue -> 201
        let ok1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/queue")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"url":"https://www.youtube.com/watch?v=abc","title":"YT"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok1.status(), StatusCode::CREATED);
        let item1: QueueItem =
            serde_json::from_slice(&ok1.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(item1.source, VideoSource::YouTube);

        // Valid Direct enqueue -> 201
        let ok2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/queue")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"url":"https://example.com/clip.mp4"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok2.status(), StatusCode::CREATED);
        let item2: QueueItem =
            serde_json::from_slice(&ok2.into_body().collect().await.unwrap().to_bytes()).unwrap();

        // Move item2 to index 0 -> 204
        let moved = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/queue/{}/move", item2.id))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"index":0}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(moved.status(), StatusCode::NO_CONTENT);

        // Remove item1 -> 204, then second delete -> 404
        let del = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/api/queue/{}", item1.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del.status(), StatusCode::NO_CONTENT);

        let del_again = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/api/queue/{}", item1.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del_again.status(), StatusCode::NOT_FOUND);

        // Clear queue -> 204
        let cleared = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/queue/clear")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cleared.status(), StatusCode::NO_CONTENT);
    }
}
