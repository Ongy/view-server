# view-server

Small Rust web server that hosts a live video view-queue UI and plays queued items in a local Chrome/Chromium browser via the Chrome DevTools Protocol (CDP).

- **YouTube** URLs open directly on `youtube.com` (never embedded), disabling autoplay-next and ignoring ad-end transitions.
- **Twitch** URLs open directly on `twitch.tv`, dismissing mature/content-classification gates when present.
- **Direct video links** (`.mp4`, `.webm`, etc.) open in the self-hosted full-viewport `/player` page.

## Quick Manual Test (`nix run`)

Assuming Chrome/Chromium is already running with remote debugging enabled (see flags below), run:

```bash
nix run .#manual-test
```

This does not launch or download Chromium; it prints the UI/CDP URLs, enables debug logging for `view_server`, and runs `view-server` (which auto-reconnects).

Optional environment variables and forwarded flags:
- `BIND_ADDR` (default `127.0.0.1:3000`)
- `CDP_URL` (default `http://127.0.0.1:9222`)
- `RUST_LOG` (default `view_server=debug,chromiumoxide=warn`)
- Extra CLI arguments can be forwarded after `--`, e.g. `nix run .#manual-test -- --player-base-url http://127.0.0.1:3000`.

## Running `view-server` Separately

### 1. Enable Chrome/Chromium Remote Debugging

You can either:
- Enable remote debugging in `chrome://inspect/#remote-debugging` (modern Chrome/Chromium exposes a WebSocket endpoint via `DevToolsActivePort` and returns `404` on HTTP `/json/version` — `view-server` automatically detects matching loopback `DevToolsActivePort` files under `~/.config`, or you can pass `--devtools-active-port /path/to/DevToolsActivePort`). Approve Chrome's "Allow Remote Debugging" prompt when `view-server` connects.
- Or launch Chrome/Chromium with CDP and autoplay flags:

```bash
chromium \
  --remote-debugging-port=9222 \
  --autoplay-policy=no-user-gesture-required \
  --user-data-dir=/tmp/view-server-profile
```

Using a dedicated `--user-data-dir` keeps your YouTube/Twitch login, cookie consent, and extensions persisted across restarts. On newer Chromium versions, add `--remote-allow-origins=*` if needed.

### 2. Run `view-server`

Via Nix:

```bash
nix run . -- --bind 0.0.0.0:3000 --cdp-url http://127.0.0.1:9222
```

Or inside the devShell:

```bash
nix develop
cargo run -- --bind 0.0.0.0:3000 --cdp-url http://127.0.0.1:9222
```

Environment variables are also supported:
- `BIND_ADDR` (default `0.0.0.0:3000`)
- `CDP_URL` (default `http://127.0.0.1:9222`)
- `DEVTOOLS_ACTIVE_PORT` (optional explicit path to `DevToolsActivePort`)
- `PLAYER_BASE_URL` (default `http://127.0.0.1:<bind_port>`)
- `NO_ADOPT_TAB` (set `true`/`1` or pass `--no-adopt-tab` to disable adopting an already-open tab on startup)

On startup (or first reconnect while idle), `view-server` automatically adopts a suitable already-open tab if found — preferring local `/player` tabs, playable YouTube/Twitch/direct-video tabs, or blank tabs (`about:blank` / `chrome://newtab`) — while ignoring unrelated browsing tabs and the queue UI itself. It does not force fullscreen on adopted playing tabs, so you can toggle it manually from the UI.

Then open `http://localhost:3000` (or `http://<server-ip>:3000` from another device on your LAN).

## Jellyfin Remote Client ("Cast / Play On")

`view-server` can register itself with a Jellyfin server as a controllable device using the Jellyfin WebSocket remote protocol (`POST /Sessions/Capabilities/Full`, `/socket`, `POST /Items/{id}/PlaybackInfo`, and `/Sessions/Playing*` progress reporting).

Authenticate with a username/password (recommended for appearing under your user's **Cast / Play On** menu):

```bash
nix run . -- \
  --jellyfin-url http://192.168.1.10:8096 \
  --jellyfin-username myuser \
  --jellyfin-password mypassword \
  --jellyfin-device-name "Living Room TV"
```

Or pass an existing access token / API key via `--jellyfin-token` / `JELLYFIN_TOKEN` (and optional `--jellyfin-user-id` / `JELLYFIN_USER_ID`, `--jellyfin-device-id` / `JELLYFIN_DEVICE_ID`).

Supported remote commands:
- **Play**: `PlayNow`, `PlayNext`, `PlayLast` (Direct Play, Direct Stream, or progressive HTTP MP4 transcode; supports resume position and external WebVTT subtitles).
- **Playstate**: `Pause`, `Unpause`, `PlayPause`, `Stop`, `NextTrack`, `Seek`.
- **General**: `ToggleFullscreen`, `SetVolume`, `VolumeUp`, `VolumeDown`, `Mute`, `Unmute`, `ToggleMute`, `DisplayMessage` (logged).

Stream URLs containing Jellyfin `api_key` tokens are omitted from `/api/state` and `/ws` responses.

## Building on Ubuntu (`rustup`)

Because Jellyfin HTTPS/WSS uses `native-tls`, install OpenSSL dev headers and `pkg-config` alongside `build-essential`:

```bash
sudo apt install -y build-essential pkg-config libssl-dev
cargo build --release --locked
```

## Tests & Lint

`flake.nix` uses [`crane`](https://github.com/ipetkov/crane) (`buildDepsOnly` + `buildPackage`) with `lib.fileset` source filtering, so `nix build`, `nix run`, and `nix flake check` reuse cached dependency artifacts unless `Cargo.toml` or `Cargo.lock` change, and ignore edits to unrelated files like `flake.nix` or `README.md`.

```bash
nix flake check
nix develop --command cargo test
nix develop --command cargo clippy --all-targets
```
