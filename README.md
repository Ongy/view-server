# view-server

Small Rust web server that hosts a live video view-queue UI and plays queued items in a local Chrome/Chromium browser via the Chrome DevTools Protocol (CDP).

- **YouTube** URLs open directly on `youtube.com` (never embedded), disabling autoplay-next and ignoring ad-end transitions.
- **Twitch** URLs open directly on `twitch.tv`, dismissing mature/content-classification gates when present.
- **Direct video links** (`.mp4`, `.webm`, etc.) open in the self-hosted full-viewport `/player` page.

## Quick Manual Test (`nix run`)

Launch Chromium with remote debugging enabled alongside `view-server` in one command (stops Chromium and cleans up temporary profile on Ctrl-C):

```bash
nix run .#manual-test
```

Optional environment variables and forwarded flags:
- `BIND_ADDR` (default `127.0.0.1:3000`)
- `CDP_PORT` (default `9222`)
- `VIEW_SERVER_PROFILE` (persistent profile directory; defaults to a temporary directory cleaned up on exit)
- `CHROME_BIN` (default `chromium`)
- Extra CLI arguments can be forwarded after `--`, e.g. `nix run .#manual-test -- --player-base-url http://127.0.0.1:3000`.

## Running `view-server` Separately

### 1. Start Chrome/Chromium with Remote Debugging

Launch Chrome or Chromium on the same host with CDP and autoplay enabled:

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
- `PLAYER_BASE_URL` (default `http://127.0.0.1:<bind_port>`)

Then open `http://localhost:3000` (or `http://<server-ip>:3000` from another device on your LAN).

## Tests & Lint

```bash
nix develop --command cargo test
nix develop --command cargo clippy --all-targets
```
