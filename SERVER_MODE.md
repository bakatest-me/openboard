# OpenBoard fork: server mode (plan v2, 2026-12-19)

Upstream: github.com/igorsyrbu/openboard @ b682b3f (MIT). Fork: `~/code/openboard-server`, branch `server-mode`, remote `upstream`.

## Why
AI agents must reach the board 24/7, even while Jame's devices are asleep or off.

## Decisions (v2)
- Server = the always-on primary copy. Agents write to it; devices sync when they wake. Devices keep full offline + local mode exactly as today (no server unless the sync connector is configured).
- Hosting: small VPS on Tailscale (default). Public HTTPS via Caddy optional. Docker in Phase 1.
- Single user; existing native apps sync to the server; server data unencrypted; stay close to upstream (additive dirs, minimal core diffs); macOS first.

## Architecture
New crate `server/` (Rust, axum, tokio) embedding `openboard-core` with its own SQLite at `/data/OpenBoard.sqlite`.

| Endpoint | Does | Core call |
|---|---|---|
| `POST /v1/mcp` | MCP JSON-RPC over HTTP for agents (streamable HTTP, JSON responses; no SSE in P1) | `agent::handle_mcp` |
| `POST /v1/sync/push` | JSONL change lines from a device | `ProjectStore::apply_changes` |
| `GET /v1/sync/pull?since=SEQ&device=ID` | Server feed after SEQ, skipping the caller's own lines | `ProjectStore::changes_for` |
| `GET /v1/sync/base` | Full board export for a first join | `export_json` |
| `GET /v1/health` | Liveness, no auth | - |

- Sync model unchanged: HLC per-field last-writer-wins; losers kept in History. Server relays device lines onward via its own feed.
- Tokens: `openboard-server token add <name> --kind agent|device` prints a token once; server stores a SHA-256 hash in `/data/tokens.json`. Agent tokens: `/v1/mcp` only, actor = token name. Device tokens: `/v1/sync/*` only. `token list|revoke`.
- Device side: `connectors/server/` connector (Python, no deps, modelled on `samples/connector/s3`): every 60 s push own changes, pull others, apply; first run sends base. Settings: URL, token (secret), device name. Zero GUI changes on macOS.
- Concurrency: `ProjectStore` holds one connection and a store-wide actor. Server serialises requests behind one lock: set actor -> call -> release, inside `spawn_blocking`. Fine for single-user traffic.
- Minimal core diff: make `changes_for` / `apply_changes` `pub` (now `pub(crate)`); nothing else in `core/` unless unavoidable.
- Known P1 limit: claims (`agent_claim`) are local fields and do not sync, so devices won't show which agent holds an item. Agents all claim on the server, so they still never collide.

## Phase 0 - done
Local fork created (above). GitHub fork pending Jame's sign-in, then `git remote add origin <fork>` and push `server-mode`.

## Phase 1 - prototype (~1 week)
- @Lin: `server/` crate (sync endpoints, token store + CLI, auth middleware, locking), `connectors/server/`, `server/Dockerfile` (multi-stage, distroless/debian-slim, volume `/data`), `server/README.md` (VPS + Tailscale steps, optional Caddyfile).
- @Orion: `/v1/mcp` handler + agent-token auth on Lin's skeleton; verify Claude Code connects (`claude mcp add --transport http openboard http://<host>:8787/v1/mcp --header "Authorization: Bearer ..."`) and can list/add/edit/move/claim with no device online.
- @Rigel: end-to-end test script: server in Docker + two device stores (two `openboard` data dirs) + one agent. Cases: agent edit while devices offline then appears on wake; offline edits on both devices; same-field conflict (newest wins, loser in History); delete vs edit; token rejection.
- Demo (done when): with both devices offline, an agent edits the board through the server; device A comes online, syncs, and shows the change.

## Phase 2 - harden
Shield: token/exposure review, rate limit, backups of `/data`. Pixel: macOS "Sync server" pane. Rigel: release CI image (GHCR). Lin: SSE push instead of 60 s polling if wanted.

## Phase 3 - optional
Web client, sync of claim status, multi-user.

## Status (2026-12-19)
- GitHub fork: github.com/bakatest-me/openboard, branch `server-mode`.
- Built: `server/` (sync, tokens, `/v1/mcp`), `connectors/server/`, Dockerfile, README. Core diff: `changes_for`/`apply_changes` made `pub` only.
- Verified on macOS: `server` cargo test 10/10; core 160/160; connector test passes; e2e 6/6. Demo (agent edits via MCP while devices offline, device sees it after sync) passes; real Claude Code connected over HTTP.
- Fixed (dce2a18): a change newer than a local delete brings the item back from History; a newer remote delete archives the item on other devices (upstream behaviour, kept: recoverable). Upstream-PR candidate.
- Not yet run: Docker build/run, a real VPS/Tailscale/Caddy deploy, the in-app connector scheduler, Windows launcher, concurrent agents.
- Other limits: fresh server has no projects until a device syncs (no MCP create_project); claims don't sync; claim `agent` name is client-supplied.

## Backup and restore (k3s deployment)
`deploy/k3s/` ships an hourly CronJob that writes a verified online copy of `OpenBoard.sqlite` to MinIO bucket
`openboard-backups` (24 newest kept), and a server init container that restores the newest copy onto an empty volume.
Each backup is a tar.gz of the DB and `tokens.json`, so a restore keeps the existing tokens (old DB-only backups still restore but need tokens reissued). Details, manual run,
manual restore and key rotation: [`deploy/k3s/README.md`](deploy/k3s/README.md#backup-and-restore).
