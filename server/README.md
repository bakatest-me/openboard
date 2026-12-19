# OpenBoard server

The always-on copy of your board. AI agents work on it through `/v1/mcp` while your devices sleep;
your devices sync with it through `/v1/sync/*` when they wake. Local mode doesn't change: a device
with no server set up works exactly as before. The plan is in [`SERVER_MODE.md`](../SERVER_MODE.md).

| Endpoint | Token | Does |
|---|---|---|
| `GET /v1/health` | none | liveness |
| `POST /v1/sync/push` | device | JSONL change lines in, a summary out |
| `GET /v1/sync/pull?since=SEQ&device=ID[&limit=N]` | device | the server's feed after SEQ, without that device's own lines, as JSONL |
| `GET /v1/sync/base` | device | the whole board, export file format |
| `POST /v1/mcp` | agent | MCP over HTTP for agents |

Tokens come in two kinds: **device** (sync only) and **agent** (MCP only). The server stores only a
SHA-256 hash of each in `$OPENBOARD_DATA/tokens.json`; the token is shown once when you make it.

## Run it

Settings (environment): `OPENBOARD_DATA` (default `/data`: `OpenBoard.sqlite` and `tokens.json`),
`OPENBOARD_BIND` (default `0.0.0.0:8787`).

```sh
# build (Rust 1.91 or newer)
cd server && cargo build --release        # target/release/openboard-server
cd server && cargo test                   # auth and push/pull tests

# run
export OPENBOARD_DATA=$HOME/openboard-data
openboard-server token add macbook --kind device     # prints the token once
openboard-server token add claude  --kind agent
openboard-server token list
openboard-server token revoke macbook                # takes effect at once, no restart
openboard-server                                     # same as: openboard-server serve
```

## Connect an agent

Give each agent its own token: its name is what History and the sync feed show as the author of
every change it makes (whatever the client calls itself). Agent tokens work on `/v1/mcp` only.

```sh
openboard-server token add nightly-agent --kind agent      # prints obs_… once

# Claude Code
claude mcp add --transport http openboard http://<host>:8787/v1/mcp \
  --header "Authorization: Bearer obs_…"
claude mcp list                                            # openboard: … ✔ Connected
```

Any MCP client that speaks streamable HTTP works the same way: point it at `/v1/mcp` with the
bearer header. The server answers with plain JSON (no SSE stream; `GET /v1/mcp` is 405), hands out
an `Mcp-Session-Id` on `initialize` but doesn't need it back, and accepts batches.

The agent gets the same tools as `openboard mcp` on a device (list, create, update, move, claim,
release, history…). It can't create projects: make them on a device and let it sync first. Claims
stay on the server (they don't sync), which is fine because all agents claim through the server.

## On a VPS with Tailscale (recommended)

Nothing is exposed to the internet: the server is reachable only from your own devices.

1. Make a small VPS (1 vCPU, 512 MB is plenty) with Debian or Ubuntu and install Docker.
2. Install Tailscale on it (`curl -fsSL https://tailscale.com/install.sh | sh`, then
   `sudo tailscale up`) and on every device that will sync or run an agent. Note the VPS's name on
   your tailnet (for example `board`).
3. Build and start the server, published on the tailnet address only. From the repository root:
   ```sh
   docker build -f server/Dockerfile -t openboard-server .
   TS_IP=$(tailscale ip -4)
   docker run -d --name openboard --restart unless-stopped \
     -p $TS_IP:8787:8787 -v openboard-data:/data openboard-server
   ```
4. Make the tokens (they print once; keep them in a password manager):
   ```sh
   docker exec openboard openboard-server token add macbook --kind device
   docker exec openboard openboard-server token add claude  --kind agent
   ```
5. On each device, add the connector in OpenBoard (Connectors, add `connectors/server`): address
   `http://board:8787`, the device token, a device name. Or from a terminal:
   ```sh
   openboard connector add connectors/server --yes
   openboard connector set server url http://board:8787
   openboard connector set server token          # reads the token on stdin
   openboard connector run server --check
   ```
   The first run sends this device's board to the server; after that it syncs every minute.
6. Agents: point them at `http://board:8787/v1/mcp` with `Authorization: Bearer <agent token>`
   (when the MCP endpoint is built).

Back up the `openboard-data` volume (it holds the board and the token hashes).

## Public HTTPS with Caddy (optional)

Only if something that can't join your tailnet must reach the server. Tokens are the only
protection then, so keep them long (they are) and revoke any that leak. Point a DNS name at the VPS
and run Caddy on the same host; it gets the certificate by itself. Publish the container on
localhost only (`-p 127.0.0.1:8787:8787`) and use this `Caddyfile`:

```
board.example.com {
	reverse_proxy 127.0.0.1:8787
}
```

Then use `https://board.example.com` as the address in the connector.

## Notes

- One lock serialises every store call: fine for one person and a few agents.
- Sync is HLC per-field last-writer-wins, as between devices; the server relays device lines
  onward unchanged, and losers stay in History.
- Agent claims are local to a store and don't sync, so devices don't show which agent holds an item.
- Data on the server isn't encrypted (the S3 connector encrypts; this one doesn't). Use full-disk
  encryption on the VPS if that matters.
