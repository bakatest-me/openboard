# OpenBoard server on k3s (private, namespace `openboard`)

ClusterIP only: no Ingress, NodePort, LoadBalancer or TLS. Pinned to the amd64 node (`maboo`).
SQLite lives on a 1Gi Longhorn PVC at `/data` (Recreate, 1 replica).

| File | What |
|---|---|
| `00-namespace.yaml` | namespace |
| `10-pvc.yaml` | `openboard-data` (1Gi, the board) and `openboard-build` (5Gi, build cache + binary) |
| `20-build-job.yaml` | Option B: builds the binary from GitHub into the build PVC, no registry |
| `30-deployment.yaml` | server, runs the binary from the build PVC |
| `40-service.yaml` | ClusterIP `openboard-server:8787` |
| `option-a-harbor/` | Option A: Kaniko build and push to Harbor. Not applied |

Use `export KUBECONFIG=~/.k3s-relay/kubeconfig` (relay on 127.0.0.1:16443).

## Apply
```sh
kubectl apply -f 00-namespace.yaml -f 10-pvc.yaml -f 20-build-job.yaml
kubectl -n openboard logs -f job/openboard-build          # first build takes several minutes
kubectl apply -f 30-deployment.yaml -f 40-service.yaml
```

## Tokens (never in git)
```sh
umask 077; d=$(mktemp -d)
for n in agent:agent device-a:device device-b:device; do
  kubectl -n openboard exec deploy/openboard-server -- /build/bin/openboard-server token add "${n%%:*}" --kind "${n##*:}" > "$d/${n%%:*}"
done
kubectl -n openboard create secret generic openboard-tokens --from-file=agent="$d/agent" --from-file=device-a="$d/device-a" --from-file=device-b="$d/device-b"
rm -rf "$d"
# read one:  kubectl -n openboard get secret openboard-tokens -o jsonpath='{.data.agent}' | base64 -d
```
The server keeps only SHA-256 hashes in `/data/tokens.json`. Revoke: `... exec deploy/openboard-server -- /build/bin/openboard-server token revoke device-a`.

## Reach it from a Mac
```sh
kubectl -n openboard port-forward svc/openboard-server 8787:8787 &
curl http://127.0.0.1:8787/v1/health
```

## Update / rollback
- Update: `kubectl -n openboard delete job openboard-build && kubectl apply -f 20-build-job.yaml`, wait for it, then
  `kubectl -n openboard rollout restart deploy/openboard-server`. The build writes the new binary in place, so
  schema migrations run on the next start; take a Longhorn snapshot of `openboard-data` first.
- Rollback: set `REF` in the build Job to the previous commit-id's branch/tag, rebuild and restart. For fast
  rollbacks move to Option A (immutable image tags) and use `kubectl rollout undo`.
- Remove everything: `kubectl delete ns openboard` (deletes the board data too).

## Switching to Option A (Harbor)
Jame needs to create, in Harbor, a **project `openboard`** and a **robot account with push (and pull) on that
project**. Put its name and secret into the `harbor-push` docker-registry Secret shown in
`option-a-harbor/kaniko-job.yaml`. Also confirm the nodes' containerd trusts/can reach the registry host.

## Backup and restore
- **What:** CronJob `openboard-backup` (`50-backup-cronjob.yaml`), every hour at :00, same model as `postgres-backup`
  in `database`. It takes a consistent online copy with `sqlite3 ".backup"` (the DB is WAL; never copy the file raw),
  checks `PRAGMA integrity_check = ok` and that `project`, `task`, `lane`, `entity_change` exist, also takes `/data/tokens.json` (fails if missing or not valid JSON), packs both into a tar.gz (fails under
  4096 bytes) and uploads `openboard-YYYY-MM-DD-HH-MM.tar.gz` to bucket `openboard-backups` on MinIO
  (`minio.minio-dev.svc:9000`). **Retention:** the 24 newest objects.
- **Tokens:** `tokens.json` (SHA-256 hashes only) is in every archive, so restored servers accept the existing tokens. Older `openboard-*.db.gz` objects (DB only) still restore, with a log line that tokens must be reissued (`token add`, then update `openboard-tokens`).
- **Credential:** Secret `minio` in `openboard` holds a copy of the MinIO root user/password (same as `database`).
  Never commit it. Create: `kubectl -n openboard create secret generic minio --from-literal=MINIO_ROOT_USER=... --from-literal=MINIO_ROOT_PASSWORD=...`
  (or `--from-file`). **Rotate:** after changing MinIO's root credential, recreate this Secret; the next run picks it up.
- **Run now:** `kubectl -n openboard create job --from=cronjob/openboard-backup backup-manual-1` then `kubectl -n openboard logs job/backup-manual-1`.
- **List:** run `mc ls --recursive` against `openboard-backups` from any pod with the MinIO image and the `minio` Secret.
- **Automatic restore:** the server Deployment's `restore` init container does nothing if `/data/OpenBoard.sqlite` exists.
  On an empty volume it downloads the newest `openboard-*` object (`.tar.gz`, or an old `.db.gz`), checks integrity and moves the DB and `tokens.json` into place; set env `RESTORE_OBJECT=<object name>` on the `restore` init container to pin a specific one; with an empty bucket it starts fresh.
- **Manual restore:** `kubectl -n openboard scale deploy/openboard-server --replicas=0`, delete the PVC `openboard-data` and re-apply `10-pvc.yaml`
  (or remove only `OpenBoard.sqlite*` from the volume), then `kubectl -n openboard scale deploy/openboard-server --replicas=1`.
  To restore an older backup, set `RESTORE_OBJECT` as above.

`token list` works through exec because `/build/bin` is on the server container's PATH: `kubectl -n openboard exec deploy/openboard-server -c server -- openboard-server token list`.

## LAN access
`45-service-lan.yaml` adds Service `openboard-server-lan` (k3s ServiceLB `LoadBalancer`, port 8787) next to the ClusterIP one,
so the server answers on every node IP: **`http://10.0.0.38:8787`** (also `.39`, `.41`). Check from a LAN machine:
`/usr/bin/curl http://10.0.0.38:8787/v1/health` returns `{"ok":true}`; `/v1/sync/pull` without a token returns 401.

**Exposure:** this opens the server to the whole home LAN with bearer-token auth only, plain HTTP, pending Shield's review.
There is no Ingress, public route or router port-forward; keep it that way.

Issue a token for a new device (example `macbook-air`) and store it in the Secret:
```sh
T=$(kubectl -n openboard exec deploy/openboard-server -c server -- openboard-server token add macbook-air --kind device 2>/dev/null | tr -d '\n')
kubectl -n openboard patch secret openboard-tokens --type merge -p "{\"data\":{\"macbook-air\":\"$(printf %s "$T" | base64)\"}}"; unset T
```
The token is hashed into `/data/tokens.json` on the PVC, which the hourly backup includes. Read one:
`kubectl -n openboard get secret openboard-tokens -o jsonpath='{.data.macbook-air}' | base64 -d`.
Revoke: `... openboard-server token revoke macbook-air` and remove the key from the Secret. The first token issued this way is `mac-studio-app`.

## Use it from the Mac app (MacBook Air or any Mac on the home LAN)
Tested on the Mac Studio on 2026-12-19: the app's first sync pulled 83 changes from the server.

1. **Install the app.**
   - *Build it there:* install Xcode Command Line Tools (`xcode-select --install`) and Rust (`brew install rustup && rustup-init -y`),
     then `git clone -b server-mode https://github.com/bakatest-me/openboard && openboard/mac/build.sh`. It installs `~/Applications/OpenBoard.app`.
   - *Or copy it:* on the Mac Studio run `mac/build.sh --dmg` and copy `dist/OpenBoard-*.dmg` over (Apple silicon only).
     The app is ad-hoc signed, so open it the first time with right-click → Open.
2. **Python 3.9 or newer** must be on the Mac (the Command Line Tools include `/usr/bin/python3`). The sync connector is a
   Python script with no packages.
3. **Make a token** for that Mac, with any machine that has cluster access (see "LAN access" above): `token add macbook-air --kind device`,
   stored in Secret `openboard-tokens`. To read it: `kubectl -n openboard get secret openboard-tokens -o jsonpath='{.data.macbook-air}' | base64 -d`.
   One token per device, so a lost Mac can be revoked alone.
4. **Add the connector:** OpenBoard → Settings → Connectors → **Add Connector…** → choose the `connectors/server` folder from the repo
   checkout → Add. Then fill in:
   - Server address: `http://10.0.0.38:8787`
   - Device token: paste the token from step 3 (stored in the Keychain, never in the board file)
   - This device's name: for example `MacBook Air`
   Turn it on, then click **Validate**.
5. **macOS asks "Allow OpenBoard to find devices on local networks?" Click Allow.** Without it, every run fails with `No route to host`.
   If you missed it: System Settings → Privacy & Security → Local Network → turn OpenBoard on.
6. **First run:** it sends this Mac's board and pulls the server's. After that it syncs every minute while the app is open.

Agents (Claude Code and others) use the same server over MCP with an **agent** token, not a device token:
`claude mcp add --transport http openboard http://10.0.0.38:8787/v1/mcp --header "Authorization: Bearer <agent token>"`.

Limits: this only works on the home LAN (plain HTTP, token auth, pending Shield's review). Away from home, the app keeps working
locally and catches up when it's back on the LAN. Claims don't sync.
