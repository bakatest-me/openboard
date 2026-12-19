# OpenBoard Server connector

Syncs this device's board with an [openboard-server](../../server/README.md), the always-on copy
that AI agents use. Python 3.9 or newer, no packages. Modelled on the S3 sample.

Every minute a run:

1. **First time** (or after the address changes): sends this board as a base, so what existed before
   the change feed is on the server too.
2. **Pushes** this device's changes since its saved place in the feed.
3. **Pulls** what other devices and agents changed since its saved place on the server, and applies
   it. Per field the newest change wins; the loser stays in History.

Settings: **Server address** (`url`), **Device token** (`token`, secret; make it on the server with
`openboard-server token add <name> --kind device`), **This device's name** (`device_name`).

Add it: `openboard connector add connectors/server --yes`, then set the three settings and
`openboard connector run server --check`.

Test (needs the `openboard` and `openboard-server` binaries built):

```sh
(cd core && cargo build) && (cd server && cargo build)
python3 connectors/server/test.py
```
