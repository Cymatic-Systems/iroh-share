# Running iroh-share as a service

`iroh-share daemon` runs one long-lived node from a config file. It serves the store, publishes
each `[[publish]]` file as a channel (re-publishing when the file changes), distributes each
`[[distribute]]` object from S3 the same way, and follows each `[[subscribe]]` channel into a
directory. Build machines usually only publish, distributors only distribute and deploy targets
only subscribe, but one daemon can do any mix.

## Install

Tagged releases have a static Linux binary (`x86_64-unknown-linux-musl`) attached:

```sh
sha256sum -c iroh-share-v0.1.0-x86_64-unknown-linux-musl.tar.gz.sha256
tar xzf iroh-share-v0.1.0-x86_64-unknown-linux-musl.tar.gz
sudo cp iroh-share-v0.1.0-x86_64-unknown-linux-musl/iroh-share /usr/local/bin/
```

Or build it yourself: `cargo build --profile dist -p share-cli` gives `target/dist/iroh-share`.

## Configure

The config lives at `<data-dir>/config.toml`, or wherever `--config` / `IROH_SHARE_CONFIG`
points. [config.example.toml](config.example.toml) shows every setting. Every section is
optional, and unknown keys are errors, so typos don't go unnoticed. `iroh-share info` shows which
file is used and whether it parses.

The other commands read the config too: `[node]`, `[access]`, `[retention]` and `[chunking]` apply
to `share`, `serve`, `fetch`, `publish` and `subscribe`, and command-line flags override them.

Each data directory has its own node key (`secret.key`), and only one process can use a data
directory at a time. Stop the daemon before running `list` or `add` against its store.

### Access control

```toml
[access]
allow = ["<node id>", "<node id>"]
```

With a non-empty `allow`, the node refuses every incoming connection from other node IDs. That
covers blob downloads, channel gossip and history pulls. `iroh-share info` prints a node's ID,
creating its key if needed, so you can collect IDs before the first start.

- **Publisher:** list every subscriber.
- **Subscriber:** list the publisher, and the other subscribers if they should fetch from each
  other.
- **Empty list:** anyone holding a ticket can connect.

Announcements are verified separately: subscribers only accept versions signed by the publishers
in the channel ticket.

Refused connections show up as `connections_rejected` in the stats line, and each refusal is
logged with the remote node ID.

### Retention and garbage collection

```toml
[retention]
keep = 3
gc_interval = "1h"
```

`keep` is the number of versions kept per channel, both published and subscribed. After each new
version, older `channel@seq` versions are dropped. A garbage collection pass then runs every
`gc_interval` and deletes chunks that no remaining version or tag uses. Chunks that versions
share are kept, so dropping an old version only frees the chunks unique to it.

Without `keep`, nothing is pruned and garbage collection doesn't run. Versions added by hand with
`add --tag` are never pruned, but once `keep` is set, garbage collection reclaims anything they no
longer reference. Interrupted downloads are kept, so a retry still resumes where it stopped.

### Distributing from S3

```toml
[[distribute]]
channel = "svc-b/release"
url = "s3://builds/svc-b/app.jar"
poll = "10s"
```

A distributor publishes an object from an object store instead of a local file. Use it when the
build uploads its artifacts to S3. Every `poll` it asks the store whether the object changed: a
conditional GET on the ETag, so an unchanged object costs one small request. Each new revision is
downloaded into `<data-dir>/staging/`, chunked into the local store, announced, and the
download deleted. Subscribers then fetch the chunks from the distributor over iroh, as they would
from any publisher, so S3 is read once per version however many subscribers there are.

- **URLs:** `s3://bucket/key` or `file:///absolute/path`. The file name subscribers write is the
  last segment of the key.
- **Credentials and region:** the standard `AWS_*` environment variables (`AWS_ACCESS_KEY_ID`,
  `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION`, ...), or the EC2/ECS/EKS instance
  credentials. The distributor only needs `s3:GetObject` on the key. Keep secrets out of
  config.toml; the systemd unit reads them from an `EnvironmentFile`.
- **`options`:** store settings override the environment, for example
  `options = { endpoint = "http://minio:9000", allow_http = "true", region = "us-east-1" }` for
  an S3-compatible store. Unknown keys are errors.
- **HTTPS:** certificates are checked against the system trust store plus Mozilla's root
  certificates built into the binary, so slim hosts and containers work without
  `ca-certificates`. A private CA must be in the system trust store.
- **Other settings:** `cdc` and `zip` work as in `[[publish]]`. `executable = true` makes
  subscribers write the file with the executable bit set, since S3 objects have no permissions.

S3 replaces objects atomically, so a new revision is published at the next poll, with no waiting
for it to settle. A download or import that fails is retried at the next poll; each further
failure in a row doubles the wait, up to 5 minutes (or `poll`, if that is longer), and the first
success resets it. A key that doesn't exist yet is not a failure: it is logged once, and the
daemon keeps polling until it appears. After a restart the current object is downloaded again,
but its version is not re-announced if it hasn't changed.

`iroh-share distribute CHANNEL URL` does the same from the command line, with `--opt KEY=VALUE`
for store settings.

### Relays

`[node] relay = "default"` uses n0's public relays to reach peers behind NAT and to find their
addresses. On a network where every node can reach the others directly, `relay = "disabled"` keeps
all traffic local. Tickets then carry only direct addresses.

## Run

```sh
iroh-share --data-dir /var/lib/iroh-share --log-format json daemon
```

On startup the daemon prints to stdout:

- `node <id>`;
- one `publish <channel> <ticket>` line per published channel, and one
  `distribute <channel> <ticket>` line per distributed one. Give that ticket to the subscribers.

Everything else goes to the log on stderr. The ticket stays the same across restarts as long as
the data directory and its addresses do.

Shutdown and exit codes:

- On SIGTERM or Ctrl-C the daemon stops cleanly and exits 0.
- It exits non-zero when it can't start, for example because of a bad config or a data directory
  already in use. It also exits non-zero if a channel fails in a way retrying can't fix, so a
  service manager restarts it.
- A version that fails to download is retried every 10 s. A file that fails to publish is retried
  when it next changes. An object that fails to distribute is retried at the next poll, backing
  off to once every 5 minutes while it keeps failing.

Publish files by replacing them atomically (write to a temporary file, then rename). The daemon
publishes a file once it has stayed unchanged for one `poll` interval.

### Hooks

The `exec` hook of a `[[subscribe]]` entry runs through `sh -c` after each version is written.
It gets `IROH_SHARE_CHANNEL`, `IROH_SHARE_SEQ`, `IROH_SHARE_ROOT` and `IROH_SHARE_FILE` in its
environment. It runs as the daemon's user, under the same sandbox, so a hook that restarts
another service needs a mechanism that allows that, such as a polkit rule or a path unit watching
the output directory. A failing hook is logged and counted, but the version still counts as
fetched.

## Logs and stats

`--log-format json` (or `IROH_SHARE_LOG_FORMAT=json`) writes one JSON object per line to stderr,
with the fields at the top level:

```json
{"timestamp":"…","level":"INFO","message":"updated","channel":"svc-a/release","seq":7,"fetched_chunks":12,…}
```

Messages worth alerting or graphing on:

| message | when |
|---|---|
| `published` | a new version was announced (`seq`, `new_chunks`, `new_bytes`, `reused_chunks`) |
| `downloaded` | a distributor read a new revision of its object (`url`, `bytes`, `e_tag`) |
| `updated` | a subscribed version was fetched and written (`fetched_chunks`, `fetched_bytes`, `providers`, `file`) |
| `update failed` / `publish failed` / `distribute failed` | WARN, with `error`; retried after `retry_secs`; distributions also log `failures` in a row |
| `object does not exist yet; waiting` | WARN, once until the object appears (`url`) |
| `hook ok` / `hook failed` | after each `exec`; failures WARN with `error` |
| `rejected connection: not on the allowlist` | INFO, with the remote node ID as `peer` |
| `stats` | every `[stats] interval` (default 60 s) |

The `stats` line carries counters since startup:

- **Versions:** `versions_published` and `publish_failures` (distributed versions included),
  `versions_fetched`, `update_failures`, `hook_failures`.
- **Object stores:** `bytes_downloaded`, read by distributors.
- **Chunks:** `chunks_fetched`, `bytes_fetched`, `chunks_reused`.
- **Network:** `bytes_sent` and `bytes_received` (all iroh traffic, relay included), `connections`
  (currently open) and `connections_rejected`.

Log verbosity is set with `-v`, `-q` or `RUST_LOG`, as for the other commands.

## systemd

[iroh-share.service](iroh-share.service) runs the daemon as an `iroh-share` system user, with
`/var/lib/iroh-share` as the data directory and a read-only view of the rest of the system:

```sh
sudo useradd --system --home-dir /var/lib/iroh-share --shell /usr/sbin/nologin iroh-share
sudo cp docs/iroh-share.service /etc/systemd/system/
# edit ReadWritePaths= to list your [[subscribe]] out_dirs
# distributors: put AWS_* credentials in /etc/iroh-share/env (mode 0600, owned by root)
sudo systemctl daemon-reload
sudo systemctl enable --now iroh-share
sudo -u iroh-share iroh-share --data-dir /var/lib/iroh-share info   # node ID for allowlists
journalctl -u iroh-share -f
```

To find the tickets of published channels, look for the `publishing` and `distributing` log
lines, or run `journalctl -u iroh-share -o cat | grep -E '^(publish|distribute) '`.
