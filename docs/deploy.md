# Running iroh-share as a service

`iroh-share daemon` runs one long-lived node from a config file. It serves the store, publishes
each `[[publish]]` file as a channel (re-publishing when the file changes), and follows each
`[[subscribe]]` channel into a directory. Build machines usually only publish and deploy targets
only subscribe, but one daemon can do both.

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
- one `publish <channel> <ticket>` line per published channel. Give that ticket to the
  subscribers.

Everything else goes to the log on stderr. The ticket stays the same across restarts as long as
the data directory and its addresses do.

Shutdown and exit codes:

- On SIGTERM or Ctrl-C the daemon stops cleanly and exits 0.
- It exits non-zero when it can't start, for example because of a bad config or a data directory
  already in use. It also exits non-zero if a channel fails in a way retrying can't fix, so a
  service manager restarts it.
- A version that fails to download is retried every 10 s. A file that fails to publish is retried
  when it next changes.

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
| `updated` | a subscribed version was fetched and written (`fetched_chunks`, `fetched_bytes`, `providers`, `file`) |
| `update failed` / `publish failed` | WARN, with `error`; updates are retried after `retry_secs` |
| `hook ok` / `hook failed` | after each `exec`; failures WARN with `error` |
| `rejected connection: not on the allowlist` | INFO, with the remote node ID as `peer` |
| `stats` | every `[stats] interval` (default 60 s) |

The `stats` line carries counters since startup:

- **Versions:** `versions_published`, `publish_failures`, `versions_fetched`, `update_failures`,
  `hook_failures`.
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
sudo systemctl daemon-reload
sudo systemctl enable --now iroh-share
sudo -u iroh-share iroh-share --data-dir /var/lib/iroh-share info   # node ID for allowlists
journalctl -u iroh-share -f
```

To find the tickets of published channels, look for the `publishing` log lines, or run
`journalctl -u iroh-share -o cat | grep '^publish '`.
