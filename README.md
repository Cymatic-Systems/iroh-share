# iroh-share

Delta-based sharing of build artifacts over [iroh](https://docs.iroh.computer/).

Files are split with **content-defined chunking** (FastCDC). Each chunk is stored as its own
BLAKE3-addressed blob in `iroh-blobs`, and a version is published as a `HashSeq` manifest.
Peers fetch only the chunks they don't already have, verified as they stream.

- Background and spike results: [research/iroh-research.md](research/iroh-research.md)
- Sectioned build plan: [research/plan.md](research/plan.md)

## Layout

| Crate | Purpose |
|---|---|
| `crates/share-core` (`iroh_share_core`) | Chunking (incl. zip-aware), manifest format, dedup analysis. No networking. |
| `crates/share-node` (`iroh_share_node`) | iroh endpoint, blob store, publish/fetch, channels. |
| `crates/share-cli` (`iroh-share` binary) | Command-line interface. |

## Quickstart

```sh
cargo build
cargo run -p share-cli -- info
cargo run -p share-cli -- --help

# How much of NEW must a peer holding OLD fetch? (fixed vs CDC vs zip-aware chunking)
cargo run -p share-cli -- analyze OLD NEW [--cdc 16k --cdc 4k --fixed 16k --zip 16k] [--json]

# Local store: chunk a file in as a version, list versions, reassemble one
cargo run -p share-cli -- add game.pak --tag v1
cargo run -p share-cli -- add app.jar --zip       # cut at zip entries; also for share/publish
cargo run -p share-cli -- list
cargo run -p share-cli -- export v1 out/        # tag or root hash; --force to overwrite

# Between peers: the provider prints a ticket and serves until Ctrl-C or SIGTERM
cargo run -p share-cli -- share game.pak --tag v2
cargo run -p share-cli -- serve                 # or serve every stored version
# On the other machine: fetch only the missing chunks, then write the file
cargo run -p share-cli -- fetch <TICKET> out/
# Spread the download over more providers (node IDs or their tickets); --serve keeps providing
cargo run -p share-cli -- fetch <TICKET> out/ --from <NODE_ID> --from <TICKET2> --serve

# Channels: announce each new version of a file; --watch re-publishes when it changes
cargo run -p share-cli -- publish svc-a/release game.pak --watch
# Subscribers follow the channel ticket it prints, writing each version to out/game.pak
cargo run -p share-cli -- subscribe <CHANNEL_TICKET> --out-dir out/ \
    --exec 'echo "got #$IROH_SHARE_SEQ at $IROH_SHARE_FILE"'

# Distributor: publish an object from S3 (or a file:// URL) as a channel, re-publishing it when
# it changes. Credentials and region come from the AWS_* environment variables.
cargo run -p share-cli -- distribute svc-a/release s3://builds/svc-a/game.pak --poll 10s

# As a service: serve, publish, distribute and subscribe as listed in <data-dir>/config.toml
cargo run -p share-cli -- --log-format json daemon
```

Peers find each other through n0's public relays and address lookup, keyed by a node ID that is
stable per data directory (`secret.key`). Anyone holding a ticket, or the node ID and a hash, can
download from a serving node, unless the node's config limits connections to an allowlist of node
IDs. Only one process can use a data directory at a time, so stop `serve` before running `add`
against the same store.

Each missing chunk is requested from the providers in a random order, falling back to the next
when one fails. Chunks received before an interrupted fetch stay in the store, so running the
same `fetch` again only requests the rest.

A channel is a name plus the publishers allowed to announce on it, both carried in the channel
ticket. The publisher signs each announcement (channel, sequence number, root hash) and pushes it
over iroh-gossip; subscribers ignore anything not signed by a listed publisher. A subscriber that
joins late, or misses a message, catches up by asking peers for the channel's recent history
(every 30 s by default, `--pull-interval`) and skips straight to the newest version. After
fetching, subscribers announce that they hold the version. Every peer, the publisher included,
remembers these and passes them on with the history, so later subscribers, even ones that join
after the announcement, fetch from them as well as from the publisher. The `--exec` hook runs
through `sh -c` with `IROH_SHARE_CHANNEL`, `IROH_SHARE_SEQ`, `IROH_SHARE_ROOT` and
`IROH_SHARE_FILE` set. Channel history is kept under `channels/` in the data directory, so a
restarted publisher continues the sequence.

A distributor is a publisher whose files live in an object store. Every poll it makes a conditional
GET for the object, downloads each new revision, chunks it into its local store and announces it
on the channel. Subscribers fetch from it over iroh as from any publisher, so the bucket is read
once per version, however many subscribers there are. Object stores are reached through the
[`object_store`](https://docs.rs/object_store) crate; S3 (and S3-compatible stores, via
`--opt endpoint=...`) and local files are supported. See [docs/deploy.md](docs/deploy.md).

Measurements so far are in [docs/results.md](docs/results.md). For JARs and other zip archives,
make the build reproducible first ([docs/reproducible-archives.md](docs/reproducible-archives.md));
`--zip` helps when per-entry timestamps still change every build.

The data directory defaults to the platform data dir (e.g. `~/.local/share/iroh-share` on Linux).
Override it with `--data-dir` or `IROH_SHARE_DATA_DIR`. Log verbosity: `-v`/`-vv`/`-vvv`, `-q`,
or `RUST_LOG`; `--log-format json` logs one JSON object per line.

Settings shared by all commands, such as relays, the allowlist, version retention with garbage
collection, and chunking defaults, go in `config.toml` in the data directory
([docs/config.example.toml](docs/config.example.toml)). `iroh-share daemon` runs a node from it as a
service. [docs/deploy.md](docs/deploy.md) covers configuration, logs and stats, the systemd unit and
the release binaries, which are static Linux builds attached to each `v*` tag.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
# Release builds are incremental for quick rebuilds; build binaries you ship with the dist profile
cargo build --profile dist -p share-cli         # -> target/dist/iroh-share
# Containers on separate Docker networks, talking via n0's public relays (needs Docker + internet):
# ticket fetch, channels with a late joiner, the daemon with an allowlist, a paused subscriber,
# a restarted publisher, a paused provider, fan-out to eight subscribers, and a distributor
# reading from an S3-compatible store (adobe/s3mock). The tests take
# turns, since together they overload the relays and Docker; the whole suite takes about
# 20 minutes. Logs every command and its output, ending with a summary; also
# saved to target/tmp/containers-*.log. RUST_LOG (e.g. RUST_LOG=iroh_share=debug,iroh=info) is
# passed through to the containers.
cargo test -p share-cli --test containers -- --ignored --nocapture
# Just some of them, by name: fetch, channel, daemon, recovers, paused_provider, fanout, distribute
cargo test -p share-cli --test containers fanout -- --ignored --nocapture
```
