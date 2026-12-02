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
| `crates/share-core` (`iroh_share_core`) | Chunking, manifest format, dedup analysis. No networking. |
| `crates/share-node` (`iroh_share_node`) | iroh endpoint, blob store, publish/fetch. |
| `crates/share-cli` (`iroh-share` binary) | Command-line interface. |

## Quickstart

```sh
cargo build
cargo run -p share-cli -- info
cargo run -p share-cli -- --help

# How much of NEW must a peer holding OLD fetch? (fixed vs CDC chunking)
cargo run -p share-cli -- analyze OLD NEW [--cdc 16k --cdc 4k --fixed 16k] [--json]

# Local store: chunk a file in as a version, list versions, reassemble one
cargo run -p share-cli -- add game.pak --tag v1
cargo run -p share-cli -- list
cargo run -p share-cli -- export v1 out/        # tag or root hash; --force to overwrite
```

Measurements so far are in [docs/results.md](docs/results.md).

The data directory defaults to the platform data dir (e.g. `~/.local/share/iroh-share` on Linux).
Override it with `--data-dir` or `IROH_SHARE_DATA_DIR`. Log verbosity: `-v`/`-vv`/`-vvv`, `-q`,
or `RUST_LOG`.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
