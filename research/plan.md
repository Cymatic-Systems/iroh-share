# iroh-share — Sectioned Build Plan

## Context

`research/iroh-research.md` concludes that delta-sync of build artifacts should use **content-defined chunking (CDC)** at the app layer, with **iroh-blobs** as the content-addressed store and verified transport (each CDC chunk is its own blob, a version is a `HashSeq` manifest). The spike also showed CDC barely helps on compressed or freshly compiled artifacts, such as the expected Gradle JARs. So measuring has to come early, and archive-aware chunking may be needed.

The repo is empty apart from `LICENSE` (MIT, Cymatic Systems) and the untracked `research/`. We're on branch `app-init`. `spike.py` is not in the repo, so its math gets ported from the doc's description.

**Verified ecosystem state (crates.io, 2026-11-25):**
- `iroh 1.5.0`, `iroh-blobs 0.105.0` (MSRV 1.91, feature `fs-store`), `iroh-gossip 0.103.0`, `fastcdc 5.0.0` (`v2020::StreamCDC` / `FastCDC`).
- **`iroh-docs 0.101.0` pins `iroh-blobs ^0.103` and `iroh-gossip ^0.101`.** It can't be used alongside current blobs. This drives the discovery decision in Section 5.
- Local toolchain: rustc/cargo 1.95.0 stable.
- iroh-blobs already does the "diff against local store" step: `store.remote().local(HashAndFormat::hash_seq(root))` returns `LocalInfo`, and `.missing()` gives a `GetRequest` for only the absent children. `remote().fetch(conn, content)` does this automatically. `store.downloader(&endpoint)` with `SplitStrategy::Split` spreads a HashSeq across several providers (`src/api/remote.rs`, `src/api/downloader.rs`).

## Key decisions

| Decision | Choice | Why |
|---|---|---|
| Layout | Cargo workspace with 3 crates: `share-core` / `share-node` / `share-cli` | Chunking and manifest logic stay iroh-free (fast to build, pure tests). Networking is isolated. The binary stays thin. |
| Manifest | Root `HashSeq = [meta, c0, c1, …, cn]` | Same "first child is metadata" pattern as iroh-blobs `Collection` (`src/format/collection.rs`). One `hash_seq(root)` request covers the whole version, and missing-child diffing comes free. |
| Meta blob | postcard `ManifestMeta { format_version, name, total_len, file_hash, chunker, chunk_lens: Vec<u32> }` | `HashSeq` has no lengths or offsets. The whole-file BLAKE3 gives an end-to-end check. |
| Errors | `thiserror` in the library crates, `anyhow` in the CLI | Conventional |
| Async | tokio multi-thread | Required by iroh |
| Store | `FsStore` at `<data_dir>/blobs`; `MemStore` in tests | Persistent, resumable |
| Identity | Secret key persisted at `<data_dir>/secret.key` | Stable node ID across restarts |
| Discovery (Section 5) | iroh-gossip announcements plus a small pull ALPN. Use iroh-docs only if it has caught up to blobs 0.105 by then. | Avoids pinning blobs to an old version |

---

## Section 0 — App init (execute first)

**Goal:** a compiling, linted, tested workspace skeleton with a working `iroh-share --help`, committed on `app-init`.

Files to create:
```
Cargo.toml                 # [workspace] resolver="3", members=crates/*
rust-toolchain.toml        # channel = "1.95", components rustfmt, clippy
rustfmt.toml               # edition = "2024"
.gitignore                 # /target, *.tmp, test fixtures dir
README.md                  # what it is, link to research/ + research/plan.md, quickstart
.github/workflows/ci.yml   # fmt --check, clippy -D warnings, test (stable)
crates/share-core/         # lib iroh_share_core: chunk.rs, manifest.rs, analyze.rs (stubs + docs)
crates/share-node/         # lib iroh_share_node: store.rs, node.rs, publish.rs, fetch.rs (stubs)
crates/share-cli/          # bin `iroh-share`: main.rs, cli.rs (clap), logging.rs
```

Root `Cargo.toml`:
- `[workspace.package]`: `version = "0.1.0"`, `edition = "2024"`, `rust-version = "1.91"`, `license = "MIT"`, `publish = false`.
- `[workspace.dependencies]` (each crate uses `dep.workspace = true`):
  - Core: `iroh = "1.5"`, `iroh-blobs = { version = "0.105", features = ["fs-store"] }`, `fastcdc = "5"`, `blake3 = "1"`, `tokio = { features = ["rt-multi-thread","macros","fs","io-util","signal"] }`, `bytes`, `serde` (derive), `postcard` (alloc).
  - CLI and runtime: `clap` (derive, env), `anyhow`, `thiserror`, `tracing`, `tracing-subscriber` (env-filter), `directories`.
  - Dev: `tempfile`, `proptest`, `rand`.
- `[workspace.lints]`: `rust.unsafe_code = "forbid"`, `clippy.all = "warn"`. Each crate sets `[lints] workspace = true`.

CLI skeleton (`share-cli`):
- Global flags:
  - `--data-dir` (env `IROH_SHARE_DATA_DIR`, default `directories::ProjectDirs::from("ie","cymatic","iroh-share").data_dir()`).
  - `-v/-q` verbosity mapped to the `tracing-subscriber` EnvFilter (`RUST_LOG` overrides).
- `Command` enum with only `Info` for now. It prints the version, data dir and crate versions. Later sections add their own subcommands.
- `#[tokio::main]` entry point with `anyhow::Result`.

Housekeeping: this plan lives at `research/plan.md`. `research/` is frozen and only edited on explicit request. Commit `research/` as-is. One commit: "Initialize Rust workspace skeleton".

**Done when:** `cargo build`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check` and `cargo test` all pass, and `cargo run -p share-cli -- info` prints the data dir.

---

## Section 1 — CDC core + `analyze` tool (validation gate)

**Goal:** chunking primitives, plus a Rust port of the spike so dedup can be measured on real artifacts before more gets built.

- `share-core::chunk`:
  - `ChunkerConfig { min, avg, max }`, default 4/16/64 KiB (min = avg/4, max = avg×4).
  - `Strategy::{Cdc(cfg), Fixed(size)}`.
  - `chunks(reader) -> impl Iterator<Item = io::Result<ChunkRef { offset, len, hash: blake3::Hash }>>`, built on `fastcdc::v2020::StreamCDC`. Streaming, so large files are never fully in memory.
- `share-core::analyze`:
  - `compare(old, new, strategy) -> Overlap { chunks_total, chunks_reused, bytes_total, bytes_needed, needed_pct }`.
  - `bytes_needed` = total length of new-version chunks whose hash isn't in the old set (the spike's math).
- CLI: `iroh-share analyze <old> <new> [--avg 16k --avg 4k …] [--fixed 16k] [--json]` prints a table shaped like research §5.
- Tests:
  - Reproduce the synthetic case: 2 MB random data plus a 137-byte insert near the start. Assert CDC needed < 5% and fixed = 100%.
  - Proptest: chunks concatenate back to the input; boundaries are deterministic; every chunk length is within [min, max] except the last.

**Gate:** run `analyze` on two consecutive real CI-built Gradle JARs for one service. Record the results in `docs/results.md`. If CDC on the raw JAR still needs about 90% or more of the bytes, move Section 6 ahead of Sections 4 and 5.

---

## Section 2 — Manifest + local store (no network)

**Goal:** import a file as a chunked version and export it back byte-for-byte, entirely locally.

- `share-core::manifest`: `ManifestMeta` (above), with encode/decode via postcard and a format-version check.
- `share-node::store`:
  - `open_store(data_dir) -> FsStore` (`FsStore::load`). Functions take `&iroh_blobs::api::Store` so `MemStore` works in tests.
- `share-node::publish::import(store, path, strategy, name) -> Imported { root, new_chunks, reused_chunks }`:
  1. Stream chunks into `store.batch()` with `add_bytes`. Temp tags protect the chunks from GC during import. Use `store.has()` beforehand to count reuse.
  2. Add the meta blob, build `HashSeq` from `[meta, chunks…]` and add it.
  3. Set a persistent named tag: `store.tags().set(name, HashAndFormat::hash_seq(root))`.
- `share-node::fetch::export(store, root, out)`:
  1. Read the HashSeq and decode the meta.
  2. Stream each chunk into a temp file in the destination dir.
  3. Verify `total_len` and the whole-file BLAKE3.
  4. Atomically rename into place.
- CLI: `add <file> [--name]`, `export <root|tag> <out>`, `list` (tags with sizes).
- Tests:
  - Round-trip equality.
  - Importing v2 after v1 reports reused chunks.
  - Edge cases: empty file, file smaller than `min`, file whose chunks contain duplicates.

---

## Section 3 — Peer transfer via tickets (research's "first slice")

**Goal:** two endpoints, where the second pulls only the chunks it's missing.

- `share-node::node::Node { endpoint, store, router }`:
  - `iroh::Endpoint::builder()` with the persisted secret key. Default relay and discovery for real use. Tests use loopback direct addresses.
  - `Router::builder(endpoint).accept(iroh_blobs::ALPN, BlobsProtocol::new(&store, None))`.
  - Graceful `shutdown()`.
- Tickets: `iroh_blobs::ticket::BlobTicket::new(node_addr, root, BlobFormat::HashSeq)`.
- `fetch(node, ticket, out)`:
  1. `store.remote().local(content)`, then log local vs missing bytes.
  2. `endpoint.connect(addr, iroh_blobs::ALPN)`, then `store.remote().fetch(conn, content)`. Only missing children are requested.
  3. Export (Section 2) and tag the result.
- CLI:
  - `share <file>`: add, print the ticket, serve until Ctrl-C.
  - `serve`: provide everything in the store.
  - `fetch <ticket> <out>`: prints "reused X B / fetched Y B".
- Integration test `crates/share-node/tests/transfer.rs`: two `MemStore` nodes on loopback. Publish v1, fetch and check equality. Publish v2 (synthetic insert), fetch, and assert that fetched bytes are about equal to the bytes of new chunks (from fetch `Stats`) and that the output matches.

---

## Section 4 — Multi-provider fetch, resume, progress

- Move the fetch path to `store.downloader(&endpoint).download(DownloadRequest::new(hash_seq(root), providers, SplitStrategy::Split))`. Providers come from several tickets or from `--from <node-id>`.
- Every fetcher becomes a provider (`serve`), so the fleet fans out content.
- Resume: partial blobs persist in `FsStore`, and a re-run only requests what's `missing()`. Test: kill the provider mid-transfer, restart, and assert completion without refetching finished chunks.
- Progress bars (`indicatif`), driven by the download and get progress streams.
- Test: three nodes (two providers, one fetcher). Assert both providers served data and the output is correct.

---

## Section 5 — Version channels & discovery

- Concept: a **channel** (e.g. `svc-a/release`) is an ordered sequence of versions.
- Announcement: `SignedAnnouncement { channel, seq, root, total_len, ts }`, signed with the publisher's node key. A channel ticket carries the publisher ID(s), with gossip topic = `blake3(channel)`.
- Push: `iroh-gossip` broadcasts announcements.
- Pull for late joiners: a small custom ALPN `iroh-share/channel/0` answers `latest` and `history(n)`.
- **Check first:** if iroh-docs has a release compatible with iroh-blobs 0.105+, use it instead (research §3: one `version -> root` entry per version, with reconciliation for free). Otherwise stay on gossip.
- CLI:
  - `publish <channel> <file>`
  - `subscribe <channel-ticket> --out-dir <d> [--exec <cmd>]`: on each new verified announcement, fetch from the publisher plus any peers that announced, write the file, run the hook.
- Test: one publisher and two subscribers; after publishing v1 and v2, both converge, and a late joiner catches up through the pull ALPN.

---

## Section 6 — Archive-aware chunking for JAR/zip (conditional on the Section 1 gate)

- Zip deflates **each entry independently**, so compression never crosses entry boundaries. If cut points are forced at every local-file-header start and at each entry's data start, an unchanged class produces byte-identical chunks even when the rest of the JAR shifts. Reconstruction is still plain concatenation: no recompression, byte-identical output, and the manifest and reassembly code don't change.
- `share-core::chunk::Strategy::Zip(cfg)` parses entry offsets (via the `zip` crate's central-directory reader, or a minimal parser) and applies CDC inside large entries and inside the central directory. Falls back to plain CDC on parse failure.
- Add `--strategy zip` to `analyze` and re-run the JAR comparison.
- Document the Gradle reproducibility settings `isPreserveFileTimestamps = false` and `isReproducibleFileOrder = true` in `docs/`. Header and timestamp churn still costs some chunks otherwise.
- Done when the measured delta on real JAR pairs is recorded in `docs/results.md`.

---

## Section 7 — Operational hardening

- Retention and GC: per-channel keep-last-N tags. iroh-blobs GC removes unreferenced chunks, while chunks shared with kept versions survive.
- Access control: provider-side node-ID allowlist using BlobsProtocol provider events to reject requests, plus per-channel publisher allowlists.
- `config.toml` in the data dir: relay mode, allowlists, retention, chunker defaults.
- Daemon: `serve` plus `subscribe` as a long-running service, with an example systemd unit, graceful shutdown and tracing/metrics output.
- Release: CI release builds (Linux musl static binary).

---

## Verification (overall)

- Every section: `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test --workspace` in CI.
- Section 0: `cargo run -p share-cli -- info`.
- Section 1: `cargo run -p share-cli -- analyze a.jar b.jar --avg 16k --avg 4k --fixed 16k` on real artifacts; numbers recorded in `docs/results.md`.
- Section 2: `add` then `export`, then `cmp` against the original.
- Section 3+: two data dirs on one machine (`--data-dir /tmp/a` and `/tmp/b`). Run `share` in one and `fetch <ticket>` in the other, then `cmp` the output. Fetch v2 and confirm the fetched bytes are about equal to the `analyze` prediction.
