//! The real binary in containers, mostly each on its own Docker network, so the peers can only
//! reach each other through n0's relays or hole punching, like machines on different LANs.
//!
//! - `fetch`: ticket transfers, and fetching from several providers.
//! - `channel`: publish and subscribe, with a late joiner fetching from other subscribers.
//! - `daemon`: the daemon run from config.toml, with an allowlist, stats and retention.
//! - `recovery`: a paused subscriber, a restarted publisher, and a paused provider.
//! - `fanout`: eight subscribers on two shared networks; how much the publisher uploads.
//! - `distribute`: a distributor daemon publishing from an S3-compatible store (adobe/s3mock).
//!
//! Needs Docker and internet access:
//! `cargo test -p share-cli --test containers -- --ignored --nocapture`
//!
//! Every command and its output is logged to stderr and to `target/tmp/containers-<run>.log`.
//! `RUST_LOG` is passed through to the containers.

#[path = "../common/mod.rs"]
mod common;
mod harness;

mod channel;
mod daemon;
mod distribute;
mod fanout;
mod fetch;
mod recovery;
