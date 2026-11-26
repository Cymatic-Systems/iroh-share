//! Networking and storage layer for iroh-share.
//!
//! - [`store`]: opening the persistent `iroh-blobs` store (`FsStore`); tests use `MemStore`.
//! - [`node`]: the iroh `Endpoint` + protocol `Router` serving blobs.
//! - [`publish`]: importing a file as CDC chunks + manifest into the store.
//! - [`fetch`]: pulling a version from peers (only missing chunks) and exporting it.

pub mod fetch;
pub mod node;
pub mod publish;
pub mod store;

/// ALPN of the iroh-blobs transfer protocol this node speaks.
pub const BLOBS_ALPN: &[u8] = iroh_blobs::ALPN;
