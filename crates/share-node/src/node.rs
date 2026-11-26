//! iroh node.
//!
//! Planned (Section 3): `Node { endpoint, store, router }`. The endpoint uses a secret key
//! persisted at `<data_dir>/secret.key`, so the node ID is stable across restarts. The router
//! accepts `iroh_blobs::ALPN` through `BlobsProtocol`, and `Node` has a graceful `shutdown()`.
