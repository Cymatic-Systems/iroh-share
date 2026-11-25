//! Blob store setup.
//!
//! Planned (Section 2): `open_store(data_dir)` -> `iroh_blobs::store::fs::FsStore` at
//! `<data_dir>/blobs`. Library functions take `&iroh_blobs::api::Store` so tests can use
//! `MemStore`.
