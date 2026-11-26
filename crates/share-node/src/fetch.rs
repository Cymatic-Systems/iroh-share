//! Fetching and exporting versions.
//!
//! Planned:
//! - Section 2: `export(store, root, out)` reassembles the chunks into a temp file, checks the
//!   length and whole-file BLAKE3 hash, then renames atomically into place.
//! - Section 3: `fetch(node, ticket, out)` uses `store.remote().fetch(conn, hash_seq(root))`,
//!   which requests only the chunks missing locally.
//! - Section 4: multi-provider downloads via `store.downloader(&endpoint)` with
//!   `SplitStrategy::Split`.
