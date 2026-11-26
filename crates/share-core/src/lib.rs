//! Core, network-free building blocks for iroh-share.
//!
//! - [`chunk`]: content-defined chunking (FastCDC) and fixed-size chunking for comparison.
//! - [`manifest`]: the per-version metadata blob stored as the first child of a version's
//!   `HashSeq`.
//! - [`analyze`]: dedup/overlap analysis between two file versions (port of the research spike).

pub mod analyze;
pub mod chunk;
pub mod manifest;
