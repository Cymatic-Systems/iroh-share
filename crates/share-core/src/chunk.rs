//! Chunking strategies.
//!
//! Planned (Section 1): `ChunkerConfig { min, avg, max }` with 4/16/64 KiB defaults,
//! `Strategy::{Cdc, Fixed}`, and a streaming `chunks(reader)` iterator built on
//! `fastcdc::v2020::StreamCDC` that yields `{ offset, len, blake3 hash }` per chunk.
