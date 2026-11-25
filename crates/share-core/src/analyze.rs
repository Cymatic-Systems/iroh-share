//! Dedup analysis between two versions of a file.
//!
//! Planned (Section 1): `compare(old, new, strategy) -> Overlap`. Bytes needed is the total
//! length of chunks in `new` whose hash does not appear in `old`. This is the same math the
//! research spike used to compare fixed-size and CDC chunking.
