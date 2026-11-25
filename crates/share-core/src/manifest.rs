//! Version manifest metadata.
//!
//! A version's root is a `HashSeq` of `[meta, c0, c1, …, cn]`. The `meta` blob is a
//! postcard-encoded `ManifestMeta { format_version, name, total_len, file_hash, chunker,
//! chunk_lens }`, because a `HashSeq` alone carries no lengths or offsets.
//!
//! Planned (Section 2): the `ManifestMeta` type plus encode/decode with a format-version check.
