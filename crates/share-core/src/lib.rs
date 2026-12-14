//! Core, network-free building blocks for iroh-share.
//!
//! - [`chunk`]: content-defined chunking (FastCDC), its zip-aware variant, and fixed-size
//!   chunking for comparison.
//! - [`archive`]: where the entries of a zip archive start, for zip-aware chunking.
//! - [`manifest`]: the per-version metadata blob stored as the first child of a version's
//!   `HashSeq`.
//! - [`analyze`]: dedup/overlap analysis between two file versions (port of the research spike).
//! - [`channel`]: the payloads of version channels (announcements, provider hints).

pub mod analyze;
pub mod archive;
pub mod channel;
pub mod chunk;
pub mod manifest;

#[cfg(test)]
pub(crate) mod testutil {
    /// Deterministic pseudo-random bytes (SplitMix64), so tests are reproducible and don't
    /// depend on `rand`'s API or algorithm choices.
    pub fn random_bytes(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed;
        let mut out = Vec::with_capacity(len + 8);
        while out.len() < len {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            out.extend_from_slice(&z.to_le_bytes());
        }
        out.truncate(len);
        out
    }

    pub fn zip_archive(
        entries: &[(&str, &[u8])],
        options: zip::write::SimpleFileOptions,
    ) -> Vec<u8> {
        use std::io::Write;
        let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for (name, data) in entries {
            w.start_file(*name, options).unwrap();
            w.write_all(data).unwrap();
        }
        w.finish().unwrap().into_inner()
    }
}
