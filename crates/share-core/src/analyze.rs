//! Dedup analysis between two file versions (the research spike's math, §5).
//!
//! A missing chunk that repeats in `new` is only fetched once, so `bytes_needed` counts each
//! distinct missing chunk once.

use std::collections::HashSet;
use std::io::{self, Read, Seek};

use serde::Serialize;

use crate::chunk::{Strategy, chunks};
use crate::manifest::ManifestBuilder;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct FileStats {
    pub bytes: u64,
    pub chunks: u64,
    pub distinct_chunks: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Overlap {
    pub strategy: Strategy,
    pub old: FileStats,
    pub new: FileStats,
    pub reused_chunks: u64,
    pub reused_bytes: u64,
    pub missing_distinct_chunks: u64,
    pub bytes_needed: u64,
    /// NEW's manifest (its `HashSeq` and meta blob), which every fetch of NEW downloads on top
    /// of `bytes_needed`. Grows with the chunk count.
    pub manifest_bytes: u64,
}

impl Overlap {
    pub fn needed_pct(&self) -> f64 {
        if self.new.bytes == 0 {
            0.0
        } else {
            100.0 * self.bytes_needed as f64 / self.new.bytes as f64
        }
    }
}

pub fn compare(
    old: impl Read + Seek,
    new: impl Read + Seek,
    strategy: Strategy,
) -> io::Result<Overlap> {
    let mut old_stats = FileStats::default();
    let mut old_hashes = HashSet::new();
    for chunk in chunks(old, strategy).map_err(io::Error::other)? {
        let chunk = chunk?;
        old_stats.bytes += chunk.len() as u64;
        old_stats.chunks += 1;
        old_hashes.insert(chunk.hash);
    }
    old_stats.distinct_chunks = old_hashes.len() as u64;

    let mut new_stats = FileStats::default();
    let mut new_hashes = HashSet::new();
    let (mut reused_chunks, mut reused_bytes) = (0, 0);
    let (mut missing_distinct_chunks, mut bytes_needed) = (0, 0);
    let mut manifest = ManifestBuilder::new("", strategy);
    for chunk in chunks(new, strategy).map_err(io::Error::other)? {
        let chunk = chunk?;
        manifest.push(&chunk);
        let len = chunk.len() as u64;
        new_stats.bytes += len;
        new_stats.chunks += 1;
        let first_occurrence = new_hashes.insert(chunk.hash);
        if old_hashes.contains(&chunk.hash) {
            reused_chunks += 1;
            reused_bytes += len;
        } else if first_occurrence {
            missing_distinct_chunks += 1;
            bytes_needed += len;
        }
    }
    new_stats.distinct_chunks = new_hashes.len() as u64;
    let manifest_bytes = manifest.finish().encode().len() as u64 + 32 * (new_stats.chunks + 1);

    Ok(Overlap {
        strategy,
        old: old_stats,
        new: new_stats,
        reused_chunks,
        reused_bytes,
        missing_distinct_chunks,
        bytes_needed,
        manifest_bytes,
    })
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;
    use crate::chunk::{ChunkerConfig, KIB};
    use crate::testutil::random_bytes;

    const MIB: usize = 1024 * 1024;

    fn cdc(avg: u32) -> Strategy {
        Strategy::Cdc(ChunkerConfig::with_avg(avg))
    }

    /// The research spike's synthetic case: 2 MB of random bytes, and v2 = v1 plus a 137-byte
    /// insert near the start.
    fn synthetic_pair() -> (Vec<u8>, Vec<u8>) {
        let v1 = random_bytes(42, 2 * MIB);
        let mut v2 = v1.clone();
        let insert = random_bytes(7, 137);
        v2.splice(1000..1000, insert);
        (v1, v2)
    }

    #[test]
    fn spike_synthetic_cdc_recovers_delta() {
        let (v1, v2) = synthetic_pair();
        let o = compare(Cursor::new(&v1[..]), Cursor::new(&v2[..]), cdc(16 * KIB)).unwrap();
        assert_eq!(o.new.bytes, v2.len() as u64);
        // The research measured 1.3%. Only the chunk(s) around the edit should be needed.
        assert!(o.needed_pct() < 5.0, "cdc needed {:.2}%", o.needed_pct());
        assert!(
            o.missing_distinct_chunks <= 3,
            "missing {} chunks",
            o.missing_distinct_chunks
        );
    }

    #[test]
    fn spike_synthetic_fixed_needs_everything() {
        let (v1, v2) = synthetic_pair();
        let o = compare(
            Cursor::new(&v1[..]),
            Cursor::new(&v2[..]),
            Strategy::Fixed { size: 16 * KIB },
        )
        .unwrap();
        // The edit is inside chunk 0, so every chunk shifts.
        assert_eq!(o.reused_chunks, 0);
        assert_eq!(o.bytes_needed, v2.len() as u64);
        assert!((o.needed_pct() - 100.0).abs() < f64::EPSILON);
    }

    #[test]
    fn identical_files_need_nothing() {
        let data = random_bytes(3, 300 * 1024);
        for s in [cdc(16 * KIB), Strategy::Fixed { size: 16 * KIB }] {
            let o = compare(Cursor::new(&data[..]), Cursor::new(&data[..]), s).unwrap();
            assert_eq!(o.bytes_needed, 0);
            assert_eq!(o.missing_distinct_chunks, 0);
            assert_eq!(o.reused_bytes, data.len() as u64);
            assert_eq!(o.old, o.new);
            let hash_seq = 32 * (o.new.chunks + 1);
            let lens = (1..=5 * o.new.chunks).contains(&(o.manifest_bytes - hash_seq - 40));
            assert!(
                lens,
                "{} manifest bytes for {} chunks",
                o.manifest_bytes, o.new.chunks
            );
        }
    }

    #[test]
    fn unrelated_files_need_everything() {
        let a = random_bytes(1, 300 * 1024);
        let b = random_bytes(2, 300 * 1024);
        let o = compare(Cursor::new(&a[..]), Cursor::new(&b[..]), cdc(4 * KIB)).unwrap();
        assert_eq!(o.reused_chunks, 0);
        assert_eq!(o.bytes_needed, b.len() as u64);
    }

    #[test]
    fn repeated_missing_chunk_counted_once() {
        let block = random_bytes(9, 4096);
        let new = block.repeat(3);
        let o = compare(
            Cursor::new(&[][..]),
            Cursor::new(&new[..]),
            Strategy::Fixed { size: 4096 },
        )
        .unwrap();
        assert_eq!(o.new.chunks, 3);
        assert_eq!(o.new.distinct_chunks, 1);
        assert_eq!(o.missing_distinct_chunks, 1);
        assert_eq!(o.bytes_needed, 4096);
    }

    #[test]
    fn empty_new_file() {
        let o = compare(
            Cursor::new(&b"abc"[..]),
            Cursor::new(&[][..]),
            cdc(16 * KIB),
        )
        .unwrap();
        assert_eq!(o.new, FileStats::default());
        assert_eq!(o.needed_pct(), 0.0);
    }

    #[test]
    fn invalid_strategy_is_an_error() {
        assert!(
            compare(
                Cursor::new(&[][..]),
                Cursor::new(&[][..]),
                Strategy::Fixed { size: 0 }
            )
            .is_err()
        );
    }
}
