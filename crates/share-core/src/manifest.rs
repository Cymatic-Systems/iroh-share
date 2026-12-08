//! Per-version metadata, stored as the first child of the version's `HashSeq`
//! (`[meta, c0, c1, …, cn]`). A `HashSeq` alone carries no lengths, so they live here.

use serde::{Deserialize, Serialize};

use crate::chunk::{Chunk, Strategy};

pub const FORMAT_VERSION: u16 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestMeta {
    // Must stay the first field: `decode` reads it alone before trusting the rest.
    pub format_version: u16,
    pub name: String,
    pub executable: bool,
    pub total_len: u64,
    pub file_hash: [u8; 32],
    pub strategy: Strategy,
    pub chunk_lens: Vec<u32>,
}

#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    #[error("unsupported manifest format version {0} (expected {FORMAT_VERSION})")]
    UnsupportedVersion(u16),
    #[error("malformed manifest: {0}")]
    Malformed(#[from] postcard::Error),
    #[error("manifest chunk lengths sum to {sum}, but total_len is {total_len}")]
    LengthMismatch { sum: u64, total_len: u64 },
}

impl ManifestMeta {
    pub fn encode(&self) -> Vec<u8> {
        postcard::to_allocvec(self).expect("ManifestMeta serialization is infallible")
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ManifestError> {
        let (version, _) = postcard::take_from_bytes::<u16>(bytes)?;
        if version != FORMAT_VERSION {
            return Err(ManifestError::UnsupportedVersion(version));
        }
        let meta: Self = postcard::from_bytes(bytes)?;
        let sum = meta.chunk_lens.iter().map(|&l| u64::from(l)).sum();
        if sum != meta.total_len {
            return Err(ManifestError::LengthMismatch {
                sum,
                total_len: meta.total_len,
            });
        }
        Ok(meta)
    }

    pub fn file_hash(&self) -> blake3::Hash {
        blake3::Hash::from_bytes(self.file_hash)
    }
}

/// Accumulates chunks as they stream past, so import needs only one pass over the file.
pub struct ManifestBuilder {
    name: String,
    executable: bool,
    strategy: Strategy,
    hasher: blake3::Hasher,
    total_len: u64,
    chunk_lens: Vec<u32>,
}

impl ManifestBuilder {
    pub fn new(name: impl Into<String>, strategy: Strategy) -> Self {
        Self {
            name: name.into(),
            executable: false,
            strategy,
            hasher: blake3::Hasher::new(),
            total_len: 0,
            chunk_lens: Vec::new(),
        }
    }

    pub fn executable(mut self, executable: bool) -> Self {
        self.executable = executable;
        self
    }

    pub fn push(&mut self, chunk: &Chunk) {
        self.hasher.update(&chunk.data);
        self.total_len += chunk.len() as u64;
        // Chunks never exceed fastcdc's 16 MiB maximum or a u32 fixed size.
        self.chunk_lens.push(chunk.len() as u32);
    }

    pub fn finish(self) -> ManifestMeta {
        ManifestMeta {
            format_version: FORMAT_VERSION,
            name: self.name,
            executable: self.executable,
            total_len: self.total_len,
            file_hash: *self.hasher.finalize().as_bytes(),
            strategy: self.strategy,
            chunk_lens: self.chunk_lens,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk::{ChunkerConfig, chunks};
    use crate::testutil::random_bytes;

    fn build(data: &[u8], strategy: Strategy) -> ManifestMeta {
        let mut b = ManifestBuilder::new("file.bin", strategy);
        for c in chunks(std::io::Cursor::new(data), strategy).unwrap() {
            b.push(&c.unwrap());
        }
        b.finish()
    }

    #[test]
    fn builder_matches_input() {
        let data = random_bytes(5, 200 * 1024);
        let meta = build(&data, Strategy::Cdc(ChunkerConfig::with_avg(4096)));
        assert_eq!(meta.total_len, data.len() as u64);
        assert_eq!(meta.file_hash(), blake3::hash(&data));
        assert!(meta.chunk_lens.len() > 10);
        assert_eq!(meta.format_version, FORMAT_VERSION);
    }

    #[test]
    fn empty_input() {
        let meta = build(&[], Strategy::default());
        assert_eq!(meta.total_len, 0);
        assert!(meta.chunk_lens.is_empty());
        assert_eq!(meta.file_hash(), blake3::hash(&[]));
        assert_eq!(ManifestMeta::decode(&meta.encode()).unwrap(), meta);
    }

    #[test]
    fn roundtrip() {
        let data = random_bytes(6, 50 * 1024);
        for s in [Strategy::default(), Strategy::Fixed { size: 1000 }] {
            let mut meta = build(&data, s);
            assert!(!meta.executable);
            assert_eq!(ManifestMeta::decode(&meta.encode()).unwrap(), meta);
            meta.executable = true;
            assert_eq!(ManifestMeta::decode(&meta.encode()).unwrap(), meta);
        }
    }

    #[test]
    fn rejects_other_versions() {
        let mut meta = build(b"hello", Strategy::default());
        meta.format_version = FORMAT_VERSION + 1;
        assert!(matches!(
            ManifestMeta::decode(&meta.encode()),
            Err(ManifestError::UnsupportedVersion(v)) if v == FORMAT_VERSION + 1
        ));
    }

    #[test]
    fn rejects_inconsistent_lengths() {
        let mut meta = build(&random_bytes(1, 5000), Strategy::Fixed { size: 1000 });
        meta.total_len += 1;
        assert!(matches!(
            ManifestMeta::decode(&meta.encode()),
            Err(ManifestError::LengthMismatch { .. })
        ));
    }

    #[test]
    fn rejects_garbage() {
        for bytes in [&[][..], &[1][..], &[1, 0xff, 0xff, 0xff][..]] {
            assert!(ManifestMeta::decode(bytes).is_err(), "{bytes:?}");
        }
    }
}
