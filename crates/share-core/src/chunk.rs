//! Content-defined (FastCDC) and fixed-size chunking.

use std::fmt;
use std::io::{self, Read};

use fastcdc::v2020::{self as fcdc, StreamCDC};
use serde::{Deserialize, Serialize};

pub const KIB: u32 = 1024;

pub const DEFAULT_AVG: u32 = 16 * KIB;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ChunkerConfig {
    pub min: u32,
    pub avg: u32,
    pub max: u32,
}

impl ChunkerConfig {
    pub const fn with_avg(avg: u32) -> Self {
        Self {
            min: avg / 4,
            avg,
            max: avg.saturating_mul(4),
        }
    }

    /// fastcdc only `debug_assert!`s these bounds, so release builds would accept bad sizes.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let in_range = |name: &str, v: u32, lo: usize, hi: usize| {
            let v = v as usize;
            if !(lo..=hi).contains(&v) {
                return Err(ConfigError(format!("{name} size {v} not in {lo}..={hi}")));
            }
            if !v.is_multiple_of(2) {
                return Err(ConfigError(format!("{name} size {v} must be even")));
            }
            Ok(())
        };
        in_range("min", self.min, fcdc::MINIMUM_MIN, fcdc::MINIMUM_MAX)?;
        in_range("avg", self.avg, fcdc::AVERAGE_MIN, fcdc::AVERAGE_MAX)?;
        in_range("max", self.max, fcdc::MAXIMUM_MIN, fcdc::MAXIMUM_MAX)?;
        if !(self.min <= self.avg && self.avg <= self.max) {
            return Err(ConfigError(format!(
                "sizes must satisfy min <= avg <= max (got {}/{}/{})",
                self.min, self.avg, self.max
            )));
        }
        Ok(())
    }
}

impl Default for ChunkerConfig {
    fn default() -> Self {
        Self::with_avg(DEFAULT_AVG)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
// Must stay externally tagged: postcard (used for manifests) can't decode internally tagged enums.
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    Cdc(ChunkerConfig),
    Fixed { size: u32 },
}

impl Strategy {
    pub fn validate(&self) -> Result<(), ConfigError> {
        match self {
            Strategy::Cdc(cfg) => cfg.validate(),
            Strategy::Fixed { size: 0 } => Err(ConfigError("fixed chunk size must be > 0".into())),
            Strategy::Fixed { .. } => Ok(()),
        }
    }
}

impl Default for Strategy {
    fn default() -> Self {
        Strategy::Cdc(ChunkerConfig::default())
    }
}

impl fmt::Display for Strategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Strategy::Cdc(c) if *c == ChunkerConfig::with_avg(c.avg) => {
                write!(f, "cdc avg {}", fmt_size(c.avg))
            }
            Strategy::Cdc(c) => write!(
                f,
                "cdc {}/{}/{}",
                fmt_size(c.min),
                fmt_size(c.avg),
                fmt_size(c.max)
            ),
            Strategy::Fixed { size } => write!(f, "fixed {}", fmt_size(*size)),
        }
    }
}

fn fmt_size(n: u32) -> String {
    const MIB: u32 = KIB * KIB;
    if n >= MIB && n.is_multiple_of(MIB) {
        format!("{}MiB", n / MIB)
    } else if n >= KIB && n.is_multiple_of(KIB) {
        format!("{}KiB", n / KIB)
    } else {
        format!("{n}B")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid chunker config: {0}")]
pub struct ConfigError(String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    pub offset: u64,
    /// BLAKE3 of `data`, which is also the chunk's iroh-blobs hash.
    pub hash: blake3::Hash,
    pub data: Vec<u8>,
}

impl Chunk {
    fn new(offset: u64, data: Vec<u8>) -> Self {
        Self {
            offset,
            hash: blake3::hash(&data),
            data,
        }
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

pub fn chunks<R: Read>(reader: R, strategy: Strategy) -> Result<Chunks<R>, ConfigError> {
    strategy.validate()?;
    let inner = match strategy {
        Strategy::Cdc(c) => Inner::Cdc(StreamCDC::new(
            reader,
            c.min as usize,
            c.avg as usize,
            c.max as usize,
        )),
        Strategy::Fixed { size } => Inner::Fixed {
            reader,
            size: size as usize,
            offset: 0,
            done: false,
        },
    };
    Ok(Chunks(inner))
}

pub struct Chunks<R: Read>(Inner<R>);

enum Inner<R: Read> {
    Cdc(StreamCDC<R>),
    Fixed {
        reader: R,
        size: usize,
        offset: u64,
        done: bool,
    },
}

impl<R: Read> Iterator for Chunks<R> {
    type Item = io::Result<Chunk>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            Inner::Cdc(cdc) => cdc.next().map(|r| {
                r.map(|c| Chunk::new(c.offset, c.data))
                    .map_err(io::Error::from)
            }),
            Inner::Fixed {
                reader,
                size,
                offset,
                done,
            } => {
                if *done {
                    return None;
                }
                let mut buf = vec![0u8; *size];
                match read_full(reader, &mut buf) {
                    Ok(0) => {
                        *done = true;
                        None
                    }
                    Ok(n) => {
                        if n < *size {
                            *done = true;
                        }
                        buf.truncate(n);
                        let chunk = Chunk::new(*offset, buf);
                        *offset += n as u64;
                        Some(Ok(chunk))
                    }
                    Err(e) => {
                        *done = true;
                        Some(Err(e))
                    }
                }
            }
        }
    }
}

/// Returns fewer bytes than `buf.len()` only at EOF.
fn read_full(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::{Just, any, prop_assert, prop_assert_eq, prop_oneof, proptest};
    use proptest::strategy::Strategy as _;

    use super::*;
    use crate::testutil::random_bytes;

    fn collect(data: &[u8], strategy: Strategy) -> Vec<Chunk> {
        chunks(data, strategy)
            .unwrap()
            .collect::<io::Result<Vec<_>>>()
            .unwrap()
    }

    fn cfg(min: u32, avg: u32, max: u32) -> ChunkerConfig {
        ChunkerConfig { min, avg, max }
    }

    /// Small sizes so modest inputs produce many chunks.
    const SMALL: ChunkerConfig = ChunkerConfig::with_avg(256);

    #[test]
    fn default_config_is_valid() {
        ChunkerConfig::default().validate().unwrap();
        assert_eq!(ChunkerConfig::default(), ChunkerConfig::with_avg(16 * KIB));
    }

    #[test]
    fn with_avg_is_valid_across_fastcdc_range() {
        let mut avg = fcdc::AVERAGE_MIN as u32;
        while avg <= fcdc::AVERAGE_MAX as u32 {
            ChunkerConfig::with_avg(avg).validate().unwrap();
            avg *= 2;
        }
    }

    #[test]
    fn invalid_configs_rejected() {
        let bad = [
            cfg(32, 256, 1024),
            cfg(64, 255, 1024),
            cfg(64, 256, 512),
            cfg(4096, 1024, 8192),
            cfg(64, 256, 32 * 1024 * 1024),
        ];
        for c in bad {
            assert!(c.validate().is_err(), "{c:?} should be rejected");
            assert!(chunks(&[][..], Strategy::Cdc(c)).is_err());
        }
        assert!(Strategy::Fixed { size: 0 }.validate().is_err());
    }

    #[test]
    fn empty_input_yields_no_chunks() {
        assert!(collect(&[], Strategy::Cdc(SMALL)).is_empty());
        assert!(collect(&[], Strategy::Fixed { size: 100 }).is_empty());
    }

    #[test]
    fn fixed_sizes_exact() {
        let data = random_bytes(1, 1000);
        let lens: Vec<_> = collect(&data, Strategy::Fixed { size: 300 })
            .iter()
            .map(Chunk::len)
            .collect();
        assert_eq!(lens, [300, 300, 300, 100]);
        // An exact multiple must not produce a trailing empty chunk.
        assert_eq!(
            collect(&data[..900], Strategy::Fixed { size: 300 }).len(),
            3
        );
    }

    #[test]
    fn display_labels() {
        assert_eq!(Strategy::default().to_string(), "cdc avg 16KiB");
        assert_eq!(Strategy::Fixed { size: 4096 }.to_string(), "fixed 4KiB");
        let custom = cfg(64, 1024, 2 * 1024 * 1024);
        assert_eq!(Strategy::Cdc(custom).to_string(), "cdc 64B/1KiB/2MiB");
    }

    #[test]
    fn strategy_serde_roundtrip() {
        for s in [Strategy::default(), Strategy::Fixed { size: 4096 }] {
            let bytes = postcard::to_allocvec(&s).unwrap();
            assert_eq!(postcard::from_bytes::<Strategy>(&bytes).unwrap(), s);
        }
    }

    fn strategies() -> impl proptest::strategy::Strategy<Value = Strategy> {
        prop_oneof![
            Just(Strategy::Cdc(SMALL)),
            Just(Strategy::Cdc(ChunkerConfig::with_avg(1024))),
            (1u32..2048).prop_map(|size| Strategy::Fixed { size }),
        ]
    }

    proptest! {
        #[test]
        fn chunks_reassemble_to_input(
            data in proptest::collection::vec(any::<u8>(), 0..32 * 1024),
            strategy in strategies(),
        ) {
            let cs = collect(&data, strategy);
            let mut joined = Vec::with_capacity(data.len());
            let mut expected_offset = 0u64;
            for c in &cs {
                prop_assert_eq!(c.offset, expected_offset);
                prop_assert!(!c.is_empty());
                prop_assert_eq!(c.hash, blake3::hash(&c.data));
                expected_offset += c.len() as u64;
                joined.extend_from_slice(&c.data);
            }
            prop_assert_eq!(joined, data);
        }

        #[test]
        fn cdc_respects_bounds_and_is_deterministic(seed in any::<u64>(), len in 0usize..64 * 1024) {
            let data = random_bytes(seed, len);
            let cs = collect(&data, Strategy::Cdc(SMALL));
            if let Some((last, rest)) = cs.split_last() {
                for c in rest {
                    prop_assert!((SMALL.min as usize..=SMALL.max as usize).contains(&c.len()));
                }
                prop_assert!(last.len() <= SMALL.max as usize);
            }
            prop_assert_eq!(cs, collect(&data, Strategy::Cdc(SMALL)));
        }
    }
}
