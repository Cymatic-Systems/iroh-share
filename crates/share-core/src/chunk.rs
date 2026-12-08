//! Content-defined (FastCDC), zip-aware and fixed-size chunking.

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::{Arc, Mutex};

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

impl fmt::Display for ChunkerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if *self == Self::with_avg(self.avg) {
            write!(f, "avg {}", fmt_size(self.avg))
        } else {
            let (min, avg, max) = (fmt_size(self.min), fmt_size(self.avg), fmt_size(self.max));
            write!(f, "{min}/{avg}/{max}")
        }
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
    Fixed {
        size: u32,
    },
    /// CDC that also cuts wherever a zip entry's header or data starts, so per-entry metadata
    /// churn doesn't spill into the chunks holding unchanged entries. Plain CDC for files that
    /// aren't zip archives.
    Zip(ChunkerConfig),
}

impl Strategy {
    pub fn validate(&self) -> Result<(), ConfigError> {
        match self {
            Strategy::Cdc(cfg) | Strategy::Zip(cfg) => cfg.validate(),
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
            Strategy::Cdc(c) => write!(f, "cdc {c}"),
            Strategy::Fixed { size } => write!(f, "fixed {}", fmt_size(*size)),
            Strategy::Zip(c) => write!(f, "zip {c}"),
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

/// Splits `reader` into chunks. Only [`Strategy::Zip`] seeks: it reads the archive's directory
/// first, then chunks the whole file from its start. An I/O error ends the iteration.
pub fn chunks<R: Read + Seek>(reader: R, strategy: Strategy) -> Result<Chunks<R>, ConfigError> {
    strategy.validate()?;
    let inner = match strategy {
        Strategy::Zip(cfg) => Inner::Zip(Box::new(ZipChunks {
            reader: Arc::new(Mutex::new(reader)),
            cfg,
            cuts: None,
            pos: 0,
            len: 0,
            segment: None,
        })),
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
    Zip(Box<ZipChunks<R>>),
    Fixed {
        reader: R,
        size: usize,
        offset: u64,
        done: bool,
    },
}

impl<R: Read + Seek> Iterator for Chunks<R> {
    type Item = io::Result<Chunk>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            Inner::Cdc(cdc) => cdc.next().map(|r| {
                r.map(|c| Chunk::new(c.offset, c.data))
                    .map_err(io::Error::from)
            }),
            Inner::Zip(z) => z.next(),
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

/// CDC within each span between zip boundaries. Every span is chunked as if it were a file of
/// its own, so with no boundaries this is exactly [`Strategy::Cdc`].
struct ZipChunks<R: Read> {
    // Shared with the span being chunked, since `StreamCDC` owns its source.
    reader: Arc<Mutex<R>>,
    cfg: ChunkerConfig,
    /// Boundaries still ahead; `None` until the archive has been read.
    cuts: Option<VecDeque<u64>>,
    /// Where the next span starts.
    pos: u64,
    len: u64,
    /// The span being chunked, and where it starts.
    segment: Option<(u64, StreamCDC<Span<R>>)>,
}

struct Span<R> {
    reader: Arc<Mutex<R>>,
    remaining: u64,
}

impl<R: Read> Read for Span<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let max = buf
            .len()
            .min(self.remaining.try_into().unwrap_or(usize::MAX));
        if max == 0 {
            return Ok(0);
        }
        let n = self
            .reader
            .lock()
            .expect("reader lock")
            .read(&mut buf[..max])?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.remaining -= n as u64;
        Ok(n)
    }
}

impl<R: Read + Seek> ZipChunks<R> {
    fn start(&mut self) -> io::Result<()> {
        let mut reader = self.reader.lock().expect("reader lock");
        self.len = reader.seek(SeekFrom::End(0))?;
        let cuts = crate::archive::boundaries(&mut *reader)?.unwrap_or_default();
        reader.seek(SeekFrom::Start(0))?;
        self.cuts = Some(cuts.into());
        Ok(())
    }

    fn next(&mut self) -> Option<io::Result<Chunk>> {
        let next = match self.cuts {
            None => self.start().err().map(Err).or_else(|| self.advance()),
            Some(_) => self.advance(),
        };
        if let Some(Err(_)) = next {
            // Stop after the first error rather than carry on from an unknown position.
            self.cuts = Some(VecDeque::new());
            self.pos = self.len;
            self.segment = None;
        }
        next
    }

    fn advance(&mut self) -> Option<io::Result<Chunk>> {
        loop {
            if let Some((start, cdc)) = &mut self.segment {
                match cdc.next() {
                    Some(r) => {
                        return Some(
                            r.map(|c| Chunk::new(*start + c.offset, c.data))
                                .map_err(io::Error::from),
                        );
                    }
                    None => self.segment = None,
                }
            }
            if self.pos >= self.len {
                return None;
            }
            let cuts = self.cuts.as_mut().expect("started");
            let end = cuts.pop_front().unwrap_or(self.len);
            let (start, span) = (self.pos, end - self.pos);
            self.pos = end;
            // CDC never cuts before `min`, so a span this short is one chunk either way.
            if span <= u64::from(self.cfg.min) {
                let mut data = vec![0; span as usize];
                let read = self
                    .reader
                    .lock()
                    .expect("reader lock")
                    .read_exact(&mut data);
                return Some(read.map(|()| Chunk::new(start, data)));
            }
            let source = Span {
                reader: self.reader.clone(),
                remaining: span,
            };
            let cdc = StreamCDC::new(
                source,
                self.cfg.min as usize,
                self.cfg.avg as usize,
                self.cfg.max as usize,
            );
            self.segment = Some((start, cdc));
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

    use zip::DateTime;
    use zip::write::SimpleFileOptions;

    use super::*;
    use crate::analyze::compare;
    use crate::testutil::{random_bytes, zip_archive};

    fn collect(data: &[u8], strategy: Strategy) -> Vec<Chunk> {
        chunks(io::Cursor::new(data), strategy)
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
            assert!(chunks(io::Cursor::new([]), Strategy::Cdc(c)).is_err());
            assert!(chunks(io::Cursor::new([]), Strategy::Zip(c)).is_err());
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
        assert_eq!(Strategy::Zip(SMALL).to_string(), "zip avg 256B");
        let custom = cfg(64, 1024, 2 * 1024 * 1024);
        assert_eq!(Strategy::Cdc(custom).to_string(), "cdc 64B/1KiB/2MiB");
    }

    #[test]
    fn strategy_serde_roundtrip() {
        for s in [
            Strategy::default(),
            Strategy::Fixed { size: 4096 },
            Strategy::Zip(SMALL),
        ] {
            let bytes = postcard::to_allocvec(&s).unwrap();
            assert_eq!(postcard::from_bytes::<Strategy>(&bytes).unwrap(), s);
        }
    }

    #[test]
    fn zip_without_an_archive_is_plain_cdc() {
        for len in [0, 100, 5000, 64 * 1024] {
            let data = random_bytes(len as u64, len);
            assert_eq!(
                collect(&data, Strategy::Zip(SMALL)),
                collect(&data, Strategy::Cdc(SMALL))
            );
        }
    }

    /// A JAR-like archive: `count` compressible entries, stamped with `day`.
    fn jar(count: u64, day: u8, changed: Option<u64>) -> Vec<u8> {
        let entries: Vec<(String, Vec<u8>)> = (0..count)
            .map(|i| {
                let seed = if Some(i) == changed { 1000 + i } else { i };
                let words = random_bytes(seed, 200 + (i as usize % 7) * 900);
                let text: Vec<u8> = words
                    .iter()
                    .map(|b| b"abcdefgh  \n"[*b as usize % 11])
                    .collect();
                (format!("com/example/C{i}.class"), text)
            })
            .collect();
        let refs: Vec<(&str, &[u8])> = entries
            .iter()
            .map(|(n, d)| (n.as_str(), d.as_slice()))
            .collect();
        let stamp = DateTime::from_date_and_time(2026, 1, day, 12, 0, 0).unwrap();
        zip_archive(
            &refs,
            SimpleFileOptions::default().last_modified_time(stamp),
        )
    }

    #[test]
    fn zip_cuts_at_every_entry_boundary() {
        let archive = jar(300, 1, None);
        let cuts = crate::archive::boundaries(&mut io::Cursor::new(&archive))
            .unwrap()
            .unwrap();
        let cfg = ChunkerConfig::with_avg(1024);
        let cs = collect(&archive, Strategy::Zip(cfg));
        let starts: std::collections::HashSet<u64> = cs.iter().map(|c| c.offset).collect();
        for cut in &cuts {
            assert!(starts.contains(cut), "no chunk starts at {cut}");
        }
        assert_eq!(
            cs.iter().flat_map(|c| c.data.clone()).collect::<Vec<_>>(),
            archive
        );
    }

    #[test]
    fn zip_keeps_unchanged_entries_when_timestamps_move() {
        let (old, new) = (jar(300, 1, None), jar(300, 2, Some(7)));
        let needed = |s| {
            compare(io::Cursor::new(&old), io::Cursor::new(&new), s)
                .unwrap()
                .needed_pct()
        };
        let cfg = ChunkerConfig::with_avg(4 * KIB);
        let (cdc, zip) = (needed(Strategy::Cdc(cfg)), needed(Strategy::Zip(cfg)));
        assert!(cdc > 90.0, "cdc {cdc:.1}%");
        assert!(zip < 15.0, "zip {zip:.1}%");
    }

    fn strategies() -> impl proptest::strategy::Strategy<Value = Strategy> {
        prop_oneof![
            Just(Strategy::Cdc(SMALL)),
            Just(Strategy::Cdc(ChunkerConfig::with_avg(1024))),
            Just(Strategy::Zip(SMALL)),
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
