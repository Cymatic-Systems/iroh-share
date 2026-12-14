//! Where the parts of a zip archive (JAR, APK, zip) start, so chunking can cut there.
//!
//! Each zip entry is compressed on its own, so an unchanged entry has the same bytes in every
//! version, but its local header (name, timestamp, CRC) often changes between builds. Cutting
//! at the start of every header and of every entry's data keeps the two in separate chunks.
//!
//! Only offsets are read; nothing is decompressed. Any wrong offset just moves a chunk
//! boundary, since chunks always concatenate back to the file.

use std::io::{self, Read, Seek, SeekFrom};

const EOCD_SIG: u32 = 0x0605_4b50;
const EOCD_LEN: usize = 22;
const MAX_COMMENT: usize = u16::MAX as usize;
const ZIP64_LOCATOR_SIG: u32 = 0x0706_4b50;
const ZIP64_LOCATOR_LEN: u64 = 20;
const ZIP64_EOCD_SIG: u32 = 0x0606_4b50;
const ZIP64_EOCD_LEN: usize = 56;
const CENTRAL_SIG: u32 = 0x0201_4b50;
const CENTRAL_LEN: usize = 46;
const LOCAL_SIG: u32 = 0x0403_4b50;
const LOCAL_LEN: usize = 30;
const ZIP64_EXTRA_ID: u16 = 0x0001;
const SATURATED16: u64 = 0xFFFF;
const SATURATED32: u64 = 0xFFFF_FFFF;

/// Offsets where each entry's local header and data start, and where the central directory
/// starts. Sorted, without duplicates, 0 or the end of the file. Leaves `reader` at an
/// unspecified position. `None` if `reader` doesn't hold a zip archive this can parse.
pub fn boundaries<R: Read + Seek>(reader: &mut R) -> io::Result<Option<Vec<u64>>> {
    match parse(reader) {
        Ok(cuts) => Ok(Some(cuts)),
        Err(Fail::NotZip) => Ok(None),
        Err(Fail::Io(e)) => Err(e),
    }
}

enum Fail {
    NotZip,
    Io(io::Error),
}

impl From<io::Error> for Fail {
    fn from(e: io::Error) -> Self {
        // Offsets pointing past the end mean a damaged or non-zip file, not an I/O failure.
        if e.kind() == io::ErrorKind::UnexpectedEof {
            Fail::NotZip
        } else {
            Fail::Io(e)
        }
    }
}

fn parse<R: Read + Seek>(r: &mut R) -> Result<Vec<u64>, Fail> {
    let len = r.seek(SeekFrom::End(0))?;
    let tail_len = (len as usize).min(EOCD_LEN + MAX_COMMENT);
    if tail_len < EOCD_LEN {
        return Err(Fail::NotZip);
    }
    let tail_start = len - tail_len as u64;
    let tail = read_at(r, tail_start, tail_len)?;
    // The last end-of-central-directory record whose comment runs exactly to the end.
    let eocd = (0..=tail_len - EOCD_LEN)
        .rev()
        .find(|&i| {
            u32_at(&tail, i) == EOCD_SIG
                && i + EOCD_LEN + u16_at(&tail, i + 20) as usize == tail_len
        })
        .ok_or(Fail::NotZip)?;
    let eocd_pos = tail_start + eocd as u64;
    let mut entries = u64::from(u16_at(&tail, eocd + 10));
    let mut cd_size = u64::from(u32_at(&tail, eocd + 12));
    let mut cd_offset = u64::from(u32_at(&tail, eocd + 16));
    let mut cd_end = eocd_pos;

    if entries == SATURATED16 || cd_size == SATURATED32 || cd_offset == SATURATED32 {
        let locator_pos = eocd_pos
            .checked_sub(ZIP64_LOCATOR_LEN)
            .ok_or(Fail::NotZip)?;
        let locator = read_at(r, locator_pos, ZIP64_LOCATOR_LEN as usize)?;
        if u32_at(&locator, 0) != ZIP64_LOCATOR_SIG {
            return Err(Fail::NotZip);
        }
        let zip64_pos = u64_at(&locator, 8);
        let zip64 = read_at(r, zip64_pos, ZIP64_EOCD_LEN)?;
        if u32_at(&zip64, 0) != ZIP64_EOCD_SIG {
            return Err(Fail::NotZip);
        }
        entries = u64_at(&zip64, 32);
        cd_size = u64_at(&zip64, 40);
        cd_offset = u64_at(&zip64, 48);
        cd_end = zip64_pos;
    }
    if cd_size > len || entries > cd_size / CENTRAL_LEN as u64 {
        return Err(Fail::NotZip);
    }

    // Data prepended to the archive, like a self-extractor stub, shifts every stored offset.
    let shift = if entries == 0 || read_u32(r, cd_offset)? == CENTRAL_SIG {
        0
    } else {
        cd_end
            .checked_sub(cd_size)
            .and_then(|start| start.checked_sub(cd_offset))
            .ok_or(Fail::NotZip)?
    };
    let cd_start = cd_offset + shift;
    let cd = read_at(r, cd_start, cd_size as usize)?;

    let mut cuts = Vec::with_capacity(2 * entries as usize + 1);
    let mut p = 0;
    for _ in 0..entries {
        let fixed = cd.get(p..p + CENTRAL_LEN).ok_or(Fail::NotZip)?;
        if u32_at(fixed, 0) != CENTRAL_SIG {
            return Err(Fail::NotZip);
        }
        let name_len = u16_at(fixed, 28) as usize;
        let extra_len = u16_at(fixed, 30) as usize;
        let comment_len = u16_at(fixed, 32) as usize;
        let extra_start = p + CENTRAL_LEN + name_len;
        let extra = cd
            .get(extra_start..extra_start + extra_len)
            .ok_or(Fail::NotZip)?;
        let mut header = u64::from(u32_at(fixed, 42));
        if header == SATURATED32 {
            header = zip64_header_offset(fixed, extra).ok_or(Fail::NotZip)?;
        }
        let header = header + shift;

        let local = read_at(r, header, LOCAL_LEN)?;
        if u32_at(&local, 0) != LOCAL_SIG {
            return Err(Fail::NotZip);
        }
        let data =
            header + (LOCAL_LEN + u16_at(&local, 26) as usize + u16_at(&local, 28) as usize) as u64;
        if data > cd_start {
            return Err(Fail::NotZip);
        }
        cuts.extend([header, data]);
        p = extra_start + extra_len + comment_len;
    }
    cuts.push(cd_start);
    cuts.retain(|&c| c > 0 && c < len);
    cuts.sort_unstable();
    cuts.dedup();
    Ok(cuts)
}

/// The local header offset from a zip64 extra field. Its values appear only for fields
/// saturated in the fixed record, in this order: uncompressed size, compressed size, offset.
fn zip64_header_offset(fixed: &[u8], mut extra: &[u8]) -> Option<u64> {
    while extra.len() >= 4 {
        let (id, size) = (u16_at(extra, 0), u16_at(extra, 2) as usize);
        let body = extra.get(4..4 + size)?;
        if id == ZIP64_EXTRA_ID {
            let skip = [24, 20]
                .iter()
                .filter(|&&at| u64::from(u32_at(fixed, at)) == SATURATED32)
                .count();
            return body.get(skip * 8..skip * 8 + 8).map(|b| u64_at(b, 0));
        }
        extra = &extra[4 + size..];
    }
    None
}

fn read_at<R: Read + Seek>(r: &mut R, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    r.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0; len];
    r.read_exact(&mut buf)?;
    Ok(buf)
}

fn read_u32<R: Read + Seek>(r: &mut R, offset: u64) -> io::Result<u32> {
    Ok(u32_at(&read_at(r, offset, 4)?, 0))
}

fn u16_at(b: &[u8], i: usize) -> u16 {
    u16::from_le_bytes([b[i], b[i + 1]])
}

fn u32_at(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(b[i..i + 4].try_into().expect("4 bytes"))
}

fn u64_at(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().expect("8 bytes"))
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Write};

    use zip::write::SimpleFileOptions;
    use zip::{CompressionMethod, ZipArchive, ZipWriter};

    use super::*;
    use crate::testutil::{random_bytes, zip_archive};

    /// Header and data offsets as the `zip` crate reads them, plus the central directory.
    fn expected(archive: &[u8]) -> Vec<u64> {
        let mut z = ZipArchive::new(Cursor::new(archive)).unwrap();
        let mut cuts = Vec::new();
        for i in 0..z.len() {
            let f = z.by_index_raw(i).unwrap();
            cuts.extend([f.header_start(), f.data_start().unwrap()]);
        }
        cuts.push(z.central_directory_start());
        cuts.retain(|&c| c > 0);
        cuts.sort_unstable();
        cuts.dedup();
        cuts
    }

    fn parsed(archive: &[u8]) -> Option<Vec<u64>> {
        boundaries(&mut Cursor::new(archive)).unwrap()
    }

    fn sample() -> Vec<(String, Vec<u8>)> {
        (0..20u64)
            .map(|i| {
                (
                    format!("dir/Class{i}.class"),
                    random_bytes(i, 100 + 700 * i as usize),
                )
            })
            .collect()
    }

    fn refs(entries: &[(String, Vec<u8>)]) -> Vec<(&str, &[u8])> {
        entries
            .iter()
            .map(|(n, d)| (n.as_str(), d.as_slice()))
            .collect()
    }

    #[test]
    fn matches_the_zip_crate() {
        let entries = sample();
        let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        let stored = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
        for options in [deflated, stored, deflated.large_file(true)] {
            let archive = zip_archive(&refs(&entries), options);
            let cuts = parsed(&archive).expect("parses");
            assert_eq!(
                cuts.len(),
                2 * entries.len(),
                "every header and data, plus the directory, less offset 0"
            );
            assert_eq!(cuts, expected(&archive));
        }
    }

    #[test]
    fn comment_and_prefix() {
        let entries = sample();
        let mut w = ZipWriter::new(Cursor::new(Vec::new()));
        w.set_comment("built by a test; EOCD-like bytes: PK\u{5}\u{6}")
            .unwrap();
        for (name, data) in &entries {
            w.start_file(name, SimpleFileOptions::default()).unwrap();
            w.write_all(data).unwrap();
        }
        let archive = w.finish().unwrap().into_inner();
        assert_eq!(parsed(&archive).unwrap(), expected(&archive));

        // A stub before the archive, as in self-extracting zips, shifts every offset.
        let stub = random_bytes(99, 1000);
        let shifted = [stub.as_slice(), &archive].concat();
        let want: Vec<u64> = std::iter::once(1000)
            .chain(expected(&archive).into_iter().map(|c| c + 1000))
            .collect();
        assert_eq!(parsed(&shifted).unwrap(), want);
    }

    #[test]
    fn empty_archive_has_only_the_directory() {
        let archive = zip_archive(&[], SimpleFileOptions::default());
        assert_eq!(parsed(&archive), Some(vec![]));
    }

    #[test]
    fn non_zips_are_rejected() {
        let archive = zip_archive(&refs(&sample()), SimpleFileOptions::default());
        let mut no_entry = archive.clone();
        let second_header = expected(&archive)[1] as usize;
        no_entry[second_header] ^= 0xFF;
        let cases = [
            Vec::new(),
            b"PK\x05\x06".to_vec(),
            random_bytes(1, 100_000),
            archive[..archive.len() - 1].to_vec(),
            archive[archive.len() / 2..].to_vec(),
            no_entry,
        ];
        for (i, case) in cases.iter().enumerate() {
            assert_eq!(parsed(case), None, "case {i}");
        }
    }

    #[test]
    fn zip64_offset_follows_saturated_sizes() {
        let mut fixed = [0u8; CENTRAL_LEN];
        fixed[20..24].copy_from_slice(&u32::MAX.to_le_bytes());
        let mut extra = vec![0x99, 0x99, 2, 0, 0, 0];
        extra.extend_from_slice(&ZIP64_EXTRA_ID.to_le_bytes());
        extra.extend_from_slice(&16u16.to_le_bytes());
        extra.extend_from_slice(&(5u64 << 32).to_le_bytes());
        extra.extend_from_slice(&(7u64 << 32).to_le_bytes());
        assert_eq!(zip64_header_offset(&fixed, &extra), Some(7 << 32));

        fixed[24..28].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            zip64_header_offset(&fixed, &extra),
            None,
            "too short for 3 values"
        );
        assert_eq!(zip64_header_offset(&fixed, &[1, 0, 200]), None);
    }
}
