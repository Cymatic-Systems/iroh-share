use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};

use iroh::Endpoint;
use iroh::endpoint::Connection;
use iroh_blobs::hashseq::HashSeq;
use iroh_blobs::protocol::{ChunkRanges, GetRequest};
use iroh_blobs::ticket::BlobTicket;
use iroh_blobs::{BlobFormat, HashAndFormat};
use iroh_share_core::manifest::ManifestMeta;
use tokio::io::AsyncWriteExt;

use crate::store::load_manifest;
use crate::{Error, Hash, Result, Store};

#[derive(Debug, Clone)]
pub struct Fetched {
    pub tag: String,
    pub root: Hash,
    pub meta: ManifestMeta,
    /// Distinct chunks that were already in the local store.
    pub reused_chunks: u64,
    pub reused_bytes: u64,
    /// Distinct chunks that had to come from the provider.
    pub fetched_chunks: u64,
    pub fetched_bytes: u64,
    /// Payload bytes received, including the root and manifest blobs.
    pub received_bytes: u64,
}

/// Downloads the version named by `ticket` into `store`, requesting only the chunks it lacks,
/// and points `tag` (default: the manifest's file name) at it.
pub async fn fetch(
    store: &Store,
    endpoint: &Endpoint,
    ticket: &BlobTicket,
    tag: Option<&str>,
) -> Result<Fetched> {
    let root = ticket.hash();
    if ticket.format() != BlobFormat::HashSeq {
        return Err(Error::NotAVersion(root));
    }
    let content = HashAndFormat::hash_seq(root);
    // Protects partial downloads until the named tag is set.
    let _guard = store.tags().temp_tag(content).await?;

    let mut conn = None;
    let mut received_bytes = 0;
    // Root and manifest first, so an unsupported or malformed version fails before any chunks
    // are downloaded and the reuse figures reflect the store as it was.
    let head = GetRequest::builder()
        .root(ChunkRanges::all())
        .child(0, ChunkRanges::all())
        .build(root);
    received_bytes += get_missing(store, endpoint, ticket, &mut conn, head).await?;
    let (seq, meta) = load_manifest(store, root).await?;

    let mut fetched = Fetched {
        tag: tag.unwrap_or(&meta.name).to_string(),
        root,
        meta,
        reused_chunks: 0,
        reused_bytes: 0,
        fetched_chunks: 0,
        fetched_bytes: 0,
        received_bytes: 0,
    };
    count_reuse(store, &seq, &mut fetched).await?;

    received_bytes += get_missing(store, endpoint, ticket, &mut conn, content.into()).await?;
    if let Some(conn) = conn {
        conn.close(0u32.into(), b"done");
    }
    fetched.received_bytes = received_bytes;
    store.tags().set(&fetched.tag, content).await?;
    Ok(fetched)
}

/// Requests whatever part of `request` is not stored locally, connecting on first need.
async fn get_missing(
    store: &Store,
    endpoint: &Endpoint,
    ticket: &BlobTicket,
    conn: &mut Option<Connection>,
    request: GetRequest,
) -> Result<u64> {
    let local = store
        .remote()
        .local_for_request(request)
        .await
        .map_err(std::io::Error::other)?;
    if local.is_complete() {
        return Ok(0);
    }
    let conn = match conn {
        Some(c) => c,
        None => conn.insert(
            endpoint
                .connect(ticket.addr().clone(), iroh_blobs::ALPN)
                .await?,
        ),
    };
    let stats = store
        .remote()
        .execute_get(conn.clone(), local.missing())
        .await?;
    Ok(stats.payload_bytes_read)
}

async fn count_reuse(store: &Store, seq: &HashSeq, fetched: &mut Fetched) -> Result<()> {
    let mut seen = HashSet::new();
    for (hash, &len) in seq.iter().skip(1).zip(&fetched.meta.chunk_lens) {
        if !seen.insert(hash) {
            continue;
        }
        if store.has(hash).await? {
            fetched.reused_chunks += 1;
            fetched.reused_bytes += u64::from(len);
        } else {
            fetched.fetched_chunks += 1;
            fetched.fetched_bytes += u64::from(len);
        }
    }
    Ok(())
}

/// Reassembles a version into `out`. The file only appears once its length and whole-file
/// hash match the manifest; on failure nothing is left behind.
pub async fn export(store: &Store, root: Hash, out: &Path) -> Result<ManifestMeta> {
    let (seq, meta) = load_manifest(store, root).await?;
    let dir = match out.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let mut builder = tempfile::Builder::new();
    builder.prefix(".iroh-share-");
    // tempfile defaults to 0600; ask for 0666 so the umask yields normal file permissions.
    #[cfg(unix)]
    builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
    let tmp = builder.tempfile_in(dir)?;
    let mut file = tokio::fs::File::from_std(tmp.reopen()?);

    let mut hasher = blake3::Hasher::new();
    let mut written = 0u64;
    for (index, (hash, &len)) in seq.iter().skip(1).zip(&meta.chunk_lens).enumerate() {
        if !store.has(hash).await? {
            return Err(Error::MissingChunk { index, hash });
        }
        let data = store.get_bytes(hash).await?;
        if data.len() != len as usize {
            return Err(Error::Verification(format!(
                "chunk {index} is {} bytes, manifest says {len}",
                data.len()
            )));
        }
        hasher.update(&data);
        file.write_all(&data).await?;
        written += data.len() as u64;
    }
    file.flush().await?;
    file.sync_all().await?;
    drop(file);

    if written != meta.total_len {
        return Err(Error::Verification(format!(
            "wrote {written} bytes, manifest says {}",
            meta.total_len
        )));
    }
    if hasher.finalize() != meta.file_hash() {
        return Err(Error::Verification("whole-file hash mismatch".into()));
    }
    if meta.executable {
        make_executable(tmp.as_file())?;
    }
    tmp.persist(out).map_err(|e| e.error)?;
    Ok(meta)
}

/// Grants execute wherever read is granted, so the umask-derived permissions carry over.
#[cfg(unix)]
fn make_executable(file: &std::fs::File) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut perms = file.metadata()?.permissions();
    let mode = perms.mode();
    perms.set_mode(mode | ((mode & 0o444) >> 2));
    file.set_permissions(perms)
}

#[cfg(not(unix))]
fn make_executable(_file: &std::fs::File) -> std::io::Result<()> {
    Ok(())
}

/// Where to write a version: `out` itself, or the manifest's file name inside `out` (or the
/// current directory) when `out` is a directory or missing.
pub fn target_path(out: Option<&Path>, meta: &ManifestMeta) -> Result<PathBuf> {
    match out {
        Some(p) if !p.is_dir() => Ok(p.to_path_buf()),
        dir => Ok(dir
            .unwrap_or(Path::new("."))
            .join(safe_file_name(&meta.name)?)),
    }
}

// Manifests will arrive from peers, so the name must not escape the target directory.
fn safe_file_name(name: &str) -> Result<&std::ffi::OsStr> {
    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(file)), None) => Ok(file),
        _ => Err(Error::Verification(format!(
            "manifest file name {name:?} is not a plain file name"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_names() {
        for ok in ["game.pak", "a b.bin", ".hidden"] {
            assert_eq!(safe_file_name(ok).unwrap(), ok);
        }
        assert_eq!(safe_file_name("game.pak/").unwrap(), "game.pak");
        for bad in ["", ".", "..", "../x", "a/b", "/etc/passwd", "./x"] {
            assert!(safe_file_name(bad).is_err(), "{bad:?}");
        }
    }
}
