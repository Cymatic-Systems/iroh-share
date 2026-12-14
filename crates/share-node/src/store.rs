use std::path::Path;
use std::time::Duration;

use iroh_blobs::BlobFormat;
use iroh_blobs::hashseq::HashSeq;
use iroh_blobs::store::GcConfig;
use iroh_blobs::store::fs::options::Options;
use iroh_share_core::manifest::ManifestMeta;
use n0_future::StreamExt;

use crate::{Error, FsStore, Hash, Result, Store};

/// Tags starting with this are bookkeeping, not versions.
pub const INTERNAL_TAG_PREFIX: &str = ".";

#[derive(Debug, Clone, Default)]
pub struct StoreOptions {
    /// How often to delete blobs that no tag refers to. Every version is kept by its tag, and
    /// an interrupted download by a partial tag, so this only reclaims chunks used solely by
    /// versions whose tags were deleted. `None` never deletes anything.
    pub gc_interval: Option<Duration>,
}

#[inline(never)]
pub fn open_store<'a>(data_dir: &'a Path) -> crate::BoxFuture<'a, Result<FsStore>> {
    open_store_with(data_dir, StoreOptions::default())
}

#[inline(never)]
pub fn open_store_with<'a>(
    data_dir: &'a Path,
    opts: StoreOptions,
) -> crate::BoxFuture<'a, Result<FsStore>> {
    Box::pin(open_store_impl(data_dir, opts))
}

async fn open_store_impl(data_dir: &Path, opts: StoreOptions) -> Result<FsStore> {
    let dir = data_dir.join("blobs");
    tokio::fs::create_dir_all(&dir).await?;
    let mut options = Options::new(&dir);
    options.gc = opts.gc_interval.map(|interval| GcConfig {
        interval,
        add_protected: None,
    });
    let db = dir.join("blobs.db");
    FsStore::load_with_opts(db, options)
        .await
        .map_err(|e| Error::Open {
            path: dir.display().to_string(),
            message: e.to_string(),
        })
}

#[derive(Debug, Clone)]
pub struct Version {
    pub tag: String,
    pub root: Hash,
    pub meta: ManifestMeta,
}

/// Reads a version's root `HashSeq` and its manifest. Chunks are not checked.
#[inline(never)]
pub fn load_manifest<'a>(
    store: &'a Store,
    root: Hash,
) -> crate::BoxFuture<'a, Result<(HashSeq, ManifestMeta)>> {
    Box::pin(load_manifest_impl(store, root))
}

async fn load_manifest_impl(store: &Store, root: Hash) -> Result<(HashSeq, ManifestMeta)> {
    let seq =
        HashSeq::try_from(store.get_bytes(root).await?).map_err(|_| Error::NotAVersion(root))?;
    let meta_hash = seq.get(0).ok_or(Error::NotAVersion(root))?;
    let meta = ManifestMeta::decode(&store.get_bytes(meta_hash).await?)?;
    if seq.len() - 1 != meta.chunk_lens.len() {
        return Err(Error::Verification(format!(
            "manifest lists {} chunks but the version has {}",
            meta.chunk_lens.len(),
            seq.len() - 1
        )));
    }
    Ok((seq, meta))
}

/// A tag name takes precedence over a hash with the same spelling.
#[inline(never)]
pub fn resolve<'a>(store: &'a Store, reference: &'a str) -> crate::BoxFuture<'a, Result<Hash>> {
    Box::pin(resolve_impl(store, reference))
}

async fn resolve_impl(store: &Store, reference: &str) -> Result<Hash> {
    if let Some(info) = store.tags().get(reference).await? {
        if info.format != BlobFormat::HashSeq {
            return Err(Error::NotAVersion(info.hash));
        }
        return Ok(info.hash);
    }
    reference
        .parse()
        .map_err(|_| Error::NotFound(reference.to_string()))
}

#[inline(never)]
pub fn list_versions<'a>(store: &'a Store) -> crate::BoxFuture<'a, Result<Vec<Version>>> {
    Box::pin(list_versions_impl(store))
}

async fn list_versions_impl(store: &Store) -> Result<Vec<Version>> {
    let mut tags = store.tags().list_hash_seq().await?;
    let mut versions = Vec::new();
    while let Some(info) = tags.next().await {
        let info = info?;
        let tag = String::from_utf8_lossy(&info.name.0).into_owned();
        if tag.starts_with(INTERNAL_TAG_PREFIX) {
            continue;
        }
        match load_manifest(store, info.hash).await {
            Ok((_, meta)) => versions.push(Version {
                tag,
                root: info.hash,
                meta,
            }),
            Err(e) => tracing::warn!(%tag, root = %info.hash, "skipping tag: {e}"),
        }
    }
    Ok(versions)
}
