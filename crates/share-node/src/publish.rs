use std::collections::HashSet;
use std::fs::File;
use std::io::{self, BufReader};
use std::path::Path;

use iroh_blobs::hashseq::HashSeq;
use iroh_blobs::{BlobFormat, HashAndFormat};
use iroh_share_core::chunk::{Chunk, Strategy, chunks};
use iroh_share_core::manifest::{ManifestBuilder, ManifestMeta};

use crate::{Error, Hash, Result, Store};

#[derive(Debug, Clone)]
pub struct Imported {
    pub tag: String,
    pub root: Hash,
    pub meta: ManifestMeta,
    /// Distinct chunks written to the store by this import.
    pub added_chunks: u64,
    pub added_bytes: u64,
}

impl Imported {
    pub fn reused_chunks(&self) -> u64 {
        self.meta.chunk_lens.len() as u64 - self.added_chunks
    }
}

/// What the manifest records about the file, when it should not come from the file itself, as
/// for a download staged in a temporary file.
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// The file name to record. Default: the path's file name.
    pub name: Option<String>,
    /// Whether to record the file as executable. Default: the file's permission bits.
    pub executable: Option<bool>,
}

/// Chunks `path` into `store` and points the persistent tag `tag` at the new version.
#[inline(never)]
pub fn import<'a>(
    store: &'a Store,
    path: &'a Path,
    strategy: Strategy,
    tag: &'a str,
) -> crate::BoxFuture<'a, Result<Imported>> {
    import_with(store, path, strategy, tag, ImportOptions::default())
}

/// [`import`], with the recorded name and executable bit given by `opts`.
#[inline(never)]
pub fn import_with<'a>(
    store: &'a Store,
    path: &'a Path,
    strategy: Strategy,
    tag: &'a str,
    opts: ImportOptions,
) -> crate::BoxFuture<'a, Result<Imported>> {
    Box::pin(import_impl(store, path, strategy, tag, opts))
}

async fn import_impl(
    store: &Store,
    path: &Path,
    strategy: Strategy,
    tag: &str,
    opts: ImportOptions,
) -> Result<Imported> {
    strategy.validate()?;
    let name = match opts.name {
        Some(name) => name,
        None => path
            .file_name()
            .ok_or_else(|| io::Error::other(format!("{} has no file name", path.display())))?
            .to_string_lossy()
            .into_owned(),
    };
    let file = File::open(path)?;
    let executable = match opts.executable {
        Some(executable) => executable,
        None => is_executable(&file.metadata()?),
    };

    let (tx, mut rx) = tokio::sync::mpsc::channel::<io::Result<Chunk>>(16);
    let reader = tokio::task::spawn_blocking(move || {
        let iter = chunks(BufReader::new(file), strategy).expect("strategy validated above");
        for chunk in iter {
            if tx.blocking_send(chunk).is_err() {
                break;
            }
        }
    });

    // Every temp tag lives until the batch is dropped, which is after the named tag is set.
    let batch = store.batch().await?;
    let mut temp_tags = Vec::new();
    let mut builder = ManifestBuilder::new(name, strategy).executable(executable);
    let mut hashes = Vec::new();
    let mut seen = HashSet::new();
    let (mut added_chunks, mut added_bytes) = (0, 0);

    while let Some(chunk) = rx.recv().await {
        let chunk = chunk?;
        builder.push(&chunk);
        let hash = Hash::from_bytes(*chunk.hash.as_bytes());
        hashes.push(hash);
        if !seen.insert(hash) {
            continue;
        }
        // Protect before checking, so a GC run can't remove it in between.
        temp_tags.push(batch.temp_tag(HashAndFormat::raw(hash)).await?);
        if store.has(hash).await? {
            continue;
        }
        added_chunks += 1;
        added_bytes += chunk.len() as u64;
        let tt = batch.add_bytes(chunk.data).await?;
        if tt.hash() != hash {
            return Err(Error::Verification(format!(
                "store hashed chunk as {}, expected {hash}",
                tt.hash()
            )));
        }
        temp_tags.push(tt);
    }
    reader.await.map_err(io::Error::other)?;

    let meta = builder.finish();
    let meta_tt = batch.add_bytes(meta.encode()).await?;
    let seq: HashSeq = std::iter::once(meta_tt.hash()).chain(hashes).collect();
    let root_tt = batch
        .add_bytes_with_opts((seq.into_inner(), BlobFormat::HashSeq))
        .await?;
    let root = root_tt.hash();
    store.tags().set(tag, HashAndFormat::hash_seq(root)).await?;

    Ok(Imported {
        tag: tag.to_string(),
        root,
        meta,
        added_chunks,
        added_bytes,
    })
}

#[cfg(unix)]
fn is_executable(meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o111 != 0
}

#[cfg(not(unix))]
fn is_executable(_meta: &std::fs::Metadata) -> bool {
    false
}
