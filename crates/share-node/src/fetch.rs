use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use iroh::address_lookup::MemoryLookup;
use iroh::endpoint::TransportAddrUsage;
use iroh::{Endpoint, EndpointAddr, EndpointId, TransportAddr};
use iroh_blobs::api::downloader::{
    ContentDiscovery, DownloadProgress, DownloadProgressItem, DownloadRequest, Downloader,
    Shuffled, SplitStrategy,
};
use iroh_blobs::hashseq::HashSeq;
use iroh_blobs::protocol::{ChunkRanges, GetRequest};
use iroh_blobs::ticket::BlobTicket;
use iroh_blobs::util::connection_pool;
use iroh_blobs::{BlobFormat, HashAndFormat};
use iroh_share_core::manifest::ManifestMeta;
use n0_future::{BufferedStreamExt, FuturesUnordered, StreamExt};
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;

use crate::store::load_manifest;
use crate::{Error, Hash, Result, Store};

/// Connecting through a relay can take a few seconds; the pool's default is 1s.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const PARALLEL_CHUNKS: usize = 32;

/// A version and the nodes that may provide it.
#[derive(Debug, Clone)]
pub struct Source {
    root: Hash,
    providers: Vec<EndpointAddr>,
}

impl Source {
    pub fn from_ticket(ticket: &BlobTicket) -> Result<Self> {
        if ticket.format() != BlobFormat::HashSeq {
            return Err(Error::NotAVersion(ticket.hash()));
        }
        Ok(Self {
            root: ticket.hash(),
            providers: vec![ticket.addr().clone()],
        })
    }

    pub fn new(root: Hash, providers: Vec<EndpointAddr>) -> Self {
        Self { root, providers }
    }

    /// Adds a provider. Without addresses it is found through the endpoint's address lookup.
    pub fn with_provider(mut self, addr: impl Into<EndpointAddr>) -> Self {
        self.providers.push(addr.into());
        self
    }

    pub fn root(&self) -> Hash {
        self.root
    }

    fn provider_ids(&self) -> Vec<EndpointId> {
        let mut seen = HashSet::new();
        self.providers
            .iter()
            .map(|a| a.id)
            .filter(|id| seen.insert(*id))
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchProgress {
    /// The manifest is in; this many distinct chunks and bytes are missing.
    Started { chunks: u64, bytes: u64 },
    /// Bytes of missing chunks received so far.
    Received(u64),
}

#[derive(Debug, Clone)]
pub struct Fetched {
    pub tag: String,
    pub root: Hash,
    pub meta: ManifestMeta,
    /// Distinct chunks that were already in the local store.
    pub reused_chunks: u64,
    pub reused_bytes: u64,
    /// Distinct chunks that had to come from providers.
    pub fetched_chunks: u64,
    pub fetched_bytes: u64,
    /// Which providers supplied the fetched chunks.
    pub served: Vec<Served>,
    /// Providers that failed the connection check and were asked for nothing.
    pub unreachable: Vec<EndpointId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Served {
    pub provider: EndpointId,
    pub chunks: u64,
    pub bytes: u64,
    /// The relay or direct addresses in use when the download finished.
    pub paths: Vec<TransportAddr>,
}

/// Downloads the version described by `source` into `store`, requesting only the chunks it
/// lacks, spread across the providers, and points `tag` (default: the manifest's file name)
/// at it. Chunks received before a failure stay in the store, kept from garbage collection by
/// a [`partial_tag`] until the version is complete, so fetching again resumes.
#[inline(never)]
pub fn fetch<'a>(
    store: &'a Store,
    endpoint: &'a Endpoint,
    source: &'a Source,
    tag: Option<&'a str>,
    on_progress: &'a mut (dyn FnMut(FetchProgress) + Send),
) -> crate::BoxFuture<'a, Result<Fetched>> {
    Box::pin(fetch_impl(store, endpoint, source, tag, on_progress))
}

async fn fetch_impl(
    store: &Store,
    endpoint: &Endpoint,
    source: &Source,
    tag: Option<&str>,
    on_progress: &mut (dyn FnMut(FetchProgress) + Send),
) -> Result<Fetched> {
    let root = source.root;
    let content = HashAndFormat::hash_seq(root);
    let partial = partial_tag(root);
    store.tags().set(&partial, content).await?;

    endpoint
        .address_lookup()
        .map_err(std::io::Error::other)?
        .add(MemoryLookup::from_endpoint_info(source.providers.clone()));
    let mut pool = connection_pool::Options::default();
    pool.connect_timeout = CONNECT_TIMEOUT;
    let downloader = Downloader::builder(store, endpoint)
        .pool_options(pool)
        .build();
    let providers = source.provider_ids();

    // Root and manifest first, so an unsupported or malformed version fails before any chunks
    // are downloaded and the reuse figures reflect the store as it was.
    let head = GetRequest::builder()
        .root(ChunkRanges::all())
        .child(0, ChunkRanges::all())
        .build(root);
    // Already-local data is never requested, so a complete version needs no provider.
    downloader
        .download(head, providers.clone())
        .await
        .map_err(|e| Error::Download(e.to_string()))?;
    let (seq, meta) = load_manifest(store, root).await?;

    let mut fetched = Fetched {
        tag: tag.unwrap_or(&meta.name).to_string(),
        root,
        meta,
        reused_chunks: 0,
        reused_bytes: 0,
        fetched_chunks: 0,
        fetched_bytes: 0,
        served: Vec::new(),
        unreachable: Vec::new(),
    };
    let missing = count_reuse(store, &seq, &mut fetched).await?;
    on_progress(FetchProgress::Started {
        chunks: fetched.fetched_chunks,
        bytes: fetched.fetched_bytes,
    });
    if !missing.is_empty() {
        (fetched.served, fetched.unreachable) =
            download_chunks(endpoint, &downloader, &missing, &providers, on_progress).await?;
        for s in &mut fetched.served {
            s.paths = active_paths(endpoint, s.provider).await;
        }
        let mut still_missing = 0;
        for hash in missing.keys() {
            if !store.has(*hash).await? {
                still_missing += 1;
            }
        }
        if still_missing > 0 {
            return Err(Error::Incomplete(still_missing));
        }
    }
    store.tags().set(&fetched.tag, content).await?;
    store.tags().delete(&partial).await?;
    Ok(fetched)
}

/// The tag that keeps the chunks of an unfinished download of `root`.
pub fn partial_tag(root: Hash) -> String {
    format!("{}partial/{root}", crate::store::INTERNAL_TAG_PREFIX)
}

/// Fetches `missing` (hash to length) from the reachable providers and tallies who served what.
/// Providers are checked first because the pool does not remember failed connects, so a dead
/// one would cost a connect timeout per chunk.
async fn download_chunks(
    endpoint: &Endpoint,
    downloader: &Downloader,
    missing: &HashMap<Hash, u32>,
    providers: &[EndpointId],
    on_progress: &mut (dyn FnMut(FetchProgress) + Send),
) -> Result<(Vec<Served>, Vec<EndpointId>)> {
    let mut checks: FuturesUnordered<_> = providers
        .iter()
        .map(|&id| check_provider(endpoint, id))
        .collect();
    let mut unreachable = Vec::new();
    let first = loop {
        match checks.next().await {
            Some((id, true)) => break id,
            Some((id, false)) => unreachable.push(id),
            None => return Err(Error::Unreachable(providers.len())),
        }
    };
    let mut checks_done = checks.is_empty();
    let (checked, rx) = watch::channel(Checked {
        ids: vec![first],
        done: checks_done,
    });

    // Owned items: a closure over borrowed ones makes the future fail `Send` (rust#102211).
    let missing: Vec<(Hash, u32)> = missing.iter().map(|(&h, &l)| (h, l)).collect();
    let mut results = n0_future::stream::iter(missing)
        .map(|(hash, len)| {
            let request = DownloadRequest::new(hash, Reachable(rx.clone()), SplitStrategy::None);
            let download = downloader.download_with_opts(request);
            async move { (len, download_chunk(download, hash).await) }
        })
        .buffered_unordered(PARALLEL_CHUNKS);
    let mut served = BTreeMap::<EndpointId, Served>::new();
    let mut received = 0;
    loop {
        tokio::select! {
            result = results.next() => {
                let Some((len, provider)) = result else { break };
                let Some(provider) = provider? else { continue };
                let s = served.entry(provider).or_insert(Served {
                    provider,
                    chunks: 0,
                    bytes: 0,
                    paths: Vec::new(),
                });
                s.chunks += 1;
                s.bytes += u64::from(len);
                received += u64::from(len);
                on_progress(FetchProgress::Received(received));
            }
            check = checks.next(), if !checks_done => match check {
                Some((id, true)) => checked.send_modify(|c| c.ids.push(id)),
                Some((id, false)) => unreachable.push(id),
                None => {
                    checks_done = true;
                    checked.send_modify(|c| c.done = true);
                }
            },
        }
    }
    Ok((served.into_values().collect(), unreachable))
}

/// Providers that passed their check, in order. `ids` only grows.
#[derive(Debug, Clone)]
struct Checked {
    ids: Vec<EndpointId>,
    done: bool,
}

/// The providers that have passed so far, shuffled, then each one that passes later.
#[derive(Debug)]
struct Reachable(watch::Receiver<Checked>);

impl ContentDiscovery for Reachable {
    fn find_providers(&self, content: HashAndFormat) -> n0_future::stream::Boxed<EndpointId> {
        let mut rx = self.0.clone();
        let now = rx.borrow_and_update().ids.clone();
        let later = n0_future::stream::unfold((rx, now.len()), |(mut rx, offered)| async move {
            loop {
                let (next, done) = {
                    let checked = rx.borrow_and_update();
                    (checked.ids.get(offered).copied(), checked.done)
                };
                if let Some(id) = next {
                    return Some((id, (rx, offered + 1)));
                }
                if done {
                    return None;
                }
                rx.changed().await.ok()?;
            }
        });
        Shuffled::new(now)
            .find_providers(content)
            .chain(later)
            .boxed()
    }
}

/// Whether `id` accepts a blobs connection within the connect timeout.
async fn check_provider(endpoint: &Endpoint, id: EndpointId) -> (EndpointId, bool) {
    let ok =
        match tokio::time::timeout(CONNECT_TIMEOUT, endpoint.connect(id, iroh_blobs::ALPN)).await {
            Ok(Ok(conn)) => {
                conn.close(0u32.into(), b"checked");
                true
            }
            Ok(Err(e)) => {
                tracing::warn!(%id, "skipping provider: {e}");
                false
            }
            Err(_) => {
                tracing::warn!(%id, "skipping provider: no connection within {CONNECT_TIMEOUT:?}");
                false
            }
        };
    (id, ok)
}

async fn active_paths(endpoint: &Endpoint, id: EndpointId) -> Vec<TransportAddr> {
    let Some(info) = endpoint.remote_info(id).await else {
        return Vec::new();
    };
    info.into_addrs()
        .filter(|a| matches!(a.usage(), TransportAddrUsage::Active))
        .map(Into::into)
        .collect()
}

/// The provider that supplied the chunk, if one did.
async fn download_chunk(download: DownloadProgress, hash: Hash) -> Result<Option<EndpointId>> {
    let mut events = download.stream().await?;
    let mut provider = None;
    let mut complete = false;
    while let Some(event) = events.next().await {
        match event {
            DownloadProgressItem::TryProvider { id, .. } => provider = Some(id),
            DownloadProgressItem::PartComplete { .. } => complete = true,
            DownloadProgressItem::Error(e) => {
                tracing::debug!("chunk {hash}: {e}");
            }
            _ => {}
        }
    }
    Ok(provider.filter(|_| complete))
}

/// Tallies reused and missing distinct chunks, returning the missing ones with their lengths.
async fn count_reuse(
    store: &Store,
    seq: &HashSeq,
    fetched: &mut Fetched,
) -> Result<HashMap<Hash, u32>> {
    let mut seen = HashSet::new();
    let mut missing = HashMap::new();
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
            missing.insert(hash, len);
        }
    }
    Ok(missing)
}

/// Reassembles a version into `out`. The file only appears once its length and whole-file
/// hash match the manifest; on failure nothing is left behind.
#[inline(never)]
pub fn export<'a>(
    store: &'a Store,
    root: Hash,
    out: &'a Path,
) -> crate::BoxFuture<'a, Result<ManifestMeta>> {
    Box::pin(export_impl(store, root, out))
}

async fn export_impl(store: &Store, root: Hash, out: &Path) -> Result<ManifestMeta> {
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
