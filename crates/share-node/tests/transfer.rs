//! Nodes on loopback, no relay or address lookup.

use std::io::Cursor;
use std::path::Path;
use std::time::{Duration, Instant};

use iroh::endpoint::presets;
use iroh::{Endpoint, EndpointAddr, RelayMode, SecretKey, TransportAddr};
use iroh_blobs::BlobFormat;
use iroh_blobs::hashseq::HashSeq;
use iroh_blobs::ticket::BlobTicket;
use iroh_share_core::analyze::compare;
use iroh_share_core::chunk::{ChunkerConfig, Strategy, chunks};
use iroh_share_core::manifest::ManifestBuilder;
use iroh_share_node::channel::Channels;
use iroh_share_node::fetch::{FetchProgress, Fetched, Source, export, fetch, partial_tag};
use iroh_share_node::node::{Node, NodeOptions, load_or_create_secret_key};
use iroh_share_node::publish::import;
use iroh_share_node::store::{StoreOptions, list_versions, load_manifest, open_store_with};
use iroh_share_node::{Error, Hash, MemStore, Store};

const CDC_4K: Strategy = Strategy::Cdc(ChunkerConfig::with_avg(4096));

fn random_bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            (x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 56) as u8
        })
        .collect()
}

async fn loopback_endpoint() -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .bind()
        .await
        .unwrap()
}

/// A node serving its own store on loopback.
struct Peer {
    node: Node,
    store: Store,
}

impl Peer {
    async fn new(store: impl Into<Store>) -> Self {
        Self::with_options(store, NodeOptions::default()).await
    }

    async fn with_options(store: impl Into<Store>, opts: NodeOptions) -> Self {
        let store = store.into();
        let endpoint = loopback_endpoint().await;
        Self {
            node: Node::spawn_with(endpoint, &store, Channels::in_memory(), opts),
            store,
        }
    }

    async fn mem() -> Self {
        Self::new(MemStore::new()).await
    }

    /// The node's address once its loopback socket is known.
    async fn addr(&self) -> EndpointAddr {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let addr = self.node.endpoint().addr();
                if addr.ip_addrs().next().is_some() {
                    return addr;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("endpoint has no direct address")
    }

    async fn source(&self, root: Hash) -> Source {
        let ticket = BlobTicket::new(self.addr().await, root, BlobFormat::HashSeq);
        Source::from_ticket(&ticket).unwrap()
    }

    async fn publish(&self, dir: &Path, name: &str, data: &[u8]) -> Hash {
        let path = dir.join(name);
        std::fs::write(&path, data).unwrap();
        import(&self.store, &path, CDC_4K, name).await.unwrap().root
    }

    async fn fetch(&self, source: &Source) -> Result<Fetched, Error> {
        fetch(&self.store, self.node.endpoint(), source, None, &mut |_| {}).await
    }

    async fn exported(&self, dir: &Path, root: Hash) -> Vec<u8> {
        let out = dir.join(format!("{root}.out"));
        export(&self.store, root, &out).await.unwrap();
        std::fs::read(out).unwrap()
    }

    fn id(&self) -> iroh::EndpointId {
        self.node.endpoint().id()
    }

    async fn shutdown(self) {
        self.node.shutdown().await.unwrap();
    }
}

/// A provider holding the root, the manifest and only the chunks for which `keep` is true.
async fn partial_copy(from: &Store, root: Hash, keep: impl Fn(usize) -> bool) -> Peer {
    let peer = Peer::mem().await;
    let (seq, _) = load_manifest(from, root).await.unwrap();
    for (i, hash) in seq.iter().enumerate() {
        if i == 0 || keep(i - 1) {
            let bytes = from.get_bytes(hash).await.unwrap();
            peer.store.add_bytes(bytes).await.unwrap();
        }
    }
    peer.store
        .add_bytes_with_opts((seq.into_inner(), BlobFormat::HashSeq))
        .await
        .unwrap();
    peer
}

fn total_served(f: &Fetched) -> u64 {
    f.served.iter().map(|s| s.chunks).sum()
}

#[tokio::test]
async fn second_version_fetches_only_new_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let (provider, fetcher) = (Peer::mem().await, Peer::mem().await);
    let v1 = random_bytes(1, 512 * 1024);
    let mut v2 = v1.clone();
    v2.splice(10_000..10_000, random_bytes(2, 137));

    let r1 = provider.publish(dir.path(), "game.pak", &v1).await;
    let first = fetcher.fetch(&provider.source(r1).await).await.unwrap();
    assert_eq!(first.tag, "game.pak");
    assert_eq!(first.reused_chunks, 0);
    assert_eq!(first.fetched_bytes, v1.len() as u64);
    assert_eq!(first.served.len(), 1);
    assert_eq!(first.served[0].provider, provider.id());
    assert_eq!(first.served[0].chunks, first.fetched_chunks);
    assert_eq!(first.served[0].bytes, first.fetched_bytes);
    assert!(
        first.served[0]
            .paths
            .iter()
            .any(|p| matches!(p, iroh::TransportAddr::Ip(a) if a.ip().is_loopback())),
        "{:?}",
        first.served[0].paths
    );
    assert_eq!(fetcher.exported(dir.path(), r1).await, v1);

    let r2 = provider.publish(dir.path(), "game.pak", &v2).await;
    let mut progress = Vec::new();
    let source = provider.source(r2).await;
    let second = fetch(
        &fetcher.store,
        fetcher.node.endpoint(),
        &source,
        None,
        &mut |p| progress.push(p),
    )
    .await
    .unwrap();
    let predicted = compare(Cursor::new(&v1), Cursor::new(&v2), CDC_4K).unwrap();
    assert_eq!(second.fetched_bytes, predicted.bytes_needed);
    assert_eq!(second.fetched_chunks, predicted.missing_distinct_chunks);
    assert_eq!(total_served(&second), second.fetched_chunks);
    assert!(second.reused_chunks > 0);
    assert_eq!(
        progress[0],
        FetchProgress::Started {
            chunks: second.fetched_chunks,
            bytes: second.fetched_bytes
        }
    );
    assert_eq!(
        progress.last(),
        Some(&FetchProgress::Received(second.fetched_bytes))
    );
    assert_eq!(fetcher.exported(dir.path(), r2).await, v2);

    let tag = fetcher.store.tags().get("game.pak").await.unwrap();
    assert_eq!(tag.unwrap().hash, r2);
    provider.shutdown().await;
    fetcher.shutdown().await;
}

#[tokio::test]
async fn complete_version_needs_no_provider() {
    let dir = tempfile::tempdir().unwrap();
    let (provider, fetcher) = (Peer::mem().await, Peer::mem().await);
    let data = random_bytes(3, 64 * 1024);
    let root = provider.publish(dir.path(), "f", &data).await;
    let source = provider.source(root).await;
    fetcher.fetch(&source).await.unwrap();
    provider.shutdown().await;

    let again = fetcher.fetch(&source).await.unwrap();
    assert_eq!(again.fetched_chunks, 0);
    assert!(again.served.is_empty());
    assert_eq!(again.reused_bytes, data.len() as u64);
    fetcher.shutdown().await;
}

/// The plan's fan-out: a fetcher becomes a provider, and a third node pulls from both.
#[tokio::test]
async fn fetches_from_every_provider() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b, c) = (Peer::mem().await, Peer::mem().await, Peer::mem().await);
    let data = random_bytes(5, 1 << 20);
    let root = a.publish(dir.path(), "f", &data).await;
    b.fetch(&a.source(root).await).await.unwrap();

    let source = a.source(root).await.with_provider(b.addr().await);
    let fetched = c.fetch(&source).await.unwrap();
    let mut ids: Vec<_> = fetched.served.iter().map(|s| s.provider).collect();
    ids.sort();
    let mut want = vec![a.id(), b.id()];
    want.sort();
    assert_eq!(ids, want, "{:?}", fetched.served);
    assert!(fetched.served.iter().all(|s| s.chunks > 0));
    assert_eq!(total_served(&fetched), fetched.fetched_chunks);
    assert_eq!(fetched.fetched_bytes, data.len() as u64);
    assert_eq!(c.exported(dir.path(), root).await, data);
    for p in [a, b, c] {
        p.shutdown().await;
    }
}

#[tokio::test]
async fn missing_chunks_fail_over_to_another_provider() {
    let dir = tempfile::tempdir().unwrap();
    let full = Peer::mem().await;
    let data = random_bytes(6, 256 * 1024);
    let root = full.publish(dir.path(), "f", &data).await;
    let half = partial_copy(&full.store, root, |i| i % 2 == 0).await;
    let fetcher = Peer::mem().await;

    let source = half.source(root).await.with_provider(full.addr().await);
    let fetched = fetcher.fetch(&source).await.unwrap();
    let from_full = fetched.served.iter().find(|s| s.provider == full.id());
    assert!(from_full.unwrap().chunks >= fetched.fetched_chunks / 2);
    assert_eq!(total_served(&fetched), fetched.fetched_chunks);
    assert_eq!(fetcher.exported(dir.path(), root).await, data);
    for p in [full, half, fetcher] {
        p.shutdown().await;
    }
}

/// A provider that never answers. Keep the socket alive so the port is not reused.
fn dead_provider() -> (std::net::UdpSocket, EndpointAddr) {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = TransportAddr::Ip(socket.local_addr().unwrap());
    (
        socket,
        EndpointAddr::from_parts(SecretKey::generate().public(), [addr]),
    )
}

#[tokio::test]
async fn dead_provider_does_not_stall_fetch() {
    let dir = tempfile::tempdir().unwrap();
    let (provider, fetcher) = (Peer::mem().await, Peer::mem().await);
    let (_socket, dead) = dead_provider();
    let data = random_bytes(8, 1 << 20);
    let root = provider.publish(dir.path(), "f", &data).await;

    let source = provider.source(root).await.with_provider(dead.clone());
    let start = Instant::now();
    let fetched = fetcher.fetch(&source).await.unwrap();
    let elapsed = start.elapsed();
    assert!(elapsed < Duration::from_secs(8), "took {elapsed:?}");
    assert_eq!(fetched.served.len(), 1, "{:?}", fetched.served);
    assert_eq!(fetched.served[0].provider, provider.id());
    assert_eq!(total_served(&fetched), fetched.fetched_chunks);
    assert_eq!(fetcher.exported(dir.path(), root).await, data);
    for p in [provider, fetcher] {
        p.shutdown().await;
    }
}

#[tokio::test]
async fn allowlist_refuses_other_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let (allowed, other) = (Peer::mem().await, Peer::mem().await);
    let opts = NodeOptions {
        allow: Some([allowed.id()].into()),
    };
    let provider = Peer::with_options(MemStore::new(), opts).await;
    let data = random_bytes(9, 100 * 1024);
    let root = provider.publish(dir.path(), "f", &data).await;
    let source = provider.source(root).await;

    let err = other.fetch(&source).await.unwrap_err();
    assert!(matches!(err, Error::Download(_)), "{err}");
    assert!(provider.node.rejected_connections() >= 1);
    allowed.fetch(&source).await.unwrap();
    assert_eq!(allowed.exported(dir.path(), root).await, data);
    for p in [provider, allowed, other] {
        p.shutdown().await;
    }
}

/// Relies on the failed check finishing before the last chunk, after which checks are dropped.
#[tokio::test]
async fn failed_provider_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (provider, fetcher) = (Peer::mem().await, Peer::mem().await);
    // No addresses, so connecting fails at once.
    let nowhere = EndpointAddr::from(SecretKey::generate().public());
    let data = random_bytes(9, 1 << 20);
    let root = provider.publish(dir.path(), "f", &data).await;

    let source = provider.source(root).await.with_provider(nowhere.clone());
    let fetched = fetcher.fetch(&source).await.unwrap();
    assert_eq!(fetched.unreachable, vec![nowhere.id]);
    assert_eq!(total_served(&fetched), fetched.fetched_chunks);
    assert_eq!(fetcher.exported(dir.path(), root).await, data);
    for p in [provider, fetcher] {
        p.shutdown().await;
    }
}

#[tokio::test]
async fn no_reachable_provider_fails_without_trying_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let full = Peer::mem().await;
    let root = full
        .publish(dir.path(), "f", &random_bytes(10, 256 * 1024))
        .await;
    let fetcher = partial_copy(&full.store, root, |_| false).await;
    let nowhere = EndpointAddr::from(SecretKey::generate().public());

    let err = fetcher
        .fetch(&Source::new(root, vec![nowhere]))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Unreachable(1)), "{err}");
    for p in [full, fetcher] {
        p.shutdown().await;
    }
}

#[tokio::test]
async fn interrupted_fetch_resumes_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("fetcher");
    let full = Peer::mem().await;
    let data = random_bytes(7, 256 * 1024);
    let root = full.publish(dir.path(), "f", &data).await;
    let half = partial_copy(&full.store, root, |i| i % 2 == 0).await;

    // Garbage collection runs often, and must not take the partial download's chunks.
    let gc = || StoreOptions {
        gc_interval: Some(Duration::from_millis(50)),
    };
    let fetcher = Peer::new(open_store_with(&data_dir, gc()).await.unwrap()).await;
    let err = fetcher.fetch(&half.source(root).await).await.unwrap_err();
    let Error::Incomplete(missing) = err else {
        panic!("{err}");
    };
    assert!(missing > 0);
    let partial = fetcher.store.tags().get(partial_tag(root)).await.unwrap();
    assert!(partial.is_some(), "partial download is not tagged");
    assert!(list_versions(&fetcher.store).await.unwrap().is_empty());
    tokio::time::sleep(Duration::from_millis(300)).await;
    fetcher.store.shutdown().await.unwrap();
    fetcher.shutdown().await;

    let fetcher = Peer::new(open_store_with(&data_dir, gc()).await.unwrap()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let fetched = fetcher.fetch(&full.source(root).await).await.unwrap();
    assert_eq!(fetched.fetched_chunks, missing);
    assert_eq!(
        fetched.reused_chunks + fetched.fetched_chunks,
        fetched.meta.chunk_lens.len() as u64
    );
    assert_eq!(total_served(&fetched), missing);
    assert_eq!(fetcher.exported(dir.path(), root).await, data);
    let partial = fetcher.store.tags().get(partial_tag(root)).await.unwrap();
    assert!(partial.is_none(), "partial tag left behind");
    fetcher.store.shutdown().await.unwrap();
    for p in [full, half, fetcher] {
        p.shutdown().await;
    }
}

#[tokio::test]
async fn unsupported_manifest_fails_before_chunks() {
    let (provider, fetcher) = (Peer::mem().await, Peer::mem().await);
    let data = random_bytes(4, 20_000);
    let strategy = Strategy::Fixed { size: 10_000 };
    let mut builder = ManifestBuilder::new("f", strategy);
    let mut hashes = Vec::new();
    for c in chunks(Cursor::new(&data), strategy).unwrap() {
        let c = c.unwrap();
        builder.push(&c);
        hashes.push(provider.store.add_bytes(c.data).await.unwrap().hash);
    }
    let mut meta = builder.finish().encode();
    meta[0] = 99; // format_version is the leading varint
    let meta = provider.store.add_bytes(meta).await.unwrap().hash;
    let seq: HashSeq = std::iter::once(meta)
        .chain(hashes.iter().copied())
        .collect();
    let root = provider
        .store
        .add_bytes_with_opts((seq.into_inner(), BlobFormat::HashSeq))
        .await
        .unwrap()
        .hash;

    let err = fetcher
        .fetch(&provider.source(root).await)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Manifest(_)), "{err}");
    for hash in hashes {
        assert!(!fetcher.store.has(hash).await.unwrap());
    }
    provider.shutdown().await;
    fetcher.shutdown().await;
}

#[tokio::test]
async fn raw_ticket_is_rejected() {
    let provider = Peer::mem().await;
    let hash = Hash::new(b"x");
    let raw = BlobTicket::new(provider.addr().await, hash, BlobFormat::Raw);
    assert!(matches!(
        Source::from_ticket(&raw),
        Err(Error::NotAVersion(h)) if h == hash
    ));
    provider.shutdown().await;
}

#[test]
fn secret_key_is_created_once() {
    let dir = tempfile::tempdir().unwrap();
    let a = load_or_create_secret_key(dir.path()).unwrap();
    let b = load_or_create_secret_key(dir.path()).unwrap();
    assert_eq!(a.public(), b.public());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.path().join("secret.key"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o077, 0, "key readable by others: {mode:o}");
    }

    std::fs::write(dir.path().join("secret.key"), b"short").unwrap();
    assert!(matches!(
        load_or_create_secret_key(dir.path()),
        Err(Error::InvalidKey(_))
    ));
}
