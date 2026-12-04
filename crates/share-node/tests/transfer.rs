//! Two nodes on loopback, no relay or address lookup.

use std::time::Duration;

use iroh::endpoint::presets;
use iroh::{Endpoint, RelayMode};
use iroh_blobs::BlobFormat;
use iroh_blobs::hashseq::HashSeq;
use iroh_blobs::ticket::BlobTicket;
use iroh_share_core::analyze::compare;
use iroh_share_core::chunk::{ChunkerConfig, Strategy, chunks};
use iroh_share_core::manifest::ManifestBuilder;
use iroh_share_node::fetch::{Fetched, export, fetch};
use iroh_share_node::node::{Node, load_or_create_secret_key};
use iroh_share_node::publish::import;
use iroh_share_node::store::load_manifest;
use iroh_share_node::{Error, Hash, MemStore};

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

/// A node's ticket once its loopback address is known.
async fn ticket(node: &Node, root: Hash) -> BlobTicket {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ticket = node.ticket(root);
            if ticket.addr().ip_addrs().next().is_some() {
                return ticket;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("endpoint has no direct address")
}

struct Peers {
    provider: Node,
    provider_store: MemStore,
    fetcher: Endpoint,
    fetcher_store: MemStore,
    dir: tempfile::TempDir,
}

impl Peers {
    async fn new() -> Self {
        let provider_store = MemStore::new();
        let provider = Node::spawn(loopback_endpoint().await, &provider_store);
        Self {
            provider,
            provider_store,
            fetcher: loopback_endpoint().await,
            fetcher_store: MemStore::new(),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    async fn publish(&self, name: &str, data: &[u8]) -> BlobTicket {
        let path = self.dir.path().join(name);
        std::fs::write(&path, data).unwrap();
        let root = import(&self.provider_store, &path, CDC_4K, name)
            .await
            .unwrap()
            .root;
        ticket(&self.provider, root).await
    }

    async fn fetch(&self, ticket: &BlobTicket) -> Result<Fetched, Error> {
        fetch(&self.fetcher_store, &self.fetcher, ticket, None).await
    }

    async fn exported(&self, root: Hash) -> Vec<u8> {
        let out = self.dir.path().join(format!("{root}.out"));
        export(&self.fetcher_store, root, &out).await.unwrap();
        std::fs::read(out).unwrap()
    }

    async fn shutdown(self) {
        self.provider.shutdown().await.unwrap();
        self.fetcher.close().await;
    }
}

/// Root and manifest blob sizes, which a first fetch also receives.
async fn overhead(store: &MemStore, root: Hash) -> u64 {
    let (seq, _) = load_manifest(store, root).await.unwrap();
    let meta = store.get_bytes(seq.get(0).unwrap()).await.unwrap();
    (seq.into_inner().len() + meta.len()) as u64
}

#[tokio::test]
async fn second_version_fetches_only_new_chunks() {
    let peers = Peers::new().await;
    let v1 = random_bytes(1, 512 * 1024);
    let mut v2 = v1.clone();
    v2.splice(10_000..10_000, random_bytes(2, 137));

    let t1 = peers.publish("game.pak", &v1).await;
    let first = peers.fetch(&t1).await.unwrap();
    assert_eq!(first.tag, "game.pak");
    assert_eq!(first.reused_chunks, 0);
    assert_eq!(first.fetched_bytes, v1.len() as u64);
    assert_eq!(
        first.received_bytes,
        first.fetched_bytes + overhead(&peers.fetcher_store, first.root).await
    );
    assert_eq!(peers.exported(first.root).await, v1);

    let t2 = peers.publish("game.pak", &v2).await;
    let second = peers.fetch(&t2).await.unwrap();
    let predicted = compare(&v1[..], &v2[..], CDC_4K).unwrap();
    assert_eq!(second.fetched_bytes, predicted.bytes_needed);
    assert!(second.reused_chunks > 0);
    assert!(second.fetched_bytes < v2.len() as u64 / 10);
    assert_eq!(
        second.received_bytes,
        second.fetched_bytes + overhead(&peers.fetcher_store, second.root).await
    );
    assert_eq!(peers.exported(second.root).await, v2);

    let tag = peers.fetcher_store.tags().get("game.pak").await.unwrap();
    assert_eq!(tag.unwrap().hash, second.root);
    peers.shutdown().await;
}

#[tokio::test]
async fn complete_version_needs_no_provider() {
    let peers = Peers::new().await;
    let data = random_bytes(3, 64 * 1024);
    let ticket = peers.publish("f", &data).await;
    peers.fetch(&ticket).await.unwrap();
    peers.provider.shutdown().await.unwrap();

    let again = peers.fetch(&ticket).await.unwrap();
    assert_eq!(again.received_bytes, 0);
    assert_eq!(again.fetched_chunks, 0);
    assert_eq!(again.reused_bytes, data.len() as u64);
    peers.shutdown().await;
}

#[tokio::test]
async fn unsupported_manifest_fails_before_chunks() {
    let peers = Peers::new().await;
    let data = random_bytes(4, 20_000);
    let strategy = Strategy::Fixed { size: 10_000 };
    let mut builder = ManifestBuilder::new("f", strategy);
    let mut hashes = Vec::new();
    for c in chunks(&data[..], strategy).unwrap() {
        let c = c.unwrap();
        builder.push(&c);
        hashes.push(peers.provider_store.add_bytes(c.data).await.unwrap().hash);
    }
    let mut meta = builder.finish().encode();
    meta[0] = 99; // format_version is the leading varint
    let meta = peers.provider_store.add_bytes(meta).await.unwrap().hash;
    let seq: HashSeq = std::iter::once(meta)
        .chain(hashes.iter().copied())
        .collect();
    let root = peers
        .provider_store
        .add_bytes_with_opts((seq.into_inner(), BlobFormat::HashSeq))
        .await
        .unwrap()
        .hash;

    let err = peers
        .fetch(&ticket(&peers.provider, root).await)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Manifest(_)), "{err}");
    for hash in hashes {
        assert!(!peers.fetcher_store.has(hash).await.unwrap());
    }
    peers.shutdown().await;
}

#[tokio::test]
async fn raw_ticket_is_rejected() {
    let peers = Peers::new().await;
    let hash = peers
        .provider_store
        .add_bytes(b"x".to_vec())
        .await
        .unwrap()
        .hash;
    let raw = BlobTicket::new(peers.provider.endpoint().addr(), hash, BlobFormat::Raw);
    assert!(matches!(
        peers.fetch(&raw).await,
        Err(Error::NotAVersion(h)) if h == hash
    ));
    peers.shutdown().await;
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
