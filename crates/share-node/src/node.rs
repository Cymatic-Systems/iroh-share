use std::io::{ErrorKind, Write};
use std::path::Path;
use std::time::Duration;

use iroh::endpoint::{Connection, presets};
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, SecretKey};
use iroh_blobs::ticket::BlobTicket;
use iroh_blobs::{BlobFormat, BlobsProtocol};
use iroh_gossip::Gossip;

use crate::channel::{CHANNEL_ALPN, Channels, PullProtocol};
use crate::{Error, Hash, Result, Store};

const KEY_FILE: &str = "secret.key";

/// Loads the node key from `<data_dir>/secret.key`, creating it on first use. A stable key
/// means a stable node ID, so tickets stay valid across restarts.
pub fn load_or_create_secret_key(data_dir: &Path) -> Result<SecretKey> {
    let path = data_dir.join(KEY_FILE);
    match std::fs::read(&path) {
        Ok(bytes) => return parse_key(&path, &bytes),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    std::fs::create_dir_all(data_dir)?;
    let key = SecretKey::generate();
    // tempfile creates files as 0600, which is what a private key wants.
    let mut tmp = tempfile::Builder::new()
        .prefix(".secret-")
        .tempfile_in(data_dir)?;
    tmp.write_all(&key.to_bytes())?;
    tmp.as_file().sync_all()?;
    match tmp.persist_noclobber(&path) {
        Ok(_) => Ok(key),
        // Another process created it first.
        Err(e) if e.error.kind() == ErrorKind::AlreadyExists => {
            parse_key(&path, &std::fs::read(&path)?)
        }
        Err(e) => Err(e.error.into()),
    }
}

fn parse_key(path: &Path, bytes: &[u8]) -> Result<SecretKey> {
    let bytes: &[u8; 32] = bytes
        .try_into()
        .map_err(|_| Error::InvalidKey(path.to_path_buf()))?;
    Ok(SecretKey::from_bytes(bytes))
}

/// An endpoint with n0's relays and address lookup, so peers can be dialed by node ID.
#[inline(never)]
pub fn bind_endpoint(secret_key: SecretKey) -> crate::BoxFuture<'static, Result<Endpoint>> {
    Box::pin(bind_endpoint_impl(secret_key))
}

async fn bind_endpoint_impl(secret_key: SecretKey) -> Result<Endpoint> {
    Ok(Endpoint::builder(presets::N0)
        .secret_key(secret_key)
        .bind()
        .await?)
}

/// Serves every blob in `store` over the iroh-blobs protocol, takes part in channel gossip,
/// and answers pulls for the announcements in `channels`.
#[derive(Debug, Clone)]
pub struct Node {
    router: Router,
    store: Store,
    gossip: Gossip,
    channels: Channels,
}

impl Node {
    pub fn spawn(endpoint: Endpoint, store: &Store, channels: Channels) -> Self {
        let gossip = Gossip::builder().spawn(endpoint.clone());
        let router = Router::builder(endpoint)
            .accept(iroh_blobs::ALPN, Provider(BlobsProtocol::new(store, None)))
            .accept(iroh_gossip::ALPN, gossip.clone())
            .accept(CHANNEL_ALPN, PullProtocol(channels.clone()))
            .spawn();
        Self {
            router,
            store: store.clone(),
            gossip,
            channels,
        }
    }

    pub fn gossip(&self) -> &Gossip {
        &self.gossip
    }

    pub fn channels(&self) -> &Channels {
        &self.channels
    }

    pub fn endpoint(&self) -> &Endpoint {
        self.router.endpoint()
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Waits for a relay connection, without which tickets only carry direct addresses.
    #[inline(never)]
    pub fn wait_online<'a>(&'a self, timeout: Duration) -> crate::BoxFuture<'a, bool> {
        Box::pin(self.wait_online_impl(timeout))
    }

    async fn wait_online_impl(&self, timeout: Duration) -> bool {
        tokio::time::timeout(timeout, self.endpoint().online())
            .await
            .is_ok()
    }

    pub fn ticket(&self, root: Hash) -> BlobTicket {
        BlobTicket::new(self.endpoint().addr(), root, BlobFormat::HashSeq)
    }

    /// Stops accepting connections and closes the endpoint. The store stays open.
    #[inline(never)]
    pub fn shutdown<'a>(&'a self) -> crate::BoxFuture<'a, Result<()>> {
        Box::pin(self.shutdown_impl())
    }

    async fn shutdown_impl(&self) -> Result<()> {
        self.router
            .shutdown()
            .await
            .map_err(std::io::Error::other)?;
        Ok(())
    }
}

/// `BlobsProtocol` shuts the store down with the router; whoever opened the store does that here.
#[derive(Debug, Clone)]
struct Provider(BlobsProtocol);

impl ProtocolHandler for Provider {
    async fn accept(&self, conn: Connection) -> std::result::Result<(), AcceptError> {
        self.0.accept(conn).await
    }
}
