//! Storage and networking for iroh-share.

pub mod channel;
pub mod fetch;
pub mod node;
#[cfg(feature = "object-store")]
pub mod object;
pub mod publish;
pub mod store;

pub use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey, TransportAddr};
pub use iroh_blobs::api::Store;
pub use iroh_blobs::store::fs::FsStore;
pub use iroh_blobs::store::mem::MemStore;
pub use iroh_blobs::ticket::BlobTicket;
pub use iroh_blobs::{BlobFormat, Hash};
use iroh_share_core::chunk::ConfigError;
use iroh_share_core::manifest::ManifestError;

pub const BLOBS_ALPN: &[u8] = iroh_blobs::ALPN;

/// What this crate's public async functions return. Release builds compile async and generic
/// code in every crate that uses it, so without the box each dependent crate would compile
/// these functions, and the iroh internals they await, all over again.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("blob store: {0}")]
    Store(#[from] iroh_blobs::api::Error),
    #[error("opening blob store at {path}: {message}")]
    Open { path: String, message: String },
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Chunker(#[from] ConfigError),
    #[error("no tag or hash matching {0:?}")]
    NotFound(String),
    #[error("{0} is not an iroh-share version")]
    NotAVersion(Hash),
    #[error("chunk {index} ({hash}) is not in the local store")]
    MissingChunk { index: usize, hash: Hash },
    #[error("verification failed: {0}")]
    Verification(String),
    #[error("node key at {} is malformed: expected 32 bytes", .0.display())]
    InvalidKey(std::path::PathBuf),
    #[error("binding endpoint: {0}")]
    Bind(#[from] iroh::endpoint::BindError),
    #[error("download: {0}")]
    Download(String),
    #[error("{0} chunks could not be downloaded from any provider; fetch again to resume")]
    Incomplete(u64),
    #[error("none of the {0} providers could be reached; fetch again to resume")]
    Unreachable(usize),
    #[error("channel: {0}")]
    Channel(String),
    #[error(transparent)]
    ChannelMessage(#[from] iroh_share_core::channel::ChannelError),
    #[cfg(feature = "object-store")]
    #[error("object store: {0}")]
    ObjectStore(#[from] object_store::Error),
    #[error("{0}")]
    ObjectSource(String),
    #[error("{0}: no such object")]
    ObjectNotFound(String),
}

impl From<irpc::Error> for Error {
    fn from(e: irpc::Error) -> Self {
        Error::Store(e.into())
    }
}

impl From<iroh_blobs::api::RequestError> for Error {
    fn from(e: iroh_blobs::api::RequestError) -> Self {
        Error::Store(e.into())
    }
}

impl From<iroh_blobs::api::ExportBaoError> for Error {
    fn from(e: iroh_blobs::api::ExportBaoError) -> Self {
        Error::Store(e.into())
    }
}
