//! Versions from object stores. A distributor watches one object, in S3 or a local file reached
//! through the same interface, and downloads each new revision so it can be imported and
//! announced like a published file.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use futures_util::StreamExt;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::local::LocalFileSystem;
use object_store::{Certificate, ClientOptions, GetOptions, ObjectMeta, ObjectStoreScheme};
use tokio::io::AsyncWriteExt;
use url::Url;

pub use object_store::path::Path as ObjectPath;
pub use object_store::{self, ObjectStore};

use crate::{Error, Result};

/// One object to distribute.
#[derive(Clone)]
pub struct ObjectSource {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    url: String,
    name: String,
}

impl fmt::Debug for ObjectSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectSource")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

/// Which revision of an object was downloaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revision {
    pub e_tag: Option<String>,
    pub version: Option<String>,
    pub size: u64,
    pub last_modified: SystemTime,
}

impl Revision {
    fn from_meta(meta: &ObjectMeta) -> Self {
        Self {
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
            size: meta.size,
            last_modified: meta.last_modified.into(),
        }
    }

    /// Two revisions are the same object contents if their ETags (and versions) match, or, for
    /// stores without ETags, their sizes and modification times.
    fn same_as(&self, other: &Revision) -> bool {
        match (&self.e_tag, &other.e_tag) {
            (Some(a), Some(b)) => a == b && self.version == other.version,
            _ => self.size == other.size && self.last_modified == other.last_modified,
        }
    }
}

/// A downloaded revision, staged in a temporary file that is deleted when this is dropped.
#[derive(Debug)]
pub struct Fetched {
    pub file: tempfile::NamedTempFile,
    pub revision: Revision,
}

/// The store `url` is in, and the object's path within it: `s3://bucket/key` (credentials, region
/// and so on from the standard `AWS_*` environment variables, overridden by `options`, e.g.
/// `endpoint`, `region`, `allow_http`) or `file:///absolute/path`. Does not contact the store.
pub fn open_store(
    url: &str,
    options: &BTreeMap<String, String>,
) -> Result<(Arc<dyn ObjectStore>, ObjectPath)> {
    let parsed = Url::parse(url).map_err(|e| {
        Error::ObjectSource(format!(
            "{url:?} is not a URL ({e}); use s3://bucket/key or file:///path"
        ))
    })?;
    let (scheme, path) = ObjectStoreScheme::parse(&parsed)
        .map_err(|e| Error::ObjectSource(format!("{url}: {e}")))?;
    let store: Arc<dyn ObjectStore> = match scheme {
        ObjectStoreScheme::AmazonS3 => {
            // reqwest's rustls has no crypto provider of its own here; iroh passes ring to
            // its own TLS configs explicitly, so install ring as the process default.
            let _ = rustls::crypto::ring::default_provider().install_default();
            // Settings: bundled roots first, since `with_client_options` replaces every client
            // setting, then the AWS_* environment, as `from_env` would, then `options`.
            let mut builder = AmazonS3Builder::new().with_client_options(client_options()?);
            for (key, value) in std::env::vars_os() {
                if let (Some(key), Some(value)) = (key.to_str(), value.to_str())
                    && key.starts_with("AWS_")
                    && let Ok(key) = key.to_ascii_lowercase().parse::<AmazonS3ConfigKey>()
                {
                    builder = builder.with_config(key, value);
                }
            }
            for (key, value) in options {
                let key: AmazonS3ConfigKey = key
                    .parse()
                    .map_err(|_| Error::ObjectSource(format!("unknown S3 option {key:?}")))?;
                builder = builder.with_config(key, value);
            }
            Arc::new(builder.with_url(url).build()?)
        }
        ObjectStoreScheme::Local => {
            if let Some(key) = options.keys().next() {
                return Err(Error::ObjectSource(format!(
                    "option {key:?} does not apply to file:// URLs"
                )));
            }
            Arc::new(LocalFileSystem::new())
        }
        other => {
            return Err(Error::ObjectSource(format!(
                "{url}: {other:?} is not supported; use s3:// or file://"
            )));
        }
    };
    Ok((store, path))
}

/// HTTP client settings: Mozilla's root certificates in addition to the system's. The release
/// binary is static and may run where the system has none, such as a slim container, and the
/// client refuses to start without any roots, even for `http://` endpoints.
fn client_options() -> Result<ClientOptions> {
    let mut opts = ClientOptions::new();
    for cert in webpki_root_certs::TLS_SERVER_ROOT_CERTS {
        opts = opts.with_root_certificate(Certificate::from_der(cert)?);
    }
    Ok(opts)
}

impl ObjectSource {
    /// Opens the object at `url`; see [`open_store`].
    pub fn open(url: &str, options: &BTreeMap<String, String>) -> Result<Self> {
        let (store, path) = open_store(url, options)?;
        Self::new(store, path, url)
    }

    /// An object in a store set up by the caller.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        url: impl Into<String>,
    ) -> Result<Self> {
        let url = url.into();
        let name = path
            .filename()
            .filter(|n| !n.is_empty())
            .ok_or_else(|| Error::ObjectSource(format!("{url} names no object")))?
            .to_string();
        Ok(Self {
            store,
            path,
            url,
            name,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    /// The object's file name: the last segment of its key.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Downloads the object into a temporary file in `staging`, unless it is still `last`.
    /// A missing object is [`Error::ObjectNotFound`].
    #[inline(never)]
    pub fn fetch_if_changed<'a>(
        &'a self,
        last: Option<&'a Revision>,
        staging: &'a Path,
    ) -> crate::BoxFuture<'a, Result<Option<Fetched>>> {
        Box::pin(self.fetch_if_changed_impl(last, staging))
    }

    async fn fetch_if_changed_impl(
        &self,
        last: Option<&Revision>,
        staging: &Path,
    ) -> Result<Option<Fetched>> {
        let opts = GetOptions {
            if_none_match: last.and_then(|r| r.e_tag.clone()),
            ..Default::default()
        };
        let result = match self.store.get_opts(&self.path, opts).await {
            Ok(result) => result,
            Err(object_store::Error::NotModified { .. }) => return Ok(None),
            Err(object_store::Error::NotFound { .. }) => {
                return Err(Error::ObjectNotFound(self.url.clone()));
            }
            Err(e) => return Err(e.into()),
        };
        let revision = Revision::from_meta(&result.meta);
        if last.is_some_and(|l| l.same_as(&revision)) {
            return Ok(None);
        }

        tokio::fs::create_dir_all(staging).await?;
        let file = tempfile::Builder::new()
            .prefix(".object-")
            .tempfile_in(staging)?;
        let mut out = tokio::fs::File::from_std(file.as_file().try_clone()?);
        let mut stream = result.into_stream();
        let mut written = 0u64;
        while let Some(bytes) = stream.next().await {
            let bytes = bytes?;
            out.write_all(&bytes).await?;
            written += bytes.len() as u64;
        }
        out.flush().await?;
        if written != revision.size {
            return Err(Error::Verification(format!(
                "{}: downloaded {written} bytes, expected {}",
                self.url, revision.size
            )));
        }
        Ok(Some(Fetched { file, revision }))
    }
}
