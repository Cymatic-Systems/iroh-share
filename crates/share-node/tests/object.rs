//! Downloading objects for the distributor, from local files and an in-memory store.

use std::collections::BTreeMap;
use std::sync::Arc;

use iroh_share_core::chunk::{ChunkerConfig, Strategy};
use iroh_share_node::object::object_store::memory::InMemory;
use iroh_share_node::object::object_store::{ObjectStoreExt, PutPayload};
use iroh_share_node::object::{ObjectPath, ObjectSource};
use iroh_share_node::publish::{ImportOptions, import, import_with};
use iroh_share_node::{Error, MemStore};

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

fn no_options() -> BTreeMap<String, String> {
    BTreeMap::new()
}

#[tokio::test]
async fn file_url_imports_like_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let staging = dir.path().join("staging");
    let data = random_bytes(1, 200 * 1024);
    let path = dir.path().join("app.jar");
    std::fs::write(&path, &data).unwrap();

    let url = format!("file://{}", path.display());
    let source = ObjectSource::open(&url, &no_options()).unwrap();
    assert_eq!(source.name(), "app.jar");

    let fetched = source
        .fetch_if_changed(None, &staging)
        .await
        .unwrap()
        .expect("first fetch downloads");
    assert_eq!(fetched.revision.size, data.len() as u64);
    assert_eq!(std::fs::read(fetched.file.path()).unwrap(), data);

    let store = MemStore::new();
    let opts = ImportOptions {
        name: Some(source.name().to_string()),
        executable: Some(false),
    };
    let from_object = import_with(&store, fetched.file.path(), CDC_4K, "obj", opts)
        .await
        .unwrap();
    let from_file = import(&store, &path, CDC_4K, "file").await.unwrap();
    assert_eq!(from_object.root, from_file.root);
    assert_eq!(from_object.meta.name, "app.jar");

    // The staged download goes away with `Fetched`.
    let staged = fetched.file.path().to_path_buf();
    drop(fetched);
    assert!(!staged.exists());
}

#[tokio::test]
async fn unchanged_objects_are_not_downloaded_again() {
    let dir = tempfile::tempdir().unwrap();
    let staging = dir.path().join("staging");
    let path = dir.path().join("app.bin");
    std::fs::write(&path, random_bytes(2, 10_000)).unwrap();
    let source = ObjectSource::open(&format!("file://{}", path.display()), &no_options()).unwrap();

    let first = source
        .fetch_if_changed(None, &staging)
        .await
        .unwrap()
        .unwrap();
    let again = source
        .fetch_if_changed(Some(&first.revision), &staging)
        .await
        .unwrap();
    assert!(again.is_none(), "unchanged object was downloaded again");

    // Replace it the way a build would: write elsewhere, then rename over it.
    let v2 = random_bytes(3, 12_000);
    let tmp = dir.path().join("app.bin.tmp");
    std::fs::write(&tmp, &v2).unwrap();
    std::fs::rename(&tmp, &path).unwrap();
    let second = source
        .fetch_if_changed(Some(&first.revision), &staging)
        .await
        .unwrap()
        .expect("changed object is downloaded");
    assert_ne!(second.revision, first.revision);
    assert_eq!(std::fs::read(second.file.path()).unwrap(), v2);
}

#[tokio::test]
async fn in_memory_store() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(InMemory::new());
    let key = ObjectPath::from("builds/svc-a/app.jar");
    let source =
        ObjectSource::new(store.clone(), key.clone(), "memory:///builds/svc-a/app.jar").unwrap();
    assert_eq!(source.name(), "app.jar");

    let err = source.fetch_if_changed(None, dir.path()).await.unwrap_err();
    assert!(matches!(err, Error::ObjectNotFound(_)), "{err}");

    store
        .put(&key, PutPayload::from(b"v1".to_vec()))
        .await
        .unwrap();
    let v1 = source
        .fetch_if_changed(None, dir.path())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(std::fs::read(v1.file.path()).unwrap(), b"v1");
    assert!(
        source
            .fetch_if_changed(Some(&v1.revision), dir.path())
            .await
            .unwrap()
            .is_none()
    );

    store
        .put(&key, PutPayload::from(b"v2".to_vec()))
        .await
        .unwrap();
    let v2 = source
        .fetch_if_changed(Some(&v1.revision), dir.path())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(std::fs::read(v2.file.path()).unwrap(), b"v2");
}

#[test]
fn bad_urls_and_options_are_rejected() {
    let region: BTreeMap<String, String> = [("region".into(), "eu-west-1".into())].into();
    let typo: BTreeMap<String, String> = [("regoin".into(), "eu-west-1".into())].into();

    // Opening does not contact the store.
    let s3 = ObjectSource::open("s3://builds/svc-a/app.jar", &region).unwrap();
    assert_eq!(s3.name(), "app.jar");

    let cases = [
        ("/build/app.jar", &no_options(), "not a URL"),
        ("s3://builds/svc-a/app.jar", &typo, "unknown S3 option"),
        ("file:///build/app.jar", &region, "does not apply"),
        ("s3://builds/", &no_options(), "names no object"),
        ("gs://builds/app.jar", &no_options(), "not supported"),
    ];
    for (url, options, want) in cases {
        let err = ObjectSource::open(url, options).unwrap_err().to_string();
        assert!(err.contains(want), "{url}: {err}");
    }
}
