//! Import/export against a local store, no networking.

use std::io::Cursor;
use std::path::{Path, PathBuf};

use iroh_blobs::hashseq::HashSeq;
use iroh_blobs::{BlobFormat, HashAndFormat};
use iroh_share_core::chunk::{ChunkerConfig, Strategy};
use iroh_share_core::manifest::ManifestBuilder;
use iroh_share_node::channel::{prune_versions, version_tag};
use iroh_share_node::fetch::{export, target_path};
use iroh_share_node::publish::import;
use iroh_share_node::store::{
    StoreOptions, list_versions, load_manifest, open_store, open_store_with, resolve,
};
use iroh_share_node::{Error, Hash, MemStore};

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

fn write(dir: &Path, name: &str, data: &[u8]) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, data).unwrap();
    path
}

const CDC_4K: Strategy = Strategy::Cdc(ChunkerConfig::with_avg(4096));

#[tokio::test]
async fn import_export_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let data = random_bytes(1, 300 * 1024);
    let src = write(dir.path(), "game.pak", &data);

    let imported = import(&store, &src, CDC_4K, "game").await.unwrap();
    assert_eq!(imported.meta.name, "game.pak");
    assert_eq!(imported.meta.total_len, data.len() as u64);
    assert_eq!(imported.added_bytes, data.len() as u64);
    assert_eq!(imported.reused_chunks(), 0);

    let out = dir.path().join("out.pak");
    export(&store, imported.root, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), data);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&out).unwrap().permissions().mode();
        assert_ne!(mode & 0o044, 0, "export should not be owner-only: {mode:o}");
    }
}

/// A JAR-like archive whose entries are stamped with `day`; entry `changed` gets new content.
fn jar(day: u8, changed: usize) -> Vec<u8> {
    use std::io::Write;
    use zip::write::SimpleFileOptions;
    let stamp = zip::DateTime::from_date_and_time(2026, 1, day, 12, 0, 0).unwrap();
    let options = SimpleFileOptions::default().last_modified_time(stamp);
    let mut w = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for i in 0..100 {
        let seed = if i == changed { 1000 } else { i as u64 };
        let text: Vec<u8> = random_bytes(seed, 3000)
            .iter()
            .map(|b| b"abcdef \n"[*b as usize % 8])
            .collect();
        w.start_file(format!("com/example/C{i}.class"), options)
            .unwrap();
        w.write_all(&text).unwrap();
    }
    w.finish().unwrap().into_inner()
}

#[tokio::test]
async fn zip_chunking_reuses_entries_across_rebuilds() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let zip_4k = Strategy::Zip(ChunkerConfig::with_avg(4096));
    let (v1, v2) = (jar(1, usize::MAX), jar(2, 7));
    import(&store, &write(dir.path(), "a.jar", &v1), zip_4k, "v1")
        .await
        .unwrap();
    let second = import(&store, &write(dir.path(), "b.jar", &v2), zip_4k, "v2")
        .await
        .unwrap();
    assert_eq!(second.meta.strategy, zip_4k);
    assert!(
        second.added_bytes * 10 < v2.len() as u64,
        "added {} of {} bytes",
        second.added_bytes,
        v2.len()
    );

    let out = dir.path().join("out.jar");
    export(&store, second.root, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), v2);
}

#[tokio::test]
async fn prune_keeps_the_newest_versions() {
    let store = MemStore::new();
    let root = store
        .add_bytes_with_opts((vec![0u8; 32], BlobFormat::HashSeq))
        .await
        .unwrap()
        .hash;
    let content = HashAndFormat::hash_seq(root);
    // `c@1@2` belongs to channel `c@1`, and `c@x` isn't a version tag.
    for tag in ["c", "c@1", "c@2", "c@10", "c@3", "c@1@2", "c@x"] {
        store.tags().set(tag, content).await.unwrap();
    }
    assert_eq!(prune_versions(&store, "c", 2).await.unwrap(), [1, 2]);
    assert!(prune_versions(&store, "c", 2).await.unwrap().is_empty());
    let mut left = Vec::new();
    let mut tags = store.tags().list().await.unwrap();
    while let Some(t) = n0_future::StreamExt::next(&mut tags).await {
        left.push(String::from_utf8(t.unwrap().name.0.to_vec()).unwrap());
    }
    left.retain(|t| t.starts_with('c'));
    left.sort();
    assert_eq!(left, ["c", "c@10", "c@1@2", "c@3", "c@x"]);
}

#[tokio::test]
async fn gc_reclaims_only_chunks_of_pruned_versions() {
    let dir = tempfile::tempdir().unwrap();
    let opts = StoreOptions {
        gc_interval: Some(std::time::Duration::from_millis(50)),
    };
    let store = open_store_with(&dir.path().join("data"), opts)
        .await
        .unwrap();
    let v1 = random_bytes(11, 200 * 1024);
    let mut v2 = v1.clone();
    v2.splice(50_000..50_000, random_bytes(12, 10_000));
    let r1 = import(
        &store,
        &write(dir.path(), "v1", &v1),
        CDC_4K,
        &version_tag("c", 1),
    )
    .await
    .unwrap()
    .root;
    let r2 = import(
        &store,
        &write(dir.path(), "v2", &v2),
        CDC_4K,
        &version_tag("c", 2),
    )
    .await
    .unwrap()
    .root;
    let (seq1, _) = load_manifest(&store, r1).await.unwrap();
    let (seq2, _) = load_manifest(&store, r2).await.unwrap();
    let kept: std::collections::HashSet<Hash> = seq2.iter().collect();
    let only_v1: Vec<Hash> = seq1.iter().filter(|h| !kept.contains(h)).collect();
    assert!(!only_v1.is_empty());

    assert_eq!(prune_versions(&store, "c", 1).await.unwrap(), [1]);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let mut gone = true;
        for h in &only_v1 {
            gone &= !store.has(*h).await.unwrap();
        }
        if gone {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "v1's chunks were never collected"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let out = dir.path().join("out");
    export(&store, r2, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), v2);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn chunk_hashes_are_blob_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let data = random_bytes(2, 100 * 1024);
    let src = write(dir.path(), "f", &data);
    let root = import(&store, &src, CDC_4K, "f").await.unwrap().root;

    let (seq, meta) = load_manifest(&store, root).await.unwrap();
    let mut offset = 0usize;
    for (hash, &len) in seq.iter().skip(1).zip(&meta.chunk_lens) {
        let slice = &data[offset..offset + len as usize];
        assert_eq!(hash, Hash::new(slice));
        offset += len as usize;
    }
    assert_eq!(offset, data.len());
}

#[tokio::test]
async fn second_version_reuses_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let v1 = random_bytes(3, 512 * 1024);
    let mut v2 = v1.clone();
    v2.splice(10_000..10_000, random_bytes(4, 137));

    let a = import(&store, &write(dir.path(), "v1", &v1), CDC_4K, "v1")
        .await
        .unwrap();
    let b = import(&store, &write(dir.path(), "v2", &v2), CDC_4K, "v2")
        .await
        .unwrap();
    assert!(b.added_chunks <= 3, "added {} chunks", b.added_chunks);
    assert!(b.added_bytes < v2.len() as u64 / 10);
    assert_ne!(a.root, b.root);

    let out = dir.path().join("v2.out");
    export(&store, b.root, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), v2);
}

#[tokio::test]
async fn reimport_adds_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let src = write(dir.path(), "f", &random_bytes(5, 64 * 1024));
    let first = import(&store, &src, CDC_4K, "a").await.unwrap();
    let again = import(&store, &src, CDC_4K, "b").await.unwrap();
    assert_eq!(again.added_chunks, 0);
    assert_eq!(again.root, first.root);
}

#[tokio::test]
async fn edge_case_files() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let block = random_bytes(6, 1000);
    let cases: [(&str, Vec<u8>, Strategy); 3] = [
        ("empty", vec![], CDC_4K),
        ("tiny", b"hi".to_vec(), CDC_4K),
        ("repeats", block.repeat(5), Strategy::Fixed { size: 1000 }),
    ];
    for (name, data, strategy) in cases {
        let imported = import(&store, &write(dir.path(), name, &data), strategy, name)
            .await
            .unwrap();
        let out = dir.path().join(format!("{name}.out"));
        export(&store, imported.root, &out).await.unwrap();
        assert_eq!(std::fs::read(&out).unwrap(), data, "{name}");
        if name == "repeats" {
            assert_eq!(imported.added_chunks, 1);
            assert_eq!(imported.reused_chunks(), 4);
        }
    }
}

async fn add_version(store: &MemStore, meta_bytes: Vec<u8>, chunks: &[Hash]) -> Hash {
    let meta = store.add_bytes(meta_bytes).await.unwrap().hash;
    let seq: HashSeq = std::iter::once(meta)
        .chain(chunks.iter().copied())
        .collect();
    store
        .add_bytes_with_opts((seq.into_inner(), BlobFormat::HashSeq))
        .await
        .unwrap()
        .hash
}

#[tokio::test]
async fn export_rejects_wrong_file_hash() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let chunk = store.add_bytes(b"real data".to_vec()).await.unwrap().hash;

    let mut builder = ManifestBuilder::new("f", Strategy::Fixed { size: 9 });
    let fake =
        iroh_share_core::chunk::chunks(Cursor::new(b"fake data"), Strategy::Fixed { size: 9 })
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
    builder.push(&fake);
    let root = add_version(&store, builder.finish().encode(), &[chunk]).await;

    let out = dir.path().join("out");
    let err = export(&store, root, &out).await.unwrap_err();
    assert!(matches!(err, Error::Verification(_)), "{err}");
    assert!(!out.exists());
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "temp file left behind"
    );
}

#[tokio::test]
async fn export_reports_missing_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let data = b"0123456789".to_vec();
    let mut builder = ManifestBuilder::new("f", Strategy::Fixed { size: 10 });
    for c in
        iroh_share_core::chunk::chunks(Cursor::new(&data), Strategy::Fixed { size: 10 }).unwrap()
    {
        builder.push(&c.unwrap());
    }
    let absent = Hash::new(&data);
    let root = add_version(&store, builder.finish().encode(), &[absent]).await;

    let err = export(&store, root, &dir.path().join("out"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::MissingChunk { index: 0, hash } if hash == absent),
        "{err}"
    );
}

#[tokio::test]
async fn non_versions_are_rejected() {
    let store = MemStore::new();
    let raw = store
        .add_bytes(b"not a hashseq!".to_vec())
        .await
        .unwrap()
        .hash;
    assert!(load_manifest(&store, raw).await.is_err());

    store
        .tags()
        .set("raw", HashAndFormat::raw(raw))
        .await
        .unwrap();
    assert!(matches!(
        resolve(&store, "raw").await,
        Err(Error::NotAVersion(_))
    ));
    assert!(matches!(
        resolve(&store, "no-such-tag").await,
        Err(Error::NotFound(_))
    ));
}

#[tokio::test]
async fn resolve_and_list() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let src = write(dir.path(), "game.pak", &random_bytes(7, 10_000));
    let root = import(&store, &src, CDC_4K, "release").await.unwrap().root;

    assert_eq!(resolve(&store, "release").await.unwrap(), root);
    assert_eq!(resolve(&store, &root.to_string()).await.unwrap(), root);

    let versions = list_versions(&store).await.unwrap();
    assert_eq!(versions.len(), 1);
    assert_eq!(versions[0].tag, "release");
    assert_eq!(versions[0].root, root);
    assert_eq!(versions[0].meta.name, "game.pak");
}

#[tokio::test]
async fn target_path_rules() {
    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    let src = write(dir.path(), "game.pak", b"x");
    let meta = import(&store, &src, CDC_4K, "t").await.unwrap().meta;

    assert_eq!(
        target_path(Some(dir.path()), &meta).unwrap(),
        dir.path().join("game.pak")
    );
    let explicit = dir.path().join("renamed.pak");
    assert_eq!(target_path(Some(&explicit), &meta).unwrap(), explicit);
    assert_eq!(
        target_path(None, &meta).unwrap(),
        Path::new(".").join("game.pak")
    );
}

#[tokio::test]
async fn fs_store_persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let data = random_bytes(8, 200 * 1024);
    let src = write(dir.path(), "game.pak", &data);

    let store = open_store(&data_dir).await.unwrap();
    let root = import(&store, &src, CDC_4K, "release").await.unwrap().root;
    store.shutdown().await.unwrap();
    drop(store);

    let store = open_store(&data_dir).await.unwrap();
    assert_eq!(resolve(&store, "release").await.unwrap(), root);
    let out = dir.path().join("out.pak");
    export(&store, root, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), data);
    store.shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn executable_bit_roundtrips() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let store = MemStore::new();
    for (name, mode, executable) in [("game", 0o755, true), ("data.pak", 0o644, false)] {
        let src = write(dir.path(), name, &random_bytes(9, 5000));
        std::fs::set_permissions(&src, std::fs::Permissions::from_mode(mode)).unwrap();

        let imported = import(&store, &src, CDC_4K, name).await.unwrap();
        assert_eq!(imported.meta.executable, executable, "{name}");

        let out = dir.path().join(format!("{name}.out"));
        export(&store, imported.root, &out).await.unwrap();
        let out_mode = std::fs::metadata(&out).unwrap().permissions().mode();
        assert_eq!(out_mode & 0o100 != 0, executable, "{name}: {out_mode:o}");
    }
}
