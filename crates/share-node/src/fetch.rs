use std::path::{Component, Path, PathBuf};

use iroh_share_core::manifest::ManifestMeta;
use tokio::io::AsyncWriteExt;

use crate::store::load_manifest;
use crate::{Error, Hash, Result, Store};

/// Reassembles a version into `out`. The file only appears once its length and whole-file
/// hash match the manifest; on failure nothing is left behind.
pub async fn export(store: &Store, root: Hash, out: &Path) -> Result<ManifestMeta> {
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
