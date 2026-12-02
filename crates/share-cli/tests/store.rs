//! `add` / `list` / `export` through the real binary and an on-disk store.

use std::path::Path;
use std::process::{Command, Output};

fn iroh_share(data_dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_iroh-share"))
        .arg("--data-dir")
        .arg(data_dir)
        .args(args)
        .env_remove("RUST_LOG")
        .env_remove("IROH_SHARE_DATA_DIR")
        .output()
        .expect("failed to run iroh-share")
}

fn ok(out: Output) -> String {
    assert!(
        out.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn pseudo_random(seed: u64, len: usize) -> Vec<u8> {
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

#[test]
fn add_list_export_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let v1 = pseudo_random(1, 600 * 1024);
    let mut v2 = v1.clone();
    v2.splice(20_000..20_000, pseudo_random(2, 137));
    let src1 = dir.path().join("game.pak");
    std::fs::write(&src1, &v1).unwrap();

    let added = ok(iroh_share(
        &data_dir,
        &["add", src1.to_str().unwrap(), "--tag", "v1"],
    ));
    assert!(added.contains("as \"v1\""), "{added}");

    std::fs::write(&src1, &v2).unwrap();
    let added = ok(iroh_share(
        &data_dir,
        &["add", src1.to_str().unwrap(), "--tag", "v2"],
    ));
    let reused: u64 = added
        .split_whitespace()
        .collect::<Vec<_>>()
        .windows(2)
        .find(|w| w[1] == "reused")
        .map(|w| w[0].parse().unwrap())
        .expect("reused count in output");
    assert!(reused > 20, "{added}");

    let listing = ok(iroh_share(&data_dir, &["list"]));
    assert!(
        listing.contains("v1") && listing.contains("v2"),
        "{listing}"
    );

    let out_dir = dir.path().join("out");
    std::fs::create_dir(&out_dir).unwrap();
    ok(iroh_share(
        &data_dir,
        &["export", "v1", out_dir.to_str().unwrap()],
    ));
    assert_eq!(std::fs::read(out_dir.join("game.pak")).unwrap(), v1);

    let refused = iroh_share(&data_dir, &["export", "v2", out_dir.to_str().unwrap()]);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("--force"));

    ok(iroh_share(
        &data_dir,
        &["export", "v2", out_dir.to_str().unwrap(), "--force"],
    ));
    assert_eq!(std::fs::read(out_dir.join("game.pak")).unwrap(), v2);
}

#[test]
fn unknown_version_fails_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let out = iroh_share(dir.path(), &["export", "nope"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("no tag or hash matching"));
}

#[test]
fn empty_store_lists_nothing() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        ok(iroh_share(dir.path(), &["list"])).trim(),
        "no versions stored"
    );
}
