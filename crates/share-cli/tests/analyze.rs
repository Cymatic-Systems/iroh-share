//! End-to-end tests of `iroh-share analyze` through the real binary.

use std::path::Path;
use std::process::{Command, Output};

fn iroh_share(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_iroh-share"))
        .args(args)
        .env_remove("RUST_LOG")
        .output()
        .expect("failed to run iroh-share")
}

/// Deterministic pseudo-random bytes (xorshift64*). Incompressible, like the spike's input.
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

fn write_pair(dir: &Path) -> (String, String) {
    let v1 = pseudo_random(11, 1 << 20);
    let mut v2 = v1.clone();
    v2.splice(5000..5000, pseudo_random(12, 137));
    let (a, b) = (dir.join("v1.bin"), dir.join("v2.bin"));
    std::fs::write(&a, &v1).unwrap();
    std::fs::write(&b, &v2).unwrap();
    (a.display().to_string(), b.display().to_string())
}

#[test]
fn json_report_shows_cdc_beating_fixed() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = write_pair(dir.path());

    let out = iroh_share(&["analyze", &a, &b, "--json"]);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let results = report["results"].as_array().unwrap();
    let pct = |label: &str| {
        results
            .iter()
            .find(|r| r["label"] == label)
            .unwrap_or_else(|| panic!("no row {label}"))["needed_pct"]
            .as_f64()
            .unwrap()
    };
    assert_eq!(pct("fixed 16KiB"), 100.0);
    assert!(pct("cdc avg 16KiB") < 10.0);
    assert!(pct("cdc avg 4KiB") < 5.0);
    assert_eq!(results[0]["new"]["bytes"], (1 << 20) + 137);
}

#[test]
fn table_output_lists_requested_strategies() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = write_pair(dir.path());

    let out = iroh_share(&["analyze", &a, &b, "--cdc", "8k", "--fixed", "64k"]);
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("fixed 64KiB"), "{stdout}");
    assert!(stdout.contains("cdc avg 8KiB"), "{stdout}");
    assert!(!stdout.contains("cdc avg 16KiB"), "{stdout}");
}

#[test]
fn missing_file_fails_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("nope").display().to_string();
    let out = iroh_share(&["analyze", &missing, &missing]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("opening"), "{stderr}");
}

#[test]
fn directory_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().display().to_string();
    let out = iroh_share(&["analyze", &d, &d]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("not a regular file"));
}
