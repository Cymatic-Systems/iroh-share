//! The real binary in three containers, each on its own Docker network, so the peers can only
//! reach each other through n0's relays or hole punching, like machines on different LANs.
//!
//! Needs Docker and internet access: `cargo test -p share-cli --test containers -- --ignored`

use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::pseudo_random;
use iroh_share_core::analyze::compare;
use iroh_share_core::chunk::{ChunkerConfig, KIB, Strategy};
use iroh_share_node::SecretKey;
use testcontainers::core::{AccessMode, CmdWaitFor, ExecCommand, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ContainerRequest, GenericImage, ImageExt};

mod common;

const SERVING: &str = "serving; press Ctrl-C to stop";
const EXEC_TIMEOUT: Duration = Duration::from_secs(120);

type Container = ContainerAsync<GenericImage>;

/// Common setup: our binary mounted in, a private network, a data dir, and the host user so
/// everything written to the bind mounts stays removable by the test.
fn peer(
    image: GenericImage,
    root: &Path,
    role: &str,
    run_id: &str,
) -> ContainerRequest<GenericImage> {
    let meta = std::fs::metadata(root).unwrap();
    let data = root.join(format!("{role}-data"));
    std::fs::create_dir(&data).unwrap();
    image
        .with_network(format!("iroh-share-{role}-{run_id}"))
        .with_user(format!("{}:{}", meta.uid(), meta.gid()))
        .with_env_var("IROH_SHARE_DATA_DIR", "/data")
        .with_mount(
            Mount::bind_mount(
                env!("CARGO_BIN_EXE_iroh-share"),
                "/usr/local/bin/iroh-share",
            )
            .with_access_mode(AccessMode::ReadOnly),
        )
        .with_mount(Mount::bind_mount(path_str(&data), "/data"))
}

fn image() -> GenericImage {
    GenericImage::new("debian", "bookworm-slim")
}

fn path_str(p: &Path) -> String {
    p.to_str().expect("utf-8 temp path").to_string()
}

struct Run {
    code: Option<i64>,
    stdout: String,
    stderr: String,
}

impl Run {
    fn ok(self, context: &str) -> String {
        assert_eq!(
            self.code,
            Some(0),
            "{context}\nstdout:\n{}\nstderr:\n{}",
            self.stdout,
            self.stderr
        );
        self.stdout
    }
}

async fn iroh_share(container: &Container, args: &[&str]) -> Run {
    let cmd = ExecCommand::new(std::iter::once("iroh-share").chain(args.iter().copied()))
        .with_cmd_ready_condition(CmdWaitFor::exit());
    let mut result = tokio::time::timeout(EXEC_TIMEOUT, container.exec(cmd))
        .await
        .unwrap_or_else(|_| panic!("iroh-share {args:?} timed out"))
        .unwrap();
    Run {
        code: result.exit_code().await.unwrap(),
        stdout: String::from_utf8_lossy(&result.stdout_to_vec().await.unwrap()).into_owned(),
        stderr: String::from_utf8_lossy(&result.stderr_to_vec().await.unwrap()).into_owned(),
    }
}

async fn logs(container: &Container) -> String {
    let stdout = container.stdout_to_vec().await.unwrap_or_default();
    let stderr = container.stderr_to_vec().await.unwrap_or_default();
    format!(
        "provider stdout:\n{}\nprovider stderr:\n{}",
        String::from_utf8_lossy(&stdout),
        String::from_utf8_lossy(&stderr)
    )
}

/// `serve` prints `<tag> (<file>)  <ticket>` per version.
fn ticket_for<'a>(serve_stdout: &'a str, tag: &str) -> &'a str {
    serve_stdout
        .lines()
        .find(|l| l.starts_with(&format!("{tag} (")))
        .and_then(|l| l.split_whitespace().last())
        .unwrap_or_else(|| panic!("no ticket for {tag} in:\n{serve_stdout}"))
}

/// `(fetched, reused)` from fetch's `chunks  N total: X fetched (..), Y reused (..)` line.
fn chunk_counts(fetch_stdout: &str) -> (u64, u64) {
    let words: Vec<&str> = fetch_stdout
        .lines()
        .find(|l| l.starts_with("chunks"))
        .unwrap_or_else(|| panic!("no chunks line in:\n{fetch_stdout}"))
        .split_whitespace()
        .collect();
    let before = |label: &str| -> u64 {
        let i = words.iter().position(|w| *w == label).unwrap();
        words[i - 1].parse().unwrap()
    };
    (before("fetched"), before("reused"))
}

/// `(provider, chunks)` from fetch's `from    <id>  N chunks (..)` lines.
fn served_by(fetch_stdout: &str) -> Vec<(String, u64)> {
    fetch_stdout
        .lines()
        .filter_map(|l| l.strip_prefix("from"))
        .map(|l| {
            let words: Vec<&str> = l.split_whitespace().collect();
            (words[0].to_string(), words[1].parse().unwrap())
        })
        .collect()
}

fn node_id(data_dir: &Path) -> String {
    let key: [u8; 32] = std::fs::read(data_dir.join("secret.key"))
        .unwrap()
        .try_into()
        .unwrap();
    SecretKey::from_bytes(&key).public().to_string()
}

#[tokio::test]
#[ignore = "needs Docker and internet access (n0 relays)"]
async fn fetch_between_containers_on_separate_networks() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let run_id = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );

    let v1 = pseudo_random(1, 4 << 20);
    let mut v2 = v1.clone();
    v2.drain(3_000_000..3_050_000);
    v2.splice(1_500_000..1_500_000, pseudo_random(2, 5000));
    for (tag, data) in [("v1", &v1), ("v2", &v2)] {
        std::fs::create_dir_all(root.join("in").join(tag)).unwrap();
        std::fs::write(root.join("in").join(tag).join("game.pak"), data).unwrap();
        std::fs::create_dir_all(root.join("out").join(tag)).unwrap();
    }

    let provider = peer(
        image().with_wait_for(WaitFor::message_on_stderr(SERVING)),
        root,
        "provider",
        &run_id,
    )
    .with_mount(
        Mount::bind_mount(path_str(&root.join("in")), "/in").with_access_mode(AccessMode::ReadOnly),
    )
    .with_cmd([
        "sh",
        "-c",
        "iroh-share add /in/v1/game.pak --tag v1 \
         && iroh-share add /in/v2/game.pak --tag v2 \
         && exec iroh-share serve",
    ])
    .with_startup_timeout(Duration::from_secs(90))
    .start()
    .await
    .unwrap();

    let fetcher = peer(image(), root, "fetcher", &run_id)
        .with_mount(Mount::bind_mount(path_str(&root.join("out")), "/out"))
        .with_cmd(["sleep", "infinity"])
        .start()
        .await
        .unwrap();

    let served = String::from_utf8(provider.stdout_to_vec().await.unwrap()).unwrap();
    let (t1, t2) = (ticket_for(&served, "v1"), ticket_for(&served, "v2"));

    let out = iroh_share(&fetcher, &["fetch", t1, "/out/v1/"])
        .await
        .ok(&logs(&provider).await);
    assert_eq!(chunk_counts(&out).1, 0, "{out}");
    assert!(std::fs::read(root.join("out/v1/game.pak")).unwrap() == v1);

    let out = iroh_share(&fetcher, &["fetch", t2, "/out/v2/"])
        .await
        .ok(&logs(&provider).await);
    let predicted = compare(
        &v1[..],
        &v2[..],
        Strategy::Cdc(ChunkerConfig::with_avg(16 * KIB)),
    )
    .unwrap()
    .missing_distinct_chunks;
    let (fetched, reused) = chunk_counts(&out);
    assert_eq!(fetched, predicted, "{out}");
    assert!(reused > 0, "{out}");
    assert!(std::fs::read(root.join("out/v2/game.pak")).unwrap() == v2);

    // The fetcher now serves too; a third node pulls from both, finding it by node ID alone.
    let serving = ExecCommand::new(["iroh-share", "serve"])
        .with_cmd_ready_condition(CmdWaitFor::message_on_stderr(SERVING));
    let _serving = tokio::time::timeout(EXEC_TIMEOUT, fetcher.exec(serving))
        .await
        .expect("fetcher serve timed out")
        .unwrap();
    let fetcher_id = node_id(&root.join("fetcher-data"));
    let joiner = peer(image(), root, "joiner", &run_id)
        .with_mount(Mount::bind_mount(path_str(&root.join("out")), "/out"))
        .with_cmd(["sleep", "infinity"])
        .start()
        .await
        .unwrap();
    std::fs::create_dir(root.join("out/v3")).unwrap();
    let out = iroh_share(&joiner, &["fetch", t2, "/out/v3/", "--from", &fetcher_id])
        .await
        .ok(&logs(&provider).await);
    let served = served_by(&out);
    assert_eq!(served.len(), 2, "{out}");
    assert!(served.iter().any(|(id, _)| *id == fetcher_id), "{out}");
    assert_eq!(
        chunk_counts(&out).0,
        served.iter().map(|(_, n)| n).sum::<u64>(),
        "{out}"
    );
    assert!(std::fs::read(root.join("out/v3/game.pak")).unwrap() == v2);

    // A complete local version needs no provider.
    provider.stop().await.unwrap();
    fetcher.stop().await.unwrap();
    let out = iroh_share(&joiner, &["fetch", t2, "/out/v3/", "--force"])
        .await
        .ok("re-fetch with the providers stopped");
    assert_eq!(chunk_counts(&out).0, 0, "{out}");
}
