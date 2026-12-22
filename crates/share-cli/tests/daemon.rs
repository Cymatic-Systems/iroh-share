//! Two `daemon` processes on this machine, configured only through config.toml: one publishes a
//! file, the other follows it. Relays are off, so this needs no internet access.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use common::pseudo_random;

mod common;

const CHANNEL: &str = "test/artifact";
const TIMEOUT: Duration = Duration::from_secs(60);

fn command(data_dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_iroh-share"));
    cmd.arg("--data-dir")
        .arg(data_dir)
        .env_remove("RUST_LOG")
        .env_remove("IROH_SHARE_DATA_DIR")
        .env_remove("IROH_SHARE_CONFIG")
        .env_remove("IROH_SHARE_LOG_FORMAT");
    cmd
}

fn run(data_dir: &Path, args: &[&str]) -> String {
    let out = command(data_dir).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// A running daemon. Killed on drop if the test fails before stopping it.
struct Daemon {
    name: &'static str,
    child: Child,
    stdout: mpsc::Receiver<String>,
    stderr: Option<thread::JoinHandle<String>>,
}

impl Daemon {
    fn start(name: &'static str, data_dir: &Path) -> Self {
        let mut child = command(data_dir)
            .args(["--log-format", "json", "daemon"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let (tx, stdout) = mpsc::channel();
        let out = child.stdout.take().unwrap();
        thread::spawn(move || {
            for line in BufReader::new(out).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });
        let mut err = child.stderr.take().unwrap();
        let stderr = thread::spawn(move || {
            let mut s = String::new();
            let _ = err.read_to_string(&mut s);
            s
        });
        Self {
            name,
            child,
            stdout,
            stderr: Some(stderr),
        }
    }

    fn line_starting(&self, prefix: &str) -> String {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.stdout.recv_timeout(left) {
                Ok(line) if line.starts_with(prefix) => return line,
                Ok(_) => {}
                Err(e) => panic!("{}: no {prefix:?} line on stdout: {e}", self.name),
            }
        }
    }

    /// Sends SIGTERM and returns stderr after asserting a clean exit.
    fn stop(mut self) -> String {
        let pid = self.child.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success()
        );
        let deadline = Instant::now() + Duration::from_secs(20);
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "{} ignored SIGTERM", self.name);
            thread::sleep(Duration::from_millis(50));
        };
        let stderr = self.stderr.take().unwrap().join().unwrap();
        assert!(
            status.success(),
            "{} exited with {status}:\n{stderr}",
            self.name
        );
        stderr
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(100));
    }
}

/// Replaces `path` atomically, the way the docs ask publishers to.
fn replace(path: &Path, data: &[u8]) {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, data).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

fn json_logs(name: &str, stderr: &str) -> Vec<serde_json::Value> {
    stderr
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            serde_json::from_str(l).unwrap_or_else(|e| panic!("{name}: non-JSON log {l:?}: {e}"))
        })
        .collect()
}

fn has_message(logs: &[serde_json::Value], message: &str) -> bool {
    logs.iter().any(|l| l["message"] == message)
}

fn version_tags(data_dir: &Path) -> Vec<String> {
    run(data_dir, &["list"])
        .lines()
        .skip(1)
        .filter_map(|l| l.split_whitespace().next())
        .filter(|tag| tag.starts_with(&format!("{CHANNEL}@")))
        .map(str::to_string)
        .collect()
}

#[test]
fn daemons_publish_and_follow_from_config() {
    let dir = tempfile::tempdir().unwrap();
    let (pub_dir, sub_dir) = (dir.path().join("pub"), dir.path().join("sub"));
    let out_dir = dir.path().join("out");
    let hook_log = dir.path().join("hook.log");
    let source: PathBuf = dir.path().join("artifact.bin");
    let v1 = pseudo_random(1, 400 * 1024);
    let mut v2 = v1.clone();
    v2.splice(100_000..100_000, pseudo_random(2, 333));
    replace(&source, &v1);

    let sub_id = run(&sub_dir, &["info"])
        .lines()
        .find_map(|l| l.strip_prefix("node id:").map(|s| s.trim().to_string()))
        .expect("info prints the node id");

    std::fs::create_dir_all(&pub_dir).unwrap();
    std::fs::write(
        pub_dir.join("config.toml"),
        format!(
            r#"
[node]
relay = "disabled"

[access]
allow = ["{sub_id}"]

[retention]
keep = 1
gc_interval = "200ms"

[stats]
interval = "500ms"

[[publish]]
channel = "{CHANNEL}"
file = "{}"
poll = "100ms"
"#,
            source.display()
        ),
    )
    .unwrap();
    let publisher = Daemon::start("publisher", &pub_dir);
    let ticket = publisher
        .line_starting(&format!("publish {CHANNEL} "))
        .rsplit(' ')
        .next()
        .unwrap()
        .to_string();

    std::fs::write(
        sub_dir.join("config.toml"),
        format!(
            r#"
[node]
relay = "disabled"

[retention]
keep = 1
gc_interval = "200ms"

[[subscribe]]
ticket = "{ticket}"
out_dir = "{}"
exec = 'echo "$IROH_SHARE_SEQ" >> "{}"'
pull_interval = "1s"
"#,
            out_dir.display(),
            hook_log.display()
        ),
    )
    .unwrap();
    let subscriber = Daemon::start("subscriber", &sub_dir);
    subscriber.line_starting("node ");

    let exported = out_dir.join("artifact.bin");
    let hooks = || std::fs::read_to_string(&hook_log).unwrap_or_default();
    wait_for("version 1", || {
        std::fs::read(&exported).ok().as_ref() == Some(&v1) && hooks() == "1\n"
    });
    replace(&source, &v2);
    wait_for("version 2", || {
        std::fs::read(&exported).ok().as_ref() == Some(&v2) && hooks() == "1\n2\n"
    });
    // Let the stats task log at least once.
    thread::sleep(Duration::from_secs(1));

    let sub_logs = json_logs("subscriber", &subscriber.stop());
    let pub_logs = json_logs("publisher", &publisher.stop());
    assert!(has_message(&pub_logs, "published"), "{pub_logs:#?}");
    assert!(has_message(&pub_logs, "stats"), "{pub_logs:#?}");
    assert!(has_message(&pub_logs, "stopping"), "{pub_logs:#?}");
    assert!(has_message(&sub_logs, "updated"), "{sub_logs:#?}");
    let stats = pub_logs.iter().rfind(|l| l["message"] == "stats").unwrap();
    assert_eq!(stats["versions_published"], 2, "{stats:#}");

    for data_dir in [&pub_dir, &sub_dir] {
        assert_eq!(
            version_tags(data_dir),
            [format!("{CHANNEL}@2")],
            "retention keeps only the newest version in {}",
            data_dir.display()
        );
    }
}

/// A distributor daemon publishes an object from an object store (here a `file://` URL, so no
/// S3 is needed) and a subscriber follows it. Only the chunks that changed travel for v2.
#[test]
fn daemon_distributes_an_object() {
    let dir = tempfile::tempdir().unwrap();
    let (dist_dir, sub_dir) = (dir.path().join("dist"), dir.path().join("sub"));
    let out_dir = dir.path().join("out");
    let bucket = dir.path().join("bucket");
    std::fs::create_dir_all(&bucket).unwrap();
    let object = bucket.join("app.bin");
    let v1 = pseudo_random(5, 400 * 1024);
    let mut v2 = v1.clone();
    v2.splice(200_000..200_000, pseudo_random(6, 333));

    // The object does not exist yet when the distributor starts.
    std::fs::create_dir_all(&dist_dir).unwrap();
    std::fs::write(
        dist_dir.join("config.toml"),
        format!(
            r#"
[node]
relay = "disabled"

[stats]
interval = "300ms"

[[distribute]]
channel = "{CHANNEL}"
url = "file://{}"
poll = "100ms"
executable = true
"#,
            object.display()
        ),
    )
    .unwrap();
    let distributor = Daemon::start("distributor", &dist_dir);
    std::fs::create_dir_all(&sub_dir).unwrap();
    let ticket = distributor
        .line_starting(&format!("distribute {CHANNEL} "))
        .rsplit(' ')
        .next()
        .unwrap()
        .to_string();

    std::fs::write(
        sub_dir.join("config.toml"),
        format!(
            r#"
[node]
relay = "disabled"

[[subscribe]]
ticket = "{ticket}"
out_dir = "{}"
pull_interval = "1s"
"#,
            out_dir.display(),
        ),
    )
    .unwrap();
    let subscriber = Daemon::start("subscriber", &sub_dir);
    subscriber.line_starting("node ");

    replace(&object, &v1);
    let exported = out_dir.join("app.bin");
    wait_for("version 1", || {
        std::fs::read(&exported).ok().as_ref() == Some(&v1)
    });
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&exported).unwrap().permissions().mode();
        assert_ne!(mode & 0o100, 0, "executable bit not set: {mode:o}");
    }
    replace(&object, &v2);
    wait_for("version 2", || {
        std::fs::read(&exported).ok().as_ref() == Some(&v2)
    });
    thread::sleep(Duration::from_millis(700));

    let sub_logs = json_logs("subscriber", &subscriber.stop());
    let dist_logs = json_logs("distributor", &distributor.stop());
    assert!(
        has_message(&dist_logs, "object does not exist yet; waiting"),
        "{dist_logs:#?}"
    );
    assert!(has_message(&dist_logs, "downloaded"), "{dist_logs:#?}");
    assert!(has_message(&dist_logs, "published"), "{dist_logs:#?}");
    let stats = dist_logs.iter().rfind(|l| l["message"] == "stats").unwrap();
    assert_eq!(stats["versions_published"], 2, "{stats:#}");
    assert_eq!(stats["publish_failures"], 0, "{stats:#}");
    assert_eq!(
        stats["bytes_downloaded"],
        (v1.len() + v2.len()) as u64,
        "{stats:#}"
    );

    let updates: Vec<_> = sub_logs
        .iter()
        .filter(|l| l["message"] == "updated")
        .collect();
    let last = updates.last().expect("subscriber logged updates");
    assert_eq!(last["seq"], 2, "{last:#}");
    let fetched = last["fetched_bytes"].as_u64().unwrap();
    assert!(
        fetched < v2.len() as u64 / 4,
        "v2 should reuse most of v1's chunks, fetched {fetched} bytes"
    );
    assert!(
        !dist_dir.join("staging").read_dir().unwrap().any(|_| true),
        "staged downloads are cleaned up"
    );
}
