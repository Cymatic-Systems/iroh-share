use std::cell::RefCell;
use std::fs::File;
use std::io::{Cursor, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::common::pseudo_random;
use iroh_share_core::analyze::compare;
use iroh_share_core::chunk::{ChunkerConfig, KIB, Strategy};
use iroh_share_node::SecretKey;
use testcontainers::core::{AccessMode, CmdWaitFor, ExecCommand, Mount, WaitFor};
use testcontainers::{ContainerAsync, ContainerRequest, GenericImage, ImageExt};

pub const SERVING: &str = "serving; press Ctrl-C to stop";
pub const SUBSCRIBED: &str = "subscribed; press Ctrl-C to stop";
pub const EXEC_TIMEOUT: Duration = Duration::from_secs(120);
pub const CONVERGE_TIMEOUT: Duration = Duration::from_secs(180);
pub const CHANNEL: &str = "svc-a/release";

pub type Container = ContainerAsync<GenericImage>;

/// Container tests share n0's relays, the Docker daemon and this machine, and time out when they
/// run all at once, so they take turns.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// A timestamped record of the run, echoed to stderr and kept in a file. Holds the turn of its
/// test.
pub struct Transcript {
    _turn: MutexGuard<'static, ()>,
    file: File,
    pub path: PathBuf,
    start: Instant,
    names: RefCell<Vec<(String, &'static str)>>,
    summary: RefCell<Vec<String>>,
}

impl Transcript {
    pub fn new(run_id: &str) -> Self {
        let waiting = Instant::now();
        let turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("containers-{run_id}.log"));
        let t = Self {
            _turn: turn,
            file: File::create(&path).unwrap(),
            path,
            start: Instant::now(),
            names: RefCell::default(),
            summary: RefCell::default(),
        };
        t.log(format!("transcript {}", t.path.display()));
        t.log(format!(
            "waited {:.0}s for other container tests",
            waiting.elapsed().as_secs_f64()
        ));
        t
    }

    pub fn write(&self, line: &str) {
        eprintln!("{line}");
        writeln!(&self.file, "{line}").unwrap();
    }

    pub fn log(&self, text: impl AsRef<str>) {
        let secs = self.start.elapsed().as_secs_f64();
        self.write(&format!("[{secs:>6.1}s] {}", text.as_ref()));
    }

    pub fn step(&self, title: &str) {
        self.write("");
        self.log(format!("== {title}"));
    }

    pub fn block(&self, label: &str, body: &str) {
        if body.trim().is_empty() {
            return;
        }
        self.log(format!("{label}:"));
        for line in body.lines() {
            self.write(&format!("    {line}"));
        }
    }

    pub fn name_node(&self, id: String, name: &'static str) {
        self.log(format!("{name} node id {id}"));
        self.names.borrow_mut().push((id, name));
    }

    pub fn name_of(&self, id: &str) -> String {
        let names = self.names.borrow();
        names
            .iter()
            .find(|(known, _)| known == id)
            .map_or(id.to_string(), |(_, name)| name.to_string())
    }

    pub fn record(&self, who: &str, what: &str, elapsed: Duration, report: &FetchReport) {
        let mut line = format!(
            "{who:<8} {what:<22} {:>5.1}s  {:>3} fetched, {:>3} reused",
            elapsed.as_secs_f64(),
            report.fetched,
            report.reused
        );
        for (id, chunks, via) in &report.served {
            line += &format!("\n{:42}{chunks:>3} from {} via {via}", "", self.name_of(id));
        }
        self.summary.borrow_mut().push(line);
    }

    pub fn note(&self, line: String) {
        self.log(&line);
        self.summary.borrow_mut().push(line);
    }

    pub fn finish(&self) {
        self.step("summary");
        for line in self.summary.borrow().iter() {
            self.write(line);
        }
        self.log(format!("transcript saved to {}", self.path.display()));
    }
}

/// Common setup: our binary mounted in, a private network, a data dir, and the host user so
/// everything written to the bind mounts stays removable by the test.
pub fn peer(
    t: &Transcript,
    image: GenericImage,
    root: &Path,
    role: &str,
    run_id: &str,
) -> ContainerRequest<GenericImage> {
    peer_on(t, image, root, role, role, run_id)
}

/// Like [`peer`], on a network that containers created with the same `network` share.
pub fn peer_on(
    t: &Transcript,
    image: GenericImage,
    root: &Path,
    role: &str,
    network: &str,
    run_id: &str,
) -> ContainerRequest<GenericImage> {
    let meta = std::fs::metadata(root).unwrap();
    let data = data_dir(root, role);
    std::fs::create_dir_all(&data).unwrap();
    let network = format!("iroh-share-{network}-{run_id}");
    t.log(format!("{role}: debian:bookworm-slim on network {network}"));
    let request = image
        .with_network(network)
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
        .with_host_config_modifier(|hc| hc.init = Some(true));
    match std::env::var("RUST_LOG") {
        Ok(filter) => request.with_env_var("RUST_LOG", filter),
        Err(_) => request,
    }
}

pub fn image() -> GenericImage {
    GenericImage::new("debian", "bookworm-slim")
}

pub fn path_str(p: &Path) -> String {
    p.to_str().expect("utf-8 temp path").to_string()
}

pub struct Run {
    pub code: Option<i64>,
    pub stdout: String,
    pub stderr: String,
    pub elapsed: Duration,
}

impl Run {
    pub fn ok(&self, t: &Transcript) -> &str {
        assert_eq!(
            self.code,
            Some(0),
            "command failed; full output in {}",
            t.path.display()
        );
        &self.stdout
    }
}

pub async fn iroh_share(t: &Transcript, container: &Container, who: &str, args: &[&str]) -> Run {
    let cmd: Vec<&str> = std::iter::once("iroh-share")
        .chain(args.iter().copied())
        .collect();
    exec(t, container, who, &cmd).await
}

pub async fn exec(t: &Transcript, container: &Container, who: &str, cmd: &[&str]) -> Run {
    t.log(format!("{who}$ {}", cmd.join(" ")));
    let started = Instant::now();
    let exec = ExecCommand::new(cmd.iter().copied()).with_cmd_ready_condition(CmdWaitFor::exit());
    let mut result = tokio::time::timeout(EXEC_TIMEOUT, container.exec(exec))
        .await
        .unwrap_or_else(|_| panic!("{cmd:?} timed out"))
        .unwrap();
    let run = Run {
        code: result.exit_code().await.unwrap(),
        stdout: String::from_utf8_lossy(&result.stdout_to_vec().await.unwrap()).into_owned(),
        stderr: String::from_utf8_lossy(&result.stderr_to_vec().await.unwrap()).into_owned(),
        elapsed: started.elapsed(),
    };
    t.log(format!(
        "{who}: exit {:?} after {:.1}s",
        run.code,
        run.elapsed.as_secs_f64()
    ));
    t.block("stdout", &run.stdout);
    t.block("stderr", &run.stderr);
    run
}

pub async fn log_container(t: &Transcript, container: &Container, who: &str) -> String {
    let stdout = container.stdout_to_vec().await.unwrap_or_default();
    let stderr = container.stderr_to_vec().await.unwrap_or_default();
    let stdout = String::from_utf8_lossy(&stdout).into_owned();
    t.block(&format!("{who} stdout"), &stdout);
    t.block(&format!("{who} stderr"), &String::from_utf8_lossy(&stderr));
    stdout
}

/// `serve` prints `<tag> (<file>)  <ticket>` per version.
pub fn ticket_for<'a>(serve_stdout: &'a str, tag: &str) -> &'a str {
    serve_stdout
        .lines()
        .find(|l| l.starts_with(&format!("{tag} (")))
        .and_then(|l| l.split_whitespace().last())
        .unwrap_or_else(|| panic!("no ticket for {tag} in:\n{serve_stdout}"))
}

pub struct FetchReport {
    pub fetched: u64,
    pub reused: u64,
    /// `(provider, chunks, via)` per `from` line.
    pub served: Vec<(String, u64, String)>,
}

/// Parses fetch's `chunks  N total: X fetched (..), Y reused (..)` and
/// `from    <id>  N chunks (..)  via <paths>` lines.
pub fn parse_fetch(stdout: &str) -> FetchReport {
    let words: Vec<&str> = stdout
        .lines()
        .find(|l| l.starts_with("chunks"))
        .unwrap_or_else(|| panic!("no chunks line in:\n{stdout}"))
        .split_whitespace()
        .collect();
    let before = |label: &str| -> u64 {
        let i = words.iter().position(|w| *w == label).unwrap();
        words[i - 1].parse().unwrap()
    };
    let served = stdout
        .lines()
        .filter_map(|l| l.strip_prefix("from"))
        .map(|l| {
            let words: Vec<&str> = l.split_whitespace().collect();
            let via = l.split_once(" via ").map_or("", |(_, v)| v);
            (
                words[0].to_string(),
                words[1].parse().unwrap(),
                via.to_string(),
            )
        })
        .collect();
    FetchReport {
        fetched: before("fetched"),
        reused: before("reused"),
        served,
    }
}

pub fn run_id() -> String {
    format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

/// v1 is 4 MiB; v2 inserts 5000 bytes at 1.5 MB and removes 50 000 at 3 MB.
pub fn versions() -> (Vec<u8>, Vec<u8>) {
    let v1 = pseudo_random(1, 4 << 20);
    let mut v2 = v1.clone();
    v2.drain(3_000_000..3_050_000);
    v2.splice(1_500_000..1_500_000, pseudo_random(2, 5000));
    (v1, v2)
}

pub fn predicted_chunks(v1: &[u8], v2: &[u8]) -> u64 {
    compare(
        Cursor::new(v1),
        Cursor::new(v2),
        Strategy::Cdc(ChunkerConfig::with_avg(16 * KIB)),
    )
    .unwrap()
    .missing_distinct_chunks
}

pub fn node_id(data_dir: &Path) -> String {
    let key: [u8; 32] = std::fs::read(data_dir.join("secret.key"))
        .unwrap()
        .try_into()
        .unwrap();
    SecretKey::from_bytes(&key).public().to_string()
}

pub fn file_is(path: &Path, data: &[u8]) -> bool {
    std::fs::read(path).is_ok_and(|b| b == data)
}

/// `(seq, root)` per line the subscriber's `--exec` hook appended.
pub fn hook_calls(out: &Path) -> Vec<(u64, String)> {
    std::fs::read_to_string(out.join("hook.log"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| {
            let (seq, root) = l.split_once(' ')?;
            Some((seq.parse().ok()?, root.to_string()))
        })
        .collect()
}

/// The root `publish` printed for version `seq`.
pub fn published_root(publisher_stdout: &str, seq: u64) -> Option<String> {
    let line = publisher_stdout
        .lines()
        .find(|l| l.starts_with(&format!("published #{seq} ")))?;
    let words: Vec<&str> = line.split_whitespace().collect();
    let i = words.iter().position(|w| *w == "root")?;
    Some(words.get(i + 1)?.trim_end_matches(':').to_string())
}

/// The fetch report under each `== #<seq>` heading that `subscribe` prints.
pub fn subscriber_reports(stdout: &str) -> Vec<(u64, FetchReport)> {
    let mut reports = Vec::new();
    let mut current: Option<(u64, String)> = None;
    for line in stdout.lines().chain(std::iter::once("== #0 end")) {
        if let Some(rest) = line.strip_prefix("== #") {
            if let Some((seq, block)) = current.take() {
                reports.push((seq, parse_fetch(&block)));
            }
            let seq = rest.split_whitespace().next().and_then(|s| s.parse().ok());
            current = seq.map(|s| (s, String::new()));
        } else if let Some((_, block)) = &mut current {
            block.push_str(line);
            block.push('\n');
        }
    }
    reports
}

/// Polls `done` until it holds. On timeout, logs every container and fails the test.
pub async fn wait_until(
    t: &Transcript,
    containers: &[(&str, &Container)],
    what: &str,
    mut done: impl FnMut() -> bool,
) -> Duration {
    let started = Instant::now();
    while !done() {
        if started.elapsed() > CONVERGE_TIMEOUT {
            t.log(format!("timed out waiting for {what}"));
            for (who, container) in containers {
                log_container(t, container, who).await;
            }
            panic!("timed out waiting for {what}; see {}", t.path.display());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    started.elapsed()
}

/// Another version of `prev`: 5000 bytes inserted and 50 000 removed at a place picked by `seed`.
pub fn edit(prev: &[u8], seed: u64) -> Vec<u8> {
    let at = (seed as usize * 700_001) % (prev.len() - 100_000);
    let mut next = prev.to_vec();
    next.drain(at + 20_000..at + 70_000);
    next.splice(at..at, pseudo_random(seed, 5000));
    next
}

/// Writes `path` the way publishers should: to a temporary file, then renamed over it.
pub fn replace(path: &Path, data: &[u8]) {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, data).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

pub fn data_dir(root: &Path, role: &str) -> PathBuf {
    root.join(format!("{role}-data"))
}

/// Runs the binary on the host against a container's data dir, while the container isn't
/// running it.
pub fn host_iroh_share(t: &Transcript, data_dir: &Path, args: &[&str]) -> String {
    t.log(format!(
        "host$ iroh-share --data-dir {} {}",
        data_dir.display(),
        args.join(" ")
    ));
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_iroh-share"))
        .arg("--data-dir")
        .arg(data_dir)
        .args(args)
        .env_remove("RUST_LOG")
        .env_remove("IROH_SHARE_DATA_DIR")
        .env_remove("IROH_SHARE_CONFIG")
        .env_remove("IROH_SHARE_LOG_FORMAT")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    t.block("stdout", &stdout);
    t.block("stderr", &String::from_utf8_lossy(&out.stderr));
    assert!(out.status.success(), "host command failed: {}", out.status);
    stdout
}

/// `iroh-share --log-format json daemon` with `config` as its config.toml.
pub fn daemon(
    t: &Transcript,
    root: &Path,
    role: &str,
    network: &str,
    run_id: &str,
    config: &str,
    ready: WaitFor,
) -> ContainerRequest<GenericImage> {
    let request = peer_on(t, image().with_wait_for(ready), root, role, network, run_id);
    std::fs::write(data_dir(root, role).join("config.toml"), config).unwrap();
    t.block(&format!("{role} config.toml"), config);
    request
        .with_cmd(["iroh-share", "--log-format", "json", "daemon"])
        .with_startup_timeout(Duration::from_secs(90))
}

/// A daemon's log: one JSON object per line.
pub fn json_logs(who: &str, stderr: &str) -> Vec<serde_json::Value> {
    stderr
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            serde_json::from_str(l).unwrap_or_else(|e| panic!("{who}: non-JSON log {l:?}: {e}"))
        })
        .collect()
}

pub fn messages<'a>(
    logs: &'a [serde_json::Value],
    message: &'a str,
) -> impl Iterator<Item = &'a serde_json::Value> {
    logs.iter().filter(move |l| l["message"] == message)
}

/// A daemon's newest `stats` log line.
pub async fn last_stats(who: &str, container: &Container) -> serde_json::Value {
    let stderr = container.stderr_to_vec().await.unwrap_or_default();
    let logs = json_logs(who, &String::from_utf8_lossy(&stderr));
    messages(&logs, "stats")
        .last()
        .unwrap_or_else(|| panic!("{who} logged no stats"))
        .clone()
}

pub fn counter(stats: &serde_json::Value, name: &str) -> u64 {
    stats[name]
        .as_u64()
        .unwrap_or_else(|| panic!("no {name} in {stats}"))
}

/// The container's stdout once it contains `needle`. Docker collects stdout and stderr
/// separately, so a ready line on stderr can arrive before the stdout printed ahead of it.
pub async fn stdout_with(t: &Transcript, who: &str, container: &Container, needle: &str) -> String {
    wait_for_output(
        t,
        &[(who, container)],
        container,
        &format!("{needle:?} from {who}"),
        |stdout, _| stdout.contains(needle),
    )
    .await;
    log_container(t, container, who).await
}

/// Polls a container's stdout and stderr until `done` holds. On timeout, logs every container
/// and fails the test.
pub async fn wait_for_output(
    t: &Transcript,
    containers: &[(&str, &Container)],
    container: &Container,
    what: &str,
    done: impl Fn(&str, &str) -> bool,
) -> Duration {
    let started = Instant::now();
    loop {
        let stdout = container.stdout_to_vec().await.unwrap_or_default();
        let stderr = container.stderr_to_vec().await.unwrap_or_default();
        if done(
            &String::from_utf8_lossy(&stdout),
            &String::from_utf8_lossy(&stderr),
        ) {
            return started.elapsed();
        }
        if started.elapsed() > CONVERGE_TIMEOUT {
            t.log(format!("timed out waiting for {what}"));
            for (who, container) in containers {
                log_container(t, container, who).await;
            }
            panic!("timed out waiting for {what}; see {}", t.path.display());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// `docker stop`, then checks the process shut down on SIGTERM and exited 0. Returns stderr.
pub async fn stop_cleanly(t: &Transcript, who: &str, container: &Container) -> String {
    let started = Instant::now();
    container.stop().await.expect("stopping container");
    let stderr = container.stderr_to_vec().await.unwrap_or_default();
    let stderr = String::from_utf8_lossy(&stderr).into_owned();
    let code = container.exit_code().await.ok().flatten();
    let shown: Vec<&str> = stderr
        .lines()
        .filter(|l| !l.contains(r#""message":"stats""#))
        .collect();
    t.block(&format!("{who} stderr (without stats)"), &shown.join("\n"));
    let clean = stderr.contains("stopping");
    t.note(format!(
        "{who} stopped in {:.1}s, exit {code:?}{}",
        started.elapsed().as_secs_f64(),
        if clean { "" } else { " (no clean shutdown)" }
    ));
    assert!(clean, "{who} ignored SIGTERM");
    assert_eq!(code, Some(0), "{who} exit code");
    stderr
}
