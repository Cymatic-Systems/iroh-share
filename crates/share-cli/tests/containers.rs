//! The real binary in containers, each on its own Docker network, so the peers can only reach
//! each other through n0's relays or hole punching, like machines on different LANs. One test
//! covers ticket transfers, the other channels.
//!
//! Needs Docker and internet access:
//! `cargo test -p share-cli --test containers -- --ignored --nocapture`
//!
//! Every command and its output is logged to stderr and to `target/tmp/containers-<run>.log`.
//! `RUST_LOG` is passed through to the containers.

use std::cell::RefCell;
use std::fs::File;
use std::io::{Cursor, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::pseudo_random;
use iroh_share_core::analyze::compare;
use iroh_share_core::chunk::{ChunkerConfig, KIB, Strategy};
use iroh_share_node::SecretKey;
use testcontainers::core::{AccessMode, CmdWaitFor, ExecCommand, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ContainerRequest, GenericImage, ImageExt};

mod common;

const SERVING: &str = "serving; press Ctrl-C to stop";
const SUBSCRIBED: &str = "subscribed; press Ctrl-C to stop";
const EXEC_TIMEOUT: Duration = Duration::from_secs(120);
const CONVERGE_TIMEOUT: Duration = Duration::from_secs(180);
const CHANNEL: &str = "svc-a/release";

type Container = ContainerAsync<GenericImage>;

/// A timestamped record of the run, echoed to stderr and kept in a file.
struct Transcript {
    file: File,
    path: PathBuf,
    start: Instant,
    names: RefCell<Vec<(String, &'static str)>>,
    summary: RefCell<Vec<String>>,
}

impl Transcript {
    fn new(run_id: &str) -> Self {
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("containers-{run_id}.log"));
        let t = Self {
            file: File::create(&path).unwrap(),
            path,
            start: Instant::now(),
            names: RefCell::default(),
            summary: RefCell::default(),
        };
        t.log(format!("transcript {}", t.path.display()));
        t
    }

    fn write(&self, line: &str) {
        eprintln!("{line}");
        writeln!(&self.file, "{line}").unwrap();
    }

    fn log(&self, text: impl AsRef<str>) {
        let secs = self.start.elapsed().as_secs_f64();
        self.write(&format!("[{secs:>6.1}s] {}", text.as_ref()));
    }

    fn step(&self, title: &str) {
        self.write("");
        self.log(format!("== {title}"));
    }

    fn block(&self, label: &str, body: &str) {
        if body.trim().is_empty() {
            return;
        }
        self.log(format!("{label}:"));
        for line in body.lines() {
            self.write(&format!("    {line}"));
        }
    }

    fn name_node(&self, id: String, name: &'static str) {
        self.log(format!("{name} node id {id}"));
        self.names.borrow_mut().push((id, name));
    }

    fn name_of(&self, id: &str) -> String {
        let names = self.names.borrow();
        names
            .iter()
            .find(|(known, _)| known == id)
            .map_or(id.to_string(), |(_, name)| name.to_string())
    }

    fn record(&self, who: &str, what: &str, elapsed: Duration, report: &FetchReport) {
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

    fn note(&self, line: String) {
        self.log(&line);
        self.summary.borrow_mut().push(line);
    }

    fn finish(&self) {
        self.step("summary");
        for line in self.summary.borrow().iter() {
            self.write(line);
        }
        self.log(format!("transcript saved to {}", self.path.display()));
    }
}

/// Common setup: our binary mounted in, a private network, a data dir, and the host user so
/// everything written to the bind mounts stays removable by the test.
fn peer(
    t: &Transcript,
    image: GenericImage,
    root: &Path,
    role: &str,
    run_id: &str,
) -> ContainerRequest<GenericImage> {
    let meta = std::fs::metadata(root).unwrap();
    let data = root.join(format!("{role}-data"));
    std::fs::create_dir(&data).unwrap();
    let network = format!("iroh-share-{role}-{run_id}");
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
    elapsed: Duration,
}

impl Run {
    fn ok(&self, t: &Transcript) -> &str {
        assert_eq!(
            self.code,
            Some(0),
            "command failed; full output in {}",
            t.path.display()
        );
        &self.stdout
    }
}

async fn iroh_share(t: &Transcript, container: &Container, who: &str, args: &[&str]) -> Run {
    let cmd: Vec<&str> = std::iter::once("iroh-share")
        .chain(args.iter().copied())
        .collect();
    exec(t, container, who, &cmd).await
}

async fn exec(t: &Transcript, container: &Container, who: &str, cmd: &[&str]) -> Run {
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

async fn log_container(t: &Transcript, container: &Container, who: &str) -> String {
    let stdout = container.stdout_to_vec().await.unwrap_or_default();
    let stderr = container.stderr_to_vec().await.unwrap_or_default();
    let stdout = String::from_utf8_lossy(&stdout).into_owned();
    t.block(&format!("{who} stdout"), &stdout);
    t.block(&format!("{who} stderr"), &String::from_utf8_lossy(&stderr));
    stdout
}

/// `serve` prints `<tag> (<file>)  <ticket>` per version.
fn ticket_for<'a>(serve_stdout: &'a str, tag: &str) -> &'a str {
    serve_stdout
        .lines()
        .find(|l| l.starts_with(&format!("{tag} (")))
        .and_then(|l| l.split_whitespace().last())
        .unwrap_or_else(|| panic!("no ticket for {tag} in:\n{serve_stdout}"))
}

struct FetchReport {
    fetched: u64,
    reused: u64,
    /// `(provider, chunks, via)` per `from` line.
    served: Vec<(String, u64, String)>,
}

/// Parses fetch's `chunks  N total: X fetched (..), Y reused (..)` and
/// `from    <id>  N chunks (..)  via <paths>` lines.
fn parse_fetch(stdout: &str) -> FetchReport {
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

fn run_id() -> String {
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
fn versions() -> (Vec<u8>, Vec<u8>) {
    let v1 = pseudo_random(1, 4 << 20);
    let mut v2 = v1.clone();
    v2.drain(3_000_000..3_050_000);
    v2.splice(1_500_000..1_500_000, pseudo_random(2, 5000));
    (v1, v2)
}

fn predicted_chunks(v1: &[u8], v2: &[u8]) -> u64 {
    compare(
        Cursor::new(v1),
        Cursor::new(v2),
        Strategy::Cdc(ChunkerConfig::with_avg(16 * KIB)),
    )
    .unwrap()
    .missing_distinct_chunks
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
    let run_id = run_id();
    let t = Transcript::new(&run_id);
    t.log(format!("binary {}", env!("CARGO_BIN_EXE_iroh-share")));
    t.log(format!(
        "RUST_LOG in containers: {}",
        std::env::var("RUST_LOG").unwrap_or_else(|_| "(unset)".into())
    ));

    t.step("test data");
    let (v1, v2) = versions();
    for (tag, data) in [("v1", &v1), ("v2", &v2)] {
        std::fs::create_dir_all(root.join("in").join(tag)).unwrap();
        std::fs::write(root.join("in").join(tag).join("game.pak"), data).unwrap();
        std::fs::create_dir_all(root.join("out").join(tag)).unwrap();
    }
    let overlap = compare(
        Cursor::new(&v1),
        Cursor::new(&v2),
        Strategy::Cdc(ChunkerConfig::with_avg(16 * KIB)),
    )
    .unwrap();
    let predicted = overlap.missing_distinct_chunks;
    t.log(format!(
        "v1 {} bytes; v2 {} bytes (5000 inserted at 1.5 MB, 50 000 removed at 3 MB)",
        v1.len(),
        v2.len()
    ));
    t.log(format!(
        "analyze predicts v2 needs {predicted} new chunks ({} bytes) given v1",
        overlap.bytes_needed
    ));

    t.step("provider: add v1 and v2, then serve");
    let provider = peer(
        &t,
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
    t.log("provider is serving");
    let served = log_container(&t, &provider, "provider").await;
    t.name_node(node_id(&root.join("provider-data")), "provider");
    let (t1, t2) = (ticket_for(&served, "v1"), ticket_for(&served, "v2"));

    t.step("fetcher: fetch v1 (empty store)");
    let fetcher = peer(&t, image(), root, "fetcher", &run_id)
        .with_mount(Mount::bind_mount(path_str(&root.join("out")), "/out"))
        .with_cmd(["sleep", "infinity"])
        .start()
        .await
        .unwrap();
    let run = iroh_share(&t, &fetcher, "fetcher", &["fetch", t1, "/out/v1/"]).await;
    let report = parse_fetch(run.ok(&t));
    t.name_node(node_id(&root.join("fetcher-data")), "fetcher");
    t.record("fetcher", "v1", run.elapsed, &report);
    assert_eq!(report.reused, 0);
    assert!(std::fs::read(root.join("out/v1/game.pak")).unwrap() == v1);

    t.step("fetcher: fetch v2 (has v1)");
    let run = iroh_share(&t, &fetcher, "fetcher", &["fetch", t2, "/out/v2/"]).await;
    let report = parse_fetch(run.ok(&t));
    t.record("fetcher", "v2", run.elapsed, &report);
    assert_eq!(report.fetched, predicted);
    assert!(report.reused > 0);
    assert!(std::fs::read(root.join("out/v2/game.pak")).unwrap() == v2);

    t.step("fetcher: serve; joiner: fetch v2 from provider and fetcher");
    let serving = ExecCommand::new([
        "sh",
        "-c",
        "echo $$ > /tmp/serve.pid && exec iroh-share serve",
    ])
    .with_cmd_ready_condition(CmdWaitFor::message_on_stderr(SERVING));
    let mut serving = tokio::time::timeout(EXEC_TIMEOUT, fetcher.exec(serving))
        .await
        .expect("fetcher serve timed out")
        .unwrap();
    t.log("fetcher is serving");
    let fetcher_id = node_id(&root.join("fetcher-data"));
    let joiner = peer(&t, image(), root, "joiner", &run_id)
        .with_mount(Mount::bind_mount(path_str(&root.join("out")), "/out"))
        .with_cmd(["sleep", "infinity"])
        .start()
        .await
        .unwrap();
    std::fs::create_dir(root.join("out/v3")).unwrap();
    let args = ["fetch", t2, "/out/v3/", "--from", &fetcher_id];
    let run = iroh_share(&t, &joiner, "joiner", &args).await;
    let report = parse_fetch(run.ok(&t));
    t.name_node(node_id(&root.join("joiner-data")), "joiner");
    t.record("joiner", "v2 (two providers)", run.elapsed, &report);
    assert_eq!(report.served.len(), 2);
    assert!(report.served.iter().any(|(id, ..)| *id == fetcher_id));
    assert_eq!(
        report.fetched,
        report.served.iter().map(|(_, n, _)| n).sum::<u64>()
    );
    assert!(std::fs::read(root.join("out/v3/game.pak")).unwrap() == v2);

    t.step("stop providers; joiner: fetch v2 again");
    t.log("provider: docker stop");
    let started = Instant::now();
    provider.stop().await.expect("stopping provider");
    let provider_err = provider.stderr_to_vec().await.unwrap_or_default();
    let provider_err = String::from_utf8_lossy(&provider_err);
    t.block("provider stderr", &provider_err);
    t.note(format!(
        "provider stopped by docker stop in {:.1}s",
        started.elapsed().as_secs_f64()
    ));
    assert!(
        provider_err.contains("stopping"),
        "provider ignored SIGTERM"
    );

    let started = Instant::now();
    let kill = ["sh", "-c", "kill -TERM \"$(cat /tmp/serve.pid)\""];
    exec(&t, &fetcher, "fetcher", &kill).await.ok(&t);
    let tail = Duration::from_secs(30);
    let out = tokio::time::timeout(tail, serving.stdout_to_vec()).await;
    let err = tokio::time::timeout(tail, serving.stderr_to_vec()).await;
    let code = serving.exit_code().await.ok().flatten();
    let err =
        String::from_utf8_lossy(&err.ok().and_then(Result::ok).unwrap_or_default()).into_owned();
    t.block(
        "fetcher serve stdout",
        &String::from_utf8_lossy(&out.ok().and_then(Result::ok).unwrap_or_default()),
    );
    t.block("fetcher serve stderr", &err);
    t.note(format!(
        "fetcher serve stopped by SIGTERM in {:.1}s, exit {code:?}",
        started.elapsed().as_secs_f64()
    ));
    assert_eq!(code, Some(0));
    assert!(err.contains("stopping"));

    let run = iroh_share(&t, &joiner, "joiner", &["fetch", t2, "/out/v3/", "--force"]).await;
    let report = parse_fetch(run.ok(&t));
    t.record("joiner", "v2 (providers stopped)", run.elapsed, &report);
    assert_eq!(report.fetched, 0);

    t.finish();
}

fn file_is(path: &Path, data: &[u8]) -> bool {
    std::fs::read(path).is_ok_and(|b| b == data)
}

/// `(seq, root)` per line the subscriber's `--exec` hook appended.
fn hook_calls(out: &Path) -> Vec<(u64, String)> {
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
fn published_root(publisher_stdout: &str, seq: u64) -> Option<String> {
    let line = publisher_stdout
        .lines()
        .find(|l| l.starts_with(&format!("published #{seq} ")))?;
    let words: Vec<&str> = line.split_whitespace().collect();
    let i = words.iter().position(|w| *w == "root")?;
    Some(words.get(i + 1)?.trim_end_matches(':').to_string())
}

/// The fetch report under each `== #<seq>` heading that `subscribe` prints.
fn subscriber_reports(stdout: &str) -> Vec<(u64, FetchReport)> {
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
async fn wait_until(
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

#[tokio::test]
#[ignore = "needs Docker and internet access (n0 relays)"]
async fn channel_between_containers_on_separate_networks() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let run_id = run_id();
    let t = Transcript::new(&format!("channel-{run_id}"));
    t.log(format!("binary {}", env!("CARGO_BIN_EXE_iroh-share")));

    t.step("test data");
    let (v1, v2) = versions();
    let predicted = predicted_chunks(&v1, &v2);
    std::fs::create_dir(root.join("in")).unwrap();
    std::fs::write(root.join("in/game.pak"), &v1).unwrap();
    t.log(format!(
        "v1 {} bytes, v2 {} bytes; analyze predicts v2 needs {predicted} new chunks",
        v1.len(),
        v2.len()
    ));

    t.step("publisher: publish --watch");
    let publisher = peer(
        &t,
        image().with_wait_for(WaitFor::message_on_stderr(SERVING)),
        root,
        "publisher",
        &run_id,
    )
    .with_mount(
        Mount::bind_mount(path_str(&root.join("in")), "/in").with_access_mode(AccessMode::ReadOnly),
    )
    .with_cmd(["iroh-share", "publish", CHANNEL, "/in/game.pak", "--watch"])
    .with_startup_timeout(Duration::from_secs(90))
    .start()
    .await
    .unwrap();
    let published = log_container(&t, &publisher, "publisher").await;
    t.name_node(node_id(&root.join("publisher-data")), "publisher");
    let ticket = published
        .lines()
        .find_map(|l| l.strip_prefix("ticket"))
        .map(str::trim)
        .expect("publish printed no ticket")
        .to_string();

    let hook = r#"echo "$IROH_SHARE_SEQ $IROH_SHARE_ROOT" >> /out/hook.log"#;
    let subscriber = |role: &'static str| {
        let out = root.join(format!("{role}-out"));
        std::fs::create_dir(&out).unwrap();
        let request = peer(
            &t,
            image().with_wait_for(WaitFor::message_on_stderr(SUBSCRIBED)),
            root,
            role,
            &run_id,
        )
        .with_mount(Mount::bind_mount(path_str(&out), "/out"))
        .with_cmd([
            "iroh-share",
            "subscribe",
            ticket.as_str(),
            "--out-dir",
            "/out",
            "--exec",
            hook,
        ])
        .with_startup_timeout(Duration::from_secs(90));
        (request, out)
    };

    t.step("subscribers a and b join; expect #1");
    let (request, out_a) = subscriber("sub-a");
    let sub_a = request.start().await.unwrap();
    let (request, out_b) = subscriber("sub-b");
    let sub_b = request.start().await.unwrap();
    t.name_node(node_id(&root.join("sub-a-data")), "sub-a");
    t.name_node(node_id(&root.join("sub-b-data")), "sub-b");
    let mut converged = Vec::new();
    let running = [
        ("publisher", &publisher),
        ("sub-a", &sub_a),
        ("sub-b", &sub_b),
    ];
    for (who, out) in [("sub-a", &out_a), ("sub-b", &out_b)] {
        let waited = wait_until(&t, &running, &format!("{who} to get #1"), || {
            file_is(&out.join("game.pak"), &v1) && hook_calls(out).len() == 1
        })
        .await;
        t.log(format!("{who} has #1 after {:.1}s", waited.as_secs_f64()));
        converged.push((who, 1, waited));
    }

    t.step("replace game.pak with v2 (write, then rename); expect #2");
    std::fs::write(root.join("in/.game.pak.tmp"), &v2).unwrap();
    std::fs::rename(root.join("in/.game.pak.tmp"), root.join("in/game.pak")).unwrap();
    for (who, out) in [("sub-a", &out_a), ("sub-b", &out_b)] {
        let waited = wait_until(&t, &running, &format!("{who} to get #2"), || {
            file_is(&out.join("game.pak"), &v2) && hook_calls(out).len() == 2
        })
        .await;
        t.log(format!("{who} has #2 after {:.1}s", waited.as_secs_f64()));
        converged.push((who, 2, waited));
    }

    t.step("late subscriber joins; expect #2 directly, from the publisher and subscribers");
    let (request, out_late) = subscriber("late");
    let late = request.start().await.unwrap();
    t.name_node(node_id(&root.join("late-data")), "late");
    let running = [
        ("publisher", &publisher),
        ("sub-a", &sub_a),
        ("sub-b", &sub_b),
        ("late", &late),
    ];
    let waited = wait_until(&t, &running, "late to get #2", || {
        file_is(&out_late.join("game.pak"), &v2) && !hook_calls(&out_late).is_empty()
    })
    .await;
    t.log(format!("late has #2 after {:.1}s", waited.as_secs_f64()));
    converged.push(("late", 2, waited));

    t.step("container output");
    let published = log_container(&t, &publisher, "publisher").await;
    let mut outputs = Vec::new();
    for (who, container) in [("sub-a", &sub_a), ("sub-b", &sub_b), ("late", &late)] {
        outputs.push((who, log_container(&t, container, who).await));
    }
    for (who, seq, waited) in &converged {
        let stdout = &outputs.iter().find(|(w, _)| w == who).unwrap().1;
        let reports = subscriber_reports(stdout);
        let (_, report) = reports
            .iter()
            .find(|(s, _)| s == seq)
            .unwrap_or_else(|| panic!("{who} printed no report for #{seq}"));
        t.record(who, &format!("#{seq}"), *waited, report);
    }

    let roots: Vec<String> = (1..=2)
        .map(|seq| published_root(&published, seq).expect("publisher printed no root"))
        .collect();
    for (who, out) in [("sub-a", &out_a), ("sub-b", &out_b)] {
        let calls = hook_calls(out);
        assert_eq!(
            calls,
            [(1, roots[0].clone()), (2, roots[1].clone())],
            "{who}"
        );
        let stdout = &outputs.iter().find(|(w, _)| *w == who).unwrap().1;
        let reports = subscriber_reports(stdout);
        assert_eq!(reports[0].1.reused, 0, "{who} #1");
        assert_eq!(reports[1].1.fetched, predicted, "{who} #2");
    }
    assert_eq!(
        hook_calls(&out_late),
        [(2, roots[1].clone())],
        "late skips #1"
    );
    let late_stdout = &outputs.iter().find(|(w, _)| *w == "late").unwrap().1;
    let subscribers = [
        node_id(&root.join("sub-a-data")),
        node_id(&root.join("sub-b-data")),
    ];
    let late_served = &subscriber_reports(late_stdout)[0].1.served;
    assert!(
        late_served
            .iter()
            .any(|(provider, chunks, _)| subscribers.contains(provider) && *chunks > 0),
        "late fetched nothing from sub-a or sub-b: {late_served:?}"
    );

    t.step("stop everything");
    for (who, container) in [
        ("publisher", &publisher),
        ("sub-a", &sub_a),
        ("sub-b", &sub_b),
        ("late", &late),
    ] {
        let started = Instant::now();
        container.stop().await.expect("stopping container");
        let stderr = container.stderr_to_vec().await.unwrap_or_default();
        let clean = String::from_utf8_lossy(&stderr).contains("stopping");
        t.note(format!(
            "{who} stopped in {:.1}s{}",
            started.elapsed().as_secs_f64(),
            if clean { "" } else { " (no clean shutdown)" }
        ));
        assert!(clean, "{who} ignored SIGTERM");
    }

    t.finish();
}
