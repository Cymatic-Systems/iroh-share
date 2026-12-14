use std::path::PathBuf;
use std::time::{Duration, Instant};

use testcontainers::core::{AccessMode, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerRequest, GenericImage, ImageExt};
use tokio::task::JoinSet;

use crate::common::pseudo_random;
use crate::harness::*;

const SUBSCRIBERS: [&str; 8] = [
    "sub-0", "sub-1", "sub-2", "sub-3", "sub-4", "sub-5", "sub-6", "sub-7",
];
const SEEDS: usize = 2;
const SIZE: usize = 4 << 20;

/// What the publisher has uploaded so far, from its stats line. Waits two stats intervals first,
/// so the line covers everything before the call.
async fn uploaded(publisher: &Container) -> u64 {
    tokio::time::sleep(Duration::from_secs(2)).await;
    counter(&last_stats("publisher", publisher).await, "bytes_sent")
}

fn copies(bytes: u64) -> f64 {
    bytes as f64 / SIZE as f64
}

#[tokio::test]
#[ignore = "needs Docker and internet access (n0 relays)"]
async fn fanout_to_eight_subscribers() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let run_id = run_id();
    let t = Transcript::new(&format!("fanout-{run_id}"));
    t.log(format!("binary {}", env!("CARGO_BIN_EXE_iroh-share")));

    t.step("test data");
    let v1 = pseudo_random(11, SIZE);
    let v2 = edit(&v1, 12);
    let predicted = predicted_chunks(&v1, &v2);
    std::fs::create_dir(root.join("in")).unwrap();
    replace(&root.join("in/game.pak"), &v1);
    t.log(format!(
        "v1 {} bytes; v2 needs {predicted} new chunks",
        v1.len()
    ));

    t.step("publisher daemon on network build");
    let config = format!(
        r#"[stats]
interval = "1s"

[[publish]]
channel = "{CHANNEL}"
file = "/in/game.pak"
poll = "500ms"
"#
    );
    let publisher = daemon(
        &t,
        root,
        "publisher",
        "build",
        &run_id,
        &config,
        WaitFor::message_on_stdout(format!("publish {CHANNEL} ")),
    )
    .with_mount(
        Mount::bind_mount(path_str(&root.join("in")), "/in").with_access_mode(AccessMode::ReadOnly),
    )
    .start()
    .await
    .unwrap();
    let stdout = log_container(&t, &publisher, "publisher").await;
    let publisher_id = node_id(&data_dir(root, "publisher"));
    t.name_node(publisher_id.clone(), "publisher");
    let ticket = stdout
        .lines()
        .find_map(|l| l.strip_prefix(&format!("publish {CHANNEL} ")))
        .expect("daemon printed no ticket")
        .trim()
        .to_string();

    let hook = r#"echo "$IROH_SHARE_SEQ $IROH_SHARE_ROOT" >> /out/hook.log"#;
    let subscriber = |i: usize| -> (ContainerRequest<GenericImage>, PathBuf) {
        let role = SUBSCRIBERS[i];
        let site = if i < SUBSCRIBERS.len() / 2 {
            "site-a"
        } else {
            "site-b"
        };
        let out = root.join(format!("{role}-out"));
        std::fs::create_dir(&out).unwrap();
        let request = peer_on(
            &t,
            image().with_wait_for(WaitFor::message_on_stderr(SUBSCRIBED)),
            root,
            role,
            site,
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
    // Starts subscribers `range` at the same time.
    let start = |range: std::ops::Range<usize>| {
        let mut starting = JoinSet::new();
        let mut outs = Vec::new();
        for i in range {
            let (request, out) = subscriber(i);
            outs.push(out);
            starting.spawn(async move { (i, request.start().await.unwrap()) });
        }
        async move {
            let mut started = starting.join_all().await;
            started.sort_by_key(|(i, _)| *i);
            started
                .into_iter()
                .map(|(_, c)| c)
                .zip(outs)
                .collect::<Vec<_>>()
        }
    };
    let before = uploaded(&publisher).await;

    // Time each subscriber took, from the start of its wave.
    let mut took = [Duration::ZERO; SUBSCRIBERS.len()];

    t.step("wave 1: two seed subscribers get #1");
    let wave = Instant::now();
    let mut subs = start(0..SEEDS).await;
    for (i, (_, out)) in subs.iter().enumerate() {
        let who = SUBSCRIBERS[i];
        t.name_node(node_id(&data_dir(root, who)), who);
        wait_until(
            &t,
            &[("publisher", &publisher)],
            &format!("{who} to get #1"),
            || file_is(&out.join("game.pak"), &v1) && hook_calls(out).len() == 1,
        )
        .await;
        took[i] = wave.elapsed();
        t.log(format!(
            "{who} has #1, {:.1}s into the wave",
            took[i].as_secs_f64()
        ));
    }
    let after_seeds = uploaded(&publisher).await;
    t.note(format!(
        "wave 1: publisher uploaded {:.2} copies for {SEEDS} subscribers",
        copies(after_seeds - before)
    ));

    t.step("wave 2: six more subscribers join at once; expect #1 from the seeds too");
    let wave = Instant::now();
    subs.extend(start(SEEDS..SUBSCRIBERS.len()).await);
    for (i, (_, out)) in subs.iter().enumerate().skip(SEEDS) {
        let who = SUBSCRIBERS[i];
        t.name_node(node_id(&data_dir(root, who)), who);
        wait_until(
            &t,
            &[("publisher", &publisher)],
            &format!("{who} to get #1"),
            || file_is(&out.join("game.pak"), &v1) && hook_calls(out).len() == 1,
        )
        .await;
        took[i] = wave.elapsed();
        t.log(format!(
            "{who} has #1, {:.1}s into the wave",
            took[i].as_secs_f64()
        ));
    }
    let after_wave2 = uploaded(&publisher).await;
    let wave2 = copies(after_wave2 - after_seeds);
    let late = SUBSCRIBERS.len() - SEEDS;
    t.note(format!(
        "wave 2: publisher uploaded {wave2:.2} copies for {late} subscribers"
    ));
    for (i, (container, _)) in subs.iter().enumerate().skip(SEEDS) {
        let who = SUBSCRIBERS[i];
        let stdout = log_container(&t, container, who).await;
        let reports = subscriber_reports(&stdout);
        let (_, report) = reports
            .iter()
            .find(|(seq, _)| *seq == 1)
            .expect("no report");
        t.record(who, "#1 (wave 2)", took[i], report);
        let from_peers: u64 = report
            .served
            .iter()
            .filter(|(id, ..)| *id != publisher_id)
            .map(|(_, chunks, _)| chunks)
            .sum();
        assert!(from_peers > 0, "{who} fetched only from the publisher");
    }
    assert!(
        wave2 < 4.5,
        "the publisher uploaded {wave2:.2} copies for {late} late subscribers"
    );

    t.step("wave 3: replace game.pak with v2; all eight fetch only the delta");
    let wave = Instant::now();
    replace(&root.join("in/game.pak"), &v2);
    for (i, (_, out)) in subs.iter().enumerate() {
        let who = SUBSCRIBERS[i];
        wait_until(
            &t,
            &[("publisher", &publisher)],
            &format!("{who} to get #2"),
            || file_is(&out.join("game.pak"), &v2) && hook_calls(out).len() == 2,
        )
        .await;
        took[i] = wave.elapsed();
        t.log(format!(
            "{who} has #2, {:.1}s into the wave",
            took[i].as_secs_f64()
        ));
    }
    let after_wave3 = uploaded(&publisher).await;
    let wave3 = copies(after_wave3 - after_wave2);
    t.note(format!(
        "wave 3: publisher uploaded {wave3:.2} copies for {} subscribers ({} KiB)",
        SUBSCRIBERS.len(),
        (after_wave3 - after_wave2) / 1024
    ));
    for (i, (container, _)) in subs.iter().enumerate() {
        let who = SUBSCRIBERS[i];
        let stdout = log_container(&t, container, who).await;
        let reports = subscriber_reports(&stdout);
        let (_, report) = reports
            .iter()
            .find(|(seq, _)| *seq == 2)
            .expect("no report");
        t.record(who, "#2 (wave 3)", took[i], report);
        assert_eq!(report.fetched, predicted, "{who} #2");
    }
    assert!(
        wave3 < SUBSCRIBERS.len() as f64 / 10.0,
        "the publisher uploaded {wave3:.2} copies for a small delta"
    );

    t.step("stop everything");
    for (i, (container, _)) in subs.iter().enumerate() {
        stop_cleanly(&t, SUBSCRIBERS[i], container).await;
    }
    stop_cleanly(&t, "publisher", &publisher).await;

    t.finish();
}
