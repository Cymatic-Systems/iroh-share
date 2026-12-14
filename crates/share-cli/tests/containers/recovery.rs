use std::time::{Duration, Instant};

use iroh_share_node::BlobTicket;
use testcontainers::ImageExt;
use testcontainers::core::{AccessMode, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;

use crate::harness::*;

fn count(text: &str, needle: &str) -> usize {
    text.matches(needle).count()
}

#[tokio::test]
#[ignore = "needs Docker and internet access (n0 relays)"]
async fn channel_recovers_from_offline_subscriber_and_publisher_restart() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let run_id = run_id();
    let t = Transcript::new(&format!("recovery-{run_id}"));
    t.log(format!("binary {}", env!("CARGO_BIN_EXE_iroh-share")));

    t.step("test data");
    let (v1, v2) = versions();
    let v3 = edit(&v2, 3);
    let v4 = edit(&v3, 4);
    std::fs::create_dir(root.join("in")).unwrap();
    let source = root.join("in/game.pak");
    replace(&source, &v1);

    t.step("publisher: publish --watch; sub: subscribe; expect #1");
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
    let published = stdout_with(&t, "publisher", &publisher, "ticket").await;
    let publisher_id = node_id(&data_dir(root, "publisher"));
    t.name_node(publisher_id.clone(), "publisher");
    let ticket = published
        .lines()
        .find_map(|l| l.strip_prefix("ticket"))
        .map(str::trim)
        .expect("publish printed no ticket")
        .to_string();

    let out = root.join("sub-out");
    std::fs::create_dir(&out).unwrap();
    let hook = r#"echo "$IROH_SHARE_SEQ $IROH_SHARE_ROOT" >> /out/hook.log"#;
    let sub = peer(
        &t,
        image().with_wait_for(WaitFor::message_on_stderr(SUBSCRIBED)),
        root,
        "sub",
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
        "--pull-interval",
        "5s",
    ])
    .with_startup_timeout(Duration::from_secs(90))
    .start()
    .await
    .unwrap();
    t.name_node(node_id(&data_dir(root, "sub")), "sub");
    let running = [("publisher", &publisher), ("sub", &sub)];
    let game = out.join("game.pak");
    wait_until(&t, &running, "sub to get #1", || {
        file_is(&game, &v1) && hook_calls(&out).len() == 1
    })
    .await;

    t.step("pause sub; publish #2 and #3 while it is frozen");
    sub.pause().await.unwrap();
    for (seq, data) in [(2, &v2), (3, &v3)] {
        replace(&source, data);
        let marker = format!("published #{seq} ");
        wait_for_output(&t, &running, &publisher, &marker, |stdout, _| {
            stdout.contains(&marker)
        })
        .await;
        t.log(format!("publisher announced #{seq}"));
    }

    t.step("unpause sub; expect it to catch up to #3");
    sub.unpause().await.unwrap();
    let waited = wait_until(&t, &running, "sub to catch up to #3", || {
        file_is(&game, &v3) && hook_calls(&out).last().is_some_and(|(seq, _)| *seq == 3)
    })
    .await;
    let seqs: Vec<u64> = hook_calls(&out).iter().map(|(seq, _)| *seq).collect();
    t.note(format!(
        "sub caught up to #3 {:.1}s after unpausing; hook ran for {seqs:?}",
        waited.as_secs_f64()
    ));
    assert_eq!(seqs.first(), Some(&1));
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "{seqs:?}");
    let published = log_container(&t, &publisher, "publisher").await;
    for (seq, root) in hook_calls(&out) {
        assert_eq!(Some(root), published_root(&published, seq), "#{seq}");
    }

    t.step("restart the publisher; it continues the sequence");
    let started = Instant::now();
    stop_cleanly(&t, "publisher", &publisher).await;
    publisher.start().await.unwrap();
    wait_for_output(
        &t,
        &running,
        &publisher,
        "the publisher to serve again",
        |stdout, stderr| {
            count(stderr, SERVING) == 2 && stdout.contains("unchanged: already published as #3")
        },
    )
    .await;
    t.note(format!(
        "publisher restarted in {:.1}s",
        started.elapsed().as_secs_f64()
    ));
    let published = log_container(&t, &publisher, "publisher").await;
    let nodes: Vec<&str> = published
        .lines()
        .filter_map(|l| l.strip_prefix("node"))
        .map(str::trim)
        .collect();
    assert_eq!(
        nodes,
        [publisher_id.as_str(); 2],
        "same node ID after restart"
    );

    replace(&source, &v4);
    let waited = wait_until(
        &t,
        &running,
        "sub to get #4 from the restarted publisher",
        || file_is(&game, &v4) && hook_calls(&out).last().is_some_and(|(seq, _)| *seq == 4),
    )
    .await;
    t.note(format!(
        "sub has #4 {:.1}s after the file changed",
        waited.as_secs_f64()
    ));
    let published = log_container(&t, &publisher, "publisher").await;
    assert!(published.contains("published #4 "));

    t.step("stop everything");
    stop_cleanly(&t, "sub", &sub).await;
    stop_cleanly(&t, "publisher", &publisher).await;

    t.finish();
}

#[tokio::test]
#[ignore = "needs Docker and internet access (n0 relays)"]
async fn fetch_skips_a_paused_provider() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let run_id = run_id();
    let t = Transcript::new(&format!("paused-provider-{run_id}"));
    t.log(format!("binary {}", env!("CARGO_BIN_EXE_iroh-share")));

    t.step("providers a and b: add the same file, then serve");
    let (v1, _) = versions();
    std::fs::create_dir(root.join("in")).unwrap();
    std::fs::write(root.join("in/game.pak"), &v1).unwrap();
    let provider = |role: &str| {
        peer(
            &t,
            image().with_wait_for(WaitFor::message_on_stderr(SERVING)),
            root,
            role,
            &run_id,
        )
        .with_mount(
            Mount::bind_mount(path_str(&root.join("in")), "/in")
                .with_access_mode(AccessMode::ReadOnly),
        )
        .with_cmd([
            "sh",
            "-c",
            "iroh-share add /in/game.pak --tag v1 && exec iroh-share serve",
        ])
        .with_startup_timeout(Duration::from_secs(90))
    };
    let a = provider("provider-a").start().await.unwrap();
    let b = provider("provider-b").start().await.unwrap();
    let ticket_a = ticket_for(&stdout_with(&t, "provider-a", &a, "v1 (").await, "v1").to_string();
    let ticket_b = ticket_for(&stdout_with(&t, "provider-b", &b, "v1 (").await, "v1").to_string();
    let (a_id, b_id) = (
        node_id(&data_dir(root, "provider-a")),
        node_id(&data_dir(root, "provider-b")),
    );
    t.name_node(a_id.clone(), "provider-a");
    t.name_node(b_id.clone(), "provider-b");
    let hash = |ticket: &str| ticket.parse::<BlobTicket>().unwrap().hash();
    assert_eq!(hash(&ticket_a), hash(&ticket_b), "same file, same root");

    t.step("pause a; fetch with a's ticket and --from b");
    a.pause().await.unwrap();
    std::fs::create_dir_all(root.join("out/first")).unwrap();
    std::fs::create_dir_all(root.join("out/second")).unwrap();
    let fetcher = peer(&t, image(), root, "fetcher", &run_id)
        .with_mount(Mount::bind_mount(path_str(&root.join("out")), "/out"))
        .with_cmd(["sleep", "infinity"])
        .start()
        .await
        .unwrap();
    let args = ["fetch", &ticket_a, "/out/first/", "--from", &b_id];
    let run = iroh_share(&t, &fetcher, "fetcher", &args).await;
    let stdout = run.ok(&t);
    let report = parse_fetch(stdout);
    t.record("fetcher", "v1 (a paused)", run.elapsed, &report);
    assert!(file_is(&root.join("out/first/game.pak"), &v1));
    assert_eq!(report.served.len(), 1);
    assert_eq!(report.served[0].0, b_id);
    assert!(
        stdout.contains(&format!("skipped {a_id}  unreachable")),
        "a was not reported unreachable"
    );
    let paused = run.elapsed;

    t.step("unpause a; a second fetcher fetches from a alone");
    a.unpause().await.unwrap();
    let second = peer(&t, image(), root, "fetcher-2", &run_id)
        .with_mount(Mount::bind_mount(path_str(&root.join("out")), "/out"))
        .with_cmd(["sleep", "infinity"])
        .start()
        .await
        .unwrap();
    let run = iroh_share(
        &t,
        &second,
        "fetcher-2",
        &["fetch", &ticket_a, "/out/second/"],
    )
    .await;
    let report = parse_fetch(run.ok(&t));
    t.record("fetcher-2", "v1 (a unpaused)", run.elapsed, &report);
    assert_eq!(report.served.len(), 1);
    assert_eq!(report.served[0].0, a_id);
    assert!(file_is(&root.join("out/second/game.pak"), &v1));
    // A paused provider should cost about one connect timeout, not one per chunk.
    let overhead = paused.as_secs_f64() - run.elapsed.as_secs_f64();
    t.note(format!("the paused provider added {overhead:.1}s"));
    assert!(
        overhead < 30.0,
        "a paused provider slowed the fetch by {overhead:.1}s"
    );

    t.step("stop the providers");
    stop_cleanly(&t, "provider-a", &a).await;
    stop_cleanly(&t, "provider-b", &b).await;

    t.finish();
}
