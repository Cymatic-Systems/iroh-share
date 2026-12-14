use std::io::Cursor;
use std::time::{Duration, Instant};

use iroh_share_core::analyze::compare;
use iroh_share_core::chunk::{ChunkerConfig, KIB, Strategy};
use testcontainers::ImageExt;
use testcontainers::core::{AccessMode, CmdWaitFor, ExecCommand, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;

use crate::harness::*;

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
    let served = stdout_with(&t, "provider", &provider, "v2 (").await;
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
