use std::time::Duration;

use testcontainers::ImageExt;
use testcontainers::core::{AccessMode, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;

use crate::harness::*;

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
    let published = stdout_with(&t, "publisher", &publisher, "ticket").await;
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
        stop_cleanly(&t, who, container).await;
    }

    t.finish();
}
