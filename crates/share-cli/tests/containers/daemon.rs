use iroh_share_node::channel::ChannelTicket;
use iroh_share_node::{BlobFormat, BlobTicket, Hash};
use testcontainers::ImageExt;
use testcontainers::core::{AccessMode, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;

use crate::harness::*;

#[tokio::test]
#[ignore = "needs Docker and internet access (n0 relays)"]
async fn daemon_and_allowlist_between_containers() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let run_id = run_id();
    let t = Transcript::new(&format!("daemon-{run_id}"));
    t.log(format!("binary {}", env!("CARGO_BIN_EXE_iroh-share")));

    t.step("test data and node keys");
    let (v1, v2) = versions();
    std::fs::create_dir(root.join("in")).unwrap();
    replace(&root.join("in/game.pak"), &v1);
    // Keys exist before the daemons start, so each allowlist can name the other node.
    let ids: Vec<String> = ["publisher", "sub"]
        .into_iter()
        .map(|role| {
            std::fs::create_dir(data_dir(root, role)).unwrap();
            host_iroh_share(&t, &data_dir(root, role), &["info"]);
            node_id(&data_dir(root, role))
        })
        .collect();
    let (publisher_id, sub_id) = (&ids[0], &ids[1]);
    t.name_node(publisher_id.clone(), "publisher");
    t.name_node(sub_id.clone(), "sub");

    t.step("publisher daemon (allows only sub)");
    let config = format!(
        r#"[access]
allow = ["{sub_id}"]

[retention]
keep = 1
gc_interval = "1s"

[stats]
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
        "publisher",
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
    let ticket = stdout
        .lines()
        .find_map(|l| l.strip_prefix(&format!("publish {CHANNEL} ")))
        .expect("daemon printed no ticket")
        .trim()
        .to_string();

    t.step("subscriber daemon (allows only the publisher); expect #1");
    let out = root.join("sub-out");
    std::fs::create_dir(&out).unwrap();
    let config = format!(
        r#"[access]
allow = ["{publisher_id}"]

[retention]
keep = 1
gc_interval = "1s"

[stats]
interval = "1s"

[[subscribe]]
ticket = "{ticket}"
out_dir = "/out"
exec = 'echo "$IROH_SHARE_SEQ $IROH_SHARE_ROOT" >> /out/hook.log'
pull_interval = "5s"
"#
    );
    let sub = daemon(
        &t,
        root,
        "sub",
        "sub",
        &run_id,
        &config,
        WaitFor::message_on_stderr(r#""subscribed""#),
    )
    .with_mount(Mount::bind_mount(path_str(&out), "/out"))
    .start()
    .await
    .unwrap();
    let running = [("publisher", &publisher), ("sub", &sub)];
    let waited = wait_until(&t, &running, "sub to get #1", || {
        file_is(&out.join("game.pak"), &v1) && hook_calls(&out).len() == 1
    })
    .await;
    t.note(format!("sub has #1 after {:.1}s", waited.as_secs_f64()));

    t.step("replace game.pak with v2; expect #2");
    replace(&root.join("in/game.pak"), &v2);
    let waited = wait_until(&t, &running, "sub to get #2", || {
        file_is(&out.join("game.pak"), &v2) && hook_calls(&out).len() == 2
    })
    .await;
    t.note(format!("sub has #2 after {:.1}s", waited.as_secs_f64()));

    t.step("intruder: fetch #2 from the publisher with a valid ticket; expect refusal");
    let published = String::from_utf8_lossy(&publisher.stderr_to_vec().await.unwrap()).into_owned();
    let logs = json_logs("publisher", &published);
    let root2: Hash = messages(&logs, "published")
        .find(|l| l["seq"] == 2)
        .and_then(|l| l["root"].as_str())
        .expect("publisher logged no root for #2")
        .parse()
        .unwrap();
    let channel: ChannelTicket = ticket.parse().unwrap();
    let blob = BlobTicket::new(channel.publishers()[0].clone(), root2, BlobFormat::HashSeq);
    let intruder_out = root.join("intruder-out");
    std::fs::create_dir(&intruder_out).unwrap();
    let intruder = peer(&t, image(), root, "intruder", &run_id)
        .with_mount(Mount::bind_mount(path_str(&intruder_out), "/out"))
        .with_cmd(["sleep", "infinity"])
        .start()
        .await
        .unwrap();
    let run = iroh_share(
        &t,
        &intruder,
        "intruder",
        &["fetch", &blob.to_string(), "/out/"],
    )
    .await;
    let intruder_id = node_id(&data_dir(root, "intruder"));
    t.name_node(intruder_id.clone(), "intruder");
    t.note(format!(
        "intruder fetch exited {:?} after {:.1}s",
        run.code,
        run.elapsed.as_secs_f64()
    ));
    assert_ne!(run.code, Some(0), "the intruder was let in");
    assert!(!intruder_out.join("game.pak").exists());
    let running = [
        ("publisher", &publisher),
        ("sub", &sub),
        ("intruder", &intruder),
    ];
    wait_for_output(
        &t,
        &running,
        &publisher,
        "the publisher to log the refusal",
        |_, stderr| {
            json_logs("publisher", stderr).iter().any(|l| {
                l["message"] == "rejected connection: not on the allowlist"
                    && l["peer"] == intruder_id.as_str()
            })
        },
    )
    .await;

    t.step("stats");
    // Wait for a stats line logged after the refusal.
    wait_for_output(
        &t,
        &running,
        &publisher,
        "stats with the refusal",
        |_, stderr| {
            messages(&json_logs("publisher", stderr), "stats")
                .last()
                .is_some_and(|s| s["connections_rejected"].as_u64() >= Some(1))
        },
    )
    .await;
    let stats = last_stats("publisher", &publisher).await;
    t.block("publisher stats", &format!("{stats:#}"));
    assert_eq!(counter(&stats, "versions_published"), 2);
    assert!(counter(&stats, "bytes_sent") > 0);
    let stats = last_stats("sub", &sub).await;
    t.block("sub stats", &format!("{stats:#}"));
    assert_eq!(counter(&stats, "versions_fetched"), 2);
    assert_eq!(counter(&stats, "update_failures"), 0);
    assert_eq!(counter(&stats, "hook_failures"), 0);
    assert!(counter(&stats, "bytes_received") > 0);
    t.note(format!(
        "sub fetched {} chunks, reused {}",
        counter(&stats, "chunks_fetched"),
        counter(&stats, "chunks_reused")
    ));

    t.step("stop; retention left only the newest version");
    for (who, container) in [("sub", &sub), ("publisher", &publisher)] {
        let stderr = stop_cleanly(&t, who, container).await;
        json_logs(who, &stderr);
        let tags: Vec<String> = host_iroh_share(&t, &data_dir(root, who), &["list"])
            .lines()
            .skip(1)
            .filter_map(|l| l.split_whitespace().next())
            .filter(|tag| tag.starts_with(&format!("{CHANNEL}@")))
            .map(str::to_string)
            .collect();
        assert_eq!(tags, [format!("{CHANNEL}@2")], "{who}");
    }

    t.finish();
}
