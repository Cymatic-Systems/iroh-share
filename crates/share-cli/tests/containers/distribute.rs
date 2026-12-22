use std::collections::BTreeMap;

use iroh_share_node::object::object_store::{ObjectStoreExt, PutPayload};
use iroh_share_node::object::open_store;
use testcontainers::core::{IntoContainerPort, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

use crate::harness::*;

const BUCKET: &str = "builds";
const KEY: &str = "svc-a/game.pak";
/// adobe/s3mock accepts any credentials; these check that the daemon picks them up from AWS_*.
const ACCESS_KEY: &str = "distributor";
const SECRET_KEY: &str = "distributor-secret";

/// A distributor daemon publishes an object from an S3-compatible store (adobe/s3mock) on its
/// network; a subscriber on another network gets each version through the relays.
#[tokio::test]
#[ignore = "needs Docker and internet access (n0 relays)"]
async fn distributor_publishes_from_s3() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let run_id = run_id();
    let t = Transcript::new(&format!("distribute-{run_id}"));
    t.log(format!("binary {}", env!("CARGO_BIN_EXE_iroh-share")));

    t.step("S3 store (adobe/s3mock) on the distributor's network");
    let s3_name = format!("s3-{run_id}");
    let s3 = GenericImage::new("adobe/s3mock", "latest")
        .with_exposed_port(9090.tcp())
        .with_wait_for(WaitFor::message_on_stdout("Started S3MockApplication"))
        .with_network(format!("iroh-share-distributor-{run_id}"))
        .with_container_name(&s3_name)
        .with_env_var("COM_ADOBE_TESTING_S3MOCK_STORE_INITIAL_BUCKETS", BUCKET)
        .with_startup_timeout(std::time::Duration::from_secs(120))
        .start()
        .await
        .unwrap();
    let port = s3.get_host_port_ipv4(9090).await.unwrap();
    let host_options: BTreeMap<String, String> = [
        ("endpoint", format!("http://127.0.0.1:{port}")),
        ("allow_http", "true".into()),
        ("region", "us-east-1".into()),
        ("access_key_id", ACCESS_KEY.into()),
        ("secret_access_key", SECRET_KEY.into()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    let url = format!("s3://{BUCKET}/{KEY}");
    let (store, path) = open_store(&url, &host_options).unwrap();

    t.step("upload v1");
    let (v1, v2) = versions();
    store
        .put(&path, PutPayload::from(v1.clone()))
        .await
        .unwrap();

    t.step("distributor daemon");
    let config = format!(
        r#"[stats]
interval = "1s"

[[distribute]]
channel = "{CHANNEL}"
url = "{url}"
poll = "1s"
options = {{ endpoint = "http://{s3_name}:9090", allow_http = "true", region = "us-east-1" }}
"#
    );
    let distributor = daemon(
        &t,
        root,
        "distributor",
        "distributor",
        &run_id,
        &config,
        WaitFor::message_on_stdout(format!("distribute {CHANNEL} ")),
    )
    .with_env_var("AWS_ACCESS_KEY_ID", ACCESS_KEY)
    .with_env_var("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
    .start()
    .await
    .unwrap();
    let stdout = log_container(&t, &distributor, "distributor").await;
    let ticket = stdout
        .lines()
        .find_map(|l| l.strip_prefix(&format!("distribute {CHANNEL} ")))
        .expect("daemon printed no ticket")
        .trim()
        .to_string();
    t.name_node(node_id(&data_dir(root, "distributor")), "distributor");

    t.step("subscriber daemon on its own network; expect #1");
    let out = root.join("sub-out");
    std::fs::create_dir(&out).unwrap();
    let config = format!(
        r#"[stats]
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
    let running = [("distributor", &distributor), ("sub", &sub)];
    let waited = wait_until(&t, &running, "sub to get #1", || {
        file_is(&out.join("game.pak"), &v1) && hook_calls(&out).len() == 1
    })
    .await;
    t.note(format!("sub has #1 after {:.1}s", waited.as_secs_f64()));

    t.step("upload v2; expect #2");
    store
        .put(&path, PutPayload::from(v2.clone()))
        .await
        .unwrap();
    let waited = wait_until(&t, &running, "sub to get #2", || {
        file_is(&out.join("game.pak"), &v2) && hook_calls(&out).len() == 2
    })
    .await;
    t.note(format!("sub has #2 after {:.1}s", waited.as_secs_f64()));

    t.step("stats");
    wait_for_output(
        &t,
        &running,
        &sub,
        "subscriber stats with both versions",
        |_, stderr| {
            messages(&json_logs("sub", stderr), "stats")
                .last()
                .is_some_and(|s| s["versions_fetched"].as_u64() == Some(2))
        },
    )
    .await;
    let stats = last_stats("distributor", &distributor).await;
    t.block("distributor stats", &format!("{stats:#}"));
    assert_eq!(counter(&stats, "versions_published"), 2);
    assert_eq!(counter(&stats, "publish_failures"), 0);
    assert_eq!(
        counter(&stats, "bytes_downloaded"),
        (v1.len() + v2.len()) as u64
    );
    let stats = last_stats("sub", &sub).await;
    t.block("sub stats", &format!("{stats:#}"));
    let predicted = predicted_chunks(&v1, &v2);
    let total = counter(&stats, "chunks_fetched");
    t.note(format!(
        "sub fetched {total} chunks in all; v2 alone should need about {predicted}"
    ));
    assert_eq!(counter(&stats, "update_failures"), 0);

    t.step("stop");
    for (who, container) in [("sub", &sub), ("distributor", &distributor)] {
        let stderr = stop_cleanly(&t, who, container).await;
        let logs = json_logs(who, &stderr);
        if who == "distributor" {
            assert_eq!(messages(&logs, "downloaded").count(), 2, "{logs:#?}");
        }
    }

    t.finish();
}
