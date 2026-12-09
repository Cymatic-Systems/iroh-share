use std::path::Path;

use anyhow::{Context, Result, ensure};
use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};
use iroh_share_node::fetch::{FetchProgress, Fetched, Source, export, fetch, target_path};
use iroh_share_node::node::{bind_endpoint, load_or_create_secret_key};
use iroh_share_node::{Endpoint, Store, TransportAddr};

use super::{Ctx, fmt_bytes, serve, with_store};
use crate::cli::FetchArgs;

pub async fn run(ctx: &Ctx, args: FetchArgs) -> Result<()> {
    // Fail before downloading when the output is already known to clash.
    if let Some(out) = args.out.as_deref().filter(|p| !p.is_dir()) {
        ensure!(
            args.force || !out.exists(),
            "{} already exists; pass --force to overwrite",
            out.display()
        );
    }
    let source = args
        .providers
        .iter()
        .cloned()
        .fold(Source::from_ticket(&args.ticket)?, Source::with_provider);
    with_store(ctx, |store| async move {
        if args.serve {
            let node = serve::start(ctx, &store).await?;
            match fetch_and_export(&store, node.endpoint(), &source, &args).await {
                Ok(fetched) => {
                    println!("ticket  {}", node.ticket(fetched.root));
                    serve::serve_until_stopped(node).await
                }
                Err(e) => {
                    node.shutdown().await?;
                    Err(e)
                }
            }
        } else {
            let key = load_or_create_secret_key(&ctx.data_dir).context("loading the node key")?;
            let endpoint = bind_endpoint(key, ctx.config.relay()).await?;
            let result = fetch_and_export(&store, &endpoint, &source, &args).await;
            endpoint.close().await;
            result.map(drop)
        }
    })
    .await
}

async fn fetch_and_export(
    store: &Store,
    endpoint: &Endpoint,
    source: &Source,
    args: &FetchArgs,
) -> Result<Fetched> {
    let bar = ProgressBar::hidden();
    let fetched = fetch(
        store,
        endpoint,
        source,
        args.tag.as_deref(),
        &mut |p| match p {
            FetchProgress::Started { bytes, .. } if bytes > 0 => {
                bar.set_style(
                ProgressStyle::with_template(
                    "{bar:30} {binary_bytes}/{binary_total_bytes} {binary_bytes_per_sec} eta {eta}",
                )
                .expect("valid template"),
            );
                bar.set_length(bytes);
                bar.set_draw_target(ProgressDrawTarget::stderr());
            }
            FetchProgress::Started { .. } => {}
            FetchProgress::Received(n) => bar.set_position(n),
        },
    )
    .await;
    bar.finish_and_clear();
    let fetched = fetched.context("fetching")?;

    let out = target_path(args.out.as_deref(), &fetched.meta)?;
    ensure!(
        args.force || !out.exists(),
        "{} already exists; the version is stored as {:?}, so pass --force or use `export`",
        out.display(),
        fetched.tag
    );
    export(store, fetched.root, &out)
        .await
        .with_context(|| format!("exporting to {}", out.display()))?;
    report(&fetched, &out);
    Ok(fetched)
}

pub(super) fn report(fetched: &Fetched, out: &Path) {
    println!(
        "fetched {} ({}) as {:?}",
        fetched.meta.name,
        fmt_bytes(fetched.meta.total_len),
        fetched.tag
    );
    println!("root    {}", fetched.root);
    println!(
        "chunks  {} total: {} fetched ({}), {} reused ({})",
        fetched.meta.chunk_lens.len(),
        fetched.fetched_chunks,
        fmt_bytes(fetched.fetched_bytes),
        fetched.reused_chunks,
        fmt_bytes(fetched.reused_bytes)
    );
    for s in &fetched.served {
        let paths: Vec<String> = s.paths.iter().map(fmt_path).collect();
        println!(
            "from    {}  {} chunks ({})  via {}",
            s.provider,
            s.chunks,
            fmt_bytes(s.bytes),
            if paths.is_empty() {
                "unknown".into()
            } else {
                paths.join(", ")
            }
        );
    }
    for id in &fetched.unreachable {
        println!("skipped {id}  unreachable");
    }
    println!("wrote   {}", out.display());
}

fn fmt_path(addr: &TransportAddr) -> String {
    match addr {
        TransportAddr::Relay(url) => format!("relay {url}"),
        TransportAddr::Ip(addr) => format!("direct {addr}"),
        other => format!("{other:?}"),
    }
}
