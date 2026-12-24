//! The smallest complete kurir-ai2 app: fetch -> upper -> release.
//!
//! `echo producer` and `echo worker` read the same kind of config file, see
//! `kurir-ai2.example.toml`. Results land in `<storage>/<run id>/output`.

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use kurir_ai2_core::{FileTicket, Node, fetch, release};
use kurir_ai2_producer::Producer;
use kurir_ai2_runner::{Runner, StepError};
use tokio::{fs, io::AsyncWriteExt};
use tracing_subscriber::{Layer, filter::Targets, prelude::*};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // iroh-docs syncs every 30 seconds and reports each time.
    let levels: Targets = "info,iroh_docs=error,iroh_util=warn".parse()?;
    let log = tracing_subscriber::fmt::layer().with_filter(levels);
    tracing_subscriber::registry().with(log).init();
    match std::env::args().nth(1).as_deref() {
        Some("producer") => producer(Node::start().await?).await,
        Some("worker") => worker(Node::start().await?).await,
        _ => bail!("usage: echo <producer|worker>"),
    }
}

async fn stop() {
    let _ = tokio::signal::ctrl_c().await;
}

async fn producer(node: Node) -> anyhow::Result<()> {
    let slip = node.config.slips.get("echo").context("no `echo` slip")?;
    let folder = node.config.folder.as_ref().context("`folder` isn't set")?;
    Producer::start(
        node.store,
        node.net,
        node.calls,
        PathBuf::from(folder),
        slip.clone(),
    )
    .await?
    .run(stop())
    .await
}

async fn worker(node: Node) -> anyhow::Result<()> {
    let storage = node.config.storage.as_ref();
    let storage = PathBuf::from(storage.context("`storage` isn't set")?);
    let (fetcher, releaser) = (node.net.endpoint.clone(), node.net.endpoint.clone());
    let (inputs, outputs) = (storage.clone(), storage);
    Runner::new(node.store, node.name, &node.tags, node.config.needs())
        .step("fetch", move |ticket: FileTicket| {
            let (endpoint, dir) = (fetcher.clone(), run_dir(&inputs, &ticket));
            async move {
                fs::create_dir_all(&dir).await?;
                fetch(&endpoint, &ticket, &dir.join("input")).await?;
                Ok(ticket)
            }
        })
        .step("upper", move |ticket| {
            let dir = run_dir(&outputs, &ticket);
            async move {
                let text = String::from_utf8(fs::read(dir.join("input")).await?)
                    .map_err(|_| StepError::fatal("the file isn't text"))?;
                save(&dir.join("output"), text.to_uppercase().as_bytes()).await?;
                Ok(ticket)
            }
        })
        .step("release", move |ticket| {
            let endpoint = releaser.clone();
            async move {
                release(&endpoint, &ticket).await?;
                Ok(ticket)
            }
        })
        .run(stop())
        .await?;
    node.net.shutdown().await
}

fn run_dir(storage: &Path, ticket: &FileTicket) -> PathBuf {
    storage.join(ticket.root.to_string())
}

/// All or nothing, and on disk when this returns, since `release` comes next.
async fn save(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let part = path.with_extension("part");
    let mut file = fs::File::create(&part).await?;
    file.write_all(bytes).await?;
    file.sync_all().await?;
    fs::rename(part, path).await?;
    Ok(())
}
