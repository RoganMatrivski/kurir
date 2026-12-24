//! Lets Python run kurir-ai2's steps, through BoltFFI.
//!
//! BoltFFI keeps Python's lock (the GIL) during every call into this crate, and
//! a Python step can't run without it. So nothing exported may wait, except in
//! an `async fn`, which gives the lock back while it does.

use std::{
    path::PathBuf,
    sync::{Arc, LazyLock},
};

use anyhow::Context;
use boltffi::*;
use kurir_ai2_core::{FileTicket, Node, fetch, release};
use kurir_ai2_runner::{Runner, StepError as Failure};
use tokio::{fs, runtime::Runtime, sync::watch, task::spawn_blocking};
use tracing_subscriber::{Layer, filter::Targets, prelude::*};

boltffi::scaffolding!();

/// Lives as long as the process. Shutting it down would wait for steps while
/// Python's lock is held.
static RUNTIME: LazyLock<Runtime> =
    LazyLock::new(|| Runtime::new().expect("can't start the worker's threads"));

/// What a step works on.
#[data]
#[derive(Clone, Debug)]
pub struct RunFile {
    /// The run's id. It stays the same when a step is tried again.
    pub id: String,
    /// Only for showing to people. It comes from another machine, so never
    /// build a path from it. Use `folder`.
    pub name: String,
    /// The run's own folder. The file is in there as `input`.
    pub folder: String,
}

/// Why a step failed.
#[error]
#[derive(Clone, Debug)]
pub struct StepError {
    pub message: String,
    /// False if trying again can't help, like with a corrupt file.
    pub retry: bool,
}

/// An exception means "try again", like a plain `?` in a Rust step.
impl From<UnexpectedFfiCallbackError> for StepError {
    fn from(e: UnexpectedFfiCallbackError) -> Self {
        Self {
            message: e.0,
            retry: true,
        }
    }
}

/// Your steps. Several can run at the same time, each on its own thread.
#[export]
pub trait Steps: Send + Sync {
    /// Can run again for the same file if this worker dies halfway, so write
    /// to a path in `file.folder`, don't append.
    fn run(&self, step: String, file: RunFile) -> Result<(), StepError>;
}

/// A node that runs steps. It starts in the background, and stops when dropped.
#[export]
pub struct Worker {
    stop: watch::Sender<bool>,
    ended: watch::Receiver<Option<Result<(), String>>>,
}

#[export]
impl Worker {
    /// Runs the steps in `names` with `steps`. `fetch` and `release` are built
    /// in. Settings come from the usual places, see `Node::start`.
    pub fn new(names: Vec<String>, steps: Arc<dyn Steps>) -> Self {
        let (stop, stopped) = watch::channel(false);
        let (end, ended) = watch::channel(None);
        RUNTIME.spawn(async move {
            let result = work(names, steps, stopped).await;
            end.send_replace(Some(result.map_err(|e| format!("{e:#}"))));
        });
        Self { stop, ended }
    }

    /// Takes no new jobs. Returns at once, `wait` returns when the steps in
    /// hand are done.
    pub fn stop(&self) {
        self.stop.send_replace(true);
    }

    /// Returns when the worker has stopped, with an error if it broke.
    pub async fn wait(&self) -> Result<(), String> {
        let mut ended = self.ended.clone();
        let result = ended.wait_for(Option::is_some).await;
        result
            .map_or(None, |r| r.clone())
            .unwrap_or_else(|| Err("the worker crashed, its log says why".to_owned()))
    }
}

async fn stopped(mut stop: watch::Receiver<bool>) {
    // An error means the `Worker` is gone, so nobody could stop it anymore.
    let _ = stop.wait_for(|stop| *stop).await;
}

async fn work(
    names: Vec<String>,
    steps: Arc<dyn Steps>,
    stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    // iroh-docs syncs every 30 seconds and reports each time.
    let levels: Targets = "info,iroh_docs=error,iroh_util=warn".parse()?;
    let log = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    // Fails for the second worker in a process, which can use the first one's.
    let _ = tracing_subscriber::registry()
        .with(log.with_filter(levels))
        .try_init();

    let node = tokio::select! {
        node = Node::start() => node?,
        () = stopped(stop.clone()) => return Ok(()),
    };
    let storage = node.config.storage.as_ref();
    let storage = std::path::absolute(storage.context("`storage` isn't set")?)?;
    let folder = move |ticket: &FileTicket| storage.join(ticket.root.to_string());

    let (fetcher, releaser) = (node.net.endpoint.clone(), node.net.endpoint.clone());
    let inputs = folder.clone();
    let mut runner = Runner::new(node.store, node.name, &node.tags, node.config.needs())
        .step("fetch", move |ticket: FileTicket| {
            let (endpoint, dir): (_, PathBuf) = (fetcher.clone(), inputs(&ticket));
            async move {
                fs::create_dir_all(&dir).await?;
                fetch(&endpoint, &ticket, &dir.join("input")).await?;
                Ok(ticket)
            }
        })
        .step("release", move |ticket| {
            let endpoint = releaser.clone();
            async move {
                release(&endpoint, &ticket).await?;
                Ok(ticket)
            }
        });
    for name in names {
        let (steps, folder, step) = (steps.clone(), folder.clone(), name.clone());
        runner = runner.step(&name, move |ticket| {
            let (steps, step) = (steps.clone(), step.clone());
            let file = RunFile {
                id: ticket.root.to_string(),
                name: ticket.name.clone(),
                folder: folder(&ticket).to_string_lossy().into_owned(),
            };
            async move {
                // On its own thread, so a slow step can't stall the heartbeat.
                match spawn_blocking(move || steps.run(step, file)).await? {
                    Ok(()) => Ok(ticket),
                    Err(e) if e.retry => Err(Failure::Retry(anyhow::anyhow!(e.message))),
                    Err(e) => Err(Failure::fatal(e.message)),
                }
            }
        });
    }
    runner.run(stopped(stop)).await?;
    node.net.shutdown().await
}
