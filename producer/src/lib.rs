//! Watches a folder and turns each file into a run. The bytes stay here until
//! a worker asks for them.
//!
//! The folder is the producer's only state, so a restart just reads it again:
//!
//! ```text
//! in/             drop files here
//! work/<root>/    has a run in progress
//! done/<root>/    finished and released
//! failed/<root>/  bad input, with the reason in kurir-error.txt
//! blobs/          copies being served to workers
//! ```

mod allow;
mod release;

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use anyhow::Context;
use iroh::{Endpoint, EndpointId, protocol::Router};
use iroh_blobs::{
    BlobsProtocol,
    store::{
        GcConfig,
        fs::{FsStore, options::Options},
    },
};
use irpc_iroh::IrohProtocol;
use kurir_ai2_core::{CALL_ALPN, Call, FileTicket, Store};
use kurir_ai2_proto::{Job, RunState, Step};
use tokio::{fs, sync::mpsc};
use uuid::Uuid;

use allow::Allow;
use release::{answer, finish};

/// How often the folder is checked.
const SCAN_EVERY: Duration = Duration::from_secs(1);

/// How long a dead run rests before its file gets a new one.
const REVIVE_AFTER: Duration = Duration::from_secs(10 * 60);

pub struct Producer {
    store: Store,
    router: Router,
    blobs: FsStore,
    folder: PathBuf,
    slip: Vec<Step>,
    /// Size and time of each file in `in/` at the last scan.
    seen: HashMap<PathBuf, (u64, SystemTime)>,
    /// Runs queued since this process started.
    queued: HashSet<Uuid>,
    /// Dead runs, and when this process first noticed.
    dead: HashMap<Uuid, Instant>,
    revive_after: Duration,
}

impl Producer {
    /// Starts serving. Only the nodes in `allowed` may fetch and release files.
    pub async fn start(
        store: Store,
        endpoint: Endpoint,
        folder: PathBuf,
        slip: Vec<Step>,
        allowed: impl IntoIterator<Item = EndpointId>,
    ) -> anyhow::Result<Self> {
        for dir in ["in", "work", "done", "failed"] {
            let dir = folder.join(dir);
            fs::create_dir_all(&dir)
                .await
                .with_context(|| format!("can't create {}", dir.display()))?;
        }
        let root = std::path::absolute(folder.join("blobs"))?;
        let mut options = Options::new(&root);
        options.gc = Some(GcConfig {
            interval: Duration::from_secs(300),
            add_protected: None,
        });
        let blobs = FsStore::load_with_opts(root.join("blobs.db"), options)
            .await
            .map_err(|e| anyhow::anyhow!("can't open the blob store: {e:#}"))?;
        // Each run in work/ tags its file again when it's queued below.
        blobs.tags().delete_all().await?;
        let nodes = Arc::new(allowed.into_iter().collect::<HashSet<_>>());
        let (calls, incoming) = mpsc::channel(16);
        // Apart from the scans, since a big file can keep one busy for a while.
        tokio::spawn(answer(incoming, folder.clone()));
        let router = Router::builder(endpoint)
            .accept(
                iroh_blobs::ALPN,
                Allow {
                    nodes: nodes.clone(),
                    inner: BlobsProtocol::new(&blobs, None),
                },
            )
            .accept(
                CALL_ALPN,
                Allow {
                    nodes,
                    inner: IrohProtocol::<Call>::with_sender(calls),
                },
            )
            .spawn();
        Ok(Self {
            store,
            router,
            blobs,
            folder,
            slip,
            seen: HashMap::new(),
            queued: HashSet::new(),
            dead: HashMap::new(),
            revive_after: REVIVE_AFTER,
        })
    }

    /// Changes how long a dead run rests before it's tried again.
    pub fn revive_after(mut self, rest: Duration) -> Self {
        self.revive_after = rest;
        self
    }

    /// Works until `shutdown` resolves.
    pub async fn run(mut self, shutdown: impl Future<Output = ()>) -> anyhow::Result<()> {
        tokio::pin!(shutdown);
        let mut ticks = tokio::time::interval(SCAN_EVERY);
        loop {
            tokio::select! {
                () = &mut shutdown => break,
                _ = ticks.tick() => {}
            }
            // One bad scan, like Redis being away, must not stop the producer.
            if let Err(e) = self.scan().await {
                tracing::warn!("scan failed, trying again: {e:#}");
            }
        }
        self.router.shutdown().await?;
        self.blobs.shutdown().await?;
        Ok(())
    }

    async fn scan(&mut self) -> anyhow::Result<()> {
        self.take_in().await?;
        let mut active = HashSet::new();
        let mut dirs = fs::read_dir(self.folder.join("work")).await?;
        while let Some(dir) = dirs.next_entry().await? {
            let Some(root) = dir.file_name().to_str().and_then(|n| n.parse().ok()) else {
                continue;
            };
            active.insert(root);
            if let Err(e) = self.check_run(root, &dir.path()).await {
                tracing::warn!(%root, "can't handle this run now: {e:#}");
            }
        }
        // Released runs no longer need their copy.
        for root in self.queued.clone().difference(&active) {
            self.blobs.tags().delete(root.to_string()).await?;
            self.queued.remove(root);
        }
        Ok(())
    }

    /// Gives each file in `in/` a run, once it has stopped changing.
    ///
    /// shortcut: a copy that stalls for a whole scan looks finished. Write
    /// elsewhere and rename into `in/` if that can happen.
    async fn take_in(&mut self) -> anyhow::Result<()> {
        let mut seen = HashMap::new();
        let mut files = fs::read_dir(self.folder.join("in")).await?;
        while let Some(file) = files.next_entry().await? {
            let meta = file.metadata().await?;
            if !meta.is_file() {
                continue;
            }
            let path = file.path();
            let state = (meta.len(), meta.modified()?);
            if self.seen.get(&path) != Some(&state) {
                seen.insert(path, state);
                continue;
            }
            let dir = self.folder.join("work").join(Uuid::now_v7().to_string());
            fs::create_dir(&dir).await?;
            if let Err(e) = fs::rename(&path, dir.join(file.file_name())).await {
                // Most likely still open in another program.
                tracing::debug!("can't take {} yet: {e}", path.display());
                fs::remove_dir(&dir).await?;
                seen.insert(path, state);
            }
        }
        self.seen = seen;
        Ok(())
    }

    async fn check_run(&mut self, root: Uuid, dir: &Path) -> anyhow::Result<()> {
        // Also after a restart, since the last one may have died before
        // queuing. Queuing a run twice does nothing.
        if !self.queued.contains(&root) {
            self.enqueue(root, dir).await?;
            self.queued.insert(root);
        }
        let Some(status) = self.store.status(root).await? else {
            return Ok(());
        };
        match status.state {
            RunState::Queued | RunState::Running => {}
            // Usually released already. This covers slips without that step.
            RunState::Finished => finish(&self.folder, root, "done").await?,
            RunState::Fatal => {
                finish(&self.folder, root, "failed").await?;
                let dir = self.folder.join("failed").join(root.to_string());
                let reason = status.error.unwrap_or_default();
                fs::write(dir.join("kurir-error.txt"), reason).await?;
            }
            RunState::Dead => {
                let since = *self.dead.entry(root).or_insert_with(Instant::now);
                if since.elapsed() >= self.revive_after {
                    // A new run id, since the old one is used up. The next scan queues it.
                    let new = self.folder.join("work").join(Uuid::now_v7().to_string());
                    fs::rename(dir, new).await?;
                    self.dead.remove(&root);
                }
            }
        }
        Ok(())
    }

    async fn enqueue(&self, root: Uuid, dir: &Path) -> anyhow::Result<()> {
        let file = fs::read_dir(dir)
            .await?
            .next_entry()
            .await?
            .context("the run's folder is empty")?;
        // The tag keeps the copy until the run is over.
        let blob = self
            .blobs
            .blobs()
            .add_path(std::path::absolute(file.path())?)
            .with_named_tag(root.to_string())
            .await?;
        let payload = FileTicket {
            root,
            name: file.file_name().to_string_lossy().into_owned(),
            hash: blob.hash,
            source: self.router.endpoint().addr(),
        };
        self.store
            .enqueue(Job::new(root, self.slip.clone(), payload))
            .await
    }
}
