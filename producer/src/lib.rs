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
//! ```

mod release;

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

use anyhow::Context;
use kurir_ai2_core::{CallMessage, FileTicket, Net, Store};
use kurir_ai2_proto::{Job, RunState, Step};
use tokio::{fs, sync::mpsc};
use uuid::Uuid;

use release::{answer, finish};

/// How often the folder is checked.
const SCAN_EVERY: Duration = Duration::from_secs(1);

/// How long a dead run rests before its file gets a new one.
const REVIVE_AFTER: Duration = Duration::from_secs(10 * 60);

pub struct Producer {
    store: Store,
    net: Net,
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
    /// Gets everything ready. `net` and `calls` come from `Net::start`.
    pub async fn start(
        store: Store,
        net: Net,
        calls: mpsc::Receiver<CallMessage>,
        folder: PathBuf,
        slip: Vec<Step>,
    ) -> anyhow::Result<Self> {
        for dir in ["in", "work", "done", "failed"] {
            let dir = folder.join(dir);
            fs::create_dir_all(&dir)
                .await
                .with_context(|| format!("can't create {}", dir.display()))?;
        }
        // Each run in work/ tags its file again when it's queued below.
        net.blobs.tags().delete_all().await?;
        // Apart from the scans, since a big file can keep one busy for a while.
        tokio::spawn(answer(calls, folder.clone()));
        Ok(Self {
            store,
            net,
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
        self.net.shutdown().await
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
            self.net.blobs.tags().delete(root.to_string()).await?;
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
            .net
            .blobs
            .blobs()
            .add_path(std::path::absolute(file.path())?)
            .with_named_tag(root.to_string())
            .await?;
        let payload = FileTicket {
            root,
            name: file.file_name().to_string_lossy().into_owned(),
            hash: blob.hash,
            source: self.net.endpoint.addr(),
        };
        self.store
            .enqueue(Job::new(root, self.slip.clone(), payload))
            .await
    }
}
