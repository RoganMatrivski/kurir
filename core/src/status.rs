use std::{
    sync::LazyLock,
    time::{SystemTime, UNIX_EPOCH},
};

use kurir_ai2_proto::{Job, RunState, RunStatus, keys};
use redis::{AsyncCommands, Script};
use uuid::Uuid;

use crate::Store;

/// How long finished runs stay visible.
pub(crate) const KEEP_SECS: u64 = 7 * 24 * 60 * 60;

pub(crate) fn unix_now() -> anyhow::Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}

static SET_STATUS: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("../lua/set_status.lua")));

impl Store {
    /// Records where `job` is. Ignored if its run has already moved past this step.
    pub async fn set_status<P>(
        &self,
        job: &Job<P>,
        state: RunState,
        error: Option<String>,
    ) -> anyhow::Result<()> {
        self.write_status(job, state, error, false).await
    }

    pub(crate) async fn write_status<P>(
        &self,
        job: &Job<P>,
        state: RunState,
        error: Option<String>,
        just_queued: bool,
    ) -> anyhow::Result<()> {
        let step = job.current();
        let status = RunStatus {
            state,
            step: step.map(|s| s.name.clone()).unwrap_or_default(),
            index: job.index,
            needs: step.map(|s| s.needs.clone()).unwrap_or_default(),
            error,
        };
        let _: u32 = SET_STATUS
            .key(self.key(&keys::status(job.root)))
            .key(self.key(keys::RUNS))
            .arg(serde_json::to_string(&status)?)
            .arg(job.index)
            .arg(just_queued as u8)
            .arg(job.root.to_string())
            .arg(unix_now()?)
            .arg(KEEP_SECS)
            .invoke_async(&mut self.conn())
            .await?;
        Ok(())
    }

    pub async fn status(&self, root: Uuid) -> anyhow::Result<Option<RunStatus>> {
        let json: Option<String> = self.conn().get(self.key(&keys::status(root))).await?;
        Ok(json.map(|j| serde_json::from_str(&j)).transpose()?)
    }

    /// The runs that changed last, newest first.
    pub async fn recent_runs(&self, limit: usize) -> anyhow::Result<Vec<(Uuid, RunStatus)>> {
        let roots: Vec<String> = self
            .conn()
            .zrevrange(self.key(keys::RUNS), 0, limit as isize - 1)
            .await?;
        let mut runs = Vec::with_capacity(roots.len());
        for root in roots {
            let root = root.parse()?;
            // Missing means it expired between the two reads.
            if let Some(status) = self.status(root).await? {
                runs.push((root, status));
            }
        }
        Ok(runs)
    }
}
