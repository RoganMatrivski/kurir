use std::time::Duration;

use anyhow::Context;
use apalis_core::backend::Vacuum;
use kurir_ai2_proto::{Job, Needs, WorkerInfo, keys};
use redis::AsyncCommands;
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    Store,
    status::{KEEP_SECS, unix_now},
};

impl Store {
    /// Says a worker is alive. Repeat well within `dead_after`.
    pub async fn announce(&self, worker: &WorkerInfo) -> anyhow::Result<()> {
        let now = unix_now()?;
        let expires = now + self.dead_after().as_secs().max(1);
        let key = self.key(keys::WORKERS);
        let _: () = redis::pipe()
            .zadd(&key, serde_json::to_string(worker)?, expires)
            .zrembyscore(&key, "-inf", now)
            .query_async(&mut self.conn())
            .await?;
        Ok(())
    }

    /// Says a worker is going away, instead of letting it expire.
    pub async fn leave(&self, worker: &WorkerInfo) -> anyhow::Result<()> {
        let member = serde_json::to_string(worker)?;
        let _: () = self.conn().zrem(self.key(keys::WORKERS), member).await?;
        Ok(())
    }

    pub async fn live_workers(&self) -> anyhow::Result<Vec<WorkerInfo>> {
        let live: Vec<String> = self
            .conn()
            .zrangebyscore(self.key(keys::WORKERS), unix_now()?, "+inf")
            .await?;
        live.iter()
            .map(|w| serde_json::from_str(w).context("bad worker entry"))
            .collect()
    }

    /// Counts a try of this step before it runs, so tries that kill the worker
    /// count too. apalis only counts the ones that return.
    pub async fn count_try<P>(&self, job: &Job<P>) -> anyhow::Result<u32> {
        let key = self.key(&format!("tries:{}.{}", job.root, job.index));
        let (tries,) = redis::pipe()
            .incr(&key, 1)
            .expire(&key, KEEP_SECS as i64)
            .ignore()
            .query_async(&mut self.conn())
            .await?;
        Ok(tries)
    }

    /// What this step returned, if it already ran to the end.
    pub async fn saved_result<P: DeserializeOwned>(
        &self,
        job: &Job<P>,
    ) -> anyhow::Result<Option<P>> {
        let json: Option<String> = self.conn().get(self.result_key(job)).await?;
        Ok(json.map(|j| serde_json::from_str(&j)).transpose()?)
    }

    pub async fn save_result<P: Serialize>(&self, job: &Job<P>, result: &P) -> anyhow::Result<()> {
        let json = serde_json::to_string(result)?;
        let _: () = self
            .conn()
            .set_ex(self.result_key(job), json, KEEP_SECS)
            .await?;
        Ok(())
    }

    fn result_key<P>(&self, job: &Job<P>) -> String {
        self.key(&format!("result:{}.{}", job.root, job.index))
    }

    /// Deletes a lane's jobs that ended a while ago. apalis keeps them forever.
    pub async fn clean_lane<P>(&self, needs: &Needs) -> anyhow::Result<()>
    where
        P: Serialize + DeserializeOwned + Send + Sync + Unpin + 'static,
    {
        let mut lane = self.lane::<P>(needs);
        lane.vacuum_before(Duration::from_secs(KEEP_SECS)).await?;
        let old = unix_now()?.saturating_sub(KEEP_SECS);
        let config = lane.get_config();
        let _: () = redis::pipe()
            .zrembyscore(config.done_jobs_set(), "-inf", old)
            .zrembyscore(config.dead_jobs_set(), "-inf", old)
            .query_async(&mut self.conn())
            .await?;
        Ok(())
    }
}
