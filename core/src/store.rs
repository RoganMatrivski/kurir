use std::time::Duration;

use anyhow::Context;
use apalis::prelude::{TaskBuilder, TaskSink};
use apalis_redis::{Config, ConnectionManager, RedisStorage};
use kurir_ai2_proto::{Job, Needs, RunState};
use serde::{Serialize, de::DeserializeOwned};

/// How many times a step is tried before its run counts as dead.
pub const MAX_TRIES: u32 = 5;

/// A connection plus the key prefix everything is stored under.
#[derive(Clone)]
pub struct Store {
    conn: ConnectionManager,
    prefix: String,
    poll: Duration,
    dead_after: Duration,
}

impl Store {
    pub async fn connect(url: &str, prefix: impl Into<String>) -> anyhow::Result<Self> {
        let conn = apalis_redis::connect(url)
            .await
            .context("can't connect to Redis")?;
        Ok(Self {
            conn,
            prefix: prefix.into(),
            poll: Duration::from_secs(1),
            dead_after: Duration::from_secs(30),
        })
    }

    /// `poll` is how often an idle lane looks for work. `dead_after` is how long
    /// a silent worker keeps its jobs before the others take them.
    pub fn with_timing(mut self, poll: Duration, dead_after: Duration) -> Self {
        self.poll = poll;
        self.dead_after = dead_after;
        self
    }

    /// How long a silent worker counts as alive.
    pub fn dead_after(&self) -> Duration {
        self.dead_after
    }

    pub(crate) fn conn(&self) -> ConnectionManager {
        self.conn.clone()
    }

    pub(crate) fn key(&self, name: &str) -> String {
        format!("{}:{name}", self.prefix)
    }

    /// The apalis queue for a lane. Named explicitly: apalis's default is the
    /// Rust type name, so renaming a module would silently split the queue.
    pub fn lane<P>(&self, needs: &Needs) -> RedisStorage<Job<P>>
    where
        P: Serialize + DeserializeOwned + Send + Sync + Unpin + 'static,
    {
        let config = Config::default()
            .queue(self.key(&needs.lane()))
            // Never hold more jobs than are being worked on, so other workers can take them.
            .batch_size(1)
            // An idle apalis-redis worker only looks for work on its heartbeat, so
            // this is also the longest a job waits for one.
            .heartbeat_interval(self.poll)
            .missed_heartbeats(self.dead_after.div_duration_f64(self.poll).ceil() as usize);
        RedisStorage::new(self.conn.clone()).with_config(config)
    }

    /// Queues a ticket for its current step. Queuing the same step of the same
    /// run twice is harmless: the id is the same, and apalis-redis ignores ids
    /// it already has.
    pub async fn enqueue<P>(&self, job: Job<P>) -> anyhow::Result<()>
    where
        P: Serialize + DeserializeOwned + Send + Sync + Unpin + 'static,
    {
        let step = job.current().context("a job needs at least one step")?;
        // Status first: once the ticket is in, a worker may already be on it.
        self.write_status(&job, RunState::Queued, None, true)
            .await?;
        let mut lane = self.lane::<P>(&step.needs);
        let id = format!("{}.{}", job.root, job.index);
        let task = TaskBuilder::new(job)
            .task_id(id.into())
            // The runner counts tries itself (see `count_try`), so apalis never gives up first.
            .max_attempts(1_000_000)
            .build();
        lane.push_task(task).await.context("can't queue the job")
    }
}
