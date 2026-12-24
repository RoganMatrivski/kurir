use std::time::Duration;

use anyhow::Context;
use apalis::prelude::{TaskBuilder, TaskSink};
use apalis_redis::{Config, ConnectionManager, RedisStorage};
use kurir_ai_proto::{Job, Needs};
use serde::{Serialize, de::DeserializeOwned};

/// How many times a step is tried before its run counts as dead.
pub const MAX_TRIES: u32 = 5;

/// A connection plus the key prefix everything is stored under.
#[derive(Clone)]
pub struct Store {
    conn: ConnectionManager,
    prefix: String,
    heartbeat: Duration,
}

impl Store {
    pub async fn connect(url: &str, prefix: impl Into<String>) -> anyhow::Result<Self> {
        let conn = apalis_redis::connect(url)
            .await
            .context("can't connect to Redis")?;
        Ok(Self {
            conn,
            prefix: prefix.into(),
            heartbeat: Duration::from_secs(10),
        })
    }

    /// How often workers say they're alive. One that misses three in a row
    /// loses its jobs to the others.
    pub fn with_heartbeat(mut self, heartbeat: Duration) -> Self {
        self.heartbeat = heartbeat;
        self
    }

    /// The apalis queue for a lane. Named explicitly: apalis's default is the
    /// Rust type name, so renaming a module would silently split the queue.
    pub fn lane<P>(&self, needs: &Needs) -> RedisStorage<Job<P>>
    where
        P: Serialize + DeserializeOwned + Send + Sync + Unpin + 'static,
    {
        let config = Config::default()
            .queue(format!("{}:{}", self.prefix, needs.lane()))
            // Never hold more jobs than are being worked on, so other workers can take them.
            .batch_size(1)
            .heartbeat_interval(self.heartbeat)
            .missed_heartbeats(3);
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
        let mut lane = self.lane::<P>(&step.needs);
        let id = format!("{}.{}", job.root, job.index);
        let task = TaskBuilder::new(job)
            .task_id(id.into())
            .max_attempts(MAX_TRIES as usize)
            .build();
        lane.push_task(task).await.context("can't queue the job")
    }
}
