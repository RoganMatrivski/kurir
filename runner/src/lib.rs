//! The worker loop: take a ticket, run its current step, pass the ticket on.

use std::{
    collections::{BTreeSet, HashMap},
    fmt::Display,
    future::Future,
    panic::AssertUnwindSafe,
    sync::Arc,
};

use anyhow::Context;
use apalis::prelude::*;
use futures::{FutureExt, future::BoxFuture};
use kurir_ai_core::Store;
use kurir_ai_proto::{Job, Needs, RunState, Tags};
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

/// Why a step failed, which decides what happens next.
#[derive(Debug)]
pub enum StepError {
    /// Might work next time: peer offline, network down.
    Retry(anyhow::Error),
    /// Will never work: corrupt input.
    Fatal(anyhow::Error),
}

impl StepError {
    pub fn fatal(reason: impl Display) -> Self {
        Self::Fatal(anyhow::anyhow!("{reason}"))
    }
}

/// Plain `?` in a step means "try again", the safe default.
impl<E: Into<anyhow::Error>> From<E> for StepError {
    fn from(e: E) -> Self {
        Self::Retry(e.into())
    }
}

type StepFn<P> = Arc<dyn Fn(P) -> BoxFuture<'static, Result<P, StepError>> + Send + Sync>;

/// Runs steps. Steps only see `payload -> payload`, never Redis.
pub struct Runner<P> {
    store: Store,
    name: String,
    lanes: BTreeSet<Needs>,
    steps: HashMap<String, StepFn<P>>,
}

impl<P> Runner<P>
where
    P: Serialize + DeserializeOwned + Clone + Send + Sync + Unpin + 'static,
{
    /// Serves the `any` lane, plus every lane in `needs` that `tags` covers.
    /// `needs` usually comes from `NodeConfig::needs`.
    pub fn new<'a>(
        store: Store,
        name: impl Display,
        tags: &Tags,
        needs: impl IntoIterator<Item = &'a Needs>,
    ) -> Self {
        let covered = needs.into_iter().filter(|n| n.satisfied_by(tags)).cloned();
        Self {
            store,
            name: name.to_string(),
            lanes: covered.chain([Needs::default()]).collect(),
            steps: HashMap::new(),
        }
    }

    pub fn lanes(&self) -> impl Iterator<Item = &Needs> {
        self.lanes.iter()
    }

    /// Heavy CPU work belongs in `spawn_blocking`, or it stalls the heartbeat
    /// and other workers take this one for dead.
    pub fn step<F, Fut>(mut self, name: &str, run: F) -> Self
    where
        F: Fn(P) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<P, StepError>> + Send + 'static,
    {
        self.steps
            .insert(name.to_owned(), Arc::new(move |p| run(p).boxed()));
        self
    }

    /// Works until `shutdown` resolves, then finishes the jobs in hand.
    /// Runs one job per lane at a time, so a slow lane never blocks another.
    pub async fn run(
        self,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> anyhow::Result<()> {
        let steps = Arc::new(self.steps);
        let mut monitor = Monitor::new().should_restart(|_, _| true);
        for needs in self.lanes {
            let (store, name, steps) = (self.store.clone(), self.name.clone(), steps.clone());
            monitor = monitor.register(move |_restarts| {
                let (steps, handler_store) = (steps.clone(), store.clone());
                // A new name every start: apalis refuses one it still thinks is alive.
                WorkerBuilder::new(format!("{name}-{}", Uuid::now_v7()).as_str())
                    .backend(store.lane::<P>(&needs))
                    .concurrency(1)
                    .build(move |job: Job<P>| handle(handler_store.clone(), steps.clone(), job))
            });
        }
        monitor
            .run_with_signal(shutdown.map(Ok))
            .await
            .context("worker stopped")
    }
}

async fn handle<P>(
    store: Store,
    steps: Arc<HashMap<String, StepFn<P>>>,
    job: Job<P>,
) -> Result<(), BoxDynError>
where
    P: Serialize + DeserializeOwned + Clone + Send + Sync + Unpin + 'static,
{
    let step = job.current().ok_or_else(|| abort("empty slip"))?;
    store.set_status(&job, RunState::Running, None).await?;
    // A panic is a bug in the step, so trying again won't help.
    let result = AssertUnwindSafe(async {
        match steps.get(&step.name) {
            Some(run) => run(job.payload.clone()).await,
            None => Err(StepError::fatal("this worker has no code for the step")),
        }
    })
    .catch_unwind()
    .await
    .unwrap_or_else(|_| Err(StepError::fatal("the step panicked")));
    match result {
        Ok(payload) => {
            match job.next(payload) {
                Some(next) => store.enqueue(next).await?,
                None => store.set_status(&job, RunState::Finished, None).await?,
            }
            Ok(())
        }
        Err(StepError::Fatal(e)) => {
            let e = format!("{e:#}");
            store
                .set_status(&job, RunState::Fatal, Some(e.clone()))
                .await?;
            Err(abort(e))
        }
        Err(StepError::Retry(e)) => {
            let e = format!("{e:#}");
            store
                .set_status(&job, RunState::Queued, Some(e.clone()))
                .await?;
            Err(e.into())
        }
    }
}

/// An error apalis won't retry.
fn abort(reason: impl Into<BoxDynError>) -> BoxDynError {
    Box::new(AbortError::new(reason))
}
