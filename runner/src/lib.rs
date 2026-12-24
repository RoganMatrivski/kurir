//! The worker loop: take a ticket, run its current step, pass the ticket on.

use std::{
    collections::{BTreeSet, HashMap},
    convert::Infallible,
    fmt::Display,
    future::Future,
    panic::AssertUnwindSafe,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use apalis::prelude::*;
use futures::{FutureExt, future::BoxFuture};
use kurir_ai2_core::{MAX_TRIES, Store};
use kurir_ai2_proto::{Job, Needs, RunState, Tags, WorkerInfo};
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

const CLEAN_EVERY: Duration = Duration::from_secs(60 * 60);

type StepFn<P> = Arc<dyn Fn(P) -> BoxFuture<'static, Result<P, StepError>> + Send + Sync>;

/// Runs steps. Steps only see `payload -> payload`, never Redis.
pub struct Runner<P> {
    store: Store,
    info: WorkerInfo,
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
            info: WorkerInfo {
                name: format!("{name}-{}", Uuid::now_v7()),
                tags: tags.clone(),
            },
            lanes: covered.chain([Needs::default()]).collect(),
            steps: HashMap::new(),
        }
    }

    pub fn lanes(&self) -> impl Iterator<Item = &Needs> {
        self.lanes.iter()
    }

    /// A step normally runs once per run. It can run again if its worker dies
    /// after the effect but before returning, so effects must be safe to repeat:
    /// write to a path made from the run id, don't append.
    ///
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
        let upkeep = upkeep::<P>(self.store.clone(), self.info.clone(), self.lanes.clone());
        let mut monitor = Monitor::new().should_restart(|_, _| true);
        for needs in self.lanes {
            let (store, name, steps) = (self.store.clone(), self.info.name.clone(), steps.clone());
            monitor = monitor.register(move |_restarts| {
                let (steps, handler_store) = (steps.clone(), store.clone());
                // A new name every start: apalis refuses one it still thinks is alive.
                WorkerBuilder::new(format!("{name}-{}", Uuid::now_v7()).as_str())
                    .backend(store.lane::<P>(&needs))
                    .concurrency(1)
                    .build(move |job: Job<P>| handle(handler_store.clone(), steps.clone(), job))
            });
        }
        let result = tokio::select! {
            result = monitor.run_with_signal(shutdown.map(Ok)) => result,
            never = upkeep => match never {},
        };
        if let Err(e) = self.store.leave(&self.info).await {
            tracing::warn!("can't sign off, this worker will look alive for a bit: {e:#}");
        }
        result.context("worker stopped")
    }
}

/// Keeps telling the others this worker is alive, and clears out old jobs.
async fn upkeep<P>(store: Store, info: WorkerInfo, lanes: BTreeSet<Needs>) -> Infallible
where
    P: Serialize + DeserializeOwned + Send + Sync + Unpin + 'static,
{
    let mut cleaned: Option<Instant> = None;
    loop {
        if let Err(e) = store.announce(&info).await {
            tracing::warn!("can't tell Redis this worker is alive: {e:#}");
        }
        if cleaned.is_none_or(|at| at.elapsed() > CLEAN_EVERY) {
            cleaned = Some(Instant::now());
            for needs in &lanes {
                if let Err(e) = store.clean_lane::<P>(needs).await {
                    tracing::warn!("can't clear old jobs from {}: {e:#}", needs.lane());
                }
            }
        }
        tokio::time::sleep(store.dead_after() / 3).await;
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
    // A redelivered ticket whose step already ran: the last worker died between
    // finishing the step and telling Redis. Carry on from its result.
    if let Some(payload) = store.saved_result(&job).await? {
        return pass_on(&store, &job, payload).await;
    }

    let step = job.current().ok_or_else(|| abort("empty slip"))?;
    let tries = store.count_try(&job).await?;
    if tries > MAX_TRIES {
        // Every earlier try took the worker down with it.
        let e = format!("gave up after {MAX_TRIES} tries that never finished");
        store
            .set_status(&job, RunState::Dead, Some(e.clone()))
            .await?;
        return Err(abort(e));
    }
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
            store.save_result(&job, &payload).await?;
            pass_on(&store, &job, payload).await
        }
        Err(StepError::Fatal(e)) => {
            let e = format!("{e:#}");
            store
                .set_status(&job, RunState::Fatal, Some(e.clone()))
                .await?;
            Err(abort(e))
        }
        Err(StepError::Retry(e)) if tries == MAX_TRIES => {
            let e = format!("{e:#}");
            store
                .set_status(&job, RunState::Dead, Some(e.clone()))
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

/// Queues the next step, or ends the run. Fine to repeat.
async fn pass_on<P>(store: &Store, job: &Job<P>, payload: P) -> Result<(), BoxDynError>
where
    P: Serialize + DeserializeOwned + Send + Sync + Unpin + 'static,
{
    match job.next(payload) {
        Some(next) => store.enqueue(next).await?,
        None => store.set_status(job, RunState::Finished, None).await?,
    }
    Ok(())
}

/// An error apalis won't retry.
fn abort(reason: impl Into<BoxDynError>) -> BoxDynError {
    Box::new(AbortError::new(reason))
}
