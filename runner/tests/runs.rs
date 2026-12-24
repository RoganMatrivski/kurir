//! Needs KURIR_AI2_TEST_REDIS. See the README.

use std::{sync::Arc, time::Duration};

use kurir_ai2_core::{MAX_TRIES, Store};
use kurir_ai2_proto::{Job, Needs, RunState, RunStatus, Step, Tags};
use kurir_ai2_runner::{Runner, StepError};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};
use uuid::Uuid;

/// Each test gets its own key prefix, so they can run at the same time.
async fn store() -> Store {
    let url = std::env::var("KURIR_AI2_TEST_REDIS").expect("set KURIR_AI2_TEST_REDIS (see README)");
    Store::connect(&url, format!("test-{}", Uuid::now_v7()))
        .await
        .unwrap()
        .with_timing(Duration::from_millis(100), Duration::from_secs(2))
}

fn step(name: &str) -> Step {
    step_needing(name, &[])
}

fn step_needing(name: &str, needs: &[&str]) -> Step {
    Step {
        name: name.into(),
        needs: Needs(needs.iter().map(|t| t.parse().unwrap()).collect()),
    }
}

fn tags(tags: &[&str]) -> Tags {
    Tags(tags.iter().map(|t| t.parse().unwrap()).collect())
}

async fn recv(rx: &mut mpsc::UnboundedReceiver<String>) -> String {
    timeout(Duration::from_secs(15), rx.recv())
        .await
        .expect("nothing arrived in time")
        .unwrap()
}

async fn wait_until(store: &Store, root: Uuid, wanted: impl Fn(&RunStatus) -> bool) -> RunStatus {
    timeout(Duration::from_secs(15), async {
        loop {
            if let Some(status) = store.status(root).await.unwrap()
                && wanted(&status)
            {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the run never got there")
}

#[tokio::test]
async fn one_step_runs() {
    let store = store().await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let runner = Runner::new(store.clone(), "w", &tags(&[]), []).step("upper", move |p: String| {
        let tx = tx.clone();
        async move {
            tx.send(p.to_uppercase())?;
            Ok(p)
        }
    });
    tokio::spawn(runner.run(std::future::pending()));

    let job = Job::new(Uuid::now_v7(), vec![step("upper")], "hello".to_owned());
    store.enqueue(job).await.unwrap();
    assert_eq!(recv(&mut rx).await, "HELLO");
}

#[tokio::test]
async fn slip_runs_in_order() {
    let store = store().await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let runner = Runner::new(store.clone(), "w", &tags(&[]), [])
        .step("upper", |p: String| async move { Ok(p.to_uppercase()) })
        .step("reverse", move |p: String| {
            let tx = tx.clone();
            async move {
                let out: String = p.chars().rev().collect();
                tx.send(out.clone())?;
                Ok(out)
            }
        });
    tokio::spawn(runner.run(std::future::pending()));

    let slip = vec![step("upper"), step("reverse")];
    let job = Job::new(Uuid::now_v7(), slip, "hello".to_owned());
    store.enqueue(job).await.unwrap();
    assert_eq!(recv(&mut rx).await, "OLLEH");
}

#[tokio::test]
async fn tags_decide_the_lanes() {
    let needs = [
        step_needing("a", &["arch:arm64"]).needs,
        step_needing("b", &["gpu:cuda"]).needs,
    ];
    let runner = Runner::<String>::new(store().await, "w", &tags(&["arch:arm64"]), &needs);
    let lanes: Vec<_> = runner.lanes().map(Needs::lane).collect();
    assert_eq!(lanes, ["q:any", "q:arch:arm64"]);
}

/// any -> arm64 -> any, with two workers. Only the arm64 one may run the middle step.
#[tokio::test]
async fn ticket_hops_to_the_worker_that_can_run_it() {
    let store = store().await;
    let slip = vec![
        step("start"),
        step_needing("middle", &["arch:arm64"]),
        step("end"),
    ];
    let (tx, mut rx) = mpsc::unbounded_channel();
    for (name, tag) in [("intel", "arch:x86_64"), ("arm", "arch:arm64")] {
        let tx = tx.clone();
        let needs = slip.iter().map(|s| &s.needs);
        let runner = Runner::new(store.clone(), name, &tags(&[tag]), needs)
            .step("start", |p: String| async move { Ok(p) })
            .step("middle", move |p| async move { Ok(format!("{p} {name}")) })
            .step("end", move |p| {
                let tx = tx.clone();
                async move {
                    tx.send(p.clone())?;
                    Ok(p)
                }
            });
        tokio::spawn(runner.run(std::future::pending()));
    }
    for i in 0..10 {
        let job = Job::new(Uuid::now_v7(), slip.clone(), format!("job{i}"));
        store.enqueue(job).await.unwrap();
    }
    for _ in 0..10 {
        let out = recv(&mut rx).await;
        assert!(out.ends_with(" arm"), "{out}");
    }
}

#[tokio::test]
async fn status_follows_the_run() {
    let store = store().await;
    let gate = Arc::new(Notify::new());
    let step_gate = gate.clone();
    let runner = Runner::new(store.clone(), "w", &tags(&[]), [])
        .step("first", |p: String| async move { Ok(p) })
        .step("second", move |p| {
            let gate = step_gate.clone();
            async move {
                gate.notified().await;
                Ok(p)
            }
        });
    tokio::spawn(runner.run(std::future::pending()));

    let first = Job::new(
        Uuid::now_v7(),
        vec![step("first"), step("second")],
        String::new(),
    );
    store.enqueue(first.clone()).await.unwrap();
    let status = wait_until(&store, first.root, |s| {
        s.state == RunState::Running && s.index == 1
    })
    .await;
    assert_eq!(status.step, "second");

    // An old ticket coming back must not move the run backwards.
    store
        .set_status(&first, RunState::Running, None)
        .await
        .unwrap();
    assert_eq!(store.status(first.root).await.unwrap(), Some(status));

    gate.notify_one();
    wait_until(&store, first.root, |s| s.state == RunState::Finished).await;
    let runs = store.recent_runs(10).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].0, first.root);
}

#[tokio::test]
async fn bad_input_and_panics_are_fatal() {
    let store = store().await;
    let runner = Runner::new(store.clone(), "w", &tags(&[]), [])
        .step("bad", |_: String| async {
            Err(StepError::fatal("not an image"))
        })
        .step("panics", |_| async { panic!("bug") });
    tokio::spawn(runner.run(std::future::pending()));

    for (name, error) in [
        ("bad", "not an image"),
        ("panics", "the step panicked"),
        ("missing", "this worker has no code for the step"),
    ] {
        let job = Job::new(Uuid::now_v7(), vec![step(name)], String::new());
        store.enqueue(job.clone()).await.unwrap();
        let status = wait_until(&store, job.root, |s| s.state.is_over()).await;
        assert_eq!(status.state, RunState::Fatal, "{name}");
        assert_eq!(status.error.as_deref(), Some(error));
    }
}

#[tokio::test]
async fn failing_step_is_retried_then_dead() {
    let store = store().await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let runner = Runner::new(store.clone(), "w", &tags(&[]), []).step("down", move |_: String| {
        let tx = tx.clone();
        async move {
            tx.send(())?;
            Err(anyhow::anyhow!("peer offline").into())
        }
    });
    tokio::spawn(runner.run(std::future::pending()));

    let job = Job::new(Uuid::now_v7(), vec![step("down")], String::new());
    store.enqueue(job.clone()).await.unwrap();
    let status = wait_until(&store, job.root, |s| s.state.is_over()).await;
    assert_eq!(status.state, RunState::Dead);
    assert_eq!(status.error.as_deref(), Some("peer offline"));
    let mut tries = 0;
    while rx.try_recv().is_ok() {
        tries += 1;
    }
    assert_eq!(tries, MAX_TRIES);
}

/// The first worker dies mid-step. The second one takes the job over.
#[tokio::test]
async fn killed_worker_loses_its_job_to_another() {
    let store = store().await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let hang = Runner::new(store.clone(), "dies", &tags(&[]), []).step("work", move |_: String| {
        let tx = tx.clone();
        async move {
            tx.send("started".to_owned())?;
            std::future::pending().await
        }
    });
    let dies = tokio::spawn(hang.run(std::future::pending()));
    let job = Job::new(Uuid::now_v7(), vec![step("work")], String::new());
    store.enqueue(job.clone()).await.unwrap();
    recv(&mut rx).await;
    dies.abort();

    let lives = Runner::new(store.clone(), "lives", &tags(&[]), [])
        .step("work", |p: String| async move { Ok(p) });
    tokio::spawn(lives.run(std::future::pending()));
    let status = wait_until(&store, job.root, |s| s.state.is_over()).await;
    assert_eq!(status.state, RunState::Finished);
}

#[tokio::test]
async fn job_that_keeps_killing_workers_is_dead() {
    let store = store().await;
    let job = Job::new(Uuid::now_v7(), vec![step("work")], String::new());
    // What a worker does right before the step takes it down.
    for _ in 0..MAX_TRIES {
        store.count_try(&job).await.unwrap();
    }
    let runner = Runner::new(store.clone(), "w", &tags(&[]), [])
        .step("work", |p: String| async move { Ok(p) });
    tokio::spawn(runner.run(std::future::pending()));
    store.enqueue(job.clone()).await.unwrap();
    let status = wait_until(&store, job.root, |s| s.state.is_over()).await;
    assert_eq!(status.state, RunState::Dead);
}

#[tokio::test]
async fn workers_show_up_and_sign_off() {
    let store = store().await;
    let stop = Arc::new(Notify::new());
    let signal = stop.clone();
    let runner = Runner::<String>::new(store.clone(), "gpu", &tags(&["gpu:cuda"]), []);
    let running = tokio::spawn(runner.run(async move { signal.notified().await }));

    let job = Job::new(
        Uuid::now_v7(),
        vec![step_needing("ocr", &["gpu:amd"])],
        String::new(),
    );
    store.enqueue(job.clone()).await.unwrap();
    let live = timeout(Duration::from_secs(5), async {
        loop {
            let live = store.live_workers().await.unwrap();
            if !live.is_empty() {
                return live;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(live[0].tags, tags(&["gpu:cuda"]));
    assert!(
        store
            .status(job.root)
            .await
            .unwrap()
            .unwrap()
            .is_stuck(&live)
    );

    stop.notify_one();
    timeout(Duration::from_secs(5), running)
        .await
        .expect("the worker didn't stop")
        .unwrap()
        .unwrap();
    assert!(store.live_workers().await.unwrap().is_empty());
}

/// A worker finishes a step, queues the next one, and dies before telling
/// Redis. Recovery puts the finished ticket back in the queue, as done here.
#[tokio::test]
async fn crash_before_ack_repeats_nothing() {
    let store = store().await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut runner = Runner::new(store.clone(), "w", &tags(&[]), []);
    for name in ["first", "second"] {
        let tx = tx.clone();
        runner = runner.step(name, move |p: String| {
            let tx = tx.clone();
            async move {
                tx.send(name.to_owned())?;
                Ok(p)
            }
        });
    }
    tokio::spawn(runner.run(std::future::pending()));
    let slip = vec![step("first"), step("second")];
    let job = Job::new(Uuid::now_v7(), slip, String::new());
    store.enqueue(job.clone()).await.unwrap();
    wait_until(&store, job.root, |s| s.state.is_over()).await;

    let mut lane = store.lane::<String>(&Needs::default());
    let queue = lane.get_config().active_jobs_list();
    for index in [0, 1] {
        let _: () = redis::cmd("RPUSH")
            .arg(&queue)
            .arg(format!("{}.{index}", job.root))
            .query_async(lane.get_connection())
            .await
            .unwrap();
    }
    // A new job behind them shows when the old tickets are through.
    let last = Job::new(Uuid::now_v7(), vec![step("second")], String::new());
    store.enqueue(last.clone()).await.unwrap();
    wait_until(&store, last.root, |s| s.state.is_over()).await;

    let mut ran = vec![];
    while let Ok(name) = rx.try_recv() {
        ran.push(name);
    }
    assert_eq!(ran, ["first", "second", "second"]);
    let status = store.status(job.root).await.unwrap().unwrap();
    assert_eq!(status.state, RunState::Finished);
}
