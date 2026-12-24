//! Needs KURIR_AI_TEST_REDIS. See the README.

use std::time::Duration;

use kurir_ai_core::Store;
use kurir_ai_proto::{Job, Needs, Step, Tags};
use kurir_ai_runner::Runner;
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

/// Each test gets its own key prefix, so they can run at the same time.
async fn store() -> Store {
    let url = std::env::var("KURIR_AI_TEST_REDIS").expect("set KURIR_AI_TEST_REDIS (see README)");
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
