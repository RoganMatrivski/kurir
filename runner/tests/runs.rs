//! Needs KURIR_AI_TEST_REDIS. See the README.

use std::time::Duration;

use kurir_ai_core::Store;
use kurir_ai_proto::{Job, Step};
use kurir_ai_runner::Runner;
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

/// Each test gets its own key prefix, so they can run at the same time.
async fn store() -> Store {
    let url = std::env::var("KURIR_AI_TEST_REDIS").expect("set KURIR_AI_TEST_REDIS (see README)");
    Store::connect(&url, format!("test-{}", Uuid::now_v7()))
        .await
        .unwrap()
}

fn step(name: &str) -> Step {
    Step {
        name: name.into(),
        needs: Default::default(),
    }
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
    let runner = Runner::new(store.clone(), "w").step("upper", move |p: String| {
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
    let runner = Runner::new(store.clone(), "w")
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
