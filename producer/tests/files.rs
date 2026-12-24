//! Needs KURIR_AI_TEST_REDIS. See the README. iroh stays on 127.0.0.1.

use std::{path::Path, time::Duration};

use iroh::{Endpoint, EndpointId, SecretKey};
use kurir_ai_core::{FileTicket, Store, bind, fetch};
use kurir_ai_producer::Producer;
use kurir_ai_proto::{Step, Tags};
use kurir_ai_runner::Runner;
use tempfile::TempDir;
use uuid::Uuid;

async fn store() -> Store {
    let url = std::env::var("KURIR_AI_TEST_REDIS").expect("set KURIR_AI_TEST_REDIS (see README)");
    Store::connect(&url, format!("test-{}", Uuid::now_v7()))
        .await
        .unwrap()
        .with_timing(Duration::from_millis(100), Duration::from_secs(2))
}

async fn endpoint() -> Endpoint {
    bind(SecretKey::generate(), "127.0.0.1:0".parse().unwrap(), false)
        .await
        .unwrap()
}

fn slip(names: &[&str]) -> Vec<Step> {
    names
        .iter()
        .map(|name| Step {
            name: name.to_string(),
            needs: Default::default(),
        })
        .collect()
}

async fn start_producer(store: &Store, folder: &Path, steps: &[&str], allowed: EndpointId) {
    let producer = Producer::start(
        store.clone(),
        endpoint().await,
        folder.to_owned(),
        slip(steps),
        [allowed],
    )
    .await
    .unwrap();
    tokio::spawn(producer.run(std::future::pending()));
}

async fn wait_for_file(path: &Path) -> Vec<u8> {
    for _ in 0..300 {
        if let Ok(bytes) = std::fs::read(path) {
            return bytes;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{} never appeared", path.display());
}

#[tokio::test]
async fn dropped_file_reaches_the_worker() {
    let (store, dir) = (store().await, TempDir::new().unwrap());
    let worker = endpoint().await;
    start_producer(&store, dir.path(), &["fetch"], worker.id()).await;

    let dest = dir.path().join("fetched");
    let step_dest = dest.clone();
    let runner =
        Runner::new(store, "w", &Tags::default(), []).step("fetch", move |t: FileTicket| {
            let (worker, dest) = (worker.clone(), step_dest.clone());
            async move {
                fetch(&worker, &t, &dest).await?;
                Ok(t)
            }
        });
    tokio::spawn(runner.run(std::future::pending()));

    // Big enough to need many chunks.
    let bytes: Vec<u8> = (0..3_000_000u32).map(|i| (i * 7 % 251) as u8).collect();
    std::fs::write(dir.path().join("in/photo.bin"), &bytes).unwrap();
    assert!(wait_for_file(&dest).await == bytes, "the bytes differ");
}
