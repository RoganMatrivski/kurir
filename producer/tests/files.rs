//! Needs KURIR_AI2_TEST_REDIS. See the README. iroh stays on 127.0.0.1.

use std::{path::Path, sync::Arc, time::Duration};

use iroh::{Endpoint, EndpointId, SecretKey};
use kurir_ai2_core::{FileTicket, Net, Store, fetch, release};
use kurir_ai2_producer::Producer;
use kurir_ai2_proto::{Step, Tags};
use kurir_ai2_runner::{Runner, StepError};
use tempfile::TempDir;
use tokio::sync::Notify;
use uuid::Uuid;

async fn store() -> Store {
    let url = std::env::var("KURIR_AI2_TEST_REDIS").expect("set KURIR_AI2_TEST_REDIS (see README)");
    Store::connect(&url, format!("test-{}", Uuid::now_v7()))
        .await
        .unwrap()
        .with_timing(Duration::from_millis(100), Duration::from_secs(2))
}

/// A node that isn't a producer. `folder` is any folder it can keep its data in.
async fn node(folder: &Path, key: SecretKey, peers: &[EndpointId]) -> Endpoint {
    let data = folder.join(format!("data-{}", key.public()));
    let addr = "127.0.0.1:0".parse().unwrap();
    let (net, _) = Net::start(key, addr, false, &data, peers.to_vec())
        .await
        .unwrap();
    net.endpoint.clone()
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

/// Starts a producer and one worker that know each other. Returns the
/// worker's endpoint and the producer's id.
async fn start_producer(store: &Store, folder: &Path, steps: &[&str]) -> (Endpoint, EndpointId) {
    let (key, worker_key) = (SecretKey::generate(), SecretKey::generate());
    let id = key.public();
    let addr = "127.0.0.1:0".parse().unwrap();
    let data = folder.join("data");
    let (net, calls) = Net::start(key, addr, false, &data, [worker_key.public()])
        .await
        .unwrap();
    let producer = Producer::start(store.clone(), net, calls, folder.to_owned(), slip(steps))
        .await
        .unwrap()
        .revive_after(Duration::ZERO);
    tokio::spawn(producer.run(std::future::pending()));
    (node(folder, worker_key, &[id]).await, id)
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
    let (worker, _) = start_producer(&store, dir.path(), &["fetch"]).await;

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

/// The names of the files under `folder/<any run>/`.
fn files_in(folder: &Path) -> Vec<String> {
    let runs = std::fs::read_dir(folder).unwrap();
    runs.flat_map(|run| std::fs::read_dir(run.unwrap().path()).unwrap())
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .collect()
}

async fn wait_for_name(folder: &Path, name: &str) {
    for _ in 0..300 {
        if files_in(folder) == [name] {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{name} never reached {}", folder.display());
}

#[tokio::test]
async fn file_is_done_only_after_release() {
    let (store, dir) = (store().await, TempDir::new().unwrap());
    let (worker, _) = start_producer(&store, dir.path(), &["hold", "release"]).await;
    let (reached, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (step_reached, step_go) = (reached.clone(), go.clone());
    let runner = Runner::new(store, "w", &Tags::default(), [])
        .step("hold", move |t: FileTicket| {
            let (reached, go) = (step_reached.clone(), step_go.clone());
            async move {
                reached.notify_one();
                go.notified().await;
                Ok(t)
            }
        })
        .step("release", move |t| {
            let worker = worker.clone();
            async move {
                release(&worker, &t).await?;
                // Saying it twice is fine.
                release(&worker, &t).await?;
                Ok(t)
            }
        });
    tokio::spawn(runner.run(std::future::pending()));

    std::fs::write(dir.path().join("in/a.txt"), "a").unwrap();
    reached.notified().await;
    assert_eq!(files_in(&dir.path().join("work")), ["a.txt"]);
    assert!(files_in(&dir.path().join("done")).is_empty());
    go.notify_one();
    wait_for_name(&dir.path().join("done"), "a.txt").await;
}

#[tokio::test]
async fn both_sides_must_know_each_other() {
    let (store, dir) = (store().await, TempDir::new().unwrap());
    let (_, producer) = start_producer(&store, dir.path(), &["grab"]).await;
    // One knows the producer but isn't known there. The other way around, the
    // node itself doesn't go near it.
    let stranger = node(dir.path(), SecretKey::generate(), &[producer]).await;
    let loner = node(dir.path(), SecretKey::generate(), &[]).await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let dest = dir.path().join("stolen");
    let runner =
        Runner::new(store, "w", &Tags::default(), []).step("grab", move |t: FileTicket| {
            let (nodes, dest, tx) = ([stranger.clone(), loner.clone()], dest.clone(), tx.clone());
            async move {
                for node in nodes {
                    let fetched = fetch(&node, &t, &dest).await.is_ok();
                    let released = release(&node, &t).await.is_ok();
                    tx.send((fetched, released, dest.exists()))?;
                }
                Ok(t)
            }
        });
    tokio::spawn(runner.run(std::future::pending()));

    std::fs::write(dir.path().join("in/secret.txt"), "secret").unwrap();
    for _ in 0..2 {
        let result = tokio::time::timeout(Duration::from_secs(20), rx.recv()).await;
        assert_eq!(result.unwrap(), Some((false, false, false)));
    }
}

#[tokio::test]
async fn bad_file_ends_up_in_failed() {
    let (store, dir) = (store().await, TempDir::new().unwrap());
    start_producer(&store, dir.path(), &["read"]).await;
    let runner = Runner::new(store, "w", &Tags::default(), [])
        .step("read", |_: FileTicket| async {
            Err(StepError::fatal("not an image"))
        });
    tokio::spawn(runner.run(std::future::pending()));

    std::fs::write(dir.path().join("in/bad.jpg"), "?").unwrap();
    let failed = dir.path().join("failed");
    for _ in 0..300 {
        let mut names = files_in(&failed);
        names.sort();
        if names == ["bad.jpg", "kurir-error.txt"] {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the file never reached failed/");
}

/// The first run dies, so the file gets a second run, which works.
#[tokio::test]
async fn dead_run_gets_a_new_one() {
    let (store, dir) = (store().await, TempDir::new().unwrap());
    start_producer(&store, dir.path(), &["flaky"]).await;
    let first = Arc::new(std::sync::OnceLock::new());
    let runner =
        Runner::new(store, "w", &Tags::default(), []).step("flaky", move |t: FileTicket| {
            let first = *first.get_or_init(|| t.root);
            async move {
                if t.root == first {
                    return Err(anyhow::anyhow!("still down").into());
                }
                Ok(t)
            }
        });
    tokio::spawn(runner.run(std::future::pending()));

    std::fs::write(dir.path().join("in/a.txt"), "a").unwrap();
    // Five tries with growing pauses come first, so allow for more time.
    for _ in 0..3 {
        if !files_in(&dir.path().join("done")).is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    wait_for_name(&dir.path().join("done"), "a.txt").await;
}
