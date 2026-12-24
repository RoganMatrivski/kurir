use std::time::Duration;

use anyhow::{Context, bail};
use kurir_ai2_core::{
    Net, Notebook, Store, config, data_path, detect_tags, key_path, load_key, peers,
    registry_from_manager,
};

const HELP: &str = "\
usage: kurir-ai2 <command>

  id        this node's id, to list under `peers` on other nodes
  tags      what this machine can do
  status    live workers, and the last 20 runs with the step each one is on
  notebook  on the admin machine: copy the manager's list of nodes into the
            notebook, and keep doing that until Ctrl-C

The config file is kurir-ai2.toml, or the one KURIR_AI2_CONFIG points to.
With KURIR_AI2_MANAGER set to a URL, the config comes from there instead,
with the last copy as a fallback for when the manager is down.
The key file is kurir-ai2.key, or the one KURIR_AI2_KEY points to.";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["id"] => println!("{}", load_key(&key_path()).await?.public()),
        ["tags"] => {
            for tag in detect_tags(&config().await?.tags).0 {
                println!("{tag}");
            }
        }
        ["status"] => {
            let config = config().await?;
            let store = Store::connect(&config.redis_url, config.prefix).await?;
            let workers = store.live_workers().await?;
            for worker in &workers {
                let tags: Vec<_> = worker.tags.0.iter().map(|t| t.to_string()).collect();
                println!("worker {}  {}", worker.name, tags.join(" "));
            }
            for (root, run) in store.recent_runs(20).await? {
                let state = if run.is_stuck(&workers) {
                    format!("stuck: no live worker for {}", run.needs.lane())
                } else {
                    format!("{:?}", run.state).to_lowercase()
                };
                let error = run.error.map(|e| format!("  {e}")).unwrap_or_default();
                println!("{root}  {state:<8}  {}{error}", run.step);
            }
        }
        ["notebook"] => notebook().await?,
        [] | ["help" | "--help" | "-h"] => println!("{HELP}"),
        _ => bail!("unknown command\n\n{HELP}"),
    }
    Ok(())
}

async fn notebook() -> anyhow::Result<()> {
    let url = std::env::var("KURIR_AI2_MANAGER").context("KURIR_AI2_MANAGER isn't set")?;
    let key = load_key(&key_path()).await?;
    let config = config().await?;
    let addr = config.listen.parse().context("bad `listen` address")?;
    let peers = peers(&config)?;
    let (net, _calls) =
        Net::start(key.clone(), addr, config.public_relays, &data_path(), peers).await?;
    let notebook = Notebook::own(&net).await?;
    println!("Nodes join with this ticket:\n{}", notebook.ticket().await?);
    let mut ticks = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = ticks.tick() => {}
        }
        // The nodes keep what they have, so a mistake here can wait to be fixed.
        let published = async {
            notebook
                .publish(&registry_from_manager(&url, &key).await?)
                .await
        };
        match published.await {
            Ok(true) => println!("published"),
            Ok(false) => {}
            Err(e) => eprintln!("not published: {e:#}"),
        }
    }
    net.shutdown().await
}
