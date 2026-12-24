use std::time::Duration;

use anyhow::bail;
use kurir_ai2_core::{
    Notebook, Store, config, detect_tags, env_path, key_path, load_config, load_key, open_net,
};

const HELP: &str = "\
usage: kurir-ai2 <command>

  id        this node's id, to list under `peers` on other nodes
  tags      what this machine can do
  status    live workers, and the last 20 runs with the step each one is on
  notebook  on the admin machine: publish the registry file to all nodes, now
            and whenever it changes, until Ctrl-C

The config file is kurir-ai2.toml, or the one KURIR_AI2_CONFIG points to.
The registry file is kurir-ai2.registry.toml, or KURIR_AI2_REGISTRY.
The key file is kurir-ai2.key, or the one KURIR_AI2_KEY points to.";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["id"] => println!("{}", load_key(&key_path()).await?.public()),
        ["tags"] => {
            let config = config()?;
            for tag in detect_tags(&config.tags).0 {
                println!("{tag}");
            }
            if config.notebook.is_some() {
                eprintln!("The registry may add more. `status` shows them all.");
            }
        }
        ["status"] => {
            let config = config()?;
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
    let path = env_path("KURIR_AI2_REGISTRY", "kurir-ai2.registry.toml");
    let (net, _calls) = open_net(&config()?).await?;
    let notebook = Notebook::own(&net).await?;
    println!("Nodes join with this ticket:\n{}", notebook.ticket().await?);
    let mut last = String::new();
    let mut ticks = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = ticks.tick() => {}
        }
        let published = async { notebook.publish(&load_config(&path)?).await };
        // The nodes keep what they have, so a mistake can wait to be fixed.
        let outcome = match published.await {
            Ok(true) => "published".to_owned(),
            Ok(false) => continue,
            Err(e) => format!("not published: {e:#}"),
        };
        if outcome != last || outcome == "published" {
            println!("{outcome}");
        }
        last = outcome;
    }
    net.shutdown().await
}
