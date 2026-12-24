use anyhow::bail;
use kurir_ai2_core::{Store, config, detect_tags, key_path, load_key};

const HELP: &str = "\
usage: kurir-ai2 <command>

  id        this node's id, to list under `peers` on other nodes
  tags      what this machine can do
  status    live workers, and the last 20 runs with the step each one is on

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
        [] | ["help" | "--help" | "-h"] => println!("{HELP}"),
        _ => bail!("unknown command\n\n{HELP}"),
    }
    Ok(())
}
