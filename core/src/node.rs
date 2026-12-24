use std::path::PathBuf;

use anyhow::Context;
use iroh::EndpointId;
use kurir_ai2_proto::{NodeConfig, Tags};
use tokio::sync::mpsc;

use crate::{
    CallMessage, Net, Notebook, Store, detect_tags, load_config, load_key,
    manager::config_from_manager,
};

/// A started node: its config, plus everything that comes from it.
pub struct Node {
    pub name: String,
    pub config: NodeConfig,
    pub tags: Tags,
    pub store: Store,
    pub net: Net,
    /// What other nodes ask this one. Only producers have answers.
    pub calls: mpsc::Receiver<CallMessage>,
}

impl Node {
    /// Starts from the environment:
    ///
    /// - `KURIR_AI2_MANAGER`: manager URL to get the config from. A copy is kept
    ///   next to the key, for when the manager is down.
    /// - `KURIR_AI2_CONFIG`: without a manager, the config file, `kurir-ai2.toml` by default
    /// - `KURIR_AI2_KEY`: this node's secret key, `kurir-ai2.key` by default,
    ///   made on the first start
    /// - `KURIR_AI2_DATA`: folder for what this node must keep, `kurir-ai2-data`
    ///   by default. Every running node needs its own
    pub async fn start() -> anyhow::Result<Self> {
        let key = load_key(&key_path()).await?;
        let config = config().await?;
        let addr = config.listen.parse().context("bad `listen` address")?;
        // With a notebook, that decides who the peers are.
        let peers = match config.notebook {
            Some(_) => vec![],
            None => peers(&config)?,
        };
        let (net, calls) = Net::start(key, addr, config.public_relays, &data_path(), peers).await?;
        if let Some(ticket) = &config.notebook {
            let notebook = Notebook::join(&net, ticket).await?;
            tracing::info!(
                "others can join through this node: {}",
                notebook.ticket().await?
            );
        }
        let store = Store::connect(&config.redis_url, &config.prefix).await?;
        Ok(Self {
            name: config.name.clone(),
            tags: detect_tags(&config.tags),
            config,
            store,
            net,
            calls,
        })
    }
}

fn peers(config: &NodeConfig) -> anyhow::Result<Vec<EndpointId>> {
    let peers = config.peers.iter();
    peers
        .map(|p| p.parse().with_context(|| format!("bad peer id {p:?}")))
        .collect()
}

pub fn data_path() -> PathBuf {
    env_path("KURIR_AI2_DATA", "kurir-ai2-data")
}

pub fn key_path() -> PathBuf {
    env_path("KURIR_AI2_KEY", "kurir-ai2.key")
}

/// This node's config, from wherever the environment says.
pub async fn config() -> anyhow::Result<NodeConfig> {
    match std::env::var("KURIR_AI2_MANAGER") {
        Ok(url) => {
            let path = key_path();
            let saved = path.with_extension("config.json");
            config_from_manager(&url, &load_key(&path).await?, &saved).await
        }
        Err(_) => load_config(&env_path("KURIR_AI2_CONFIG", "kurir-ai2.toml")),
    }
}

fn env_path(var: &str, default: &str) -> PathBuf {
    std::env::var_os(var).unwrap_or(default.into()).into()
}
