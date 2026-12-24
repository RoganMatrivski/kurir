use std::path::PathBuf;

use anyhow::Context;
use iroh::{Endpoint, EndpointId};
use kurir_ai2_proto::{NodeConfig, Tags};

use crate::{Store, bind, detect_tags, load_config, load_key, manager::config_from_manager};

/// A started node: its config, plus everything that comes from it.
pub struct Node {
    pub name: String,
    pub config: NodeConfig,
    pub tags: Tags,
    pub store: Store,
    pub endpoint: Endpoint,
}

impl Node {
    /// Starts from the environment:
    ///
    /// - `KURIR_AI2_MANAGER`: manager URL to get the config from. A copy is kept
    ///   next to the key, for when the manager is down.
    /// - `KURIR_AI2_CONFIG`: without a manager, the config file, `kurir-ai2.toml` by default
    /// - `KURIR_AI2_KEY`: this node's secret key, `kurir-ai2.key` by default,
    ///   made on the first start
    pub async fn start() -> anyhow::Result<Self> {
        let key = load_key(&key_path()).await?;
        let config = config().await?;
        let addr = config.listen.parse().context("bad `listen` address")?;
        let endpoint = bind(key, addr, config.public_relays).await?;
        let store = Store::connect(&config.redis_url, &config.prefix).await?;
        Ok(Self {
            name: config.name.clone(),
            tags: detect_tags(&config.tags),
            config,
            store,
            endpoint,
        })
    }

    /// The nodes this one lets in.
    pub fn peers(&self) -> anyhow::Result<Vec<EndpointId>> {
        let peers = self.config.peers.iter();
        peers
            .map(|p| p.parse().with_context(|| format!("bad peer id {p:?}")))
            .collect()
    }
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
