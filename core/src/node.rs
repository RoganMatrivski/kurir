use std::path::PathBuf;

use anyhow::Context;
use iroh::{Endpoint, EndpointId};
use kurir_ai_proto::{NodeConfig, Tags};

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
    /// - `KURIR_AI_MANAGER`: manager URL to get the config from
    /// - `KURIR_AI_CONFIG`: without a manager, the config file, `kurir-ai.toml` by default
    /// - `KURIR_AI_KEY`: this node's secret key, `kurir-ai.key` by default,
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
    env_path("KURIR_AI_KEY", "kurir-ai.key")
}

/// This node's config, from wherever the environment says.
pub async fn config() -> anyhow::Result<NodeConfig> {
    match std::env::var("KURIR_AI_MANAGER") {
        Ok(url) => config_from_manager(&url, &load_key(&key_path()).await?).await,
        Err(_) => load_config(&env_path("KURIR_AI_CONFIG", "kurir-ai.toml")),
    }
}

fn env_path(var: &str, default: &str) -> PathBuf {
    std::env::var_os(var).unwrap_or(default.into()).into()
}
