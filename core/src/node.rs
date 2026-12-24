use std::{path::PathBuf, time::Duration};

use anyhow::{Context, bail};
use iroh::EndpointId;
use kurir_ai2_proto::{NodeConfig, Tags};
use serde_json::{Map, Value};
use tokio::{sync::mpsc, time::timeout};

use crate::{CallMessage, Net, Notebook, Store, detect_tags, load_config, load_key};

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
    /// Starts from this machine's own config file. If that has a `notebook`,
    /// the settings it lacks come from there. The first time, this waits until
    /// the notebook arrives and lists this node.
    ///
    /// - `KURIR_AI2_CONFIG`: the config file, `kurir-ai2.toml` by default
    /// - `KURIR_AI2_KEY`: this node's secret key, `kurir-ai2.key` by default,
    ///   made on the first start
    /// - `KURIR_AI2_DATA`: folder for what this node must keep, `kurir-ai2-data`
    ///   by default. Every running node needs its own
    pub async fn start() -> anyhow::Result<Self> {
        let own = config()?;
        let (net, calls) = open_net(&own).await?;
        let config = match &own.notebook {
            Some(ticket) => {
                let notebook = Notebook::join(&net, ticket).await?;
                let ticket = notebook.ticket().await?;
                tracing::info!("others can join through this node: {ticket}");
                config_from_notebook(&notebook, net.endpoint.id()).await?
            }
            None => own,
        };
        if config.name.is_empty() {
            bail!("`name` isn't set in {}", config_path().display());
        }
        let store = Store::connect(&config.redis_url, &config.prefix)
            .await
            .context("can't use `redis_url`")?;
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

async fn config_from_notebook(notebook: &Notebook, me: EndpointId) -> anyhow::Result<NodeConfig> {
    let own: Map<String, Value> = load_config(&config_path())?;
    let mut registry = notebook.registry();
    loop {
        let config = registry
            .borrow_and_update()
            .as_ref()
            .and_then(|registry| registry.config_for(&me.to_string(), own.clone()));
        if let Some(config) = config {
            return config.context("bad settings for this node in the notebook");
        }
        match timeout(Duration::from_secs(10), registry.changed()).await {
            Ok(changed) => changed?,
            Err(_) => tracing::warn!(
                "waiting for the notebook. Is {me} in the registry, and is the machine that made the ticket on?"
            ),
        }
    }
}

/// Opens this machine's side of the network, as its own config file says.
pub async fn open_net(own: &NodeConfig) -> anyhow::Result<(Net, mpsc::Receiver<CallMessage>)> {
    let key = load_key(&key_path()).await?;
    let addr = own.listen.parse().context("bad `listen` address")?;
    let peers = own.peers.iter();
    let peers: Vec<EndpointId> = peers
        .map(|p| p.parse().with_context(|| format!("bad peer id {p:?}")))
        .collect::<Result<_, _>>()?;
    let data = env_path("KURIR_AI2_DATA", "kurir-ai2-data");
    Net::start(key, addr, own.public_relays, &data, peers).await
}

pub fn key_path() -> PathBuf {
    env_path("KURIR_AI2_KEY", "kurir-ai2.key")
}

/// What this machine's own file says.
pub fn config() -> anyhow::Result<NodeConfig> {
    load_config(&config_path())
}

fn config_path() -> PathBuf {
    env_path("KURIR_AI2_CONFIG", "kurir-ai2.toml")
}

/// A path from the environment.
pub fn env_path(var: &str, default: &str) -> PathBuf {
    std::env::var_os(var).unwrap_or(default.into()).into()
}
