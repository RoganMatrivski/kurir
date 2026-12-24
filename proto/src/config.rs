use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Needs, Step, Tags, keys::DEFAULT_PREFIX};

/// What a node needs to know to start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    /// Shown in logs and status. Doesn't need to be unique.
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub redis_url: String,
    /// Goes in front of every Redis key.
    #[serde(default = "default_prefix")]
    pub prefix: String,
    /// Tags that can't be detected, like GPUs and installed tools.
    #[serde(default)]
    pub tags: Tags,
    /// Job kind to steps. Producers build tickets from these, and workers
    /// work out which lanes exist.
    #[serde(default)]
    pub slips: BTreeMap<String, Vec<Step>>,
    /// Address and port for iroh. Port 0 picks a new one each start, which
    /// breaks tickets still queued from before, so give producers a fixed one.
    #[serde(default = "default_listen")]
    pub listen: String,
    /// Reach nodes on other networks through n0's public servers.
    #[serde(default)]
    pub public_relays: bool,
    /// Ids of the nodes this one talks to. Both sides must list each other.
    /// Not used with a `notebook`, which has its own list.
    #[serde(default)]
    pub peers: Vec<String>,
    /// Ticket of the notebook, printed by `kurir-ai2 notebook`.
    #[serde(default)]
    pub notebook: Option<String>,
    /// Producers: the folder to watch.
    #[serde(default)]
    pub folder: Option<String>,
    /// Workers: where results go. Every worker needs to see the same files here.
    #[serde(default)]
    pub storage: Option<String>,
}

fn default_prefix() -> String {
    DEFAULT_PREFIX.to_owned()
}

fn default_listen() -> String {
    "0.0.0.0:0".to_owned()
}

impl NodeConfig {
    /// Every needs set that some slip uses.
    pub fn needs(&self) -> impl Iterator<Item = &Needs> {
        self.slips.values().flatten().map(|step| &step.needs)
    }
}
