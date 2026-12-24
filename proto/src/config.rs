use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Needs, Step, Tags};

/// What a node needs to know to start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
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
}

impl NodeConfig {
    /// Every needs set that some slip uses.
    pub fn needs(&self) -> impl Iterator<Item = &Needs> {
        self.slips.values().flatten().map(|step| &step.needs)
    }
}

fn default_prefix() -> String {
    "kurir-ai".to_owned()
}
