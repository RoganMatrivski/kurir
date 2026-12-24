use serde::{Deserialize, Serialize};

use crate::Tags;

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
}

fn default_prefix() -> String {
    "kurir-ai".to_owned()
}
