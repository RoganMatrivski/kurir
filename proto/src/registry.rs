use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Settings that must never leave the machine that needs them.
const SECRETS: [&str; 1] = ["redis_url"];

/// Every node and its settings.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Registry {
    /// `NodeConfig` settings for everyone. Roles override these.
    #[serde(default)]
    pub global: Map<String, Value>,
    /// Settings by role. Nodes override these.
    #[serde(default)]
    pub roles: BTreeMap<String, Map<String, Value>>,
    /// By node id. Removing a node here shuts it out.
    pub nodes: BTreeMap<String, NodeEntry>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeEntry {
    pub name: String,
    pub role: String,
    #[serde(default)]
    pub config: Map<String, Value>,
}

impl Registry {
    /// A node's settings with all layers applied, or `None` if it isn't listed.
    pub fn settings(&self, id: &str) -> Option<Map<String, Value>> {
        let node = self.nodes.get(id)?;
        let mut settings = self.global.clone();
        settings.extend(self.roles.get(&node.role).cloned().unwrap_or_default());
        settings.extend(node.config.clone());
        settings.insert("name".into(), node.name.clone().into());
        Some(settings)
    }

    pub fn has_secrets(&self) -> bool {
        let nodes = self.nodes.values().map(|n| &n.config);
        let mut layers = nodes.chain(self.roles.values()).chain([&self.global]);
        layers.any(|layer| SECRETS.iter().any(|key| layer.contains_key(*key)))
    }

    pub fn without_secrets(mut self) -> Self {
        let nodes = self.nodes.values_mut().map(|n| &mut n.config);
        let layers = nodes.chain(self.roles.values_mut());
        for layer in layers.chain([&mut self.global]) {
            layer.retain(|key, _| !SECRETS.contains(&key.as_str()));
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn registry() -> Registry {
        serde_json::from_value(json!({
            "global": {"prefix": "global", "storage": "global", "folder": "global"},
            "roles": {"worker": {"prefix": "role", "storage": "role"}},
            "nodes": {"a": {"name": "A", "role": "worker", "config": {"storage": "node"}}},
        }))
        .unwrap()
    }

    #[test]
    fn layers_from_global_to_node() {
        let settings = registry().settings("a").unwrap();
        let expected =
            json!({"name": "A", "folder": "global", "prefix": "role", "storage": "node"});
        assert_eq!(Value::from(settings), expected);
        assert!(registry().settings("b").is_none());
    }

    #[test]
    fn secrets_are_found_and_removed_in_every_layer() {
        assert!(!registry().has_secrets());
        for layer in ["global", "role", "node"] {
            let mut leaky = registry();
            let settings = match layer {
                "global" => &mut leaky.global,
                "role" => leaky.roles.get_mut("worker").unwrap(),
                _ => &mut leaky.nodes.get_mut("a").unwrap().config,
            };
            settings.insert("redis_url".into(), "redis://:password@x".into());
            assert!(leaky.has_secrets());
            assert_eq!(leaky.without_secrets(), registry());
        }
    }
}
