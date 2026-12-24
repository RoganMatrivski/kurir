use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::NodeConfig;

/// Settings that can't be shared: passwords, because every node can read the
/// registry, and what a node needs before it can read the registry.
const OWN_FILE_ONLY: [&str; 6] = [
    "redis_url",
    "prefix",
    "listen",
    "public_relays",
    "peers",
    "notebook",
];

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
    /// A node's config with all layers applied, or `None` if it isn't listed.
    /// `own` is what the machine's own file says, and wins over the rest.
    pub fn config_for(
        &self,
        id: &str,
        own: Map<String, Value>,
    ) -> Option<serde_json::Result<NodeConfig>> {
        let node = self.nodes.get(id)?;
        let mut settings = self.global.clone();
        settings.extend(self.roles.get(&node.role).cloned().unwrap_or_default());
        settings.extend(node.config.clone());
        settings.insert("name".into(), node.name.clone().into());
        settings.extend(own);
        Some(serde_json::from_value(settings.into()))
    }

    /// Finds mistakes that would leak a password, or stop a node from starting.
    pub fn check(&self) -> Result<(), String> {
        let nodes = self.nodes.values().map(|n| &n.config);
        for layer in nodes.chain(self.roles.values()).chain([&self.global]) {
            if let Some(key) = OWN_FILE_ONLY.iter().find(|key| layer.contains_key(**key)) {
                return Err(format!("`{key}` belongs in each machine's own file"));
            }
        }
        for (id, node) in &self.nodes {
            if let Some(Err(e)) = self.config_for(id, Map::new()) {
                return Err(format!("bad settings for {}: {e}", node.name));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Tags;
    use serde_json::json;

    fn registry() -> Registry {
        serde_json::from_value(json!({
            "global": {"folder": "global", "storage": "global", "tags": ["global"]},
            "roles": {"worker": {"storage": "role", "tags": ["role"]}},
            "nodes": {"a": {"name": "A", "role": "worker", "config": {"tags": ["node"]}}},
        }))
        .unwrap()
    }

    fn own(settings: Value) -> Map<String, Value> {
        serde_json::from_value(settings).unwrap()
    }

    #[test]
    fn layers_from_global_to_the_own_file() {
        let config = registry()
            .config_for("a", own(json!({"redis_url": "redis://x"})))
            .unwrap()
            .unwrap();
        assert_eq!(config.name, "A");
        assert_eq!(config.folder.as_deref(), Some("global"));
        assert_eq!(config.storage.as_deref(), Some("role"));
        assert_eq!(config.tags, Tags(["node".parse().unwrap()].into()));
        assert_eq!(config.redis_url, "redis://x");

        let config = registry().config_for("a", own(json!({"storage": "own"})));
        assert_eq!(config.unwrap().unwrap().storage.as_deref(), Some("own"));
        assert!(registry().config_for("b", Map::new()).is_none());
    }

    #[test]
    fn mistakes_are_found_in_every_layer() {
        assert_eq!(registry().check(), Ok(()));
        for (key, problem) in [("redis_url", "own file"), ("stoarge", "bad settings for A")] {
            for layer in ["global", "role", "node"] {
                let mut wrong = registry();
                let settings = match layer {
                    "global" => &mut wrong.global,
                    "role" => wrong.roles.get_mut("worker").unwrap(),
                    _ => &mut wrong.nodes.get_mut("a").unwrap().config,
                };
                settings.insert(key.into(), "x".into());
                let found = wrong.check().unwrap_err();
                assert!(found.contains(problem), "{layer}: {found}");
            }
        }
    }
}
