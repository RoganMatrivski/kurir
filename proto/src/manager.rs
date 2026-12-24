//! What a node and the manager agree on, so both sides use the same code.

use std::collections::BTreeMap;

use ed25519_dalek::{Signature, VerifyingKey};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::NodeConfig;

/// Request headers.
pub const ID_HEADER: &str = "x-kurir-id";
pub const TIME_HEADER: &str = "x-kurir-time";
pub const SIGNATURE_HEADER: &str = "x-kurir-signature";

/// How far a request's time may be off, in seconds.
pub const MAX_AGE: u64 = 60;

/// What a node signs to ask for its config. The host is in there so one
/// manager can't pass a request on to another.
pub fn signing_string(host: &str, time: u64) -> String {
    format!("kurir-ai2 config v1\n{host}\n{time}")
}

/// Everything the manager knows. Kept as one secret.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagerConfig {
    /// `NodeConfig` settings for everyone. Roles override these.
    pub global: Map<String, Value>,
    /// Settings by role. Nodes override these.
    #[serde(default)]
    pub roles: BTreeMap<String, Map<String, Value>>,
    /// By node id. Removing a node here shuts it out.
    pub nodes: BTreeMap<String, NodeEntry>,
    /// A read-only Redis login for the dashboard.
    pub status_redis_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeEntry {
    pub name: String,
    pub role: String,
    #[serde(default)]
    pub config: Map<String, Value>,
}

/// Why a config request was turned down. For the log, not for the caller.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("unknown node")]
    UnknownNode,
    #[error("the request is too old, or a clock is wrong")]
    Stale,
    #[error("bad signature")]
    BadSignature,
    #[error("bad config for this node: {0}")]
    BadConfig(String),
}

impl ManagerConfig {
    /// Checks a request and gives the node's config.
    pub fn config_for(
        &self,
        host: &str,
        id: &str,
        time: u64,
        signature: &str,
        now: u64,
    ) -> Result<NodeConfig, Refused> {
        let node = self.nodes.get(id).ok_or(Refused::UnknownNode)?;
        if now.abs_diff(time) > MAX_AGE {
            return Err(Refused::Stale);
        }
        verify(id, &signing_string(host, time), signature).ok_or(Refused::BadSignature)?;

        let mut config = self.global.clone();
        let role = self.roles.get(&node.role).cloned().unwrap_or_default();
        config.extend(role);
        config.extend(node.config.clone());
        config.insert("name".into(), node.name.clone().into());
        // Everyone in the registry may talk to everyone else, unless set otherwise.
        config.entry("peers").or_insert_with(|| {
            let others = self.nodes.keys().filter(|other| *other != id);
            others.cloned().collect()
        });
        serde_json::from_value(config.into()).map_err(|e| Refused::BadConfig(e.to_string()))
    }
}

fn verify(id: &str, message: &str, signature: &str) -> Option<()> {
    let mut key = [0; 32];
    hex::decode_to_slice(id, &mut key).ok()?;
    let mut bytes = [0; 64];
    hex::decode_to_slice(signature, &mut bytes).ok()?;
    VerifyingKey::from_bytes(&key)
        .ok()?
        .verify_strict(message.as_bytes(), &Signature::from_bytes(&bytes))
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use serde_json::json;

    const HOST: &str = "manager.example";
    const NOW: u64 = 1_000_000;

    fn key(n: u8) -> (SigningKey, String) {
        let key = SigningKey::from_bytes(&[n; 32]);
        let id = hex::encode(key.verifying_key().to_bytes());
        (key, id)
    }

    fn sign(key: &SigningKey, host: &str, time: u64) -> String {
        hex::encode(key.sign(signing_string(host, time).as_bytes()).to_bytes())
    }

    fn manager() -> ManagerConfig {
        let (a, b) = (key(1).1, key(2).1);
        serde_json::from_value(json!({
            "global": {"redis_url": "redis://x", "prefix": "global", "storage": "global"},
            "roles": {"worker": {"prefix": "role", "storage": "role"}},
            "nodes": {
                a: {"name": "a", "role": "worker", "config": {"storage": "node", "tags": ["gpu:cuda"]}},
                b: {"name": "b", "role": "producer"},
            },
            "status_redis_url": "redis://y",
        }))
        .unwrap()
    }

    #[test]
    fn layers_from_global_to_node() {
        let (a, id) = key(1);
        let config = manager()
            .config_for(HOST, &id, NOW, &sign(&a, HOST, NOW), NOW + 5)
            .unwrap();
        assert_eq!(config.name, "a");
        assert_eq!(config.redis_url, "redis://x");
        assert_eq!(config.prefix, "role");
        assert_eq!(config.storage.as_deref(), Some("node"));
        assert_eq!(config.peers, [key(2).1]);
        assert_eq!(config.tags.0.len(), 1);
    }

    #[test]
    fn bad_requests_are_refused() {
        let ((a, a_id), (_, b_id), (c, c_id)) = (key(1), key(2), key(3));
        let ask = |id: &str, time, signature: String| {
            manager()
                .config_for(HOST, id, time, &signature, NOW)
                .unwrap_err()
        };
        assert_eq!(ask(&c_id, NOW, sign(&c, HOST, NOW)), Refused::UnknownNode);
        // Someone else's id.
        assert_eq!(ask(&b_id, NOW, sign(&a, HOST, NOW)), Refused::BadSignature);
        // Meant for another manager.
        assert_eq!(
            ask(&a_id, NOW, sign(&a, "evil.example", NOW)),
            Refused::BadSignature
        );
        // Time changed after signing.
        assert_eq!(
            ask(&a_id, NOW, sign(&a, HOST, NOW - 1)),
            Refused::BadSignature
        );
        for time in [NOW - MAX_AGE - 1, NOW + MAX_AGE + 1] {
            assert_eq!(ask(&a_id, time, sign(&a, HOST, time)), Refused::Stale);
        }
        assert_eq!(ask(&a_id, NOW, "nonsense".into()), Refused::BadSignature);
    }
}
