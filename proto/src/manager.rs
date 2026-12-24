//! What a node and the manager agree on, so both sides use the same code.

use ed25519_dalek::{Signature, VerifyingKey};
use serde::{Deserialize, Serialize};

use crate::{NodeConfig, NodeEntry, Registry};

/// Where a node gets its config.
pub const CONFIG_PATH: &str = "/config";
/// Where the admin machine gets everything but the secrets.
pub const REGISTRY_PATH: &str = "/registry";
/// The role a node needs for that.
pub const ADMIN: &str = "admin";

/// Request headers.
pub const ID_HEADER: &str = "x-kurir-id";
pub const TIME_HEADER: &str = "x-kurir-time";
pub const SIGNATURE_HEADER: &str = "x-kurir-signature";

/// How far a request's time may be off, in seconds.
pub const MAX_AGE: u64 = 60;

/// What a node signs to ask for something. The host is in there so one
/// manager can't pass a request on to another.
pub fn signing_string(host: &str, path: &str, time: u64) -> String {
    format!("kurir-ai2 request v1\n{host}{path}\n{time}")
}

/// Everything the manager knows. Kept as one secret.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagerConfig {
    pub registry: Registry,
    /// A read-only Redis login for the dashboard.
    pub status_redis_url: String,
}

/// A request as the manager got it.
#[derive(Debug, Clone)]
pub struct Request<'a> {
    pub host: &'a str,
    pub path: &'a str,
    pub id: &'a str,
    pub time: u64,
    pub signature: &'a str,
}

/// Why a request was turned down. For the log, not for the caller.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("unknown node")]
    UnknownNode,
    #[error("the request is too old, or a clock is wrong")]
    Stale,
    #[error("bad signature")]
    BadSignature,
    #[error("only for nodes with the role `{ADMIN}`")]
    NotAdmin,
    #[error("bad config for this node: {0}")]
    BadConfig(String),
}

impl ManagerConfig {
    /// Checks a request for `CONFIG_PATH` and gives the node's config.
    pub fn config_for(&self, request: &Request, now: u64) -> Result<NodeConfig, Refused> {
        self.check(request, now)?;
        let settings = self.registry.settings(request.id);
        let mut config = settings.ok_or(Refused::UnknownNode)?;
        // Everyone in the registry may talk to everyone else, unless set otherwise.
        config.entry("peers").or_insert_with(|| {
            let others = self.registry.nodes.keys().filter(|id| *id != request.id);
            others.cloned().collect()
        });
        serde_json::from_value(config.into()).map_err(|e| Refused::BadConfig(e.to_string()))
    }

    /// Checks a request for `REGISTRY_PATH` and gives what may be shared.
    pub fn registry_for(&self, request: &Request, now: u64) -> Result<Registry, Refused> {
        if self.check(request, now)?.role != ADMIN {
            return Err(Refused::NotAdmin);
        }
        Ok(self.registry.clone().without_secrets())
    }

    fn check(&self, request: &Request, now: u64) -> Result<&NodeEntry, Refused> {
        let Request {
            host, path, time, ..
        } = *request;
        let node = self.registry.nodes.get(request.id);
        let node = node.ok_or(Refused::UnknownNode)?;
        if now.abs_diff(time) > MAX_AGE {
            return Err(Refused::Stale);
        }
        let signed = signing_string(host, path, time);
        verify(request.id, &signed, request.signature).ok_or(Refused::BadSignature)?;
        Ok(node)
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

    fn sign(key: &SigningKey, host: &str, path: &str, time: u64) -> String {
        hex::encode(
            key.sign(signing_string(host, path, time).as_bytes())
                .to_bytes(),
        )
    }

    fn manager() -> ManagerConfig {
        let (a, b) = (key(1).1, key(2).1);
        serde_json::from_value(json!({
            "registry": {
                "global": {"redis_url": "redis://x"},
                "nodes": {
                    a: {"name": "a", "role": "worker", "config": {"tags": ["gpu:cuda"]}},
                    b: {"name": "b", "role": "admin"},
                },
            },
            "status_redis_url": "redis://y",
        }))
        .unwrap()
    }

    fn request<'a>(path: &'a str, id: &'a str, signature: &'a str) -> Request<'a> {
        Request {
            host: HOST,
            path,
            id,
            time: NOW,
            signature,
        }
    }

    #[test]
    fn a_node_gets_its_config() {
        let (a, id) = key(1);
        let signature = sign(&a, HOST, CONFIG_PATH, NOW);
        let config = manager()
            .config_for(&request(CONFIG_PATH, &id, &signature), NOW + 5)
            .unwrap();
        assert_eq!(config.name, "a");
        assert_eq!(config.redis_url, "redis://x");
        assert_eq!(config.peers, [key(2).1]);
        assert_eq!(config.tags.0.len(), 1);
    }

    #[test]
    fn only_the_admin_gets_the_registry_and_no_secrets() {
        let ask = |n| {
            let (key, id) = key(n);
            let signature = sign(&key, HOST, REGISTRY_PATH, NOW);
            manager().registry_for(&request(REGISTRY_PATH, &id, &signature), NOW)
        };
        assert_eq!(ask(1).unwrap_err(), Refused::NotAdmin);
        let registry = ask(2).unwrap();
        assert_eq!(registry.nodes.len(), 2);
        assert!(!registry.has_secrets());
    }

    #[test]
    fn bad_requests_are_refused() {
        let ((a, a_id), (_, b_id), (c, c_id)) = (key(1), key(2), key(3));
        let ask = |id: &str, time, signature: String| {
            let request = Request {
                time,
                ..request(CONFIG_PATH, id, &signature)
            };
            manager().config_for(&request, NOW).unwrap_err()
        };
        let sign = |key: &SigningKey, host, time| sign(key, host, CONFIG_PATH, time);
        assert_eq!(ask(&c_id, NOW, sign(&c, HOST, NOW)), Refused::UnknownNode);
        // Someone else's id.
        assert_eq!(ask(&b_id, NOW, sign(&a, HOST, NOW)), Refused::BadSignature);
        // Meant for another manager.
        let elsewhere = sign(&a, "evil.example", NOW);
        assert_eq!(ask(&a_id, NOW, elsewhere), Refused::BadSignature);
        // Meant for another path.
        let other = super::tests::sign(&a, HOST, REGISTRY_PATH, NOW);
        assert_eq!(ask(&a_id, NOW, other), Refused::BadSignature);
        // Time changed after signing.
        let older = sign(&a, HOST, NOW - 1);
        assert_eq!(ask(&a_id, NOW, older), Refused::BadSignature);
        for time in [NOW - MAX_AGE - 1, NOW + MAX_AGE + 1] {
            assert_eq!(ask(&a_id, time, sign(&a, HOST, time)), Refused::Stale);
        }
        assert_eq!(ask(&a_id, NOW, "nonsense".into()), Refused::BadSignature);
    }
}
