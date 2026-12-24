//! What a node and the manager agree on, so both sides use the same code.

use ed25519_dalek::{Signature, VerifyingKey};
use serde::{Deserialize, Serialize};

use crate::{NodeEntry, Registry, config::default_prefix};

/// Where the admin machine gets the registry.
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
    /// The `prefix` in the nodes' files.
    #[serde(default = "default_prefix")]
    pub prefix: String,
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
}

impl ManagerConfig {
    /// Checks a request for `REGISTRY_PATH`.
    pub fn registry_for(&self, request: &Request, now: u64) -> Result<&Registry, Refused> {
        if self.check(request, now)?.role != ADMIN {
            return Err(Refused::NotAdmin);
        }
        Ok(&self.registry)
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
                "nodes": {
                    a: {"name": "a", "role": "worker"},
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
    fn only_the_admin_gets_the_registry() {
        let manager = manager();
        let ask = |n| {
            let (key, id) = key(n);
            let signature = sign(&key, HOST, REGISTRY_PATH, NOW);
            manager.registry_for(&request(REGISTRY_PATH, &id, &signature), NOW + 5)
        };
        assert_eq!(ask(1), Err(Refused::NotAdmin));
        assert_eq!(ask(2), Ok(&manager.registry));
    }

    #[test]
    fn bad_requests_are_refused() {
        let ((a, a_id), (_, b_id), (c, c_id)) = (key(1), key(2), key(3));
        let ask = |id: &str, time, signature: String| {
            let request = Request {
                time,
                ..request(REGISTRY_PATH, id, &signature)
            };
            manager().registry_for(&request, NOW).unwrap_err()
        };
        let sign = |key: &SigningKey, host, time| sign(key, host, REGISTRY_PATH, time);
        assert_eq!(ask(&c_id, NOW, sign(&c, HOST, NOW)), Refused::UnknownNode);
        // Someone else's id.
        assert_eq!(ask(&b_id, NOW, sign(&a, HOST, NOW)), Refused::BadSignature);
        // Meant for another manager.
        let elsewhere = sign(&a, "evil.example", NOW);
        assert_eq!(ask(&a_id, NOW, elsewhere), Refused::BadSignature);
        // Meant for another path.
        let other = super::tests::sign(&a, HOST, "/other", NOW);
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
