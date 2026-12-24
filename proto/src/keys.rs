//! Names of the Redis keys the manager reads too. The prefix goes in front.

use uuid::Uuid;

/// Goes in front of all of these, unless a config says otherwise.
pub const DEFAULT_PREFIX: &str = "kurir-ai2";

/// Sorted set: run ids by last change.
pub const RUNS: &str = "runs";
/// Sorted set: `WorkerInfo` JSON by expiry time.
pub const WORKERS: &str = "workers";

/// String: `RunStatus` JSON.
pub fn status(root: Uuid) -> String {
    format!("status:{root}")
}
