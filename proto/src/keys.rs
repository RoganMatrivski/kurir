//! Names of the Redis keys the dashboard reads too. The prefix goes in front.

use uuid::Uuid;

/// Sorted set: run ids by last change.
pub const RUNS: &str = "runs";
/// Sorted set: `WorkerInfo` JSON by expiry time.
pub const WORKERS: &str = "workers";

/// String: `RunStatus` JSON.
pub fn status(root: Uuid) -> String {
    format!("status:{root}")
}
