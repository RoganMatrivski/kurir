//! Shared types for kurir-ai2. No I/O, so it also builds to wasm.

mod config;
mod job;
pub mod keys;
pub mod manager;
mod registry;
mod status;
mod tags;

pub use config::NodeConfig;
pub use job::{Job, Step};
pub use registry::{NodeEntry, Registry};
pub use status::{RunState, RunStatus, WorkerInfo};
pub use tags::{Needs, Tag, TagError, Tags};
