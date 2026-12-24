//! Shared types for kurir-ai. No I/O, so it also builds to wasm.

mod config;
mod job;
mod status;
mod tags;

pub use config::NodeConfig;
pub use job::{Job, Step};
pub use status::{RunState, RunStatus};
pub use tags::{Needs, Tag, TagError, Tags};
