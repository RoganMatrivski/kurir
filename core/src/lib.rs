//! Everything kurir-ai2 producers and runners share. The only crate that knows
//! how things are laid out in Redis.

mod config;
mod gate;
mod manager;
mod net;
mod node;
mod notebook;
mod release;
mod status;
mod store;
mod workers;

pub use config::{detect_tags, load_config};
pub use manager::registry_from_manager;
pub use net::{FileTicket, Net, fetch, load_key};
pub use node::{Node, config, data_path, key_path, peers};
pub use notebook::Notebook;
pub use release::{Call, CallMessage, release};
pub use store::{MAX_TRIES, Store};
