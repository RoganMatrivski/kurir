//! Everything kurir-ai producers and runners share. The only crate that knows
//! how things are laid out in Redis.

mod config;
mod net;
mod status;
mod store;
mod workers;

pub use config::{detect_tags, load_config};
pub use net::{FileTicket, RELEASE_ALPN, bind, fetch, load_key, release};
pub use store::{MAX_TRIES, Store};
