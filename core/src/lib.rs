//! Everything kurir-ai producers and runners share. The only crate that knows
//! how things are laid out in Redis.

mod store;

pub use store::{MAX_TRIES, Store};
