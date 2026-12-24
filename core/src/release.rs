use anyhow::{Context, anyhow};
use iroh::Endpoint;
use irpc::{channel::oneshot, rpc_requests};
use serde::{Deserialize, Serialize};
use tokio::time::timeout;
use uuid::Uuid;

use crate::{FileTicket, net::CONNECT_TIMEOUT};

pub(crate) const CALL_ALPN: &[u8] = b"kurir-ai2/call/0";

/// What nodes can ask each other. `CallMessage` is the same with a way to answer.
#[rpc_requests(message = CallMessage)]
#[derive(Debug, Serialize, Deserialize)]
pub enum Call {
    /// To the producer: the result of run `root` is safe, let go of its file.
    #[rpc(tx = oneshot::Sender<Result<(), String>>)]
    #[wrap(Release)]
    Release { root: Uuid },
}

/// Tells the producer it can let go of the file. Only call this once the
/// result is safely stored. Fine to repeat.
pub async fn release(endpoint: &Endpoint, ticket: &FileTicket) -> anyhow::Result<()> {
    let producer = irpc_iroh::client::<Call>(endpoint.clone(), ticket.source.clone(), CALL_ALPN);
    timeout(CONNECT_TIMEOUT, producer.rpc(Release { root: ticket.root }))
        .await
        .context("the producer didn't confirm the release")?
        .context("can't ask the producer to release the file")?
        .map_err(|why| anyhow!("the producer couldn't release the file: {why}"))
}
