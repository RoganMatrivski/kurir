use std::{collections::HashSet, sync::Arc};

use iroh::{
    EndpointId,
    endpoint::Connection,
    protocol::{AcceptError, ProtocolHandler},
};

/// Lets only known nodes reach the protocol inside.
#[derive(Debug, Clone)]
pub struct Allow<H> {
    pub nodes: Arc<HashSet<EndpointId>>,
    pub inner: H,
}

impl<H: ProtocolHandler> ProtocolHandler for Allow<H> {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        let node = conn.remote_id();
        if !self.nodes.contains(&node) {
            tracing::warn!(%node, "refused an unknown node");
            conn.close(403u32.into(), b"unknown node");
            return Ok(());
        }
        self.inner.accept(conn).await
    }

    async fn shutdown(&self) {
        self.inner.shutdown().await
    }
}
