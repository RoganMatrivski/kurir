use std::{collections::HashSet, sync::Arc};

use iroh::{
    EndpointAddr, EndpointId,
    endpoint::{AfterHandshakeOutcome, BeforeConnectOutcome, Connection, EndpointHooks},
};

/// Keeps strangers out of every protocol at once, and this node away from them.
#[derive(Debug, Clone)]
pub(crate) struct Gate(Arc<HashSet<EndpointId>>);

impl Gate {
    pub fn new(peers: impl IntoIterator<Item = EndpointId>) -> Self {
        Self(Arc::new(peers.into_iter().collect()))
    }
}

impl EndpointHooks for Gate {
    async fn before_connect<'a>(
        &'a self,
        remote: &'a EndpointAddr,
        _alpn: &'a [u8],
    ) -> BeforeConnectOutcome {
        if self.0.contains(&remote.id) {
            return BeforeConnectOutcome::Accept;
        }
        tracing::warn!(node = %remote.id, "didn't connect to an unknown node");
        BeforeConnectOutcome::Reject
    }

    async fn after_handshake<'a>(&'a self, conn: &'a Connection) -> AfterHandshakeOutcome {
        if self.0.contains(&conn.remote_id()) {
            return AfterHandshakeOutcome::Accept;
        }
        tracing::warn!(node = %conn.remote_id(), "refused an unknown node");
        AfterHandshakeOutcome::Reject {
            error_code: 403u32.into(),
            reason: b"unknown node".into(),
        }
    }
}
