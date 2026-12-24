use std::{
    collections::HashSet,
    sync::{Arc, Mutex, MutexGuard},
};

use iroh::{
    EndpointAddr, EndpointId,
    endpoint::{
        AfterHandshakeOutcome, BeforeConnectOutcome, Connection, EndpointHooks,
        WeakConnectionHandle,
    },
};

/// Keeps strangers out of every protocol at once, and this node away from them.
#[derive(Debug, Clone, Default)]
pub(crate) struct Gate(Arc<Mutex<State>>);

#[derive(Debug, Default)]
struct State {
    peers: HashSet<EndpointId>,
    open: Vec<(EndpointId, WeakConnectionHandle)>,
}

impl Gate {
    /// Changes who may pass, and hangs up on those who no longer may.
    pub fn set(&self, peers: HashSet<EndpointId>) {
        let mut state = self.state();
        state.open.retain(|(id, conn)| {
            let Some(conn) = conn.upgrade() else {
                return false;
            };
            let stays = peers.contains(id);
            if !stays {
                tracing::info!(node = %id, "closed a connection, the node was removed");
                conn.close(403u32.into(), b"unknown node");
            }
            stays
        });
        state.peers = peers;
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("no panics while it's locked")
    }
}

impl EndpointHooks for Gate {
    async fn before_connect<'a>(
        &'a self,
        remote: &'a EndpointAddr,
        _alpn: &'a [u8],
    ) -> BeforeConnectOutcome {
        if self.state().peers.contains(&remote.id) {
            return BeforeConnectOutcome::Accept;
        }
        // iroh-docs keeps trying nodes it once knew, so this isn't a warning.
        tracing::debug!(node = %remote.id, "didn't connect to an unknown node");
        BeforeConnectOutcome::Reject
    }

    async fn after_handshake<'a>(&'a self, conn: &'a Connection) -> AfterHandshakeOutcome {
        let id = conn.remote_id();
        let mut state = self.state();
        if state.peers.contains(&id) {
            state.open.retain(|(_, conn)| conn.upgrade().is_some());
            state.open.push((id, conn.weak_handle()));
            return AfterHandshakeOutcome::Accept;
        }
        tracing::warn!(node = %id, "refused an unknown node");
        AfterHandshakeOutcome::Reject {
            error_code: 403u32.into(),
            reason: b"unknown node".into(),
        }
    }
}
