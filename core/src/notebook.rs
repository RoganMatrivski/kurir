//! The notebook: the registry in an iroh-docs document, with a copy on every
//! node. One machine can write it, everyone else only reads.

use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, bail};
use futures::{Stream, StreamExt};
use iroh::{EndpointAddr, EndpointId};
use iroh_blobs::{Hash, api::downloader::Downloader, store::fs::FsStore};
use iroh_docs::{
    CapabilityKind, DocTicket,
    api::{
        Doc,
        protocol::{AddrInfoOptions, ShareMode},
    },
    engine::LiveEvent,
    protocol::Docs,
    store::Query,
};
use kurir_ai2_proto::Registry;
use tokio::{
    sync::{Mutex, watch},
    time::{interval, timeout},
};

use crate::{Net, gate::Gate, net::CONNECT_TIMEOUT};

/// All of it in one entry, so a change arrives complete or not at all.
const KEY: &[u8] = b"registry";

/// iroh-docs doesn't try again when a peer was away, so we do.
const SYNC_EVERY: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 30 });

/// This node's copy, kept up to date in the background. It also decides who may
/// connect: the nodes in the registry, and nobody else.
#[derive(Debug, Clone)]
pub struct Notebook {
    copy: Arc<Copy>,
}

#[derive(Debug)]
struct Copy {
    me: EndpointId,
    doc: Doc,
    docs: Docs,
    blobs: FsStore,
    downloader: Downloader,
    /// Where to look for news.
    seeds: Vec<EndpointAddr>,
    gate: Gate,
    registry: watch::Sender<Option<Registry>>,
    /// One reload at a time, so an older registry can't replace a newer one.
    reloading: Mutex<()>,
}

impl Notebook {
    /// Opens this node's copy of the notebook `ticket` leads to.
    pub async fn join(net: &Net, ticket: &str) -> anyhow::Result<Self> {
        let ticket: DocTicket = ticket.parse().context("bad notebook ticket")?;
        let doc = net.docs.import_namespace(ticket.capability).await?;
        Self::open(net, doc, ticket.nodes).await
    }

    /// Opens the notebook this machine can write. Starts one if there is none.
    pub async fn own(net: &Net) -> anyhow::Result<Self> {
        let mut docs = std::pin::pin!(net.docs.list().await?);
        while let Some(doc) = docs.next().await {
            let (id, CapabilityKind::Write) = doc? else {
                continue;
            };
            let doc = net.docs.open(id).await?.context("the notebook is gone")?;
            return Self::open(net, doc, vec![]).await;
        }
        let doc = net.docs.create().await?;
        Self::open(net, doc, vec![]).await
    }

    async fn open(net: &Net, doc: Doc, seeds: Vec<EndpointAddr>) -> anyhow::Result<Self> {
        let events = doc.subscribe().await?;
        let copy = Arc::new(Copy {
            me: net.endpoint.id(),
            doc,
            docs: net.docs.clone(),
            blobs: net.blobs.clone(),
            downloader: net.blobs.downloader(&net.endpoint),
            seeds,
            gate: net.gate.clone(),
            registry: watch::Sender::new(None),
            reloading: Mutex::new(()),
        });
        // Until the first copy arrives, only talk to those who can bring it.
        copy.gate
            .set(copy.seeds.iter().map(|seed| seed.id).collect());
        copy.reload().await?;
        let background = copy.clone();
        tokio::spawn(async move {
            // The first ends when the network shuts down.
            tokio::select! {
                () = background.listen(events) => {}
                () = background.keep_in_touch() => {}
            }
        });
        Ok(Self { copy })
    }

    /// The newest registry this node has, now and whenever it changes. `None`
    /// until the first one arrives.
    pub fn registry(&self) -> watch::Receiver<Option<Registry>> {
        self.copy.registry.subscribe()
    }

    /// Writes a new registry for everyone. Says if it was any different.
    pub async fn publish(&self, registry: &Registry) -> anyhow::Result<bool> {
        let me = self.copy.me;
        if !ids(registry)?.contains(&me) {
            bail!(
                "this machine isn't under `nodes`, so the others would shut it out. Its id: {me}"
            );
        }
        registry.check().map_err(anyhow::Error::msg)?;
        if self.copy.registry.borrow().as_ref() == Some(registry) {
            return Ok(false);
        }
        let author = self.copy.docs.author_default().await?;
        let json = serde_json::to_vec(registry)?;
        self.copy.doc.set_bytes(author, KEY, json).await?;
        self.copy.reload().await?;
        Ok(true)
    }

    /// Lets another node join through this one, to read but not to write.
    pub async fn ticket(&self) -> anyhow::Result<String> {
        let everything = AddrInfoOptions::RelayAndAddresses;
        let ticket = self.copy.doc.share(ShareMode::Read, everything).await?;
        Ok(ticket.to_string())
    }
}

fn ids(registry: &Registry) -> anyhow::Result<HashSet<EndpointId>> {
    let ids = registry.nodes.keys();
    ids.map(|id| id.parse().with_context(|| format!("bad node id {id:?}")))
        .collect()
}

impl Copy {
    /// The content of the newest entry.
    async fn newest(&self) -> anyhow::Result<Option<Hash>> {
        let query = Query::single_latest_per_key().key_exact(KEY);
        let entry = self.doc.get_one(query).await?;
        Ok(entry.map(|e| e.content_hash()))
    }

    async fn reload(&self) -> anyhow::Result<()> {
        let _guard = self.reloading.lock().await;
        // The entry comes first, its content a moment later or, if this node
        // stops in between, much later. Until then the last complete one counts.
        let complete = format!("registry-{}", self.doc.id());
        let hash = match self.newest().await? {
            Some(hash) if self.blobs.has(hash).await? => hash,
            _ => match self.blobs.tags().get(&complete).await? {
                Some(tag) => tag.hash,
                None => return Ok(()),
            },
        };
        let json = self.blobs.get_bytes(hash).await?;
        let new = serde_json::from_slice(&json).context("this version can't read the notebook")?;
        let nodes = ids(&new)?;
        if self.registry.borrow().as_ref() == Some(&new) {
            return Ok(());
        }
        // On disk before it counts, so a crash can't bring a removed node back.
        self.blobs.tags().set(&complete, hash).await?;
        self.blobs.sync_db().await?;
        self.gate.set(nodes);
        self.registry.send_replace(Some(new));
        Ok(())
    }

    async fn listen(&self, mut events: impl Stream<Item = anyhow::Result<LiveEvent>> + Unpin) {
        while let Some(event) = events.next().await {
            let news = matches!(
                event,
                Ok(LiveEvent::ContentReady { .. }
                    | LiveEvent::InsertRemote { .. }
                    | LiveEvent::PendingContentReady)
            );
            if news && let Err(e) = self.reload().await {
                tracing::warn!("can't read the notebook: {e:#}");
            }
        }
    }

    async fn keep_in_touch(&self) {
        let mut ticks = interval(SYNC_EVERY);
        loop {
            ticks.tick().await;
            if let Err(e) = self.catch_up().await {
                tracing::warn!("can't update the notebook: {e:#}");
            }
        }
    }

    async fn catch_up(&self) -> anyhow::Result<()> {
        self.doc.start_sync(self.seeds.clone()).await?;
        // iroh-docs forgets over a restart that an entry still lacks its content.
        if let Some(hash) = self.newest().await?
            && !self.blobs.has(hash).await?
        {
            let nodes = self.sources().await?;
            let download = self.downloader.download(hash, nodes);
            timeout(CONNECT_TIMEOUT, download).await??;
            self.reload().await?;
        }
        Ok(())
    }

    /// Nodes that may have what's missing here.
    async fn sources(&self) -> anyhow::Result<BTreeSet<EndpointId>> {
        let mut nodes: BTreeSet<_> = self.seeds.iter().map(|seed| seed.id).collect();
        for id in self.doc.get_sync_peers().await?.unwrap_or_default() {
            nodes.insert(EndpointId::from_bytes(&id)?);
        }
        Ok(nodes)
    }
}

#[cfg(test)]
mod tests {
    use std::{net::SocketAddr, path::PathBuf};

    use iroh::{SecretKey, endpoint::Connection};
    use iroh_blobs::get::request::{GetBlobItem, get_blob};
    use kurir_ai2_proto::NodeEntry;
    use tempfile::TempDir;
    use tokio::runtime::Runtime;

    use super::*;

    #[derive(Clone)]
    struct Machine {
        key: SecretKey,
        /// Fixed, so others find it again after a restart.
        addr: SocketAddr,
        data: PathBuf,
        peers: Vec<EndpointId>,
    }

    /// A machine that's on. It has its own runtime, so turning it off leaves
    /// as little behind as ending its process would.
    struct Running {
        addr: SocketAddr,
        net: Net,
        notebook: Notebook,
        runtime: Runtime,
    }

    /// Machines that all know each other.
    fn machines<const N: usize>(dir: &TempDir) -> [Machine; N] {
        let keys: [_; N] = std::array::from_fn(|_| SecretKey::generate());
        let ids: Vec<_> = keys.iter().map(SecretKey::public).collect();
        keys.map(|key| {
            // Its own loopback address, so no other test can take its port while
            // it's off. macOS only has 127.0.0.1 unless you add more.
            let [a, b, c, ..] = *key.public().as_bytes();
            let socket = std::net::UdpSocket::bind(SocketAddr::from(([127, a, b, c], 0))).unwrap();
            Machine {
                addr: socket.local_addr().unwrap(),
                data: dir.path().join(key.public().to_string()),
                peers: ids.clone(),
                key,
            }
        })
    }

    impl Machine {
        /// Joins with `ticket`, or is the admin without one.
        async fn on(&self, ticket: Option<&str>) -> Running {
            let runtime = Runtime::new().unwrap();
            let (me, ticket) = (self.clone(), ticket.map(str::to_owned));
            let start = async move {
                let (net, _) = Net::start(me.key, me.addr, false, &me.data, me.peers).await?;
                let notebook = match ticket {
                    Some(ticket) => Notebook::join(&net, &ticket).await?,
                    None => Notebook::own(&net).await?,
                };
                anyhow::Ok((net, notebook))
            };
            let (net, notebook) = runtime.spawn(start).await.unwrap().unwrap();
            Running {
                addr: self.addr,
                net,
                notebook,
                runtime,
            }
        }
    }

    impl Running {
        async fn wait_for(&self, wanted: &Registry) {
            let mut registry = self.notebook.registry();
            let arrived = registry.wait_for(|r| r.as_ref() == Some(wanted));
            let arrived = timeout(Duration::from_secs(20), arrived).await;
            arrived.expect("the change never arrived").unwrap();
        }

        async fn off(self) {
            self.net.shutdown().await.unwrap();
            drop(self.notebook);
            self.runtime.shutdown_background();
            for _ in 0..100 {
                if std::net::UdpSocket::bind(self.addr).is_ok() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("{} is still in use", self.addr);
        }
    }

    fn registry(machines: &[Machine], folder: &str) -> Registry {
        let entry = |m: &Machine| {
            let entry = NodeEntry {
                name: "n".into(),
                role: "r".into(),
                config: Default::default(),
            };
            (m.key.public().to_string(), entry)
        };
        let mut registry = Registry {
            nodes: machines.iter().map(entry).collect(),
            ..Default::default()
        };
        registry.global.insert("folder".into(), folder.into());
        registry
    }

    #[tokio::test]
    async fn every_copy_matches_and_only_the_owner_writes() {
        let dir = TempDir::new().unwrap();
        let all: [_; 3] = machines(&dir);
        let admin = all[0].on(None).await;
        let ticket = admin.notebook.ticket().await.unwrap();
        let (a, b) = (
            all[1].on(Some(&ticket)).await,
            all[2].on(Some(&ticket)).await,
        );

        for folder in ["first", "second"] {
            let new = registry(&all, folder);
            assert!(admin.notebook.publish(&new).await.unwrap());
            assert!(!admin.notebook.publish(&new).await.unwrap());
            a.wait_for(&new).await;
            b.wait_for(&new).await;
        }

        assert!(a.notebook.publish(&registry(&all, "forged")).await.is_err());
        let without_admin = registry(&all[1..], "x");
        assert!(admin.notebook.publish(&without_admin).await.is_err());
        let mut leaky = registry(&all, "x");
        leaky.global.insert("redis_url".into(), "secret".into());
        assert!(admin.notebook.publish(&leaky).await.is_err());
        for machine in [admin, a, b] {
            machine.off().await;
        }
    }

    /// Opens a connection, and makes sure the other side wants it too.
    async fn connect(from: &Running, to: &Running) -> anyhow::Result<Connection> {
        let conn = from
            .net
            .endpoint
            .connect(to.net.endpoint.addr(), iroh_blobs::ALPN);
        let conn = timeout(CONNECT_TIMEOUT, conn).await??;
        // Any answer will do. Nobody has this file.
        let mut answer = get_blob(conn.clone(), Hash::EMPTY);
        while let Some(item) = answer.next().await {
            if let GetBlobItem::Error(e) = item {
                return Err(e.into());
            }
        }
        Ok(conn)
    }

    #[tokio::test]
    async fn the_notebook_decides_who_may_connect() {
        let dir = TempDir::new().unwrap();
        let mut all: [_; 3] = machines(&dir);
        // Nothing but the notebook introduces them.
        all.iter_mut().for_each(|m| m.peers.clear());
        let admin = all[0].on(None).await;
        let ticket = admin.notebook.ticket().await.unwrap();
        let (a, b) = (
            all[1].on(Some(&ticket)).await,
            all[2].on(Some(&ticket)).await,
        );
        assert!(connect(&a, &b).await.is_err());

        let everyone = registry(&all, "x");
        let without_b = registry(&all[..2], "x");
        for _ in 0..2 {
            // The admin doesn't know the others yet, so they call in.
            admin.notebook.publish(&everyone).await.unwrap();
            a.wait_for(&everyone).await;
            b.wait_for(&everyone).await;
            let conn = connect(&b, &a).await.unwrap();
            assert!(conn.close_reason().is_none());

            admin.notebook.publish(&without_b).await.unwrap();
            let why = timeout(CONNECT_TIMEOUT, conn.closed()).await.unwrap();
            assert!(why.to_string().contains("unknown node"), "{why}");
            a.wait_for(&without_b).await;
            assert!(connect(&b, &a).await.is_err());
            assert!(connect(&a, &b).await.is_err());
        }
        for machine in [admin, a, b] {
            machine.off().await;
        }
    }

    #[tokio::test]
    async fn copies_survive_and_catch_up() {
        let dir = TempDir::new().unwrap();
        let all: [_; 3] = machines(&dir);
        let admin = all[0].on(None).await;
        let ticket = admin.notebook.ticket().await.unwrap();
        let first = registry(&all, "first");
        admin.notebook.publish(&first).await.unwrap();
        let a = all[1].on(Some(&ticket)).await;
        a.wait_for(&first).await;

        // Without the admin, the copy is still there after a restart, and is
        // enough for a new node to join.
        admin.off().await;
        a.off().await;
        let a = all[1].on(Some(&ticket)).await;
        assert_eq!(a.notebook.registry().borrow().as_ref(), Some(&first));
        let through_a = a.notebook.ticket().await.unwrap();
        let b = all[2].on(Some(&through_a)).await;
        b.wait_for(&first).await;

        // Changes made while a node was off reach it, also through others.
        b.off().await;
        let admin = all[0].on(None).await;
        let second = registry(&all, "second");
        admin.notebook.publish(&second).await.unwrap();
        a.wait_for(&second).await;
        admin.off().await;
        let b = all[2].on(Some(&through_a)).await;
        b.wait_for(&second).await;

        // An entry whose content got lost is completed again.
        b.off().await;
        std::fs::remove_dir_all(all[2].data.join("blobs")).unwrap();
        let b = all[2].on(Some(&through_a)).await;
        assert_eq!(b.notebook.registry().borrow().as_ref(), None);
        b.wait_for(&second).await;
        a.off().await;
        b.off().await;
    }

    #[tokio::test]
    async fn an_unfinished_change_leaves_the_old_registry_in_charge() {
        let dir = TempDir::new().unwrap();
        let all: [_; 2] = machines(&dir);
        let admin = all[0].on(None).await;
        let ticket = admin.notebook.ticket().await.unwrap();
        let old = registry(&all, "old");
        admin.notebook.publish(&old).await.unwrap();
        let a = all[1].on(Some(&ticket)).await;
        a.wait_for(&old).await;

        // The entry gets through, but nobody has its content.
        let copy = &admin.notebook.copy;
        let author = copy.docs.author_default().await.unwrap();
        let lost = Hash::new("lost");
        copy.doc.set_hash(author, KEY, lost, 4).await.unwrap();
        let arrived = async {
            while a.notebook.copy.newest().await.unwrap() != Some(lost) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        timeout(Duration::from_secs(20), arrived).await.unwrap();
        assert_eq!(a.notebook.registry().borrow().as_ref(), Some(&old));

        admin.off().await;
        a.off().await;
        let a = all[1].on(Some(&ticket)).await;
        assert_eq!(a.notebook.registry().borrow().as_ref(), Some(&old));
        a.off().await;
    }
}
