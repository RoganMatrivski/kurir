use std::{io::SeekFrom, net::SocketAddr, path::Path, time::Duration};

use anyhow::{Context, anyhow, bail};
use bao_tree::io::BaoContentItem;
use futures::StreamExt;
use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey, endpoint::presets, protocol::Router};
use iroh_blobs::{
    BlobsProtocol, Hash,
    get::request::{GetBlobItem, get_blob},
    store::{
        GcConfig,
        fs::{FsStore, options::Options},
    },
};
use iroh_docs::{engine::ProtectCallbackHandler, protocol::Docs};
use iroh_gossip::net::Gossip;
use irpc_iroh::IrohProtocol;
use serde::{Deserialize, Serialize};
use tokio::{
    fs::{self, File},
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::mpsc,
    time::timeout,
};
use uuid::Uuid;

use crate::{
    gate::Gate,
    release::{CALL_ALPN, Call, CallMessage},
};

pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// The payload of a file's run: where its bytes are, not the bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileTicket {
    pub root: Uuid,
    /// Only for showing to people. It comes from another machine, so never
    /// build a path from it. Use `root`.
    pub name: String,
    pub hash: Hash,
    pub source: EndpointAddr,
}

/// Reads this node's secret key, making one on the first start.
pub async fn load_key(path: &Path) -> anyhow::Result<SecretKey> {
    match fs::read(path).await {
        Ok(bytes) => {
            let bytes: [u8; 32] = bytes
                .try_into()
                .ok()
                .with_context(|| format!("{} is not a 32-byte key", path.display()))?;
            Ok(SecretKey::from_bytes(&bytes))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let key = SecretKey::generate();
            create_private(path, &key.to_bytes())
                .await
                .with_context(|| format!("can't create key {}", path.display()))?;
            Ok(key)
        }
        Err(e) => Err(e).with_context(|| format!("can't read key {}", path.display())),
    }
}

/// Makes a new file that other users of this machine can't read.
pub(crate) async fn create_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut options = File::options();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(path).await?;
    file.write_all(bytes).await?;
    file.sync_all().await
}

/// This node's side of the network: its endpoint, and the files it serves.
#[derive(Debug)]
pub struct Net {
    pub endpoint: Endpoint,
    pub blobs: FsStore,
    pub(crate) docs: Docs,
    pub(crate) gate: Gate,
    router: Router,
}

impl Net {
    /// Starts serving, but only to `peers`. A notebook takes over that list. `data` is where this node keeps
    /// what it needs after a restart. The receiver gets what peers ask.
    pub async fn start(
        key: SecretKey,
        addr: SocketAddr,
        public_relays: bool,
        data: &Path,
        peers: impl IntoIterator<Item = EndpointId>,
    ) -> anyhow::Result<(Self, mpsc::Receiver<CallMessage>)> {
        let gate = Gate::default();
        gate.set(peers.into_iter().collect());
        let endpoint = bind(key, addr, public_relays, gate.clone()).await?;
        let root = std::path::absolute(data.join("blobs"))?;
        let mut options = Options::new(&root);
        // Keeps the notebook's content for as long as the notebook refers to it.
        let (protect, add_protected) = ProtectCallbackHandler::new();
        options.gc = Some(GcConfig {
            interval: Duration::from_secs(300),
            add_protected: Some(add_protected),
        });
        let blobs = FsStore::load_with_opts(root.join("blobs.db"), options)
            .await
            .map_err(|e| anyhow!("can't open the store in {}: {e:#}", root.display()))?;
        let gossip = Gossip::builder().spawn(endpoint.clone());
        let docs = Docs::persistent(data.to_owned())
            .protect_handler(protect)
            .spawn(endpoint.clone(), (*blobs).clone(), gossip.clone())
            .await
            .with_context(|| format!("can't open the notebooks in {}", data.display()))?;
        let (calls, incoming) = mpsc::channel(16);
        let router = Router::builder(endpoint.clone())
            .accept(iroh_blobs::ALPN, BlobsProtocol::new(&blobs, None))
            .accept(iroh_gossip::ALPN, gossip)
            .accept(iroh_docs::ALPN, docs.clone())
            .accept(CALL_ALPN, IrohProtocol::<Call>::with_sender(calls))
            .spawn();
        let net = Self {
            endpoint,
            blobs,
            docs,
            gate,
            router,
        };
        Ok((net, incoming))
    }

    /// Closes everything, the file store included.
    pub async fn shutdown(self) -> anyhow::Result<()> {
        Ok(self.router.shutdown().await?)
    }
}

/// Opens this node's iroh endpoint. With `public_relays`, nodes on different
/// networks can find each other through n0's servers. Without, nothing leaves
/// the networks `addr` listens on.
async fn bind(
    key: SecretKey,
    addr: SocketAddr,
    public_relays: bool,
    gate: Gate,
) -> anyhow::Result<Endpoint> {
    let builder = if public_relays {
        Endpoint::builder(presets::N0)
    } else {
        Endpoint::builder(presets::Minimal)
    };
    let endpoint = builder
        .secret_key(key)
        .hooks(gate)
        .clear_ip_transports()
        .bind_addr(addr)?
        .bind()
        .await
        .with_context(|| format!("can't listen on {addr}"))?;
    if public_relays {
        // Offline at start is fine: iroh keeps trying.
        let _ = timeout(CONNECT_TIMEOUT, endpoint.online()).await;
    }
    Ok(endpoint)
}

/// Pulls a run's file from its producer into `dest`. Every chunk is checked
/// against the hash, and `dest` only appears once the whole file is on disk.
pub async fn fetch(endpoint: &Endpoint, ticket: &FileTicket, dest: &Path) -> anyhow::Result<()> {
    let conn = endpoint.connect(ticket.source.clone(), iroh_blobs::ALPN);
    let conn = timeout(CONNECT_TIMEOUT, conn)
        .await
        .context("the producer didn't answer")?
        .context("can't reach the producer")?;

    // Unique, so two workers on the same ticket can't write into each other's file.
    let part = dest.with_extension(format!("part-{}", Uuid::now_v7()));
    let result = async {
        let mut file = File::create(&part).await?;
        let mut items = get_blob(conn, ticket.hash);
        loop {
            match items.next().await {
                Some(GetBlobItem::Item(BaoContentItem::Leaf(leaf))) => {
                    file.seek(SeekFrom::Start(leaf.offset)).await?;
                    file.write_all(&leaf.data).await?;
                }
                Some(GetBlobItem::Item(_)) => {}
                Some(GetBlobItem::Done(_)) => break,
                Some(GetBlobItem::Error(e)) => return Err(e).context("transfer failed"),
                None => bail!("the transfer stopped early"),
            }
        }
        file.sync_all().await?;
        drop(file);
        fs::rename(&part, dest).await?;
        Ok(())
    }
    .await;
    if result.is_err() {
        let _ = fs::remove_file(&part).await;
    }
    result
}
