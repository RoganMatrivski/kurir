use std::{io::SeekFrom, net::SocketAddr, path::Path, time::Duration};

use anyhow::{Context, bail};
use bao_tree::io::BaoContentItem;
use futures::StreamExt;
use iroh::{
    Endpoint, EndpointAddr, SecretKey,
    endpoint::{Connection, presets},
};
use iroh_blobs::{
    Hash,
    get::request::{GetBlobItem, get_blob},
};
use serde::{Deserialize, Serialize};
use tokio::{
    fs::{self, File},
    io::{AsyncSeekExt, AsyncWriteExt},
    time::timeout,
};
use uuid::Uuid;

/// The release protocol: the worker sends the run's 16-byte id, the producer
/// answers with one byte, 1 for done.
pub const RELEASE_ALPN: &[u8] = b"kurir-ai2/release/0";

const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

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

/// Opens this node's iroh endpoint. With `public_relays`, nodes on different
/// networks can find each other through n0's servers. Without, nothing leaves
/// the networks `addr` listens on.
pub async fn bind(
    key: SecretKey,
    addr: SocketAddr,
    public_relays: bool,
) -> anyhow::Result<Endpoint> {
    let builder = if public_relays {
        Endpoint::builder(presets::N0)
    } else {
        Endpoint::builder(presets::Minimal)
    };
    let endpoint = builder
        .secret_key(key)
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

async fn connect(
    endpoint: &Endpoint,
    ticket: &FileTicket,
    alpn: &[u8],
) -> anyhow::Result<Connection> {
    timeout(
        CONNECT_TIMEOUT,
        endpoint.connect(ticket.source.clone(), alpn),
    )
    .await
    .context("the producer didn't answer")?
    .context("can't reach the producer")
}

/// Pulls a run's file from its producer into `dest`. Every chunk is checked
/// against the hash, and `dest` only appears once the whole file is on disk.
pub async fn fetch(endpoint: &Endpoint, ticket: &FileTicket, dest: &Path) -> anyhow::Result<()> {
    let conn = connect(endpoint, ticket, iroh_blobs::ALPN).await?;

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

/// Tells the producer it can let go of the file. Only call this once the
/// result is safely stored. Fine to repeat.
pub async fn release(endpoint: &Endpoint, ticket: &FileTicket) -> anyhow::Result<()> {
    let conn = connect(endpoint, ticket, RELEASE_ALPN).await?;
    let answer = async {
        let (mut send, mut recv) = conn.open_bi().await?;
        send.write_all(ticket.root.as_bytes()).await?;
        send.finish()?;
        anyhow::Ok(recv.read_to_end(1).await?)
    };
    let answer = timeout(CONNECT_TIMEOUT, answer)
        .await
        .context("the producer didn't confirm the release")??;
    conn.close(0u32.into(), b"done");
    if answer != [1] {
        bail!("the producer couldn't release the file");
    }
    Ok(())
}
