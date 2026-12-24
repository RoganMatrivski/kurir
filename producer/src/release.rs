use std::path::PathBuf;

use iroh::{
    endpoint::Connection,
    protocol::{AcceptError, ProtocolHandler},
};
use tokio::fs;
use uuid::Uuid;

/// Moves a run's folder to `done/` when a worker says its result is safe.
#[derive(Debug, Clone)]
pub struct Release {
    pub folder: PathBuf,
}

impl ProtocolHandler for Release {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        let (mut send, mut recv) = conn.accept_bi().await?;
        let mut root = [0; 16];
        recv.read_exact(&mut root)
            .await
            .map_err(AcceptError::from_err)?;
        let root = Uuid::from_bytes(root);
        let released = finish(&self.folder, root, "done").await;
        if let Err(e) = &released {
            tracing::warn!(%root, "can't release: {e}");
        }
        send.write_all(&[released.is_ok() as u8])
            .await
            .map_err(AcceptError::from_err)?;
        send.finish()?;
        // The worker hangs up once it has the answer.
        conn.closed().await;
        Ok(())
    }
}

/// Moves `work/<root>` to `<place>/<root>`. Fine to repeat.
pub async fn finish(folder: &std::path::Path, root: Uuid, place: &str) -> std::io::Result<()> {
    let to = folder.join(place).join(root.to_string());
    match fs::rename(folder.join("work").join(root.to_string()), &to).await {
        Err(_) if fs::try_exists(&to).await? => Ok(()),
        result => result,
    }
}
