use std::path::{Path, PathBuf};

use kurir_ai2_core::CallMessage;
use tokio::{fs, sync::mpsc};
use uuid::Uuid;

/// Moves a run's folder to `done/` when a worker says its result is safe.
pub async fn answer(mut calls: mpsc::Receiver<CallMessage>, folder: PathBuf) {
    while let Some(CallMessage::Release(call)) = calls.recv().await {
        let root = call.inner.root;
        let released = finish(&folder, root, "done").await;
        if let Err(e) = &released {
            tracing::warn!(%root, "can't release: {e}");
        }
        // The worker asks again if it never gets this.
        let _ = call.tx.send(released.map_err(|e| e.to_string())).await;
    }
}

/// Moves `work/<root>` to `<place>/<root>`. Fine to repeat.
pub async fn finish(folder: &Path, root: Uuid, place: &str) -> std::io::Result<()> {
    let to = folder.join(place).join(root.to_string());
    match fs::rename(folder.join("work").join(root.to_string()), &to).await {
        Err(_) if fs::try_exists(&to).await? => Ok(()),
        result => result,
    }
}
