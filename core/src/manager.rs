use std::time::Duration;

use anyhow::{Context, bail};
use iroh::SecretKey;
use kurir_ai2_proto::{
    NodeConfig,
    manager::{ID_HEADER, SIGNATURE_HEADER, TIME_HEADER, signing_string},
};
use reqwest::Url;

use crate::status::unix_now;

/// Asks the manager for this node's config, proving who we are with our key.
pub async fn config_from_manager(url: &str, key: &SecretKey) -> anyhow::Result<NodeConfig> {
    let url: Url = url.parse().context("bad manager URL")?;
    let host = url.host_str().context("the manager URL has no host")?;
    // The answer holds passwords, so it may not cross a network in the open.
    let local = ["127.0.0.1", "localhost", "[::1]"].contains(&host);
    if url.scheme() != "https" && !local {
        bail!("the manager URL must start with https://");
    }
    let host = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let time = unix_now()?;
    let signature = key.sign(signing_string(&host, time).as_bytes());

    // reqwest needs a process-wide TLS provider. Fails if there already is one, which is fine.
    let provider = iroh::tls::default_provider();
    let _ = provider.as_ref().clone().install_default();
    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        // A redirect would send the signed headers somewhere else.
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .get(url.join("/config")?)
        .header(ID_HEADER, key.public().to_string())
        .header(TIME_HEADER, time)
        .header(SIGNATURE_HEADER, hex::encode(signature.to_bytes()))
        .send()
        .await
        .context("can't reach the manager")?;
    if response.status() == reqwest::StatusCode::UNAUTHORIZED {
        bail!(
            "the manager refused this node. Is {} in its list, and is the clock right?",
            key.public()
        );
    }
    let config = response.error_for_status()?.json().await;
    config.context("the manager sent a config this version can't read")
}
