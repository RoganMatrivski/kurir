use std::time::Duration;

use anyhow::{Context, bail};
use iroh::SecretKey;
use kurir_ai2_proto::{
    Registry,
    manager::{ID_HEADER, REGISTRY_PATH, SIGNATURE_HEADER, TIME_HEADER, signing_string},
};
use reqwest::{StatusCode, Url};

use crate::status::unix_now;

/// Asks the manager for the registry, proving who we are with our key. Only
/// the admin machine gets it.
pub async fn registry_from_manager(url: &str, key: &SecretKey) -> anyhow::Result<Registry> {
    let url: Url = url.parse().context("bad manager URL")?;
    let host = url.host_str().context("the manager URL has no host")?;
    // Whatever comes back decides who may connect, so it may not be changed on the way.
    let local = ["127.0.0.1", "localhost", "[::1]"].contains(&host);
    if url.scheme() != "https" && !local {
        bail!("the manager URL must start with https://");
    }
    let host = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let time = unix_now()?;
    let signature = key.sign(signing_string(&host, REGISTRY_PATH, time).as_bytes());

    // reqwest needs a process-wide TLS provider. Fails if there already is one, which is fine.
    let provider = iroh::tls::default_provider();
    let _ = provider.as_ref().clone().install_default();
    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        // A redirect would send the signed headers somewhere else.
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .get(url.join(REGISTRY_PATH)?)
        .header(ID_HEADER, key.public().to_string())
        .header(TIME_HEADER, time)
        .header(SIGNATURE_HEADER, hex::encode(signature.to_bytes()))
        .send()
        .await
        .context("can't reach the manager")?;
    if response.status() == StatusCode::UNAUTHORIZED {
        bail!(
            "the manager refused this machine. Is {} in its list as an `admin`, and is the clock right?",
            key.public()
        );
    }
    let registry = response.error_for_status()?.json().await;
    registry.context("the manager sent a list this version can't read")
}
