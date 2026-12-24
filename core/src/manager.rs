use std::{io::ErrorKind, path::Path, time::Duration};

use anyhow::{Context, bail};
use iroh::SecretKey;
use kurir_ai2_proto::{
    NodeConfig,
    manager::{ID_HEADER, SIGNATURE_HEADER, TIME_HEADER, signing_string},
};
use reqwest::{StatusCode, Url};
use tokio::fs;

use crate::{net::create_private, status::unix_now};

/// Asks the manager for this node's config, proving who we are with our key.
/// If the manager is down, its last answer is used, from the file `saved`.
pub async fn config_from_manager(
    url: &str,
    key: &SecretKey,
    saved: &Path,
) -> anyhow::Result<NodeConfig> {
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
    let request = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        // A redirect would send the signed headers somewhere else.
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .get(url.join("/config")?)
        .header(ID_HEADER, key.public().to_string())
        .header(TIME_HEADER, time)
        .header(SIGNATURE_HEADER, hex::encode(signature.to_bytes()));
    let answer = async {
        let response = request.send().await?;
        let status = response.status();
        if status.is_server_error() {
            response.error_for_status_ref()?;
        }
        Ok::<_, reqwest::Error>((status, response.bytes().await?))
    };
    let body = match answer.await {
        Ok((StatusCode::OK, body)) => body,
        Ok((StatusCode::UNAUTHORIZED, _)) => {
            // Or a removed node could still start when the manager is down.
            match fs::remove_file(saved).await {
                Err(e) if e.kind() != ErrorKind::NotFound => {
                    return Err(e).with_context(|| format!("can't delete {}", saved.display()));
                }
                _ => {}
            }
            bail!(
                "the manager refused this node. Is {} in its list, and is the clock right?",
                key.public()
            );
        }
        Ok((status, _)) => bail!("the manager answered {status}. Is the URL right?"),
        Err(down) => {
            let json = match fs::read(saved).await {
                Ok(json) => json,
                Err(_) => return Err(down).context("can't reach the manager"),
            };
            tracing::warn!("can't reach the manager, using its last config: {down}");
            return serde_json::from_slice(&json)
                .with_context(|| format!("bad saved config {}", saved.display()));
        }
    };
    let config = serde_json::from_slice(&body)
        .context("the manager sent a config this version can't read")?;
    save(saved, &body)
        .await
        .with_context(|| format!("can't save the config to {}", saved.display()))?;
    Ok(config)
}

/// It holds passwords, so only this user may read it.
async fn save(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let part = path.with_extension("part");
    match fs::remove_file(&part).await {
        Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    create_private(&part, bytes).await?;
    fs::rename(part, path).await
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::TcpListener,
    };

    use super::*;

    /// A manager that gives one answer, then is gone.
    fn answer_once(answer: String) -> String {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", server.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut conn, _) = server.accept().unwrap();
            let mut request = vec![];
            while !request.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                conn.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
            }
            conn.write_all(answer.as_bytes()).unwrap();
        });
        url
    }

    fn http(status: &str, body: &str) -> String {
        let length = body.len();
        format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}")
    }

    #[tokio::test]
    async fn saved_config_is_only_for_when_the_manager_is_down() {
        let dir = tempfile::TempDir::new().unwrap();
        let saved = dir.path().join("node.config.json");
        let key = SecretKey::generate();
        let ask = async |answer: String| {
            let config = config_from_manager(&answer_once(answer), &key, &saved).await;
            config.map(|c| c.name).map_err(|e| format!("{e:#}"))
        };
        let down = String::new;
        let config = |name| http("200 OK", &format!(r#"{{"name":"{name}","redis_url":"r"}}"#));

        assert!(ask(down()).await.unwrap_err().contains("can't reach"));
        assert_eq!(ask(config("one")).await.unwrap(), "one");
        assert_eq!(ask(config("two")).await.unwrap(), "two");
        assert_eq!(ask(down()).await.unwrap(), "two");
        assert_eq!(ask(http("503 Down", "")).await.unwrap(), "two");
        // A wrong URL is a mistake to fix, not a manager that's down.
        assert!(ask(http("404 Not Found", "")).await.is_err());
        assert!(
            ask(http("401 No", ""))
                .await
                .unwrap_err()
                .contains("refused")
        );
        assert!(ask(down()).await.unwrap_err().contains("can't reach"));
    }
}
