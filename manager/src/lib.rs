//! Shows what's going on. It only reads, and nothing depends on it.

mod page;
mod redis;

use axum::{
    Router,
    extract::State,
    http::{StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use kurir_ai2_proto::{RunStatus, WorkerInfo, keys};
use serde::Deserialize;
use tower_service::Service;
use uuid::Uuid;
use worker::{Context, Env, HttpRequest, console_error, event};

use redis::Redis;

const RUNS_SHOWN: &str = "49";

/// Kept as one secret.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManagerConfig {
    /// A read-only Redis login.
    status_redis_url: String,
    /// The `prefix` in the nodes' files.
    #[serde(default = "default_prefix")]
    prefix: String,
}

fn default_prefix() -> String {
    keys::DEFAULT_PREFIX.to_owned()
}

type Error = Box<dyn std::error::Error + Send + Sync>;

#[event(fetch)]
async fn fetch(req: HttpRequest, env: Env, _ctx: Context) -> worker::Result<Response> {
    let mut app = Router::new().route("/", get(dashboard)).with_state(env);
    Ok(app.call(req).await?)
}

fn load(env: &Env) -> Result<ManagerConfig, Error> {
    let json = env
        .secret("KURIR_AI2_MANAGER_CONFIG")
        .map_err(|e| format!("KURIR_AI2_MANAGER_CONFIG isn't set: {e}"))?
        .to_string();
    Ok(serde_json::from_str(&json)?)
}

fn now() -> u64 {
    worker::Date::now().as_millis() / 1000
}

#[worker::send]
async fn dashboard(State(env): State<Env>) -> Response {
    let read = async {
        let manager = load(&env)?;
        read_state(&manager).await
    };
    match read.await {
        Ok((workers, runs)) => (
            [
                (header::CACHE_CONTROL, "no-store"),
                (
                    header::CONTENT_SECURITY_POLICY,
                    "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'",
                ),
            ],
            Html(page::render(&workers, &runs)),
        )
            .into_response(),
        Err(e) => broken(e),
    }
}

async fn read_state(
    manager: &ManagerConfig,
) -> Result<(Vec<WorkerInfo>, Vec<(Uuid, RunStatus)>), Error> {
    let key = |name: &str| format!("{}:{name}", manager.prefix);

    let mut redis = Redis::connect(&manager.status_redis_url).await?;
    let time = now().to_string();
    let workers = redis
        .list(&["ZRANGEBYSCORE", &key(keys::WORKERS), &time, "+inf"])
        .await?
        .iter()
        .map(|w| serde_json::from_str(w))
        .collect::<Result<_, _>>()?;
    let roots = redis
        .list(&["ZREVRANGE", &key(keys::RUNS), "0", RUNS_SHOWN])
        .await?;
    let mut runs = vec![];
    for root in roots {
        let root: Uuid = root.parse()?;
        // Missing means it expired between the two reads.
        if let Some(status) = redis.text(&["GET", &key(&keys::status(root))]).await? {
            runs.push((root, serde_json::from_str(&status)?));
        }
    }
    Ok((workers, runs))
}

fn broken(e: Error) -> Response {
    console_error!("{e}");
    let message = "Something is wrong, see the manager's log.";
    (StatusCode::INTERNAL_SERVER_ERROR, message).into_response()
}
