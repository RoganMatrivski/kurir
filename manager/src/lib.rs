//! Hands out configs and shows what's going on. Jobs and files never pass
//! through here, so nodes that are already running don't notice if it's down.

mod page;
mod redis;

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use kurir_ai2_proto::{
    NodeConfig, RunStatus, WorkerInfo, keys,
    manager::{
        CONFIG_PATH, ID_HEADER, ManagerConfig, REGISTRY_PATH, Refused, Request, SIGNATURE_HEADER,
        TIME_HEADER,
    },
};
use serde::Serialize;
use tower_service::Service;
use uuid::Uuid;
use worker::{Context, Env, HttpRequest, console_error, console_warn, event};

use redis::Redis;

const RUNS_SHOWN: &str = "49";

type Error = Box<dyn std::error::Error + Send + Sync>;

#[event(fetch)]
async fn fetch(req: HttpRequest, env: Env, _ctx: Context) -> worker::Result<Response> {
    let mut app = Router::new()
        .route("/", get(dashboard))
        .route(CONFIG_PATH, get(config))
        .route(REGISTRY_PATH, get(registry))
        .with_state(env);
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

async fn config(State(env): State<Env>, headers: HeaderMap) -> Response {
    answer(&env, CONFIG_PATH, &headers, ManagerConfig::config_for)
}

async fn registry(State(env): State<Env>, headers: HeaderMap) -> Response {
    answer(&env, REGISTRY_PATH, &headers, ManagerConfig::registry_for)
}

fn answer<T: Serialize>(
    env: &Env,
    path: &str,
    headers: &HeaderMap,
    find: fn(&ManagerConfig, &Request, u64) -> Result<T, Refused>,
) -> Response {
    let manager = match load(env) {
        Ok(manager) => manager,
        Err(e) => return broken(e),
    };
    let text = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
    };
    let request = Request {
        host: text(header::HOST.as_str()),
        path,
        id: text(ID_HEADER),
        time: text(TIME_HEADER).parse().unwrap_or(0),
        signature: text(SIGNATURE_HEADER),
    };
    match find(&manager, &request, now()) {
        Ok(found) => ([(header::CACHE_CONTROL, "no-store")], Json(found)).into_response(),
        Err(why) => {
            // The caller learns nothing about which check failed.
            console_warn!("refused {:?} at {path}: {why}", request.id);
            StatusCode::UNAUTHORIZED.into_response()
        }
    }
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
    // Only the prefix matters, but this also fills in its default.
    let global: NodeConfig = {
        let mut global = manager.registry.global.clone();
        global.insert("name".into(), "manager".into());
        serde_json::from_value(global.into())?
    };
    let key = |name: &str| format!("{}:{name}", global.prefix);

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
