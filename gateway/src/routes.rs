//! REST handlers.
//!
//! Mirrors the contract the peer2panda link language's `peer2panda-api` client
//! expects:
//!
//! | Method | Path         | Body / Query                     | Response                       |
//! |--------|--------------|----------------------------------|--------------------------------|
//! | GET    | /status      | —                                | `GatewayStatus`                |
//! | POST   | /node/init   | `{ topic?, storagePath? }`       | `{ nodeId, topic, ready }`     |
//! | GET    | /triples     | `?subject=&predicate=&object=`   | `{ triples: PandaTriple[] }`   |
//! | POST   | /triples     | `{ triples: PandaTriple[] }`     | `{ revision }`                 |
//! | DELETE | /triples     | `{ triples: PandaTriple[] }`     | `{ revision }`                 |
//! | GET    | /sync        | `?since=<revision>`              | `{ revision, additions, removals }` |

use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::json;

use crate::node::{ensure_bound, publish_and_wait};
use crate::state::{AppState, PandaTriple};

#[derive(Deserialize)]
pub struct NodeInitBody {
    #[serde(default)]
    pub topic: Option<String>,
}

#[derive(Deserialize)]
pub struct TriplesBody {
    #[serde(default)]
    pub triples: Vec<PandaTriple>,
}

fn err(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "error": message.into() }))).into_response()
}

/// GET /status
pub async fn status(State(state): State<Arc<AppState>>) -> Response {
    let inner = state.inner.lock().unwrap();
    Json(json!({
        "ok": true,
        "version": state.version,
        "nodeId": state.node_id().unwrap_or_default(),
        "topic": state.topic(),
        "ready": state.topic().is_some(),
        "opCount": inner.change_log.len(),
    }))
    .into_response()
}

/// POST /node/init
pub async fn node_init(
    State(state): State<Arc<AppState>>,
    body: Option<Json<NodeInitBody>>,
) -> Response {
    let requested = body.and_then(|Json(b)| b.topic);
    match ensure_bound(state, requested).await {
        Ok((node_id, topic)) => Json(json!({
            "nodeId": node_id,
            "topic": topic,
            "ready": true,
        }))
        .into_response(),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

/// GET /triples[?subject=&predicate=&object=]
pub async fn get_triples(
    State(state): State<Arc<AppState>>,
    Query(filter): Query<HashMap<String, String>>,
) -> Response {
    let subject = filter.get("subject");
    let predicate = filter.get("predicate");
    let object = filter.get("object");

    let inner = state.inner.lock().unwrap();
    let triples: Vec<PandaTriple> = inner
        .index
        .values()
        .filter(|t| subject.map_or(true, |s| &t.subject == s))
        .filter(|t| predicate.map_or(true, |p| &t.predicate == p))
        .filter(|t| object.map_or(true, |o| &t.object == o))
        .cloned()
        .collect();

    Json(json!({ "triples": triples })).into_response()
}

/// POST /triples
pub async fn post_triples(
    State(state): State<Arc<AppState>>,
    Json(body): Json<TriplesBody>,
) -> Response {
    if body.triples.is_empty() {
        return err(StatusCode::BAD_REQUEST, "triples array required");
    }
    match publish_and_wait(&state, &body.triples, "add").await {
        Ok(revision) => {
            Json(json!({ "revision": revision, "inserted": body.triples.len() })).into_response()
        }
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, e),
    }
}

/// DELETE /triples
pub async fn delete_triples(
    State(state): State<Arc<AppState>>,
    Json(body): Json<TriplesBody>,
) -> Response {
    if body.triples.is_empty() {
        return err(StatusCode::BAD_REQUEST, "triples array required");
    }
    match publish_and_wait(&state, &body.triples, "remove").await {
        Ok(revision) => {
            Json(json!({ "revision": revision, "deleted": body.triples.len() })).into_response()
        }
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, e),
    }
}

/// GET /sync?since=<revision>
pub async fn sync(
    State(state): State<Arc<AppState>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    // Parse the `since` sequence; absent or unparseable ⇒ full state (0).
    let since_seq = params
        .get("since")
        .and_then(|s| s.strip_prefix("rev-"))
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);

    let inner = state.inner.lock().unwrap();
    let mut additions: Vec<PandaTriple> = Vec::new();
    let mut removals: Vec<PandaTriple> = Vec::new();
    for entry in inner.change_log.iter().filter(|e| e.seq > since_seq) {
        additions.extend(entry.additions.iter().cloned());
        removals.extend(entry.removals.iter().cloned());
    }

    Json(json!({
        "revision": inner.current_revision(),
        "additions": additions,
        "removals": removals,
    }))
    .into_response()
}
