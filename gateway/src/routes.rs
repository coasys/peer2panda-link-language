//! REST handlers.
//!
//! Mirrors the contract the peer2panda link language's `peer2panda-api` client
//! expects:
//!
//! | Method | Path         | Body / Query                     | Response                       |
//! |--------|--------------|----------------------------------|--------------------------------|
//! | GET    | /status      | —                                | `GatewayStatus` (+ heads)      |
//! | POST   | /node/init   | `{ topic? }`                     | `{ nodeId, topic, ready }`     |
//! | GET    | /triples     | `?subject=&predicate=&object=`   | `{ triples: PandaTriple[] }`   |
//! | POST   | /triples     | `{ triples: PandaTriple[] }`     | `{ revision, inserted }`       |
//! | DELETE | /triples     | `{ triples: PandaTriple[] }`     | `{ revision, deleted }`        |
//! | GET    | /sync        | `?have=<author:seq,...>`         | `{ revision, heads, additions, removals, bootstrap }` |
//!
//! Sync rides the p2panda op-log partial order: the client sends its per-author
//! log heights (`have`), and the gateway replies with every operation whose
//! `seq_num` is beyond the client's head for that author (plus all operations
//! from authors the client has never seen). A missing/empty `have` is a genuine
//! cold-start bootstrap that returns the full folded link set.

use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};

use crate::node::{ensure_bound, publish_and_wait, publish_presence};
use crate::state::{AppState, PandaTriple};
use crate::telepresence::{now_ms, PresenceMsg, PRESENCE_TTL};

#[derive(serde::Deserialize)]
pub struct NodeInitBody {
    #[serde(default)]
    pub topic: Option<String>,
}

#[derive(serde::Deserialize)]
pub struct TriplesBody {
    #[serde(default)]
    pub triples: Vec<PandaTriple>,
}

fn err(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "error": message.into() }))).into_response()
}

/// Parse the `have` query param — `author:seq` pairs separated by `,` — into a
/// per-author head map. An empty/absent value yields an empty map (cold start).
fn parse_have(raw: Option<&String>) -> HashMap<String, u32> {
    let mut heads = HashMap::new();
    let Some(raw) = raw else { return heads };
    for pair in raw.split(',').filter(|s| !s.is_empty()) {
        if let Some((author, seq)) = pair.rsplit_once(':') {
            if let Ok(seq) = seq.parse::<u32>() {
                heads.insert(author.to_string(), seq);
            }
        }
    }
    heads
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
        "opCount": inner.op_log.len(),
        "revision": inner.revision_digest(),
        "heads": inner.heads(),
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
        .filter(|t| subject.is_none_or(|s| &t.subject == s))
        .filter(|t| predicate.is_none_or(|p| &t.predicate == p))
        .filter(|t| object.is_none_or(|o| &t.object == o))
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

/// GET /sync?have=<author:seq,...>
///
/// Rides the op-log partial order. Returns every op the caller is missing
/// (per-author `seq_num` beyond the caller's head) as first-class add/removal
/// diff entries, plus the current revision digest and the gateway's own heads
/// so the caller can advance its version vector. An absent/empty `have` is a
/// cold-start bootstrap returning the full folded set.
pub async fn sync(
    State(state): State<Arc<AppState>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let have = parse_have(params.get("have"));
    let bootstrap = have.is_empty();

    let inner = state.inner.lock().unwrap();

    if bootstrap {
        // Genuine cold-start: no known heads → hand over the full folded set as
        // additions. Steady-state callers pass `have` and take the op-log path.
        // Stamp each triple with its winning add op-hash so a freshly-bootstrapped
        // client can still reference links in first-class removals.
        let additions: Vec<PandaTriple> = inner
            .index
            .iter()
            .map(|(key, t)| {
                let mut t = t.clone();
                t.op_hash = inner.observed_add(key);
                t
            })
            .collect();
        return Json(json!({
            "revision": inner.revision_digest(),
            "heads": inner.heads(),
            "additions": additions,
            "removals": Vec::<PandaTriple>::new(),
            "bootstrap": true,
        }))
        .into_response();
    }

    // Steady state: walk the authoritative op-log in order, emitting every op
    // whose per-author seq_num is beyond the caller's head for that author.
    let mut additions: Vec<PandaTriple> = Vec::new();
    let mut removals: Vec<PandaTriple> = Vec::new();
    for entry in inner.op_log.iter() {
        let caller_head = have.get(&entry.author).copied();
        let missing = match caller_head {
            Some(h) => entry.seq_num > h,
            None => true, // caller has never seen this author
        };
        if !missing {
            continue;
        }
        let mut triple = entry.record.to_triple();
        // Stamp the op-hash so the caller can reference this add as `removedOp`
        // in a future removal (first-class observed-remove without a round-trip).
        triple.op_hash = Some(entry.op_hash.clone());
        if entry.record.is_remove() {
            removals.push(triple);
        } else {
            additions.push(triple);
        }
    }

    Json(json!({
        "revision": inner.revision_digest(),
        "heads": inner.heads(),
        "additions": additions,
        "removals": removals,
        "bootstrap": false,
    }))
    .into_response()
}

// ---------------------------------------------------------------------------
// Telepresence — the ephemeral gossip overlay. These handlers publish onto /
// read from `TelepresenceState`; none of them touches the op-log or the
// revision digest, so presence can never perturb convergence.
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize)]
pub struct StatusBody {
    pub did: String,
    #[serde(default)]
    pub status: Value,
}

#[derive(serde::Deserialize)]
pub struct SignalBody {
    pub from: String,
    pub to: String,
    #[serde(default)]
    pub payload: Value,
}

#[derive(serde::Deserialize)]
pub struct BroadcastBody {
    pub from: String,
    #[serde(default)]
    pub payload: Value,
}

/// POST /telepresence/status — announce the local agent online with a status.
pub async fn tp_status(
    State(state): State<Arc<AppState>>,
    Json(body): Json<StatusBody>,
) -> Response {
    if body.did.is_empty() {
        return err(StatusCode::BAD_REQUEST, "did required");
    }
    // Learn our own DID so our gossip echo is filtered from peers/inbox. The
    // guard is a temporary dropped before the await below — no lock held across it.
    state.telepresence.lock().unwrap().set_self_did(&body.did);
    let msg = PresenceMsg::Status {
        did: body.did,
        status: body.status,
    };
    match publish_presence(&state, msg).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, e),
    }
}

/// GET /telepresence/peers — currently-online peers (TTL-filtered, self excluded).
pub async fn tp_peers(State(state): State<Arc<AppState>>) -> Response {
    let now = now_ms();
    let peers = {
        let mut tp = state.telepresence.lock().unwrap();
        // Evict stale peers before reading, so the map never accumulates dead DIDs.
        tp.prune(now, PRESENCE_TTL);
        tp.peers(now, PRESENCE_TTL)
    };
    Json(peers).into_response()
}

/// POST /telepresence/signal — directed signal to a specific peer DID.
pub async fn tp_signal(
    State(state): State<Arc<AppState>>,
    Json(body): Json<SignalBody>,
) -> Response {
    if body.from.is_empty() || body.to.is_empty() {
        return err(StatusCode::BAD_REQUEST, "from and to required");
    }
    state.telepresence.lock().unwrap().set_self_did(&body.from);
    let msg = PresenceMsg::Signal {
        from: body.from,
        to: body.to,
        payload: body.payload,
    };
    match publish_presence(&state, msg).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, e),
    }
}

/// POST /telepresence/broadcast — broadcast to all peers subscribed to the topic.
pub async fn tp_broadcast(
    State(state): State<Arc<AppState>>,
    Json(body): Json<BroadcastBody>,
) -> Response {
    if body.from.is_empty() {
        return err(StatusCode::BAD_REQUEST, "from required");
    }
    state.telepresence.lock().unwrap().set_self_did(&body.from);
    let msg = PresenceMsg::Broadcast {
        from: body.from,
        payload: body.payload,
    };
    match publish_presence(&state, msg).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, e),
    }
}

/// GET /telepresence/inbox?since=<seq> — signals delivered to the local agent
/// with a sequence number strictly greater than `since` (the client's cursor).
pub async fn tp_inbox(
    State(state): State<Arc<AppState>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let since = params
        .get("since")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let msgs = state.telepresence.lock().unwrap().inbox_since(since);
    Json(msgs).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_have_reads_author_seq_pairs() {
        let raw = "did:key:zA:3,did:key:zB:0".to_string();
        let heads = parse_have(Some(&raw));
        assert_eq!(heads.get("did:key:zA"), Some(&3));
        assert_eq!(heads.get("did:key:zB"), Some(&0));
    }

    #[test]
    fn parse_have_handles_dids_with_colons() {
        // DIDs contain colons; we split on the LAST colon so the seq is parsed
        // correctly and the author retains its internal colons.
        let raw = "did:key:z6MkABC:5".to_string();
        let heads = parse_have(Some(&raw));
        assert_eq!(heads.get("did:key:z6MkABC"), Some(&5));
    }

    #[test]
    fn parse_have_empty_is_cold_start() {
        assert!(parse_have(None).is_empty());
        assert!(parse_have(Some(&String::new())).is_empty());
    }
}
