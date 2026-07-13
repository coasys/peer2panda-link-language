//! peer2panda Sidecar Gateway
//!
//! A small [axum] HTTP server wrapping the pure-Rust [p2panda] v0.7 stack,
//! exposing the REST API consumed by the peer2panda AD4M Link Language.
//!
//! The gateway owns a single p2panda node — an Ed25519 signing key, a SQLite
//! operation store, and an iroh-backed peer-to-peer network. Each AD4M
//! perspective maps to one p2panda topic. Link expressions are published as
//! signed, append-only CBOR operations forming p2panda's native per-author
//! op-logs (a real partial order). A stream-processor task folds them into an
//! ordered op-log, an OR-Set materialised triple index, and per-author heads.
//! Sync rides that partial order: the language sends its per-author log heights
//! (`have`) and the gateway returns the ops it is missing plus a
//! version-vector digest revision (a BLAKE3 hash of the per-author op-heads —
//! never a scalar counter or timestamp).
//!
//! ## Configuration (environment)
//!
//! | Variable       | Default            | Meaning                                  |
//! |----------------|--------------------|------------------------------------------|
//! | `PORT`         | `7780`             | HTTP listen port                         |
//! | `DATABASE_URL` | `sqlite::memory:`  | p2panda operation store (sqlx URL)       |

mod node;
mod routes;
mod state;
mod telepresence;

use std::sync::Arc;

use axum::{
    routing::{get, post},
    Router,
};

use state::AppState;

fn port() -> u16 {
    std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(7780)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let state = Arc::new(AppState::new());

    let app = Router::new()
        .route("/status", get(routes::status))
        .route("/node/init", post(routes::node_init))
        .route(
            "/triples",
            get(routes::get_triples)
                .post(routes::post_triples)
                .delete(routes::delete_triples),
        )
        .route("/sync", get(routes::sync))
        .route("/telepresence/status", post(routes::tp_status))
        .route("/telepresence/peers", get(routes::tp_peers))
        .route("/telepresence/signal", post(routes::tp_signal))
        .route("/telepresence/broadcast", post(routes::tp_broadcast))
        .route("/telepresence/inbox", get(routes::tp_inbox))
        .with_state(state);

    let port = port();
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    println!("[gateway] peer2panda gateway listening on http://0.0.0.0:{port}");

    axum::serve(listener, app).await?;
    Ok(())
}
