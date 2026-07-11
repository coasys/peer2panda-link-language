//! p2panda node lifecycle and the event-sourced materialisation pipeline.
//!
//! Binding a node to a topic wires up two background tasks:
//!
//! * a **publisher** task owning the topic's publish handle, so REST handlers
//!   can publish operations without naming p2panda's internal handle types;
//! * a **processor** task owning the operation stream ([`StreamFrom::Start`],
//!   so the full history is replayed on startup) — the *single writer* to the
//!   triple index and change log.
//!
//! Publishing and reading are thus decoupled through the p2panda operation
//! log: a write is only visible once its operation has been processed, which
//! is exactly the guarantee [`crate::routes`] waits on for read-your-writes.

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use p2panda::streams::{StreamEvent, StreamFrom};
use p2panda_core::{Hash, SigningKey, Topic};

use crate::state::{AppState, ChangeEntry, LinkRecord, PandaTriple, PublishReq};

fn database_url() -> String {
    std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite::memory:".to_string())
}

/// Ensure the node is spawned and bound to a topic. Idempotent: the first call
/// binds; later calls return the existing `(node_id, topic)`. A different
/// requested topic is ignored — a single gateway serves a single topic.
pub async fn ensure_bound(
    state: Arc<AppState>,
    requested_topic: Option<String>,
) -> Result<(String, String), String> {
    // Fast path: already bound.
    if let (Some(id), Some(tp)) = (state.node_id(), state.topic()) {
        return Ok((id, tp));
    }

    // Serialise binding so concurrent inits don't spawn two nodes.
    let _guard = state.bind_lock.lock().await;
    if let (Some(id), Some(tp)) = (state.node_id(), state.topic()) {
        return Ok((id, tp));
    }

    let key = SigningKey::generate();
    let node = p2panda::builder()
        .signing_key(key)
        .database_url(&database_url())
        .spawn()
        .await
        .map_err(|e| format!("node spawn failed: {e}"))?;

    let node_id = node.id().to_string();

    // A p2panda `Topic` is a raw 32-byte id whose `FromStr` demands 64 hex
    // chars. AD4M topic ids are arbitrary human strings, so derive the id by
    // BLAKE3-hashing the string: every peer passing the same PEER2PANDA_TOPIC_ID
    // deterministically lands on the same topic.
    let topic = match requested_topic {
        Some(s) if !s.is_empty() && s != "<to-be-filled>" => {
            Topic::from(Hash::digest(s.as_bytes()))
        }
        _ => Topic::random(),
    };
    let topic_display = topic.to_string();

    let (tx, mut rx) = node
        .stream_from::<LinkRecord>(topic, StreamFrom::Start)
        .await
        .map_err(|e| format!("stream_from failed: {e}"))?;

    // Publisher task — owns the publish handle `tx`.
    let (pub_tx, mut pub_rx) = tokio::sync::mpsc::channel::<PublishReq>(256);
    tokio::spawn(async move {
        while let Some(req) = pub_rx.recv().await {
            let result = match tx.publish(req.record).await {
                Ok(fut) => Ok(fut.hash().to_string()),
                Err(e) => Err(format!("publish failed: {e}")),
            };
            let _ = req.reply.send(result);
        }
    });

    // Processor task — owns the node (keeps it alive) and the operation stream.
    let proc_state = state.clone();
    tokio::spawn(async move {
        let _node = node; // hold the node handle for the task's lifetime
        while let Some(event) = rx.next().await {
            match event {
                StreamEvent::Processed { operation, .. } => {
                    let record: LinkRecord = operation.message().clone();
                    let hash = operation.id().to_string();
                    apply_record(&proc_state, &hash, &record);
                }
                StreamEvent::ReplayStarted { total_operations } => {
                    println!("[gateway] replaying {total_operations} operation(s) from log");
                }
                StreamEvent::ReplayEnded => {
                    println!("[gateway] replay complete — index rebuilt");
                }
                _ => {}
            }
        }
        eprintln!("[gateway] operation stream ended");
    });

    *state.node_id.lock().unwrap() = Some(node_id.clone());
    *state.topic.lock().unwrap() = Some(topic_display.clone());
    *state.publish_tx.lock().unwrap() = Some(pub_tx);

    println!("[gateway] node bound: id={node_id} topic={topic_display}");
    Ok((node_id, topic_display))
}

/// Apply one processed operation to the index + change log. Single-writer, so
/// this is the only place `Inner` is mutated.
fn apply_record(state: &AppState, hash: &str, record: &LinkRecord) {
    let triple = record.to_triple();
    let seq;
    {
        let mut inner = state.inner.lock().unwrap();
        inner.seq += 1;
        seq = inner.seq;

        let mut entry = ChangeEntry {
            seq,
            additions: Vec::new(),
            removals: Vec::new(),
        };

        if record.op == "remove" {
            inner.index.remove(&triple.key());
            entry.removals.push(triple);
        } else {
            inner.index.insert(triple.key(), triple.clone());
            entry.additions.push(triple);
        }
        inner.change_log.push(entry);
    }

    state.applied.lock().unwrap().insert(hash.to_string(), seq);
    state.notify.notify_waiters();
}

/// Publish `triples` under operation `op` (`"add"`/`"remove"`) and wait until
/// the last one has been processed. Returns the resulting revision string.
pub async fn publish_and_wait(
    state: &Arc<AppState>,
    triples: &[PandaTriple],
    op: &str,
) -> Result<String, String> {
    let sender = state.publisher().ok_or("node not initialised")?;

    let mut last_hash: Option<String> = None;
    for t in triples {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        sender
            .send(PublishReq {
                record: LinkRecord::from_triple(op, t),
                reply: reply_tx,
            })
            .await
            .map_err(|_| "publisher task unavailable".to_string())?;
        let hash = reply_rx
            .await
            .map_err(|_| "publish cancelled".to_string())??;
        last_hash = Some(hash);
    }

    match last_hash {
        Some(hash) => Ok(wait_applied(state, &hash).await),
        None => Ok(state.inner.lock().unwrap().current_revision()),
    }
}

/// Wait until `hash` has been applied by the processor, returning its revision.
/// Falls back to the current revision after a short deadline so a stalled
/// publish can never hang a request indefinitely.
async fn wait_applied(state: &Arc<AppState>, hash: &str) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        // Arm the notification BEFORE checking, to avoid a lost wakeup.
        let notified = state.notify.notified();
        if let Some(&seq) = state.applied.lock().unwrap().get(hash) {
            return format!("rev-{seq}");
        }
        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep_until(deadline) => {
                return state.inner.lock().unwrap().current_revision();
            }
        }
    }
}
