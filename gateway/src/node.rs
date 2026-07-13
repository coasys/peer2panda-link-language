//! p2panda node lifecycle and the event-sourced materialisation pipeline.
//!
//! Binding a node to a topic wires up two background tasks:
//!
//! * a **publisher** task owning the topic's publish handle, so REST handlers
//!   can publish operations without naming p2panda's internal handle types;
//! * a **processor** task owning the operation stream ([`StreamFrom::Start`],
//!   so the full history is replayed on startup) — the *single writer* to the
//!   authoritative op-log, the version vector and the derived fold.
//!
//! Publishing and reading are thus decoupled through the p2panda operation
//! log: a write is only visible once its operation has been processed, which
//! is exactly the guarantee [`crate::routes`] waits on for read-your-writes.
//!
//! Every processed operation carries its native provenance — the BLAKE3
//! op-hash ([`ProcessedOperation::id`]), the author verifying-key
//! ([`ProcessedOperation::author`], = the p2panda log id) and the per-author
//! `seq_num` from the header. That provenance is what makes the AD4M
//! `currentRevision` a real hash into the op-DAG rather than a synthetic
//! counter.

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use p2panda::streams::{StreamEvent, StreamFrom};
use p2panda_core::{Hash, SigningKey, Topic};

use crate::state::{AppState, LinkRecord, PandaTriple, PublishReq};
use crate::telepresence::{now_ms, PresenceMsg};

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

    // Ephemeral telepresence overlay — a SEPARATE gossip stream on a topic
    // derived from (but distinct from) the op-log topic. p2panda's
    // `ephemeral_stream` is non-persisted and online-only, so presence traffic
    // never enters the op-log and cannot move `currentRevision`. Opened here,
    // while `node` is still in scope, before it is moved into the processor task.
    let presence_topic = Topic::from(Hash::digest(
        format!("{topic_display}:telepresence").as_bytes(),
    ));
    let (presence_pub, mut presence_rx) = node
        .ephemeral_stream::<PresenceMsg>(presence_topic)
        .await
        .map_err(|e| format!("ephemeral_stream failed: {e}"))?;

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
                    let op_hash = operation.id().to_hex();
                    let author = operation.author().to_hex();
                    let seq_num = operation.processed().header().seq_num;
                    apply_record(&proc_state, &op_hash, &author, seq_num, record);
                }
                StreamEvent::ReplayStarted { total_operations } => {
                    println!("[gateway] replaying {total_operations} operation(s) from log");
                }
                StreamEvent::ReplayEnded => {
                    println!("[gateway] replay complete — op-log + version vector rebuilt");
                }
                _ => {}
            }
        }
        eprintln!("[gateway] operation stream ended");
    });

    // Presence subscriber task — the single writer to `TelepresenceState`,
    // mirroring how the processor task is the single writer to `Inner`. Reads
    // signed ephemeral messages off the gossip overlay; invalid ones are already
    // dropped by the stream, so every message here is verified.
    let tp_state = state.clone();
    tokio::spawn(async move {
        while let Some(msg) = presence_rx.next().await {
            let body = msg.body().clone();
            tp_state.telepresence.lock().unwrap().apply(body, now_ms());
        }
        eprintln!("[gateway] presence stream ended");
    });

    *state.node_id.lock().unwrap() = Some(node_id.clone());
    *state.topic.lock().unwrap() = Some(topic_display.clone());
    *state.publish_tx.lock().unwrap() = Some(pub_tx);
    *state.presence_tx.lock().unwrap() = Some(presence_pub);

    println!("[gateway] node bound: id={node_id} topic={topic_display}");
    Ok((node_id, topic_display))
}

/// Apply one processed operation to the authoritative op-log + derived fold.
/// Single-writer, so this is the only place `Inner` is mutated at runtime.
fn apply_record(state: &AppState, op_hash: &str, author: &str, seq_num: u32, record: LinkRecord) {
    let newly = {
        let mut inner = state.inner.lock().unwrap();
        inner.apply_op(op_hash, author, seq_num, record)
    };

    if newly {
        state.applied.lock().unwrap().insert(op_hash.to_string());
        state.notify.notify_waiters();
    }
}

/// Publish `triples` under operation `op` (`"add"`/`"remove"`) and wait until
/// the last one has been processed. Returns the resulting revision digest.
///
/// For removals that omit the original add's op-hash, the gateway resolves the
/// specific observed add for that triple key from the live-add set, so the
/// published removal is a first-class observed-remove that converges across
/// replicas.
pub async fn publish_and_wait(
    state: &Arc<AppState>,
    triples: &[PandaTriple],
    op: &str,
) -> Result<String, String> {
    let sender = state.publisher().ok_or("node not initialised")?;

    let mut last_hash: Option<String> = None;
    for t in triples {
        let mut record = LinkRecord::from_triple(op, t);

        // Removal without an explicit original hash: resolve the observed add.
        if record.is_remove() && record.removed_op.is_empty() {
            let key = t.key();
            if let Some(add_hash) = state.inner.lock().unwrap().observed_add(&key) {
                record.removed_op = add_hash;
            }
        }

        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        sender
            .send(PublishReq {
                record,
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
        None => Ok(state.inner.lock().unwrap().revision_digest()),
    }
}

/// Wait until `hash` has been applied by the processor, returning the resulting
/// revision digest. Falls back to the current revision after a short deadline so
/// a stalled publish can never hang a request indefinitely.
async fn wait_applied(state: &Arc<AppState>, hash: &str) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        // Arm the notification BEFORE checking, to avoid a lost wakeup.
        let notified = state.notify.notified();
        if state.applied.lock().unwrap().contains(hash) {
            return state.inner.lock().unwrap().revision_digest();
        }
        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep_until(deadline) => {
                return state.inner.lock().unwrap().revision_digest();
            }
        }
    }
}

/// Publish a presence message onto the ephemeral gossip overlay.
///
/// The publisher is cloned out from under the lock so the async `publish` never
/// holds the mutex. Errors if the node is not yet bound — the language guarantees
/// a connection before any telepresence call, but the gateway degrades gracefully
/// rather than panicking.
pub async fn publish_presence(state: &Arc<AppState>, msg: PresenceMsg) -> Result<(), String> {
    let publisher = state
        .presence_publisher()
        .ok_or("presence overlay not initialised (node not bound)")?;
    publisher
        .publish(msg)
        .await
        .map_err(|e| format!("presence publish failed: {e}"))
}
