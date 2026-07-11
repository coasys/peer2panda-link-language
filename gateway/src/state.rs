//! Shared gateway state and wire types.
//!
//! The gateway owns a single p2panda node. Link expressions arrive over the
//! REST API as flat triples, are published to the node as signed, append-only
//! CBOR operations, and are materialised — by the stream-processor task in
//! [`crate::node`] — into an in-memory triple index plus a monotonic change
//! log. Reads (`/triples`) are served from the index; incremental sync
//! (`/sync?since=`) walks the change log.

use std::collections::HashMap;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, Notify};

/// A triple as exchanged with the link language over REST.
///
/// `subject`/`predicate`/`object` carry the AD4M link (source/predicate/
/// target); the remaining fields carry the AD4M authorship proof so the
/// language can reconstruct a faithful `LinkExpression` on the far side.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PandaTriple {
    pub subject: String,
    pub predicate: String,
    pub object: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

impl PandaTriple {
    /// Canonical dedup key — mirrors `tripleKey` in the TypeScript language.
    pub fn key(&self) -> String {
        format!("{}|{}|{}", self.subject, self.predicate, self.object)
    }
}

/// The message body published as a p2panda operation.
///
/// A flat, non-optional shape keeps the CBOR-encoded operation compact and
/// deterministic. Empty strings stand in for absent optional fields and are
/// mapped back to `None` on the way out.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LinkRecord {
    /// `"add"` or `"remove"`.
    pub op: String,
    pub subject: String,
    pub predicate: String,
    pub object: String,
    pub author: String,
    pub timestamp: String,
    pub signature: String,
    pub key: String,
}

impl LinkRecord {
    pub fn from_triple(op: &str, t: &PandaTriple) -> Self {
        LinkRecord {
            op: op.to_string(),
            subject: t.subject.clone(),
            predicate: t.predicate.clone(),
            object: t.object.clone(),
            author: t.author.clone().unwrap_or_default(),
            timestamp: t.timestamp.clone().unwrap_or_default(),
            signature: t.signature.clone().unwrap_or_default(),
            key: t.key.clone().unwrap_or_default(),
        }
    }

    pub fn to_triple(&self) -> PandaTriple {
        let some = |s: &String| if s.is_empty() { None } else { Some(s.clone()) };
        PandaTriple {
            subject: self.subject.clone(),
            predicate: self.predicate.clone(),
            object: self.object.clone(),
            author: some(&self.author),
            timestamp: some(&self.timestamp),
            signature: some(&self.signature),
            key: some(&self.key),
        }
    }
}

/// One committed change: exactly one triple added or removed, tagged with a
/// monotonically increasing sequence and its `rev-N` revision string.
#[derive(Clone, Debug)]
pub struct ChangeEntry {
    pub seq: u64,
    pub additions: Vec<PandaTriple>,
    pub removals: Vec<PandaTriple>,
}

/// Materialised state guarded by a single lock. Only the stream-processor
/// task writes here, so lock hold times are short and contention is low.
#[derive(Default)]
pub struct Inner {
    /// Current triples, keyed by [`PandaTriple::key`].
    pub index: HashMap<String, PandaTriple>,
    /// Append-only change log for incremental sync.
    pub change_log: Vec<ChangeEntry>,
    /// Sequence of the last processed operation (0 = none yet).
    pub seq: u64,
}

impl Inner {
    pub fn current_revision(&self) -> String {
        format!("rev-{}", self.seq)
    }
}

/// A request handed to the publisher task, which owns the p2panda publish
/// handle. The reply carries the published operation hash (hex) or an error.
pub struct PublishReq {
    pub record: LinkRecord,
    pub reply: oneshot::Sender<Result<String, String>>,
}

/// Process-wide gateway state.
pub struct AppState {
    pub version: &'static str,
    /// Node id (hex) once the node has been spawned.
    pub node_id: Mutex<Option<String>>,
    /// Bound topic (its `Display` form) once initialised.
    pub topic: Mutex<Option<String>>,
    /// Channel into the publisher task; `None` until the node is bound.
    pub publish_tx: Mutex<Option<mpsc::Sender<PublishReq>>>,
    /// Materialised triple index + change log.
    pub inner: Mutex<Inner>,
    /// Operation hash (hex) → sequence, for read-your-writes correlation.
    pub applied: Mutex<HashMap<String, u64>>,
    /// Woken whenever the processor applies an operation.
    pub notify: Notify,
    /// Serialises node binding so concurrent `/node/init` calls bind once.
    pub bind_lock: tokio::sync::Mutex<()>,
}

impl AppState {
    pub fn new() -> Self {
        AppState {
            version: env!("CARGO_PKG_VERSION"),
            node_id: Mutex::new(None),
            topic: Mutex::new(None),
            publish_tx: Mutex::new(None),
            inner: Mutex::new(Inner::default()),
            applied: Mutex::new(HashMap::new()),
            notify: Notify::new(),
            bind_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn node_id(&self) -> Option<String> {
        self.node_id.lock().unwrap().clone()
    }

    pub fn topic(&self) -> Option<String> {
        self.topic.lock().unwrap().clone()
    }

    pub fn publisher(&self) -> Option<mpsc::Sender<PublishReq>> {
        self.publish_tx.lock().unwrap().clone()
    }
}
