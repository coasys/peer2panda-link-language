//! Shared gateway state and wire types.
//!
//! The gateway owns a single p2panda node. Link expressions arrive over the
//! REST API as flat triples and are published to the node as signed,
//! append-only CBOR operations. Those operations form p2panda's native
//! per-author append-only logs — a real partial order (the diff-DAG). This
//! module keeps that op-log **authoritative**:
//!
//! * [`Inner::op_log`] is the append-only record of every processed operation,
//!   tagged with its BLAKE3 op-hash, its author (verifying-key hex = p2panda
//!   log id) and its per-author `seq_num` (log height).
//! * [`Inner::author_heads`] is the **version vector**: `author -> (seq_num,
//!   op_hash)` for the highest op seen from each author.
//! * The materialised triple [`Inner::index`] is a *cache* — it is derived by
//!   folding the op-log with observed-remove (OR-Set) semantics, never a
//!   separate source of truth.
//!
//! [`Inner::revision_digest`] is a content hash of the vector of per-author
//! head op-hashes (the version-vector digest). It is the AD4M `currentRevision`
//! — deterministic for a given state, arrival-order independent, and stable
//! across restarts (the p2panda store replays the full log on boot).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Mutex;

use p2panda::streams::EphemeralStreamPublisher;
use p2panda_core::Hash;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, Notify};

use crate::telepresence::{PresenceMsg, TelepresenceState};

/// A triple as exchanged with the link language over REST.
///
/// `subject`/`predicate`/`object` carry the AD4M link (source/predicate/
/// target); the remaining fields carry the AD4M authorship proof so the
/// language can reconstruct a faithful `LinkExpression` on the far side.
///
/// `removed_op` carries, on a removal, the BLAKE3 op-hash of the *original add*
/// being removed (first-class observed-remove). It is `None`/empty on additions
/// and on removals where the client did not know the add's op-hash — in the
/// latter case the gateway resolves the specific observed add at apply time.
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
    /// On a removal: op-hash of the add being removed (first-class observed-remove).
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "removedOp")]
    pub removed_op: Option<String>,
    /// Derived (sync responses only): the op-hash of the operation that carried
    /// this triple, so the client can later reference it as `removedOp`. Never
    /// consumed on the publish path.
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "opHash")]
    pub op_hash: Option<String>,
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
    /// On a removal: op-hash of the add being removed. Empty on additions or
    /// when the removing client did not supply it.
    #[serde(default)]
    pub removed_op: String,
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
            removed_op: t.removed_op.clone().unwrap_or_default(),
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
            removed_op: some(&self.removed_op),
            // Derived at the sync boundary from the OpEntry, not the payload.
            op_hash: None,
        }
    }

    pub fn is_remove(&self) -> bool {
        self.op == "remove"
    }
}

/// One processed operation, as folded from the p2panda op stream. This is the
/// authoritative diff-DAG node: a content-addressed (`op_hash`), authored
/// (`author`), causally-ordered-per-author (`seq_num`) link diff.
#[derive(Clone, Debug)]
pub struct OpEntry {
    /// BLAKE3 op-hash (the DAG node id).
    pub op_hash: String,
    /// Author = verifying-key hex (p2panda log id).
    pub author: String,
    /// Per-author log height.
    pub seq_num: u32,
    /// The link diff payload.
    pub record: LinkRecord,
}

/// Per-triple-key OR-Set (observed-remove set) state.
///
/// An add contributes its op-hash to `adds` (mapping to the triple it added);
/// a removal contributes the observed add's op-hash to `removed` (a persistent
/// tombstone). An add op-hash is **live** iff it is in `adds` and NOT in
/// `removed`. Because both are grow-only sets keyed by immutable op-hashes, the
/// fold is commutative and idempotent: applying operations in any order (and a
/// remove that arrives *before* the add it tombstones) converges to the same
/// live set. This is the CRDT that gives peer2panda order-independent merge on
/// top of p2panda's native per-author partial order.
#[derive(Clone, Debug, Default)]
pub struct OrSetKey {
    /// add op-hash -> the triple that add carried.
    pub adds: HashMap<String, PandaTriple>,
    /// Tombstoned add op-hashes (persistent; may precede the matching add).
    pub removed: std::collections::HashSet<String>,
}

impl OrSetKey {
    /// Live add op-hashes = adds − removed.
    fn live_add_hashes(&self) -> Vec<String> {
        self.adds
            .keys()
            .filter(|h| !self.removed.contains(*h))
            .cloned()
            .collect()
    }

    /// The representative live triple for this key, if any. Deterministic:
    /// picks the lexicographically greatest live add op-hash so concurrent adds
    /// of the same triple resolve to one stable representative.
    fn live_triple(&self) -> Option<PandaTriple> {
        self.live_add_hashes()
            .into_iter()
            .max()
            .and_then(|h| self.adds.get(&h).cloned())
    }
}

/// The op-log is authoritative; `index`, `orset` and `author_heads` are folds
/// of it.
#[derive(Default)]
pub struct Inner {
    /// **Authoritative** append-only record of every processed operation.
    pub op_log: Vec<OpEntry>,
    /// Version vector: author (verifying-key hex) -> (highest seq_num, its op_hash).
    pub author_heads: HashMap<String, (u32, String)>,
    /// Derived cache: live triples keyed by [`PandaTriple::key`]. Folded from
    /// `op_log` with observed-remove (OR-Set) semantics.
    pub index: HashMap<String, PandaTriple>,
    /// Derived per-key OR-Set state (adds + tombstones).
    pub orset: HashMap<String, OrSetKey>,
}

impl Inner {
    /// Apply one processed operation, updating the authoritative op-log, the
    /// version vector, and the derived OR-Set fold. Idempotent per op-hash
    /// (p2panda gives an at-least-once guarantee, so duplicates must not
    /// double-apply).
    ///
    /// Returns `true` if this op was newly applied, `false` if it was a
    /// duplicate.
    pub fn apply_op(
        &mut self,
        op_hash: &str,
        author: &str,
        seq_num: u32,
        record: LinkRecord,
    ) -> bool {
        // De-dup: an op-hash uniquely identifies an operation.
        if self.op_log.iter().any(|e| e.op_hash == op_hash) {
            return false;
        }

        self.op_log.push(OpEntry {
            op_hash: op_hash.to_string(),
            author: author.to_string(),
            seq_num,
            record: record.clone(),
        });

        // Advance the version vector head for this author (highest seq_num).
        let entry = self
            .author_heads
            .entry(author.to_string())
            .or_insert((seq_num, op_hash.to_string()));
        if seq_num >= entry.0 {
            *entry = (seq_num, op_hash.to_string());
        }

        self.fold_op(op_hash, &record);
        true
    }

    /// Fold a single op into the derived OR-Set (`orset`) and re-materialise the
    /// affected key in `index`. Commutative + idempotent over op-hash sets.
    fn fold_op(&mut self, op_hash: &str, record: &LinkRecord) {
        let key = PandaTriple {
            subject: record.subject.clone(),
            predicate: record.predicate.clone(),
            object: record.object.clone(),
            ..Default::default()
        }
        .key();

        let entry = self.orset.entry(key.clone()).or_default();

        if record.is_remove() {
            // Persistent tombstone. `removed_op` is the observed add's op-hash;
            // the gateway resolves it at publish time when the client omits it.
            // An empty `removed_op` means the remover observed no add for this
            // key — a genuine no-op (removing something never added), which the
            // OR-Set correctly ignores.
            if !record.removed_op.is_empty() {
                entry.removed.insert(record.removed_op.clone());
            }
        } else {
            entry.adds.insert(op_hash.to_string(), record.to_triple());
        }

        // Re-materialise this key's live representative into the index cache.
        match entry.live_triple() {
            Some(triple) => {
                self.index.insert(key, triple);
            }
            None => {
                self.index.remove(&key);
            }
        }
    }

    /// Rebuild `index` + `orset` from `op_log` by folding from genesis. Proves
    /// the op-log is authoritative: the materialised set is fully derivable
    /// (the runtime folds incrementally in `apply_op`; this is the verification
    /// hook that recomputes the same result from scratch).
    #[allow(dead_code)]
    pub fn refold(&mut self) {
        self.index.clear();
        self.orset.clear();
        let log = std::mem::take(&mut self.op_log);
        for e in &log {
            self.fold_op(&e.op_hash, &e.record);
        }
        self.op_log = log;
    }

    /// Resolve the op-hash of a currently-observed live add for `key` — used to
    /// turn a client removal that omitted the original hash into a first-class
    /// observed-remove. Deterministic: the lexicographically greatest live add
    /// op-hash (stable regardless of arrival order).
    pub fn observed_add(&self, key: &str) -> Option<String> {
        self.orset
            .get(key)
            .and_then(|set| set.live_add_hashes().into_iter().max())
    }

    /// The AD4M `currentRevision`: a BLAKE3 digest of the vector of per-author
    /// head op-hashes (version-vector digest).
    ///
    /// Deterministic for a given applied-op set (per-author heads are
    /// arrival-order independent because a single author's log is totally
    /// ordered), changes when any author appends, and is stable across
    /// restarts (the p2panda store replays the full log on boot).
    pub fn revision_digest(&self) -> String {
        // BTreeMap → iterate authors in sorted order for a canonical encoding.
        let sorted: BTreeMap<&String, &(u32, String)> = self.author_heads.iter().collect();
        let mut buf = String::new();
        for (author, (seq, op_hash)) in sorted {
            buf.push_str(author);
            buf.push(':');
            buf.push_str(&seq.to_string());
            buf.push(':');
            buf.push_str(op_hash);
            buf.push('\n');
        }
        Hash::digest(buf.as_bytes()).to_hex()
    }

    /// Encode the version vector as `author:seq` pairs for the sync `have`
    /// parameter and `/status`.
    pub fn heads(&self) -> BTreeMap<String, u32> {
        self.author_heads
            .iter()
            .map(|(a, (seq, _))| (a.clone(), *seq))
            .collect()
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
    /// Materialised state: authoritative op-log + derived folds.
    pub inner: Mutex<Inner>,
    /// Op-hash (hex) → applied, for read-your-writes correlation.
    pub applied: Mutex<std::collections::HashSet<String>>,
    /// Woken whenever the processor applies an operation.
    pub notify: Notify,
    /// Serialises node binding so concurrent `/node/init` calls bind once.
    pub bind_lock: tokio::sync::Mutex<()>,
    /// Derived ephemeral-presence view (online peers + signal inbox). Structurally
    /// separate from [`Inner`] — presence traffic never touches the op-log.
    pub telepresence: Mutex<TelepresenceState>,
    /// Publisher into the ephemeral gossip overlay; `None` until the node is bound.
    pub presence_tx: Mutex<Option<EphemeralStreamPublisher<PresenceMsg>>>,
}

impl AppState {
    pub fn new() -> Self {
        AppState {
            version: env!("CARGO_PKG_VERSION"),
            node_id: Mutex::new(None),
            topic: Mutex::new(None),
            publish_tx: Mutex::new(None),
            inner: Mutex::new(Inner::default()),
            applied: Mutex::new(std::collections::HashSet::new()),
            notify: Notify::new(),
            bind_lock: tokio::sync::Mutex::new(()),
            telepresence: Mutex::new(TelepresenceState::default()),
            presence_tx: Mutex::new(None),
        }
    }

    /// Clone the ephemeral-presence publisher, if the node has been bound.
    pub fn presence_publisher(&self) -> Option<EphemeralStreamPublisher<PresenceMsg>> {
        self.presence_tx.lock().unwrap().clone()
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

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(op: &str, s: &str, removed_op: &str) -> LinkRecord {
        LinkRecord {
            op: op.to_string(),
            subject: s.to_string(),
            predicate: "p".to_string(),
            object: "o".to_string(),
            author: "did:key:zA".to_string(),
            timestamp: "2026-01-01T00:00:00Z".to_string(),
            signature: String::new(),
            key: String::new(),
            removed_op: removed_op.to_string(),
        }
    }

    #[test]
    fn revision_is_content_hash_of_heads_not_a_counter() {
        let mut inner = Inner::default();
        // Empty state → a fixed digest, never "rev-0".
        let empty = inner.revision_digest();
        assert_eq!(empty.len(), 64, "digest is a 32-byte BLAKE3 hex");
        assert!(!empty.starts_with("rev-"));

        inner.apply_op("op1", "authorA", 0, rec("add", "s1", ""));
        let r1 = inner.revision_digest();
        assert_ne!(r1, empty, "revision changes when an op is applied");

        inner.apply_op("op2", "authorA", 1, rec("add", "s2", ""));
        let r2 = inner.revision_digest();
        assert_ne!(r2, r1, "revision changes when the author head advances");
    }

    #[test]
    fn revision_is_deterministic_for_same_state() {
        let mut a = Inner::default();
        let mut b = Inner::default();
        // Two authors, applied in OPPOSITE arrival order.
        a.apply_op("opA", "authorA", 0, rec("add", "s1", ""));
        a.apply_op("opB", "authorB", 0, rec("add", "s2", ""));

        b.apply_op("opB", "authorB", 0, rec("add", "s2", ""));
        b.apply_op("opA", "authorA", 0, rec("add", "s1", ""));

        assert_eq!(
            a.revision_digest(),
            b.revision_digest(),
            "revision is arrival-order independent (hashes per-author heads)"
        );
    }

    #[test]
    fn duplicate_op_is_idempotent() {
        let mut inner = Inner::default();
        assert!(inner.apply_op("op1", "authorA", 0, rec("add", "s1", "")));
        assert!(!inner.apply_op("op1", "authorA", 0, rec("add", "s1", "")));
        assert_eq!(inner.op_log.len(), 1);
        assert_eq!(inner.index.len(), 1);
    }

    #[test]
    fn fold_from_genesis_reproduces_link_set() {
        let mut inner = Inner::default();
        inner.apply_op("op1", "authorA", 0, rec("add", "s1", ""));
        inner.apply_op("op2", "authorA", 1, rec("add", "s2", ""));
        inner.apply_op("op3", "authorA", 2, rec("add", "s3", ""));
        let before: std::collections::BTreeSet<String> = inner.index.keys().cloned().collect();

        // Re-fold from the op-log and assert identical materialised set.
        inner.refold();
        let after: std::collections::BTreeSet<String> = inner.index.keys().cloned().collect();
        assert_eq!(before, after, "index is a pure fold of the op-log");
        assert_eq!(after.len(), 3);
    }

    #[test]
    fn removal_carrying_original_hash_converges() {
        // Agent A adds link L (op "opAdd"); agent B removes it referencing opAdd.
        let mut inner = Inner::default();
        inner.apply_op("opAdd", "authorA", 0, rec("add", "s1", ""));
        assert_eq!(inner.index.len(), 1);

        inner.apply_op("opDel", "authorB", 0, rec("remove", "s1", "opAdd"));
        assert!(
            inner.index.is_empty(),
            "observed-remove of the exact add op-hash removes the link"
        );
    }

    #[test]
    fn merge_is_order_independent() {
        // {add s1 (opAdd), remove s1 referencing opAdd} applied in both orders
        // must yield the same revision + the same materialised set.
        let mut fwd = Inner::default();
        fwd.apply_op("opAdd", "authorA", 0, rec("add", "s1", ""));
        fwd.apply_op("opDel", "authorB", 0, rec("remove", "s1", "opAdd"));

        let mut rev = Inner::default();
        rev.apply_op("opDel", "authorB", 0, rec("remove", "s1", "opAdd"));
        rev.apply_op("opAdd", "authorA", 0, rec("add", "s1", ""));

        assert_eq!(
            fwd.revision_digest(),
            rev.revision_digest(),
            "revision digest is order-independent"
        );
        assert_eq!(
            fwd.index.is_empty(),
            rev.index.is_empty(),
            "materialised set is order-independent"
        );
        // The remove tombstones opAdd specifically. In BOTH orders the element
        // ends up removed — because the tombstone persists and suppresses opAdd
        // whenever it arrives (add-before-remove and remove-before-add agree).
        assert!(fwd.index.is_empty());
        assert!(rev.index.is_empty());
    }

    #[test]
    fn remove_before_add_still_converges() {
        // The tombstone for a specific add op-hash persists and suppresses that
        // add even when the remove is folded FIRST (out-of-causal-order delivery,
        // which p2panda's at-least-once/any-order gossip permits).
        let mut inner = Inner::default();
        inner.apply_op("opDel", "authorB", 0, rec("remove", "s1", "opAdd"));
        assert!(inner.index.is_empty(), "no add yet → nothing live");
        inner.apply_op("opAdd", "authorA", 0, rec("add", "s1", ""));
        assert!(
            inner.index.is_empty(),
            "the persistent tombstone suppresses the late-arriving add"
        );
    }

    #[test]
    fn add_remove_add_same_hash_stays_removed() {
        // Re-applying the SAME add op-hash after its tombstone must not revive it
        // (op-hashes are immutable content ids; a duplicate is a no-op).
        let mut inner = Inner::default();
        inner.apply_op("opAdd", "authorA", 0, rec("add", "s1", ""));
        inner.apply_op("opDel", "authorB", 0, rec("remove", "s1", "opAdd"));
        assert!(inner.index.is_empty());
        // Duplicate of opAdd (same id) — idempotent, stays removed.
        assert!(!inner.apply_op("opAdd", "authorA", 0, rec("add", "s1", "")));
        assert!(inner.index.is_empty());
    }

    #[test]
    fn concurrent_add_after_remove_is_add_wins() {
        // A removes the observed add opAdd1; C later adds the SAME triple with a
        // fresh op opAdd2 that the remove never observed → element live (add-wins).
        let mut inner = Inner::default();
        inner.apply_op("opAdd1", "authorA", 0, rec("add", "s1", ""));
        inner.apply_op("opDel", "authorB", 0, rec("remove", "s1", "opAdd1"));
        assert!(inner.index.is_empty());

        inner.apply_op("opAdd2", "authorC", 0, rec("add", "s1", ""));
        assert_eq!(
            inner.index.len(),
            1,
            "a fresh add not observed by the remove revives the element"
        );
    }

    #[test]
    fn observed_add_resolves_greatest_live_hash() {
        let mut inner = Inner::default();
        inner.apply_op("opAdd_b", "authorA", 0, rec("add", "s1", ""));
        inner.apply_op("opAdd_a", "authorC", 0, rec("add", "s1", ""));
        // Two concurrent adds of the same triple → the OR-Set holds both.
        let key = "s1|p|o";
        assert_eq!(inner.observed_add(key), Some("opAdd_b".to_string())); // "opAdd_b" > "opAdd_a"
    }

    #[test]
    fn heads_encode_version_vector() {
        let mut inner = Inner::default();
        inner.apply_op("op1", "authorA", 0, rec("add", "s1", ""));
        inner.apply_op("op2", "authorA", 3, rec("add", "s2", ""));
        inner.apply_op("op3", "authorB", 1, rec("add", "s3", ""));
        let heads = inner.heads();
        assert_eq!(heads.get("authorA"), Some(&3));
        assert_eq!(heads.get("authorB"), Some(&1));
    }
}
