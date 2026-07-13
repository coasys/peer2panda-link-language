//! Ephemeral telepresence over the p2panda gossip overlay.
//!
//! Presence rides [`p2panda::node::Node::ephemeral_stream`] — a **non-persisted**,
//! **online-only**, **signed** gossip channel that is a *separate overlay* from the
//! op-log ([`p2panda::node::Node::stream_from`]). Presence traffic therefore never
//! enters the authoritative op-log and cannot move `currentRevision`: the ephemeral
//! invariant holds **structurally**, not by convention.
//!
//! This module owns the derived presence view — online peers plus a bounded,
//! monotonic signal inbox. The ephemeral subscriber task in [`crate::node`] is its
//! single writer, mirroring how the operation processor is the single writer to
//! [`crate::state::Inner`]. The two states share no references, so no presence
//! message can ever reach the convergence substrate.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Time-to-live for a presence heartbeat. A peer not heard from within this window
/// is considered offline and pruned from the view.
pub const PRESENCE_TTL: Duration = Duration::from_secs(30);

/// Maximum retained inbox entries. Signals are ephemeral; the inbox is a bounded
/// ring so a long-lived gateway cannot grow unboundedly if a client stops polling.
pub const INBOX_CAP: usize = 1024;

/// Millis since the UNIX epoch (wall clock). Injected explicitly into the state
/// methods so the fold is deterministically testable.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// A message on the ephemeral presence overlay.
///
/// Opaque AD4M payloads (`PerspectiveExpression`s) travel as [`serde_json::Value`] —
/// the gateway never inspects them, it only routes by DID. The whole enum is
/// CBOR-encoded by p2panda's [`EphemeralStreamPublisher`], which also signs it and
/// stamps a unique timestamp; `Value` round-trips cleanly under that codec.
///
/// [`EphemeralStreamPublisher`]: p2panda::streams::EphemeralStreamPublisher
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "t", rename_all = "lowercase")]
pub enum PresenceMsg {
    /// Heartbeat: `did` is online with `status`.
    Status { did: String, status: Value },
    /// Directed signal from `from` to a specific `to` DID.
    Signal {
        from: String,
        to: String,
        payload: Value,
    },
    /// Broadcast from `from` to every peer subscribed to the topic.
    Broadcast { from: String, payload: Value },
}

/// A signal/broadcast delivered to the local inbox, tagged with a monotonic
/// per-gateway sequence number that clients use as a `since` cursor.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct InboxEntry {
    pub seq: u64,
    pub from: String,
    pub payload: Value,
    /// Millis since epoch, informational only — the authoritative cursor is `seq`.
    pub ts: u64,
}

/// One online peer, as returned by `GET /telepresence/peers`.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct PeerView {
    pub did: String,
    pub status: Value,
    /// Millis since epoch of the last heartbeat.
    #[serde(rename = "lastSeen")]
    pub last_seen: u64,
}

/// Derived presence view. Single-writer (the ephemeral subscriber task); readers
/// take a snapshot under the same lock. Entirely separate from the op-log — this
/// struct holds no reference to [`crate::state::Inner`], so presence can never
/// perturb the convergence substrate.
#[derive(Default)]
pub struct TelepresenceState {
    /// did -> (status, last_seen_ms). TTL-filtered on read, pruned on demand.
    peers: HashMap<String, (Value, u64)>,
    /// Bounded, monotonic inbox of directed/broadcast signals for the local agent.
    inbox: VecDeque<InboxEntry>,
    /// Next inbox sequence number (monotonic, never reused).
    next_seq: u64,
    /// The DID this gateway acts as (learned from any outgoing presence call), so
    /// its own gossip echo is excluded from the peer list and inbox.
    self_did: Option<String>,
}

impl TelepresenceState {
    /// Record the local agent's own DID (from any outgoing `POST /telepresence/*`),
    /// so its own gossip echo is filtered from `peers()` and never inbox-delivered.
    pub fn set_self_did(&mut self, did: &str) {
        if !did.is_empty() {
            self.self_did = Some(did.to_string());
        }
    }

    /// Apply one received presence message — the single mutation entry point.
    /// `now` (millis since epoch) is injected for deterministic testing.
    pub fn apply(&mut self, msg: PresenceMsg, now: u64) {
        match msg {
            PresenceMsg::Status { did, status } => {
                // Ignore our own heartbeat echoed back over gossip.
                if self.self_did.as_deref() == Some(did.as_str()) {
                    return;
                }
                self.peers.insert(did, (status, now));
            }
            PresenceMsg::Signal { from, to, payload } => {
                // Deliver only if addressed to the local agent.
                if self.self_did.as_deref() == Some(to.as_str()) {
                    self.push_inbox(from, payload, now);
                }
            }
            PresenceMsg::Broadcast { from, payload } => {
                // Deliver every broadcast except our own echo.
                if self.self_did.as_deref() != Some(from.as_str()) {
                    self.push_inbox(from, payload, now);
                }
            }
        }
    }

    fn push_inbox(&mut self, from: String, payload: Value, now: u64) {
        // 1-based seq: the first entry is seq 1, so a client polling with the
        // initial cursor `since=0` (exclusive `seq > since`) still sees it.
        self.next_seq += 1;
        let seq = self.next_seq;
        self.inbox.push_back(InboxEntry {
            seq,
            from,
            payload,
            ts: now,
        });
        while self.inbox.len() > INBOX_CAP {
            self.inbox.pop_front();
        }
    }

    /// Online peers (TTL-filtered), excluding the local agent. `now` injected for tests.
    pub fn peers(&self, now: u64, ttl: Duration) -> Vec<PeerView> {
        let ttl_ms = ttl.as_millis() as u64;
        let mut out: Vec<PeerView> = self
            .peers
            .iter()
            .filter(|(_, (_, seen))| now.saturating_sub(*seen) <= ttl_ms)
            .filter(|(did, _)| self.self_did.as_deref() != Some(did.as_str()))
            .map(|(did, (status, seen))| PeerView {
                did: did.clone(),
                status: status.clone(),
                last_seen: *seen,
            })
            .collect();
        // Deterministic order for stable responses/tests.
        out.sort_by(|a, b| a.did.cmp(&b.did));
        out
    }

    /// Inbox entries with `seq > since`, oldest first.
    pub fn inbox_since(&self, since: u64) -> Vec<InboxEntry> {
        self.inbox
            .iter()
            .filter(|e| e.seq > since)
            .cloned()
            .collect()
    }

    /// Drop peers whose heartbeat has aged out. `peers()` already TTL-filters on
    /// read; this bounds memory for a peer that goes offline and never returns.
    /// Returns the number pruned.
    pub fn prune(&mut self, now: u64, ttl: Duration) -> usize {
        let ttl_ms = ttl.as_millis() as u64;
        let before = self.peers.len();
        self.peers
            .retain(|_, (_, seen)| now.saturating_sub(*seen) <= ttl_ms);
        before - self.peers.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn status_msg(did: &str) -> PresenceMsg {
        PresenceMsg::Status {
            did: did.to_string(),
            status: json!({ "online": true }),
        }
    }

    #[test]
    fn status_from_other_agent_appears_in_peers() {
        let mut tp = TelepresenceState::default();
        tp.set_self_did("did:key:zSELF");
        tp.apply(status_msg("did:key:zA"), 1_000);

        let peers = tp.peers(1_000, PRESENCE_TTL);
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].did, "did:key:zA");
        assert_eq!(peers[0].last_seen, 1_000);
    }

    #[test]
    fn own_status_echo_is_filtered() {
        let mut tp = TelepresenceState::default();
        tp.set_self_did("did:key:zSELF");
        // Our own heartbeat, echoed back over gossip.
        tp.apply(status_msg("did:key:zSELF"), 1_000);
        assert!(
            tp.peers(1_000, PRESENCE_TTL).is_empty(),
            "the gateway must not list itself as an online peer"
        );
    }

    #[test]
    fn directed_signal_delivered_only_to_addressee() {
        let mut tp = TelepresenceState::default();
        tp.set_self_did("did:key:zSELF");

        // Addressed to us → delivered.
        tp.apply(
            PresenceMsg::Signal {
                from: "did:key:zA".into(),
                to: "did:key:zSELF".into(),
                payload: json!({ "hello": 1 }),
            },
            10,
        );
        // Addressed to someone else → ignored.
        tp.apply(
            PresenceMsg::Signal {
                from: "did:key:zA".into(),
                to: "did:key:zOTHER".into(),
                payload: json!({ "hello": 2 }),
            },
            11,
        );

        let inbox = tp.inbox_since(0);
        assert_eq!(
            inbox.len(),
            1,
            "only the signal addressed to us is delivered"
        );
        assert_eq!(inbox[0].from, "did:key:zA");
        assert_eq!(inbox[0].payload, json!({ "hello": 1 }));
    }

    #[test]
    fn broadcast_delivered_except_own_echo() {
        let mut tp = TelepresenceState::default();
        tp.set_self_did("did:key:zSELF");

        tp.apply(
            PresenceMsg::Broadcast {
                from: "did:key:zA".into(),
                payload: json!({ "n": 1 }),
            },
            10,
        );
        // Our own broadcast echoed back → not inbox-delivered.
        tp.apply(
            PresenceMsg::Broadcast {
                from: "did:key:zSELF".into(),
                payload: json!({ "n": 2 }),
            },
            11,
        );

        let inbox = tp.inbox_since(0);
        assert_eq!(inbox.len(), 1);
        assert_eq!(inbox[0].payload, json!({ "n": 1 }));
    }

    #[test]
    fn inbox_since_is_a_monotonic_cursor() {
        let mut tp = TelepresenceState::default();
        tp.set_self_did("did:key:zSELF");
        for i in 0..3 {
            tp.apply(
                PresenceMsg::Broadcast {
                    from: "did:key:zA".into(),
                    payload: json!({ "i": i }),
                },
                (i as u64) + 1,
            );
        }
        // 1-based seq: initial cursor `since=0` sees every entry (nothing lost).
        let all = tp.inbox_since(0);
        assert_eq!(all.len(), 3);
        assert_eq!(all.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![1, 2, 3]);

        // A client that has consumed up to seq 2 sees only the tail.
        let tail = tp.inbox_since(2);
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].seq, 3);
        assert_eq!(tail[0].payload, json!({ "i": 2 }));
    }

    #[test]
    fn stale_peer_is_pruned_by_ttl() {
        let mut tp = TelepresenceState::default();
        tp.set_self_did("did:key:zSELF");
        tp.apply(status_msg("did:key:zA"), 0);

        let ttl = Duration::from_secs(30);
        // 40 s later, with no fresh heartbeat, the peer is offline.
        let now = 40_000;
        assert!(
            tp.peers(now, ttl).is_empty(),
            "a peer past its TTL is not reported online"
        );
        assert_eq!(tp.prune(now, ttl), 1, "prune drops the stale peer");
        // A fresh heartbeat brings it back.
        tp.apply(status_msg("did:key:zA"), now);
        assert_eq!(tp.peers(now, ttl).len(), 1);
    }

    #[test]
    fn latest_status_wins_for_a_peer() {
        let mut tp = TelepresenceState::default();
        tp.set_self_did("did:key:zSELF");
        tp.apply(
            PresenceMsg::Status {
                did: "did:key:zA".into(),
                status: json!({ "v": 1 }),
            },
            10,
        );
        tp.apply(
            PresenceMsg::Status {
                did: "did:key:zA".into(),
                status: json!({ "v": 2 }),
            },
            20,
        );
        let peers = tp.peers(20, PRESENCE_TTL);
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].status, json!({ "v": 2 }));
        assert_eq!(peers[0].last_seen, 20);
    }

    #[test]
    fn presence_msg_round_trips_through_cbor() {
        // The ephemeral stream serialises with `p2panda_core::cbor` (ciborium) on
        // the wire — the same codec MUST round-trip every variant, including the
        // opaque nested `Value` payload, or directed delivery silently breaks.
        for msg in [
            PresenceMsg::Status {
                did: "did:key:zA".into(),
                status: json!({ "online": true }),
            },
            PresenceMsg::Signal {
                from: "did:key:zA".into(),
                to: "did:key:zB".into(),
                payload: json!({ "nested": { "arr": [1, 2, 3], "s": "x" } }),
            },
            PresenceMsg::Broadcast {
                from: "did:key:zA".into(),
                payload: json!({ "kind": "announce" }),
            },
        ] {
            let bytes = p2panda_core::cbor::encode_cbor(&msg).expect("cbor encode");
            let back: PresenceMsg =
                p2panda_core::cbor::decode_cbor(&bytes[..]).expect("cbor decode");
            assert_eq!(msg, back, "variant must survive the ciborium wire codec");
        }
    }
}
