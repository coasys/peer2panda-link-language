/**
 * # peer2panda Link Language for AD4M
 *
 * Decentralized link language using [p2panda](https://p2panda.org) as the
 * storage and sync backend. Communicates with a sidecar gateway (a Rust
 * process wrapping the `p2panda` v0.7 stack) via an HTTP REST API.
 *
 * Implements perspective-commit, perspective-sync, perspective-query,
 * and peers capabilities.
 *
 * Architecture:
 * - ALDK language (Deno runtime) ↔ httpFetch ↔ peer2panda gateway (Rust + p2panda)
 * - Each AD4M perspective maps to one p2panda topic
 * - Links are published as signed, append-only CBOR operations over iroh
 *   (QUIC/TLS 1.3), gossiped to peers subscribed to the same topic. These
 *   per-author op-logs are p2panda's native partial order (the diff-DAG).
 * - Sync rides that partial order: the language sends its per-author log
 *   heights (`have`) and the gateway returns exactly the ops it is missing as
 *   first-class add / removal diff entries, plus the gateway's own heads.
 * - `currentRevision` is the content-hash digest of the per-author op-heads
 *   (a version-vector digest) — deterministic, advances with every new op, and
 *   restart-stable. There is no `rev-{seq}` counter and no timestamp fallback.
 * - Concurrent same-key edits converge via an OR-Set (observed-remove set)
 *   keyed by op-hash: a removal carries the ORIGINAL add's op-hash so the
 *   gateway tombstones the exact op.
 */

import {
    defineLanguage,
    agentDid,
    hash,
    emitPerspectiveDiff,
} from "@coasys/ad4m-ldk";

import type { PerspectiveDiff } from "./src/types.js";
import * as store from "./src/store.js";
import { performSync, resetKnownTriples, markTriplesKnown, unmarkTripleKnown } from "./src/sync.js";
import * as api from "./src/peer2panda-api.js";
import { diffToTriples, tripleKey } from "./src/translate.js";
import {
    initTelepresence,
    resetTelepresence,
    setOnlineStatus as tpSetOnlineStatus,
    getOnlineAgents as tpGetOnlineAgents,
    sendSignal as tpSendSignal,
    sendBroadcast as tpSendBroadcast,
    registerSignalCallback as tpRegisterSignalCallback,
    pollInbox,
} from "./src/telepresence.js";

// Adapter imports (interfaces for singletons, Deno impls for init)
import { initTransport, initStorage } from "./src/adapters.js";
import { DenoTransport, DenoStorageAdapter } from "./src/adapters-deno.js";

// ---------------------------------------------------------------------------
// Template Variables
// ---------------------------------------------------------------------------

//!@ad4m-template-variable
const PEER2PANDA_GATEWAY_URL = "<to-be-filled>";

//!@ad4m-template-variable
const PEER2PANDA_TOPIC_ID = "<to-be-filled>";

//!@ad4m-template-variable
const NEIGHBOURHOOD_META = "<to-be-filled>";

// ---------------------------------------------------------------------------
// Module state
// ---------------------------------------------------------------------------

let myDid = "";
let configured = false;
let connected = false;
let connectingPromise: Promise<void> | null = null;

function isPlaceholder(value: string): boolean {
    return !value || value === "<to-be-filled>";
}

/**
 * Lazy connection helper — checks gateway health and binds the node to the
 * neighbourhood's topic on the first real operation (commit / sync). Runs at
 * most once.
 */
async function ensureConnected(): Promise<void> {
    if (connected || !configured) return;
    if (connectingPromise) { await connectingPromise; return; }

    connectingPromise = (async () => {
        try {
            const status = await api.getStatus();
            if (!status?.ok) {
                console.error("[peer2panda-link-language] gateway not healthy");
                return;
            }

            const topic = isPlaceholder(PEER2PANDA_TOPIC_ID) ? undefined : PEER2PANDA_TOPIC_ID;
            const node = await api.initNode({ topic });
            if (!node) {
                console.error("[peer2panda-link-language] node init failed");
                return;
            }

            connected = true;
            console.log(
                `[peer2panda-link-language] connected: node=${node.nodeId} topic=${node.topic}`,
            );
        } catch (e) {
            console.error("[peer2panda-link-language] connection error:", e);
        } finally {
            connectingPromise = null;
        }
    })();

    await connectingPromise;
}

// ---------------------------------------------------------------------------
// Language definition
// ---------------------------------------------------------------------------

const language = defineLanguage({
    name: "@hexafield/peer2panda-link-language",
    version: "0.1.0",

    isPublic: true,

    async init() {
        // Initialize adapters before anything else
        initStorage(new DenoStorageAdapter());
        initTransport(new DenoTransport());
        store.initStore(hash);
        resetKnownTriples();

        myDid = agentDid();

        // Check whether template variables have been filled
        configured = !isPlaceholder(PEER2PANDA_GATEWAY_URL);

        if (configured) {
            api.setGatewayUrl(PEER2PANDA_GATEWAY_URL);
            // Telepresence rides the gateway's p2panda ephemeral-stream overlay,
            // structurally separate from the op-log — presence never moves the revision.
            initTelepresence(PEER2PANDA_GATEWAY_URL, myDid);
        } else {
            console.warn(
                "[peer2panda-link-language] init: template variables not yet filled — " +
                "language loaded in unconfigured mode (no network ops until configured)",
            );
        }

        console.log(`[peer2panda-link-language] init: did=${myDid}, gateway=${PEER2PANDA_GATEWAY_URL}`);
        console.log(`[peer2panda-link-language] topic: ${PEER2PANDA_TOPIC_ID}`);
        console.log(`[peer2panda-link-language] configured: ${configured}`);
    },

    async teardown() {
        myDid = "";
        connected = false;
        configured = false;
        connectingPromise = null;
        resetKnownTriples();
        resetTelepresence();
        console.log("[peer2panda-link-language] teardown");
    },

    interactions() {
        return [];
    },

    // -----------------------------------------------------------------------
    // perspective-commit
    // -----------------------------------------------------------------------
    commit: {
        async commit(diff: PerspectiveDiff) {
            // 1. Store links locally
            store.applyDiff(diff);

            // 2. If not configured, local-only mode
            if (!configured) {
                emitPerspectiveDiff(diff);
                return store.getRevision() || hash(JSON.stringify(diff));
            }

            // 3. Ensure gateway connection
            await ensureConnected();

            // 4. Translate links to triples and publish to the gateway.
            //    Removals resolve the ORIGINAL add's op-hash from the local
            //    triple-key → op-hash map, so they travel as first-class
            //    observed-remove ops carrying that hash (not a lossy tombstone).
            const { additions, removals } = diffToTriples(diff, store.getOpHash);

            if (additions.length > 0) {
                const rev = await api.addTriples(additions);
                if (rev) store.setRevision(rev);
                // The winning add op-hash is stamped back on the next sync's
                // `opHash`; marking the keys known is enough to publish now.
                markTriplesKnown(additions);
            }

            if (removals.length > 0) {
                const rev = await api.removeTriples(removals);
                if (rev) store.setRevision(rev);
                // The removed adds are gone locally: forget their op-hash
                // mapping and drop them from the known-key set.
                for (const t of removals) {
                    const key = tripleKey(t);
                    store.clearOpHash(key);
                    unmarkTripleKnown(key);
                }
            }

            // 5. Emit diff so other local subscribers are notified
            emitPerspectiveDiff(diff);

            return store.getRevision() || "";
        },
    },

    // -----------------------------------------------------------------------
    // perspective-sync
    // -----------------------------------------------------------------------
    sync: {
        async sync() {
            if (!configured) {
                return { additions: [], removals: [] };
            }

            await ensureConnected();
            const diff = await performSync();

            if (diff.additions.length > 0 || diff.removals.length > 0) {
                emitPerspectiveDiff(diff);
            }

            // Drain the telepresence inbox on the same cadence as op-log sync.
            // Non-fatal: a presence hiccup must never break perspective sync.
            try {
                await pollInbox();
            } catch (err) {
                console.warn("[peer2panda-link-language] inbox poll error:", err);
            }

            return diff;
        },

        async render() {
            return store.allLinks();
        },

        async currentRevision() {
            // The version-vector digest folded in from the gateway on the last
            // sync/commit — a content hash of per-author op-heads, never a
            // counter or timestamp. Empty until the first cycle populates it.
            return store.getRevision() || "";
        },
    },

    // -----------------------------------------------------------------------
    // perspective-query
    // -----------------------------------------------------------------------
    query: {
        supportedKinds() {
            return ["link-pattern"];
        },

        async run(req: { kind: string; payload: unknown }) {
            if (req.kind !== "link-pattern") {
                return { kind: "error", payload: `Unsupported query kind: ${req.kind}` };
            }
            const pattern = req.payload as { source?: string; target?: string; predicate?: string };
            const links = store.queryLinks(pattern);
            return { kind: "links", payload: links };
        },
    },

    // -----------------------------------------------------------------------
    // peers
    // -----------------------------------------------------------------------
    peers: {
        setLocal(agents: string[]) {
            for (const did of agents) {
                store.setPeer(did);
            }
        },

        async remote() {
            return store.listPeers();
        },
    },

    // -----------------------------------------------------------------------
    // telepresence — ephemeral presence/signal/broadcast over the gateway's
    // p2panda ephemeral-stream overlay (separate from the op-log; never moves
    // currentRevision). No-ops safely when the language is unconfigured.
    // -----------------------------------------------------------------------
    telepresence: {
        async setOnlineStatus(status: unknown): Promise<void> {
            await tpSetOnlineStatus(status);
        },

        async getOnlineAgents(): Promise<unknown[]> {
            return tpGetOnlineAgents();
        },

        async sendSignal(remoteDid: string, payload: unknown): Promise<object> {
            return tpSendSignal(remoteDid, payload);
        },

        async sendBroadcast(payload: unknown): Promise<object> {
            return tpSendBroadcast(payload);
        },

        async registerSignalCallback(
            callback: (signal: { from: string; payload: unknown }) => void,
        ): Promise<void> {
            await tpRegisterSignalCallback(callback);
        },
    },
});

// ---------------------------------------------------------------------------
// Flat exports (required by the ALDK runtime)
// ---------------------------------------------------------------------------

export const {
    name,
    version,
    isPublic,
    init,
    teardown,
    interactions,
    perspectiveCommit,
    perspectiveSyncSync,
    perspectiveSyncRender,
    perspectiveSyncCurrentRevision,
    perspectiveQuerySupportedKinds,
    perspectiveQueryRun,
    peersSetLocal,
    peersRemote,
    telepresenceSetOnlineStatus,
    telepresenceGetOnlineAgents,
    telepresenceSendSignal,
    telepresenceSendBroadcast,
    telepresenceRegisterSignalCallback,
} = language;

export default language;

// ---------------------------------------------------------------------------
// Template params metadata (for language.publish / LanguageMeta)
// ---------------------------------------------------------------------------

export const possibleTemplateParams: string[] = [
    "PEER2PANDA_GATEWAY_URL",
    "PEER2PANDA_TOPIC_ID",
    "NEIGHBOURHOOD_META",
];
