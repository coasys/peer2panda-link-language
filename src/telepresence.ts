/**
 * Telepresence module — ephemeral presence, signalling, and broadcast over the
 * peer2panda gateway's p2panda ephemeral-stream overlay.
 *
 * This is the AD4M `TelepresenceCapability` implementation for the peer2panda
 * Link Language. It is a thin REST client over the gateway's telepresence
 * endpoints, which are backed by p2panda's `ephemeral_stream` — a non-persisted,
 * online-only, signed gossip overlay that is structurally separate from the
 * op-log. Presence traffic therefore can **never** move `currentRevision`.
 *
 * Gateway endpoints:
 *   POST   /telepresence/status              — announce online with a status
 *   GET    /telepresence/peers               — currently-online peers
 *   POST   /telepresence/signal              — directed signal to a peer DID
 *   POST   /telepresence/broadcast           — broadcast to all peers on the topic
 *   GET    /telepresence/inbox?since=<seq>   — signals delivered to us, seq > since
 *
 * Two design differences from the Hypercore reference client:
 *  - **DID-keyed, not feed-keyed.** The gateway's p2panda node has a single
 *    signing key, not a DID; the AD4M DID travels *inside* the message payload,
 *    and the gateway routes by DID. There is no `feedKey` to thread through.
 *  - **Numeric monotonic `seq` cursor.** The gateway owns one ordered inbox and
 *    stamps each delivered entry with a 1-based `seq`. The client tracks the max
 *    seq it has seen and polls `?since=<seq>` (exclusive). This is strictly more
 *    correct than a wall-clock timestamp cursor: it cannot skip or double-deliver
 *    entries that share a millisecond.
 *
 * Gracefully degrades on 404 (older gateway without telepresence) by returning
 * empty / no-op results, so the language never hard-fails against a stale sidecar.
 *
 * Uses the injected Transport — no ad4m:host imports, safe for cross-runtime tests.
 */

import type { DID } from "./types.js";
import { getTransport } from "./adapters.js";
import type { TransportResponse } from "./adapters.js";

// ---------------------------------------------------------------------------
// Module state
// ---------------------------------------------------------------------------

let _gatewayBaseUrl = "";
let _myDid: DID = "";
let _signalCallbacks: Array<(signal: { from: DID; payload: unknown }) => void> = [];
/** Exclusive cursor: the highest inbox `seq` already dispatched. 0 = nothing seen. */
let _lastSeq = 0;
let _initialized = false;

// ---------------------------------------------------------------------------
// Initialization / teardown
// ---------------------------------------------------------------------------

/**
 * Initialize the telepresence module. Called during language `init()` after the
 * transport and gateway URL are ready.
 */
export function initTelepresence(gatewayBaseUrl: string, myDid: DID): void {
    _gatewayBaseUrl = gatewayBaseUrl.replace(/\/+$/, "");
    _myDid = myDid;
    _signalCallbacks = [];
    _lastSeq = 0;
    _initialized = true;
}

export function isTelepresenceInitialized(): boolean {
    return _initialized;
}

/** Reset all module state (teardown / tests). */
export function resetTelepresence(): void {
    _gatewayBaseUrl = "";
    _myDid = "";
    _signalCallbacks = [];
    _lastSeq = 0;
    _initialized = false;
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

/**
 * Call a gateway telepresence endpoint. Returns `null` on 404 (endpoint absent)
 * or transport error, so callers degrade gracefully instead of throwing.
 */
async function telepresenceFetch(
    method: string,
    path: string,
    body?: unknown,
): Promise<TransportResponse | null> {
    const url = `${_gatewayBaseUrl}${path}`;
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    const bodyStr = body !== undefined ? JSON.stringify(body) : "";

    try {
        const response = await getTransport().fetch(url, method, headers, bodyStr);
        // 404 = gateway predates telepresence — degrade to no-op.
        if (response.status === 404) return null;
        return response;
    } catch (err) {
        console.error(`[peer2panda-telepresence] ${method} ${path} failed:`, err);
        return null;
    }
}

function parseResponseBody(response: TransportResponse): unknown {
    try {
        return JSON.parse(response.body);
    } catch {
        return null;
    }
}

// ---------------------------------------------------------------------------
// TelepresenceCapability implementation
// ---------------------------------------------------------------------------

/** POST /telepresence/status — announce ourselves online with a status blob. */
export async function setOnlineStatus(status: unknown): Promise<void> {
    if (!_initialized) return;

    const payload = buildStatusPayload(_myDid, status);
    const response = await telepresenceFetch("POST", TELEPRESENCE_PATHS.status, payload);

    if (response && response.status >= 400) {
        console.warn(`[peer2panda-telepresence] setOnlineStatus failed: ${response.status}`);
    }
}

/** GET /telepresence/peers — list of currently-online agents (self excluded by the gateway). */
export async function getOnlineAgents(): Promise<unknown[]> {
    if (!_initialized) return [];

    const response = await telepresenceFetch("GET", TELEPRESENCE_PATHS.peers);
    if (!response) return [];

    const peers = parsePeerList(parseResponseBody(response));
    return peersToAgentList(peers);
}

/** POST /telepresence/signal — directed signal to a specific peer DID. */
export async function sendSignal(remoteDid: DID, payload: unknown): Promise<object> {
    if (!_initialized) return { status: "not_initialized" };

    const body = buildSignalPayload(_myDid, remoteDid, payload);
    const response = await telepresenceFetch("POST", TELEPRESENCE_PATHS.signal, body);

    if (!response) return { status: "not_supported" };
    if (response.status >= 400) return { status: "error", code: response.status };

    return (parseResponseBody(response) as object) || { status: "ok" };
}

/** POST /telepresence/broadcast — broadcast a payload to every peer on the topic. */
export async function sendBroadcast(payload: unknown): Promise<object> {
    if (!_initialized) return { status: "not_initialized" };

    const body = buildBroadcastPayload(_myDid, payload);
    const response = await telepresenceFetch("POST", TELEPRESENCE_PATHS.broadcast, body);

    if (!response) return { status: "not_supported" };
    if (response.status >= 400) return { status: "error", code: response.status };

    return (parseResponseBody(response) as object) || { status: "ok" };
}

/**
 * Register a callback for incoming signals. Signals are delivered by inbox
 * polling during the sync cycle (see {@link pollInbox}).
 */
export async function registerSignalCallback(
    callback: (signal: { from: DID; payload: unknown }) => void,
): Promise<void> {
    _signalCallbacks.push(callback);
}

// ---------------------------------------------------------------------------
// Inbox polling (driven from the sync cycle)
// ---------------------------------------------------------------------------

/**
 * Poll the gateway inbox for signals with `seq > _lastSeq`, advance the cursor
 * to the newest seq seen, and dispatch each to every registered callback.
 * Called once per sync cycle. Safe to call with no callbacks (no-op).
 *
 * GET /telepresence/inbox?since=<seq>
 */
export async function pollInbox(): Promise<void> {
    if (!_initialized || _signalCallbacks.length === 0) return;

    const path = `${TELEPRESENCE_PATHS.inbox}?since=${_lastSeq}`;
    const response = await telepresenceFetch("GET", path);
    if (!response) return;

    const messages = parseInboxEntries(parseResponseBody(response));
    if (messages.length === 0) return;

    // Advance the exclusive cursor to the highest seq observed so the next poll
    // never re-delivers what we just dispatched.
    _lastSeq = maxSeq(messages, _lastSeq);

    for (const msg of messages) {
        for (const callback of _signalCallbacks) {
            try {
                callback({ from: msg.from, payload: msg.payload });
            } catch (err) {
                console.error(`[peer2panda-telepresence] signal callback error:`, err);
            }
        }
    }
}

/** Number of registered signal callbacks (for testing). */
export function getSignalCallbackCount(): number {
    return _signalCallbacks.length;
}

/** Current exclusive inbox cursor (for testing). */
export function getLastSeq(): number {
    return _lastSeq;
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/** Online-status request body — `{ did, status }` (gateway `StatusBody`). */
export interface OnlineStatusPayload {
    did: DID;
    status: unknown;
}

/** Directed-signal request body — `{ from, to, payload }` (gateway `SignalBody`). */
export interface SignalPayload {
    from: DID;
    to: DID;
    payload: unknown;
}

/** Broadcast request body — `{ from, payload }` (gateway `BroadcastBody`). */
export interface BroadcastPayload {
    from: DID;
    payload: unknown;
}

/** Peer as returned by `GET /telepresence/peers` (gateway `PeerView`). */
export interface PeerInfo {
    did: DID;
    status: unknown;
    lastSeen?: number;
}

/** One inbox entry from `GET /telepresence/inbox` (gateway `InboxEntry`). */
export interface InboxEntry {
    seq: number;
    from: DID;
    payload: unknown;
    ts?: number;
}

// ---------------------------------------------------------------------------
// Pure builders (request bodies)
// ---------------------------------------------------------------------------

export function buildStatusPayload(did: DID, status: unknown): OnlineStatusPayload {
    return { did, status };
}

export function buildSignalPayload(fromDid: DID, toDid: DID, payload: unknown): SignalPayload {
    return { from: fromDid, to: toDid, payload };
}

export function buildBroadcastPayload(fromDid: DID, payload: unknown): BroadcastPayload {
    return { from: fromDid, payload };
}

// ---------------------------------------------------------------------------
// Pure parsers (responses)
// ---------------------------------------------------------------------------

/** Parse a `/peers` response, dropping malformed entries. */
export function parsePeerList(raw: unknown): PeerInfo[] {
    if (!Array.isArray(raw)) return [];
    return raw.filter(isPeerInfo);
}

function isPeerInfo(val: unknown): val is PeerInfo {
    if (typeof val !== "object" || val === null) return false;
    const obj = val as Record<string, unknown>;
    return typeof obj.did === "string" && obj.did.length > 0;
}

/** Project peers to the agent-object shape returned by {@link getOnlineAgents}. */
export function peersToAgentList(peers: PeerInfo[]): unknown[] {
    return peers.map((p) => ({ did: p.did, status: p.status }));
}

/** Parse an `/inbox` response, keeping only well-formed, seq-bearing entries. */
export function parseInboxEntries(raw: unknown): InboxEntry[] {
    if (!Array.isArray(raw)) return [];
    return raw.filter(isInboxEntry);
}

function isInboxEntry(val: unknown): val is InboxEntry {
    if (typeof val !== "object" || val === null) return false;
    const obj = val as Record<string, unknown>;
    return typeof obj.seq === "number" && typeof obj.from === "string";
}

/** Highest `seq` across `entries`, falling back to `floor` when empty. */
export function maxSeq(entries: InboxEntry[], floor: number): number {
    return entries.reduce((hi, e) => (e.seq > hi ? e.seq : hi), floor);
}

// ---------------------------------------------------------------------------
// Gateway endpoint paths
// ---------------------------------------------------------------------------

export const TELEPRESENCE_PATHS = {
    status: "/telepresence/status",
    peers: "/telepresence/peers",
    signal: "/telepresence/signal",
    broadcast: "/telepresence/broadcast",
    inbox: "/telepresence/inbox",
} as const;
