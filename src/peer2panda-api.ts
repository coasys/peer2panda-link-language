/**
 * peer2panda Sidecar Gateway API client.
 *
 * Pure HTTP client — uses the Transport interface, no ad4m:host imports.
 * Communicates with the peer2panda gateway (a Rust process wrapping the
 * `p2panda` v0.7 stack) via REST endpoints.
 *
 * The gateway owns a single p2panda node: an Ed25519 signing key, a SQLite
 * operation store, and an iroh-backed peer-to-peer network. Each AD4M
 * perspective maps to one p2panda topic. Link expressions are published as
 * signed, append-only CBOR operations forming p2panda's native per-author
 * op-logs (a real partial order). Sync rides that op-log: this client sends
 * its per-author log heights (`have`) and the gateway returns the operations
 * it is missing, plus a version-vector digest revision.
 *
 * Endpoints:
 *   GET    /status                        — health + node info + heads + revision
 *   POST   /node/init                     — ensure node is bound to a topic
 *   GET    /triples                       — query all triples
 *   GET    /triples?subject=&predicate=&object= — filtered query
 *   POST   /triples                       — publish additions
 *   DELETE /triples                       — publish removals (first-class, carry original op-hash)
 *   GET    /sync?have=<author:seq,...>    — ops missing beyond the caller's heads
 */

import { getTransport } from "./adapters.js";
import type { TransportResponse } from "./adapters.js";

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

export interface PandaTriple {
    subject: string;
    predicate: string;
    object: string;
    author?: string;
    timestamp?: string;
    signature?: string;
    key?: string;
    /** On a removal: op-hash of the add being removed (first-class observed-remove). */
    removedOp?: string;
    /** On a sync response: op-hash of the op that carried this triple. */
    opHash?: string;
}

/** Per-author log heights (the version vector): author (verifying-key hex) → seq_num. */
export type Heads = Record<string, number>;

export interface GatewayStatus {
    ok: boolean;
    version: string;
    nodeId: string;
    topic?: string;
    ready: boolean;
    opCount?: number;
    /** Version-vector digest of per-author op-heads (the AD4M currentRevision). */
    revision?: string;
    heads?: Heads;
}

export interface NodeInfo {
    nodeId: string;
    topic: string;
    ready: boolean;
}

export interface SyncResponse {
    /** Version-vector digest of per-author op-heads after this sync. */
    revision: string;
    /** The gateway's per-author log heights, to advance the local version vector. */
    heads: Heads;
    additions: PandaTriple[];
    removals: PandaTriple[];
    /** True when this was a cold-start bootstrap (full folded set), not an incremental op-log walk. */
    bootstrap: boolean;
}

export interface NodeInitParams {
    topic?: string;
    storagePath?: string;
}

// ---------------------------------------------------------------------------
// Session state
// ---------------------------------------------------------------------------

let _gatewayUrl = "";

export function setGatewayUrl(url: string): void {
    _gatewayUrl = url.replace(/\/$/, "");
}

export function getGatewayUrl(): string {
    return _gatewayUrl;
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

function headers(): Record<string, string> {
    return { "Content-Type": "application/json" };
}

function parseJson<T>(response: TransportResponse): T | null {
    if (response.status < 200 || response.status >= 300) {
        console.error(`[peer2panda-api] request failed: ${response.status} ${response.body}`);
        return null;
    }
    try {
        return JSON.parse(response.body) as T;
    } catch {
        console.error(`[peer2panda-api] failed to parse response: ${response.body}`);
        return null;
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/**
 * Health check — GET /status
 */
export async function getStatus(): Promise<GatewayStatus | null> {
    const transport = getTransport();
    const resp = await transport.fetch(`${_gatewayUrl}/status`, "GET", headers(), "");
    return parseJson<GatewayStatus>(resp);
}

/**
 * Ensure the node is bound to a topic — POST /node/init
 */
export async function initNode(params: NodeInitParams = {}): Promise<NodeInfo | null> {
    const transport = getTransport();
    const resp = await transport.fetch(
        `${_gatewayUrl}/node/init`,
        "POST",
        headers(),
        JSON.stringify(params),
    );
    return parseJson<NodeInfo>(resp);
}

/**
 * Query triples — GET /triples[?subject=&predicate=&object=]
 */
export async function getTriples(filter?: {
    subject?: string;
    predicate?: string;
    object?: string;
}): Promise<PandaTriple[]> {
    const params = new URLSearchParams();
    if (filter?.subject) params.set("subject", filter.subject);
    if (filter?.predicate) params.set("predicate", filter.predicate);
    if (filter?.object) params.set("object", filter.object);

    const qs = params.toString();
    const url = `${_gatewayUrl}/triples${qs ? `?${qs}` : ""}`;

    const transport = getTransport();
    const resp = await transport.fetch(url, "GET", headers(), "");
    const result = parseJson<{ triples: PandaTriple[] }>(resp);
    return result?.triples ?? [];
}

/**
 * Publish additions — POST /triples
 */
export async function addTriples(triples: PandaTriple[]): Promise<string | null> {
    const transport = getTransport();
    const resp = await transport.fetch(
        `${_gatewayUrl}/triples`,
        "POST",
        headers(),
        JSON.stringify({ triples }),
    );
    const result = parseJson<{ revision: string }>(resp);
    return result?.revision ?? null;
}

/**
 * Publish removals (tombstones) — DELETE /triples
 */
export async function removeTriples(triples: PandaTriple[]): Promise<string | null> {
    const transport = getTransport();
    const resp = await transport.fetch(
        `${_gatewayUrl}/triples`,
        "DELETE",
        headers(),
        JSON.stringify({ triples }),
    );
    const result = parseJson<{ revision: string }>(resp);
    return result?.revision ?? null;
}

/**
 * Encode per-author heads as the `have` query value: `author:seq` pairs joined
 * by `,`. Authors are sorted for a stable URL.
 */
export function encodeHave(heads: Heads): string {
    return Object.keys(heads)
        .sort()
        .map((author) => `${author}:${heads[author]}`)
        .join(",");
}

/**
 * Pull the operations missing beyond the caller's per-author heads —
 * GET /sync?have=<author:seq,...>.
 *
 * Passing empty heads (cold start) triggers a bootstrap that returns the full
 * folded link set. Steady-state callers pass their known heads and receive only
 * the incremental op-log tail.
 */
export async function syncSince(heads: Heads = {}): Promise<SyncResponse | null> {
    const params = new URLSearchParams();
    const have = encodeHave(heads);
    if (have) params.set("have", have);

    const qs = params.toString();
    const url = `${_gatewayUrl}/sync${qs ? `?${qs}` : ""}`;

    const transport = getTransport();
    const resp = await transport.fetch(url, "GET", headers(), "");
    return parseJson<SyncResponse>(resp);
}
