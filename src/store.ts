/**
 * Local link store — wraps the storage adapter KV API to maintain
 * a materialised link store with indexes.
 *
 * The gateway holds the authoritative p2panda operation log; this store is
 * the executor-side cache that backs fast `link-pattern` queries and the
 * `render()` snapshot without a round-trip to the gateway.
 *
 * Key scheme:
 *   links/{link-hash}                → serialized LinkExpression
 *   links-by-source/{source}/{hash}  → link-hash
 *   links-by-target/{target}/{hash}  → link-hash
 *   links-by-pred/{predicate}/{hash} → link-hash
 *   revision                         → last version-vector digest (gateway revision)
 *   heads                            → JSON version vector (author → seq_num)
 *   ophash/{triple-key}              → op-hash of the add for that triple, so a
 *                                      removal can carry the original op-hash
 */

import { getStorage } from "./adapters.js";
import type { LinkExpression, PerspectiveDiff, Perspective } from "./types.js";

let _hashFn: ((data: string) => string) | null = null;

export function initStore(hashFn?: (data: string) => string): void {
    _hashFn = hashFn ?? null;
}

function getHashFn(): (data: string) => string {
    if (!_hashFn) {
        throw new Error(
            "Store not initialized with a hash function. Call initStore(hashFn) during language init().",
        );
    }
    return _hashFn;
}

// ---------------------------------------------------------------------------
// Key helpers
// ---------------------------------------------------------------------------

function linkKey(linkHash: string): string {
    return `links/${linkHash}`;
}

function sourceIndexKey(source: string, linkHash: string): string {
    return `links-by-source/${source}/${linkHash}`;
}

function targetIndexKey(target: string, linkHash: string): string {
    return `links-by-target/${target}/${linkHash}`;
}

function predIndexKey(predicate: string, linkHash: string): string {
    return `links-by-pred/${predicate}/${linkHash}`;
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

export function hashLink(link: LinkExpression): string {
    const content = JSON.stringify({
        source: link.data.source,
        predicate: link.data.predicate,
        target: link.data.target,
        author: link.author,
        timestamp: link.timestamp,
    });
    return getHashFn()(content);
}

export function putLink(link: LinkExpression): string {
    const h = hashLink(link);
    const storage = getStorage();
    storage.put(linkKey(h), JSON.stringify(link));

    const source = link.data.source || "";
    const target = link.data.target || "";
    const predicate = link.data.predicate || "";

    if (source) storage.put(sourceIndexKey(source, h), h);
    if (target) storage.put(targetIndexKey(target, h), h);
    if (predicate) storage.put(predIndexKey(predicate, h), h);

    return h;
}

export function removeLink(link: LinkExpression): void {
    const h = hashLink(link);
    const storage = getStorage();
    storage.delete(linkKey(h));

    const source = link.data.source || "";
    const target = link.data.target || "";
    const predicate = link.data.predicate || "";

    if (source) storage.delete(sourceIndexKey(source, h));
    if (target) storage.delete(targetIndexKey(target, h));
    if (predicate) storage.delete(predIndexKey(predicate, h));
}

export function getLink(linkHash: string): LinkExpression | null {
    const raw = getStorage().get(linkKey(linkHash));
    if (!raw) return null;
    return JSON.parse(raw) as LinkExpression;
}

export function applyDiff(diff: PerspectiveDiff): void {
    for (const addition of diff.additions) {
        putLink(addition);
    }
    for (const removal of diff.removals) {
        removeLink(removal);
    }
}

// ---------------------------------------------------------------------------
// Query
// ---------------------------------------------------------------------------

export interface LinkQuery {
    source?: string;
    target?: string;
    predicate?: string;
}

export function queryLinks(query: LinkQuery): LinkExpression[] {
    const { source, target, predicate } = query;
    const storage = getStorage();

    let candidateHashes: string[];

    if (source) {
        const keys = storage.listKeys(`links-by-source/${source}/`);
        candidateHashes = keys.map((k: string) => storage.get(k) || "").filter(Boolean);
    } else if (target) {
        const keys = storage.listKeys(`links-by-target/${target}/`);
        candidateHashes = keys.map((k: string) => storage.get(k) || "").filter(Boolean);
    } else if (predicate) {
        const keys = storage.listKeys(`links-by-pred/${predicate}/`);
        candidateHashes = keys.map((k: string) => storage.get(k) || "").filter(Boolean);
    } else {
        const keys = storage.listKeys("links/");
        candidateHashes = keys.map((k: string) => k.replace("links/", ""));
    }

    const results: LinkExpression[] = [];
    const seen = new Set<string>();

    for (const h of candidateHashes) {
        if (seen.has(h)) continue;
        seen.add(h);

        const link = getLink(h);
        if (!link) continue;

        if (source && link.data.source !== source) continue;
        if (target && link.data.target !== target) continue;
        if (predicate && link.data.predicate !== predicate) continue;

        results.push(link);
    }

    return results;
}

export function allLinks(): Perspective {
    const keys = getStorage().listKeys("links/");
    const links: LinkExpression[] = [];

    for (const key of keys) {
        const raw = getStorage().get(key);
        if (raw) {
            links.push(JSON.parse(raw) as LinkExpression);
        }
    }

    return { links };
}

// ---------------------------------------------------------------------------
// Revision tracking (sync token)
// ---------------------------------------------------------------------------

const REVISION_KEY = "revision";

export function getRevision(): string | null {
    return getStorage().get(REVISION_KEY);
}

export function setRevision(rev: string): void {
    getStorage().put(REVISION_KEY, rev);
}

// ---------------------------------------------------------------------------
// Version vector (per-author log heights) — drives head-based sync
// ---------------------------------------------------------------------------

const HEADS_KEY = "heads";

/** Per-author log heights: author (verifying-key hex) → highest seq_num seen. */
export type Heads = Record<string, number>;

export function getHeads(): Heads {
    const raw = getStorage().get(HEADS_KEY);
    if (!raw) return {};
    try {
        return JSON.parse(raw) as Heads;
    } catch {
        return {};
    }
}

export function setHeads(heads: Heads): void {
    getStorage().put(HEADS_KEY, JSON.stringify(heads));
}

/**
 * Merge in a set of heads, keeping the max seq_num per author. Monotone: never
 * lowers a known head (a version vector only advances).
 */
export function mergeHeads(incoming: Heads): void {
    const current = getHeads();
    let changed = false;
    for (const [author, seq] of Object.entries(incoming)) {
        if (current[author] === undefined || seq > current[author]) {
            current[author] = seq;
            changed = true;
        }
    }
    if (changed) setHeads(current);
}

// ---------------------------------------------------------------------------
// Triple-key → op-hash map — lets removals carry the ORIGINAL add op-hash
// ---------------------------------------------------------------------------

const OPHASH_PREFIX = "ophash/";

/** Record the op-hash of the add that produced `tripleKey`. */
export function setOpHash(tripleKey: string, opHash: string): void {
    if (!opHash) return;
    getStorage().put(`${OPHASH_PREFIX}${tripleKey}`, opHash);
}

/** Look up the op-hash of the add for `tripleKey`, if known. */
export function getOpHash(tripleKey: string): string | null {
    return getStorage().get(`${OPHASH_PREFIX}${tripleKey}`);
}

/** Forget the op-hash mapping for `tripleKey` (after its link is removed). */
export function clearOpHash(tripleKey: string): void {
    getStorage().delete(`${OPHASH_PREFIX}${tripleKey}`);
}

// ---------------------------------------------------------------------------
// Peer tracking
// ---------------------------------------------------------------------------

const PEERS_PREFIX = "peers/";

export function setPeer(did: string, meta?: Record<string, unknown>): void {
    const data = JSON.stringify({ did, lastSeen: new Date().toISOString(), ...meta });
    getStorage().put(`${PEERS_PREFIX}${did}`, data);
}

export function listPeers(): string[] {
    const keys = getStorage().listKeys(PEERS_PREFIX);
    return keys.map(k => {
        const raw = getStorage().get(k);
        if (!raw) return k.replace(PEERS_PREFIX, "");
        try {
            const peer = JSON.parse(raw);
            return peer.did || k.replace(PEERS_PREFIX, "");
        } catch {
            return k.replace(PEERS_PREFIX, "");
        }
    }).filter(Boolean);
}
