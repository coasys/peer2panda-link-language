/**
 * Sync logic — reconciles with the peer2panda gateway by riding the native
 * p2panda op-log partial order.
 *
 * The gateway aggregates the signed, append-only operations arriving from all
 * peers over the p2panda network into per-author logs (a real partial order —
 * the diff-DAG). A sync cycle sends our per-author log heights (the version
 * vector) as `have`, and the gateway returns exactly the operations we are
 * missing — as first-class add / removal diff entries — together with the new
 * version-vector digest (`revision`) and its own heads. We fold those ops into
 * the local store and advance our version vector.
 *
 * There is NO snapshot / `Date.now()` fallback: the revision is always the
 * gateway's content-hash digest of per-author op-heads. The only non-incremental
 * path is a genuine cold start (no local heads yet), which the gateway serves as
 * an explicit bootstrap of the full folded set — clearly separated below.
 *
 * Uses Transport and Storage adapters (never imports ad4m:host directly).
 */

import type { PerspectiveDiff, LinkExpression } from "./types.js";
import * as store from "./store.js";
import * as api from "./peer2panda-api.js";
import { tripleToLink, tripleKey } from "./translate.js";
import type { PandaTriple } from "./peer2panda-api.js";

// ---------------------------------------------------------------------------
// Known triple tracking
// ---------------------------------------------------------------------------

/** Set of triple keys we've already seen / applied locally. */
let _knownTripleKeys: Set<string> = new Set();

/**
 * Reset the known triple set (called during init or teardown).
 */
export function resetKnownTriples(): void {
    _knownTripleKeys = new Set();
}

/**
 * Mark triples as known (called after commit).
 */
export function markTriplesKnown(triples: PandaTriple[]): void {
    for (const t of triples) {
        _knownTripleKeys.add(tripleKey(t));
    }
}

/**
 * Mark a single triple key as removed from the known set.
 */
export function unmarkTripleKnown(key: string): void {
    _knownTripleKeys.delete(key);
}

// ---------------------------------------------------------------------------
// Sync implementation
// ---------------------------------------------------------------------------

/**
 * Fold a set of gateway add / removal triples into the local store, recording
 * op-hashes for adds (so future removals can carry the original hash) and
 * updating the known-key set. Returns the resulting `PerspectiveDiff`.
 */
function foldSyncResponse(syncResp: api.SyncResponse): PerspectiveDiff {
    // Adopt the gateway's version-vector digest as our revision, and advance our
    // per-author heads. Both come straight from the op-DAG — never a timestamp.
    if (syncResp.revision) {
        store.setRevision(syncResp.revision);
    }
    if (syncResp.heads) {
        store.mergeHeads(syncResp.heads);
    }

    const additions: LinkExpression[] = [];
    for (const t of syncResp.additions) {
        const key = tripleKey(t);
        _knownTripleKeys.add(key);
        if (t.opHash) store.setOpHash(key, t.opHash);
        additions.push(tripleToLink(t));
    }

    const removals: LinkExpression[] = [];
    for (const t of syncResp.removals) {
        const key = tripleKey(t);
        _knownTripleKeys.delete(key);
        store.clearOpHash(key);
        removals.push(tripleToLink(t));
    }

    const diff: PerspectiveDiff = { additions, removals };
    if (additions.length > 0 || removals.length > 0) {
        store.applyDiff(diff);
    }
    return diff;
}

/**
 * Perform a sync cycle: send our per-author heads, fold the missing operations
 * the gateway returns into the local store, and adopt the new revision digest.
 *
 * Cold start (no local heads) sends empty heads, which the gateway serves as a
 * bootstrap of the full folded set. Every subsequent cycle is a genuine
 * incremental op-log walk.
 */
export async function performSync(): Promise<PerspectiveDiff> {
    const heads = store.getHeads();
    const syncResp = await api.syncSince(heads);

    if (!syncResp) {
        // Gateway unreachable / error — do not fabricate a revision or diff.
        // Convergence resumes on the next cycle once the gateway responds.
        return { additions: [], removals: [] };
    }

    return foldSyncResponse(syncResp);
}
