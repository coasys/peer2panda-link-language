/**
 * Link ↔ p2panda record translation.
 *
 * Converts between AD4M LinkExpression objects and the flat record shape
 * that the peer2panda gateway publishes as signed p2panda operations. Each
 * LinkExpression maps to a single record carrying the triple
 * (subject/predicate/object) plus the AD4M authorship metadata
 * (author, timestamp, proof).
 *
 * Unlike the NextGraph link language, p2panda imposes no SPARQL/URI
 * constraints — subjects, predicates, and objects are stored as opaque
 * strings — so translation is a straight structural passthrough with no
 * literal-URI wrapping.
 *
 * No ad4m:host imports. Pure translation logic.
 */

import type { LinkExpression, PerspectiveDiff } from "./types.js";
import type { PandaTriple } from "./peer2panda-api.js";

// ---------------------------------------------------------------------------
// Link → Triple
// ---------------------------------------------------------------------------

/**
 * Convert a LinkExpression to a PandaTriple.
 *
 * `removedOp` (the op-hash of the original add being removed) is passed
 * separately by the caller: only the removal path knows it, having looked it up
 * from the store's triple-key → op-hash map. It travels as a first-class field
 * so the gateway can tombstone the exact op rather than guess from the triple.
 */
export function linkToTriple(link: LinkExpression, removedOp?: string): PandaTriple {
    const triple: PandaTriple = {
        subject: link.data.source ?? "",
        predicate: link.data.predicate ?? "",
        object: link.data.target ?? "",
        author: link.author,
        timestamp: link.timestamp,
        signature: link.proof?.signature ?? "",
        key: link.proof?.key ?? "",
    };
    if (removedOp) triple.removedOp = removedOp;
    return triple;
}

/**
 * Convert a PerspectiveDiff to addition/removal triple arrays.
 *
 * `resolveRemovedOp` maps a removal's triple-key to the op-hash of the add it
 * cancels, so removals go out as first-class observed-remove ops carrying the
 * ORIGINAL op-hash. When unknown (e.g. the add was never seen locally) the
 * removal still travels; the gateway resolves the winning add at publish time.
 */
export function diffToTriples(
    diff: PerspectiveDiff,
    resolveRemovedOp?: (tripleKey: string) => string | null,
): {
    additions: PandaTriple[];
    removals: PandaTriple[];
} {
    return {
        additions: diff.additions.map((l) => linkToTriple(l)),
        removals: diff.removals.map((l) => {
            const t = linkToTriple(l);
            const removedOp = resolveRemovedOp?.(tripleKey(t)) ?? null;
            if (removedOp) t.removedOp = removedOp;
            return t;
        }),
    };
}

// ---------------------------------------------------------------------------
// Triple → Link
// ---------------------------------------------------------------------------

/**
 * Convert a PandaTriple to a LinkExpression.
 */
export function tripleToLink(triple: PandaTriple): LinkExpression {
    return {
        author: triple.author || "did:key:unknown",
        timestamp: triple.timestamp || new Date().toISOString(),
        data: {
            source: triple.subject,
            target: triple.object,
            predicate: triple.predicate || undefined,
        },
        proof: {
            signature: triple.signature || "",
            key: triple.key || "",
        },
    };
}

/**
 * Convert arrays of triples to a PerspectiveDiff.
 */
export function triplesToDiff(
    additions: PandaTriple[],
    removals: PandaTriple[] = [],
): PerspectiveDiff {
    return {
        additions: additions.map(tripleToLink),
        removals: removals.map(tripleToLink),
    };
}

// ---------------------------------------------------------------------------
// Diff computation
// ---------------------------------------------------------------------------

/**
 * Compute a canonical key for a triple (for dedup / op-hash mapping).
 *
 * The key is content-derived (subject|predicate|object) and stable across
 * peers, so it addresses the OR-Set bucket a link belongs to regardless of
 * which author published it.
 */
export function tripleKey(triple: PandaTriple): string {
    return `${triple.subject}|${triple.predicate}|${triple.object}`;
}
