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
 */
export function linkToTriple(link: LinkExpression): PandaTriple {
    return {
        subject: link.data.source ?? "",
        predicate: link.data.predicate ?? "",
        object: link.data.target ?? "",
        author: link.author,
        timestamp: link.timestamp,
        signature: link.proof?.signature ?? "",
        key: link.proof?.key ?? "",
    };
}

/**
 * Convert a PerspectiveDiff to addition/removal triple arrays.
 */
export function diffToTriples(diff: PerspectiveDiff): {
    additions: PandaTriple[];
    removals: PandaTriple[];
} {
    return {
        additions: diff.additions.map(linkToTriple),
        removals: diff.removals.map(linkToTriple),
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
 * Compute a canonical key for a triple (for dedup / diff tracking).
 */
export function tripleKey(triple: PandaTriple): string {
    return `${triple.subject}|${triple.predicate}|${triple.object}`;
}

/**
 * Compute the diff between a set of known triples and a set of remote triples.
 *
 * Returns additions (remote has, local doesn't) and removals
 * (local has, remote doesn't).
 */
export function computeTripleDiff(
    knownKeys: Set<string>,
    remoteTriples: PandaTriple[],
): { additions: PandaTriple[]; removals: Set<string> } {
    const remoteKeys = new Set<string>();
    const additions: PandaTriple[] = [];

    for (const triple of remoteTriples) {
        const key = tripleKey(triple);
        remoteKeys.add(key);
        if (!knownKeys.has(key)) {
            additions.push(triple);
        }
    }

    const removals = new Set<string>();
    for (const key of knownKeys) {
        if (!remoteKeys.has(key)) {
            removals.add(key);
        }
    }

    return { additions, removals };
}
