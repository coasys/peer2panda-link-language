/**
 * Tests for link ↔ p2panda triple translation.
 *
 * Unlike the NextGraph link language, p2panda imposes no SPARQL/URI
 * constraints, so translation is a straight structural passthrough:
 * subjects, predicates, and objects are preserved verbatim in both
 * directions with no literal-URI wrapping or empty-value substitution.
 */

import { describe, it } from "node:test";
import assert from "node:assert/strict";

import type { LinkExpression } from "../src/types.js";
import type { PandaTriple } from "../src/peer2panda-api.js";
import {
    linkToTriple,
    tripleToLink,
    diffToTriples,
    triplesToDiff,
    tripleKey,
    computeTripleDiff,
} from "../src/translate.js";

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

function makeLink(overrides?: Partial<LinkExpression>): LinkExpression {
    return {
        author: "did:key:z6MkTest",
        timestamp: "2026-01-01T00:00:00.000Z",
        data: {
            source: "ad4m://subject/1",
            target: "ad4m://object/1",
            predicate: "ad4m://predicate/knows",
        },
        proof: { signature: "sig123", key: "key456" },
        ...overrides,
    };
}

function makeTriple(overrides?: Partial<PandaTriple>): PandaTriple {
    return {
        subject: "ad4m://subject/1",
        predicate: "ad4m://predicate/knows",
        object: "ad4m://object/1",
        author: "did:key:z6MkTest",
        timestamp: "2026-01-01T00:00:00.000Z",
        signature: "sig123",
        key: "key456",
        ...overrides,
    };
}

// ---------------------------------------------------------------------------
// linkToTriple
// ---------------------------------------------------------------------------

describe("translate: linkToTriple", () => {
    it("converts a link to a triple", () => {
        const link = makeLink();
        const triple = linkToTriple(link);

        assert.equal(triple.subject, "ad4m://subject/1");
        assert.equal(triple.predicate, "ad4m://predicate/knows");
        assert.equal(triple.object, "ad4m://object/1");
        assert.equal(triple.author, "did:key:z6MkTest");
        assert.equal(triple.timestamp, "2026-01-01T00:00:00.000Z");
        assert.equal(triple.signature, "sig123");
        assert.equal(triple.key, "key456");
    });

    it("maps a missing predicate to an empty string", () => {
        const link = makeLink({ data: { source: "s", target: "t" } });
        const triple = linkToTriple(link);
        assert.equal(triple.predicate, "");
    });

    it("passes empty source/target through unchanged", () => {
        const link = makeLink({ data: { source: "", target: "", predicate: "" } });
        const triple = linkToTriple(link);
        assert.equal(triple.subject, "");
        assert.equal(triple.object, "");
    });

    it("passes bare (non-URI) strings through unchanged", () => {
        const link = makeLink({
            data: { source: "hello world", target: "foo bar", predicate: "baz" },
        });
        const triple = linkToTriple(link);
        assert.equal(triple.subject, "hello world");
        assert.equal(triple.object, "foo bar");
        assert.equal(triple.predicate, "baz");
    });

    it("preserves URIs that already have schemes", () => {
        const link = makeLink({
            data: {
                source: "did:key:z6Mk123",
                target: "https://example.com/thing",
                predicate: "urn:test:pred",
            },
        });
        const triple = linkToTriple(link);
        assert.equal(triple.subject, "did:key:z6Mk123");
        assert.equal(triple.object, "https://example.com/thing");
        assert.equal(triple.predicate, "urn:test:pred");
    });

    it("defaults missing proof fields to empty strings", () => {
        const link = makeLink({ proof: { signature: "", key: "" } });
        const triple = linkToTriple(link);
        assert.equal(triple.signature, "");
        assert.equal(triple.key, "");
    });
});

// ---------------------------------------------------------------------------
// tripleToLink
// ---------------------------------------------------------------------------

describe("translate: tripleToLink", () => {
    it("converts a triple to a link", () => {
        const triple = makeTriple();
        const link = tripleToLink(triple);

        assert.equal(link.data.source, "ad4m://subject/1");
        assert.equal(link.data.target, "ad4m://object/1");
        assert.equal(link.data.predicate, "ad4m://predicate/knows");
        assert.equal(link.author, "did:key:z6MkTest");
        assert.equal(link.timestamp, "2026-01-01T00:00:00.000Z");
        assert.equal(link.proof.signature, "sig123");
        assert.equal(link.proof.key, "key456");
    });

    it("defaults author to did:key:unknown when missing", () => {
        const triple = makeTriple({ author: undefined });
        const link = tripleToLink(triple);
        assert.equal(link.author, "did:key:unknown");
    });

    it("generates timestamp when missing", () => {
        const triple = makeTriple({ timestamp: undefined });
        const link = tripleToLink(triple);
        assert.ok(link.timestamp);
        // Should be a valid ISO string
        assert.ok(!isNaN(Date.parse(link.timestamp)));
    });

    it("passes opaque strings through unchanged", () => {
        const triple = makeTriple({
            subject: "hello world",
            object: "foo bar",
        });
        const link = tripleToLink(triple);
        assert.equal(link.data.source, "hello world");
        assert.equal(link.data.target, "foo bar");
    });

    it("maps an empty predicate to undefined", () => {
        const triple = makeTriple({ predicate: "" });
        const link = tripleToLink(triple);
        assert.equal(link.data.predicate, undefined);
    });
});

// ---------------------------------------------------------------------------
// Round-trip
// ---------------------------------------------------------------------------

describe("translate: round-trip", () => {
    it("link → triple → link preserves data", () => {
        const original = makeLink();
        const triple = linkToTriple(original);
        const restored = tripleToLink(triple);

        assert.equal(restored.data.source, original.data.source);
        assert.equal(restored.data.target, original.data.target);
        assert.equal(restored.data.predicate, original.data.predicate);
        assert.equal(restored.author, original.author);
        assert.equal(restored.timestamp, original.timestamp);
    });

    it("round-trips bare (non-URI) strings losslessly", () => {
        const original = makeLink({
            data: { source: "plain source", target: "plain target", predicate: "plain pred" },
        });
        const restored = tripleToLink(linkToTriple(original));

        assert.equal(restored.data.source, "plain source");
        assert.equal(restored.data.target, "plain target");
        assert.equal(restored.data.predicate, "plain pred");
    });
});

// ---------------------------------------------------------------------------
// diffToTriples / triplesToDiff
// ---------------------------------------------------------------------------

describe("translate: diffToTriples", () => {
    it("converts additions and removals", () => {
        const diff = {
            additions: [makeLink()],
            removals: [makeLink({ data: { source: "old", target: "old" } })],
        };
        const { additions, removals } = diffToTriples(diff);

        assert.equal(additions.length, 1);
        assert.equal(removals.length, 1);
        assert.equal(additions[0].subject, "ad4m://subject/1");
    });
});

describe("translate: triplesToDiff", () => {
    it("converts triples to PerspectiveDiff", () => {
        const addTriples = [makeTriple()];
        const removeTriples = [makeTriple({ subject: "x://removed" })];
        const diff = triplesToDiff(addTriples, removeTriples);

        assert.equal(diff.additions.length, 1);
        assert.equal(diff.removals.length, 1);
    });
});

// ---------------------------------------------------------------------------
// tripleKey / computeTripleDiff
// ---------------------------------------------------------------------------

describe("translate: tripleKey", () => {
    it("produces deterministic keys", () => {
        const t = makeTriple();
        assert.equal(tripleKey(t), tripleKey(t));
    });

    it("different triples produce different keys", () => {
        const t1 = makeTriple({ subject: "a" });
        const t2 = makeTriple({ subject: "b" });
        assert.notEqual(tripleKey(t1), tripleKey(t2));
    });
});

describe("translate: computeTripleDiff", () => {
    it("detects additions (remote has, local does not)", () => {
        const known = new Set<string>();
        const remote = [makeTriple()];

        const { additions, removals } = computeTripleDiff(known, remote);
        assert.equal(additions.length, 1);
        assert.equal(removals.size, 0);
    });

    it("detects removals (local has, remote does not)", () => {
        const t = makeTriple();
        const known = new Set([tripleKey(t)]);
        const remote: PandaTriple[] = [];

        const { additions, removals } = computeTripleDiff(known, remote);
        assert.equal(additions.length, 0);
        assert.equal(removals.size, 1);
    });

    it("no diff when synced", () => {
        const t = makeTriple();
        const known = new Set([tripleKey(t)]);
        const remote = [t];

        const { additions, removals } = computeTripleDiff(known, remote);
        assert.equal(additions.length, 0);
        assert.equal(removals.size, 0);
    });
});
