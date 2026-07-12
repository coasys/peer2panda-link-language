/**
 * Tests for the head-based sync path.
 *
 * Sync rides the p2panda op-log partial order: `performSync` sends the local
 * per-author heads (the version vector) as `have`, folds the missing ops the
 * gateway returns, adopts the gateway's version-vector digest as the revision,
 * and advances the heads. There is NO `Date.now()` snapshot fallback — a
 * gateway error yields an empty diff and leaves the revision untouched.
 */

import { describe, it, beforeEach } from "node:test";
import assert from "node:assert/strict";

import type { StorageAdapter } from "../src/adapters.js";
import { initStorage } from "../src/adapters.js";
import type { Transport, TransportResponse } from "../src/adapters.js";
import { initTransport } from "../src/adapters.js";
import * as store from "../src/store.js";
import * as api from "../src/peer2panda-api.js";
import { performSync, resetKnownTriples } from "../src/sync.js";
import { tripleKey } from "../src/translate.js";
import type { PandaTriple } from "../src/peer2panda-api.js";

// ---------------------------------------------------------------------------
// Mocks
// ---------------------------------------------------------------------------

class MockStorage implements StorageAdapter {
    private data = new Map<string, string>();
    get(key: string): string | null { return this.data.get(key) ?? null; }
    put(key: string, value: string): void { this.data.set(key, value); }
    delete(key: string): void { this.data.delete(key); }
    listKeys(prefix?: string): string[] {
        return [...this.data.keys()].filter(k => !prefix || k.startsWith(prefix));
    }
}

/**
 * Mock transport that records the last requested URL and returns a canned
 * response matched by URL substring. Lets a test both drive and inspect sync.
 */
class MockTransport implements Transport {
    private responses: Array<{ pattern: string; resp: TransportResponse }> = [];
    lastUrl = "";

    /** Register a canned response for a URL substring pattern. */
    respond(urlPattern: string, status: number, body: unknown): void {
        this.responses.push({
            pattern: urlPattern,
            resp: {
                status,
                headers: {},
                body: typeof body === "string" ? body : JSON.stringify(body),
            },
        });
    }

    async fetch(
        url: string,
        _method: string,
        _headers: Record<string, string>,
        _body: string,
    ): Promise<TransportResponse> {
        this.lastUrl = url;
        for (const { pattern, resp } of this.responses) {
            if (url.includes(pattern)) return resp;
        }
        return { status: 404, headers: {}, body: "Not found" };
    }
}

function simpleHash(data: string): string {
    let h = 0;
    for (let i = 0; i < data.length; i++) {
        h = ((h << 5) - h + data.charCodeAt(i)) | 0;
    }
    return `Qm${Math.abs(h).toString(16)}`;
}

function makeTriple(overrides?: Partial<PandaTriple>): PandaTriple {
    return {
        subject: "ad4m://subject/1",
        predicate: "ad4m://predicate/knows",
        object: "ad4m://object/1",
        author: "did:key:z6MkTest",
        timestamp: "2026-01-01T00:00:00.000Z",
        ...overrides,
    };
}

// ---------------------------------------------------------------------------
// Setup
// ---------------------------------------------------------------------------

let mockTransport: MockTransport;

function setup(): void {
    initStorage(new MockStorage());
    mockTransport = new MockTransport();
    initTransport(mockTransport);
    store.initStore(simpleHash);
    resetKnownTriples();
    api.setGatewayUrl("http://mock-gateway:7780");
}

// ---------------------------------------------------------------------------
// Cold-start bootstrap
// ---------------------------------------------------------------------------

describe("sync: cold-start bootstrap", () => {
    beforeEach(setup);

    it("sends empty have when no local heads exist", async () => {
        mockTransport.respond("/sync", 200, {
            revision: "digest-boot",
            heads: {},
            additions: [],
            removals: [],
            bootstrap: true,
        });

        await performSync();

        // No heads → no `have` query param at all (genuine cold start).
        assert.ok(mockTransport.lastUrl.includes("/sync"));
        assert.ok(!mockTransport.lastUrl.includes("have="));
    });

    it("folds the bootstrap set and adopts the gateway digest + heads", async () => {
        const triple = makeTriple({ opHash: "op-1" });
        mockTransport.respond("/sync", 200, {
            revision: "digest-boot",
            heads: { "did:key:z6MkTest": 0 },
            additions: [triple],
            removals: [],
            bootstrap: true,
        });

        const diff = await performSync();

        assert.equal(diff.additions.length, 1);
        assert.equal(diff.additions[0].data.source, "ad4m://subject/1");
        assert.equal(store.allLinks().links.length, 1);
        // Revision is the gateway's version-vector digest — not a counter.
        assert.equal(store.getRevision(), "digest-boot");
        // Heads advanced from the gateway.
        assert.deepEqual(store.getHeads(), { "did:key:z6MkTest": 0 });
        // The winning add's op-hash was recorded for future first-class removals.
        assert.equal(store.getOpHash(tripleKey(triple)), "op-1");
    });
});

// ---------------------------------------------------------------------------
// Steady-state incremental sync
// ---------------------------------------------------------------------------

describe("sync: steady-state incremental", () => {
    beforeEach(setup);

    it("sends known heads as the have query value", async () => {
        store.setHeads({ "did:key:zA": 3, "did:key:zB": 1 });
        mockTransport.respond("/sync", 200, {
            revision: "digest-1",
            heads: { "did:key:zA": 3, "did:key:zB": 1 },
            additions: [],
            removals: [],
            bootstrap: false,
        });

        await performSync();

        // `have` is author:seq pairs, authors sorted, joined by comma.
        // URL-encoded, the comma becomes %2C.
        const decoded = decodeURIComponent(mockTransport.lastUrl);
        assert.ok(decoded.includes("have="));
        assert.ok(decoded.includes("did:key:zA:3"));
        assert.ok(decoded.includes("did:key:zB:1"));
    });

    it("folds an incremental addition and advances heads", async () => {
        store.setHeads({ "did:key:zA": 0 });
        const triple = makeTriple({ subject: "ad4m://new", author: "did:key:zA", opHash: "op-new" });
        mockTransport.respond("/sync", 200, {
            revision: "digest-2",
            heads: { "did:key:zA": 1 },
            additions: [triple],
            removals: [],
            bootstrap: false,
        });

        const diff = await performSync();

        assert.equal(diff.additions.length, 1);
        assert.equal(diff.additions[0].data.source, "ad4m://new");
        assert.equal(store.getRevision(), "digest-2");
        assert.deepEqual(store.getHeads(), { "did:key:zA": 1 });
        assert.equal(store.getOpHash(tripleKey(triple)), "op-new");
    });

    it("folds a first-class removal and clears the op-hash mapping", async () => {
        // Seed a link + its op-hash locally (as if a prior add had been folded).
        const triple = makeTriple();
        const key = tripleKey(triple);
        store.putLink({
            author: "did:key:z6MkTest",
            timestamp: "2026-01-01T00:00:00.000Z",
            data: {
                source: "ad4m://subject/1",
                target: "ad4m://object/1",
                predicate: "ad4m://predicate/knows",
            },
            proof: { signature: "", key: "" },
        });
        store.setOpHash(key, "op-orig");
        store.setHeads({ "did:key:z6MkTest": 0 });
        assert.equal(store.allLinks().links.length, 1);

        // The gateway returns the same triple as a first-class removal.
        mockTransport.respond("/sync", 200, {
            revision: "digest-3",
            heads: { "did:key:z6MkTest": 1 },
            additions: [],
            removals: [{ ...triple, removedOp: "op-orig", opHash: "op-remove" }],
            bootstrap: false,
        });

        const diff = await performSync();

        assert.equal(diff.removals.length, 1);
        assert.equal(store.allLinks().links.length, 0);
        assert.equal(store.getRevision(), "digest-3");
        // The op-hash mapping for the removed triple is forgotten.
        assert.equal(store.getOpHash(key), null);
    });

    it("returns an empty diff when the gateway has nothing new", async () => {
        store.setHeads({ "did:key:zA": 5 });
        store.setRevision("digest-stable");
        mockTransport.respond("/sync", 200, {
            revision: "digest-stable",
            heads: { "did:key:zA": 5 },
            additions: [],
            removals: [],
            bootstrap: false,
        });

        const diff = await performSync();
        assert.equal(diff.additions.length, 0);
        assert.equal(diff.removals.length, 0);
        assert.equal(store.getRevision(), "digest-stable");
    });
});

// ---------------------------------------------------------------------------
// No snapshot / Date.now fallback
// ---------------------------------------------------------------------------

describe("sync: no timestamp fallback on gateway error", () => {
    beforeEach(setup);

    it("returns an empty diff and does NOT fabricate a revision when /sync fails", async () => {
        store.setRevision("digest-prev");
        store.setHeads({ "did:key:zA": 2 });
        mockTransport.respond("/sync", 500, "Internal error");

        const diff = await performSync();

        assert.equal(diff.additions.length, 0);
        assert.equal(diff.removals.length, 0);
        // Revision is untouched — no `full-sync-<Date.now()>`, no counter bump.
        assert.equal(store.getRevision(), "digest-prev");
        // Heads are untouched.
        assert.deepEqual(store.getHeads(), { "did:key:zA": 2 });
    });

    it("never emits a revision containing a timestamp", async () => {
        mockTransport.respond("/sync", 500, "error");
        await performSync();
        const rev = store.getRevision();
        // Cold start + failure → revision stays null (never a timestamp string).
        assert.equal(rev, null);
    });
});

// ---------------------------------------------------------------------------
// Monotone heads
// ---------------------------------------------------------------------------

describe("sync: heads are monotone", () => {
    beforeEach(setup);

    it("never lowers a known head when the gateway reports a smaller seq", async () => {
        store.setHeads({ "did:key:zA": 9 });
        mockTransport.respond("/sync", 200, {
            revision: "digest-x",
            heads: { "did:key:zA": 4 }, // stale/smaller — must be ignored
            additions: [],
            removals: [],
            bootstrap: false,
        });

        await performSync();
        assert.deepEqual(store.getHeads(), { "did:key:zA": 9 });
    });
});
