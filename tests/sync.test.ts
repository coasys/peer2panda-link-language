/**
 * Tests for sync logic with mock transport.
 */

import { describe, it, beforeEach } from "node:test";
import assert from "node:assert/strict";

import type { StorageAdapter } from "../src/adapters.js";
import { initStorage } from "../src/adapters.js";
import type { Transport, TransportResponse } from "../src/adapters.js";
import { initTransport } from "../src/adapters.js";
import * as store from "../src/store.js";
import * as api from "../src/peer2panda-api.js";
import { performSync, resetKnownTriples, markTriplesKnown } from "../src/sync.js";
import type { PandaTriple } from "../src/peer2panda-api.js";
import type { LinkExpression } from "../src/types.js";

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
 * Mock transport that returns canned responses based on URL patterns.
 */
class MockTransport implements Transport {
    private responses: Map<string, TransportResponse> = new Map();

    /** Register a canned response for a URL pattern. */
    respond(urlPattern: string, status: number, body: unknown): void {
        this.responses.set(urlPattern, {
            status,
            headers: {},
            body: typeof body === "string" ? body : JSON.stringify(body),
        });
    }

    async fetch(
        url: string,
        _method: string,
        _headers: Record<string, string>,
        _body: string,
    ): Promise<TransportResponse> {
        // Try exact match first, then prefix match
        for (const [pattern, resp] of this.responses) {
            if (url.includes(pattern)) {
                return resp;
            }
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
// Tests
// ---------------------------------------------------------------------------

describe("sync: performSync with incremental sync", () => {
    beforeEach(setup);

    it("applies additions from gateway sync response", async () => {
        const triple = makeTriple();
        mockTransport.respond("/sync", 200, {
            revision: "rev-1",
            additions: [triple],
            removals: [],
        });

        const diff = await performSync();

        assert.equal(diff.additions.length, 1);
        assert.equal(diff.removals.length, 0);
        assert.equal(diff.additions[0].data.source, "ad4m://subject/1");
        assert.equal(diff.additions[0].data.target, "ad4m://object/1");

        // Verify stored in local store
        assert.equal(store.allLinks().links.length, 1);
        assert.equal(store.getRevision(), "rev-1");
    });

    it("applies removals from gateway sync response", async () => {
        // First add a link locally
        const link: LinkExpression = {
            author: "did:key:z6MkTest",
            timestamp: "2026-01-01T00:00:00.000Z",
            data: {
                source: "ad4m://subject/1",
                target: "ad4m://object/1",
                predicate: "ad4m://predicate/knows",
            },
            proof: { signature: "", key: "" },
        };
        store.putLink(link);
        assert.equal(store.allLinks().links.length, 1);

        const triple = makeTriple();
        mockTransport.respond("/sync", 200, {
            revision: "rev-2",
            additions: [],
            removals: [triple],
        });

        const diff = await performSync();

        assert.equal(diff.additions.length, 0);
        assert.equal(diff.removals.length, 1);
        assert.equal(store.getRevision(), "rev-2");
    });

    it("returns empty diff when no changes", async () => {
        mockTransport.respond("/sync", 200, {
            revision: "rev-0",
            additions: [],
            removals: [],
        });

        const diff = await performSync();
        assert.equal(diff.additions.length, 0);
        assert.equal(diff.removals.length, 0);
    });
});

describe("sync: performSync with full fetch fallback", () => {
    beforeEach(setup);

    it("falls back to full triple fetch when sync endpoint returns error", async () => {
        // Make /sync fail
        mockTransport.respond("/sync", 500, "Internal error");

        // But /triples returns data
        const triple = makeTriple({ subject: "ad4m://new/item" });
        mockTransport.respond("/triples", 200, { triples: [triple] });

        const diff = await performSync();

        assert.equal(diff.additions.length, 1);
        assert.equal(diff.additions[0].data.source, "ad4m://new/item");
    });

    it("detects removals in full-fetch mode", async () => {
        // Mark a triple as known
        const oldTriple = makeTriple({ subject: "ad4m://old" });
        markTriplesKnown([oldTriple]);

        // Add corresponding link to local store
        const oldLink: LinkExpression = {
            author: "did:key:z6MkTest",
            timestamp: "2026-01-01T00:00:00.000Z",
            data: { source: "ad4m://old", target: "ad4m://object/1", predicate: "ad4m://predicate/knows" },
            proof: { signature: "", key: "" },
        };
        store.putLink(oldLink);

        // /sync fails, /triples returns different set (old triple gone)
        mockTransport.respond("/sync", 500, "error");
        const newTriple = makeTriple({ subject: "ad4m://new" });
        mockTransport.respond("/triples", 200, { triples: [newTriple] });

        const diff = await performSync();

        // Should have one addition (new) and one removal (old)
        assert.equal(diff.additions.length, 1);
        assert.equal(diff.additions[0].data.source, "ad4m://new");
        assert.equal(diff.removals.length, 1);
        assert.equal(diff.removals[0].data.source, "ad4m://old");
    });
});

describe("sync: markTriplesKnown", () => {
    beforeEach(setup);

    it("prevents duplicates on subsequent syncs", async () => {
        const triple = makeTriple();

        // First sync — returns the triple
        mockTransport.respond("/sync", 500, "error");
        mockTransport.respond("/triples", 200, { triples: [triple] });

        const diff1 = await performSync();
        assert.equal(diff1.additions.length, 1);

        // Second sync — same triple, should be no additions
        const diff2 = await performSync();
        assert.equal(diff2.additions.length, 0);
    });
});
