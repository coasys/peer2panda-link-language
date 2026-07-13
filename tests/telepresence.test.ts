/**
 * Tests for the peer2panda telepresence client.
 *
 * Two layers:
 *  - Pure builders/parsers (request bodies, peer/inbox parsing, seq folding) —
 *    no transport, deterministic.
 *  - Cursor + dispatch behaviour via a mock Transport: the exclusive numeric
 *    `seq` cursor must never re-deliver an entry, must advance to the newest
 *    seq seen, and inbox polling must degrade gracefully on 404.
 */

import { describe, it, beforeEach } from "node:test";
import assert from "node:assert/strict";

import { initTransport } from "../src/adapters.js";
import type { Transport, TransportResponse } from "../src/adapters.js";
import {
    initTelepresence,
    resetTelepresence,
    registerSignalCallback,
    getSignalCallbackCount,
    getLastSeq,
    pollInbox,
    buildStatusPayload,
    buildSignalPayload,
    buildBroadcastPayload,
    parsePeerList,
    peersToAgentList,
    parseInboxEntries,
    maxSeq,
    TELEPRESENCE_PATHS,
    type InboxEntry,
} from "../src/telepresence.js";

// ---------------------------------------------------------------------------
// Mock transport
// ---------------------------------------------------------------------------

interface Recorded {
    url: string;
    method: string;
    body: string;
}

/**
 * A programmable Transport: `queue` supplies the JSON array returned by the
 * next `GET /inbox`, `status` overrides the HTTP status. Records every call.
 */
class MockTransport implements Transport {
    calls: Recorded[] = [];
    inboxResponses: InboxEntry[][] = [];
    forcedStatus: number | null = null;

    async fetch(
        url: string,
        method: string,
        _headers: Record<string, string>,
        body: string,
    ): Promise<TransportResponse> {
        this.calls.push({ url, method, body });

        if (this.forcedStatus !== null) {
            return { status: this.forcedStatus, headers: {}, body: "" };
        }

        if (url.includes(TELEPRESENCE_PATHS.inbox)) {
            const next = this.inboxResponses.shift() ?? [];
            return { status: 200, headers: {}, body: JSON.stringify(next) };
        }

        return { status: 200, headers: {}, body: JSON.stringify({ ok: true }) };
    }

    inboxCalls(): Recorded[] {
        return this.calls.filter((c) => c.url.includes(TELEPRESENCE_PATHS.inbox));
    }
}

// ---------------------------------------------------------------------------
// Pure builders
// ---------------------------------------------------------------------------

describe("telepresence builders", () => {
    it("status payload carries did + status, no feedKey", () => {
        const p = buildStatusPayload("did:key:zA", { online: true });
        assert.deepEqual(p, { did: "did:key:zA", status: { online: true } });
        assert.ok(!("feedKey" in p), "peer2panda is DID-keyed, never feed-keyed");
    });

    it("signal payload is {from,to,payload}", () => {
        const p = buildSignalPayload("did:key:zA", "did:key:zB", { n: 1 });
        assert.deepEqual(p, { from: "did:key:zA", to: "did:key:zB", payload: { n: 1 } });
    });

    it("broadcast payload is {from,payload}", () => {
        const p = buildBroadcastPayload("did:key:zA", "hello");
        assert.deepEqual(p, { from: "did:key:zA", payload: "hello" });
    });
});

// ---------------------------------------------------------------------------
// Pure parsers
// ---------------------------------------------------------------------------

describe("telepresence parsers", () => {
    it("parsePeerList keeps well-formed peers, drops the rest", () => {
        const raw = [
            { did: "did:key:zA", status: { s: 1 }, lastSeen: 123 },
            { did: "", status: {} }, // empty did -> dropped
            { status: {} }, // no did -> dropped
            "nonsense", // not an object -> dropped
            { did: "did:key:zB", status: null },
        ];
        const peers = parsePeerList(raw);
        assert.equal(peers.length, 2);
        assert.deepEqual(peers.map((p) => p.did), ["did:key:zA", "did:key:zB"]);
    });

    it("parsePeerList tolerates non-array input", () => {
        assert.deepEqual(parsePeerList(null), []);
        assert.deepEqual(parsePeerList({}), []);
        assert.deepEqual(parsePeerList("x"), []);
    });

    it("peersToAgentList projects to {did,status}", () => {
        const agents = peersToAgentList([
            { did: "did:key:zA", status: { s: 1 }, lastSeen: 9 },
        ]);
        assert.deepEqual(agents, [{ did: "did:key:zA", status: { s: 1 } }]);
    });

    it("parseInboxEntries requires numeric seq and string from", () => {
        const raw = [
            { seq: 1, from: "did:key:zA", payload: { a: 1 }, ts: 10 },
            { seq: "2", from: "did:key:zA" }, // seq not a number -> dropped
            { from: "did:key:zB", payload: 1 }, // no seq -> dropped
            { seq: 3 }, // no from -> dropped
        ];
        const entries = parseInboxEntries(raw);
        assert.equal(entries.length, 1);
        assert.equal(entries[0].seq, 1);
    });

    it("maxSeq returns the highest seq, or the floor when empty", () => {
        const entries: InboxEntry[] = [
            { seq: 3, from: "x", payload: null },
            { seq: 7, from: "x", payload: null },
            { seq: 5, from: "x", payload: null },
        ];
        assert.equal(maxSeq(entries, 0), 7);
        assert.equal(maxSeq([], 4), 4, "floor is returned when there is nothing newer");
    });
});

// ---------------------------------------------------------------------------
// Cursor + dispatch (mock transport)
// ---------------------------------------------------------------------------

describe("telepresence inbox cursor", () => {
    let mock: MockTransport;

    beforeEach(() => {
        mock = new MockTransport();
        initTransport(mock);
        resetTelepresence();
        initTelepresence("http://gw.local/", "did:key:zSELF");
    });

    it("does not poll until a callback is registered", async () => {
        await pollInbox();
        assert.equal(mock.inboxCalls().length, 0, "no callbacks -> no inbox traffic");
    });

    it("advances the exclusive cursor and never re-delivers", async () => {
        const received: Array<{ from: string; payload: unknown }> = [];
        await registerSignalCallback((sig) => received.push(sig));
        assert.equal(getSignalCallbackCount(), 1);

        // First poll starts at since=0 and sees seq 1..2.
        mock.inboxResponses.push([
            { seq: 1, from: "did:key:zA", payload: { n: 1 } },
            { seq: 2, from: "did:key:zA", payload: { n: 2 } },
        ]);
        await pollInbox();

        assert.match(mock.inboxCalls()[0].url, /since=0$/, "first poll uses the initial cursor 0");
        assert.equal(getLastSeq(), 2, "cursor advances to the newest seq seen");
        assert.equal(received.length, 2);

        // Second poll must ask for seq > 2 and deliver only the new tail.
        mock.inboxResponses.push([{ seq: 3, from: "did:key:zB", payload: { n: 3 } }]);
        await pollInbox();

        assert.match(mock.inboxCalls()[1].url, /since=2$/, "second poll uses the advanced cursor");
        assert.equal(getLastSeq(), 3);
        assert.equal(received.length, 3, "only the one new entry is delivered");
        assert.deepEqual(received[2], { from: "did:key:zB", payload: { n: 3 } });

        // An empty poll leaves the cursor untouched.
        mock.inboxResponses.push([]);
        await pollInbox();
        assert.equal(getLastSeq(), 3, "empty inbox does not move the cursor");
        assert.equal(received.length, 3);
    });

    it("degrades gracefully when the gateway 404s the inbox", async () => {
        const received: unknown[] = [];
        await registerSignalCallback((sig) => received.push(sig));

        mock.forcedStatus = 404;
        await pollInbox();

        assert.equal(getLastSeq(), 0, "cursor stays put against an unsupported gateway");
        assert.equal(received.length, 0);
    });

    it("resetTelepresence clears callbacks and the cursor", async () => {
        await registerSignalCallback(() => {});
        mock.inboxResponses.push([{ seq: 9, from: "did:key:zA", payload: 1 }]);
        await pollInbox();
        assert.equal(getLastSeq(), 9);

        resetTelepresence();
        assert.equal(getSignalCallbackCount(), 0);
        assert.equal(getLastSeq(), 0);
    });
});
