# peer2panda Link Language for AD4M

Decentralized link language using [p2panda](https://p2panda.org) as the storage
and sync backend. Built with the modern ALDK (AD4M Language Development Kit)
pattern.

p2panda is a pure-Rust toolkit for local-first, peer-to-peer applications:
append-only, signed operation logs (Ed25519 + BLAKE3, CBOR-encoded) synced over
[iroh](https://iroh.computer) (QUIC / TLS 1.3, with hole-punching and relays for
NAT traversal).

## Architecture

```
┌──────────────────────────────┐
│  AD4M Executor (Deno)        │
│  ┌────────────────────────┐  │
│  │ peer2panda Link Language│  │
│  │ (ALDK — this repo)     │  │
│  └──────────┬─────────────┘  │
│             │ httpFetch       │
└─────────────┼────────────────┘
              │ HTTP
┌─────────────▼────────────────┐
│  peer2panda Gateway (Rust)   │
│  ┌────────────────────────┐  │
│  │ p2panda v0.7 stack     │  │
│  │ ├── Ed25519 signing    │  │
│  │ ├── SQLite op store    │  │
│  │ ├── append-only logs   │  │
│  │ └── iroh P2P (QUIC)    │  │
│  └────────────────────────┘  │
└──────────────────────────────┘
```

The language runs inside the AD4M executor's Deno sandbox and communicates with
a **sidecar gateway** (a Rust process) via HTTP. p2panda's networking and crypto
are native and cannot run in Deno, so the gateway wraps the p2panda node and
exposes a small REST API. This follows the same sidecar pattern as the
[NextGraph link language](https://github.com/coasys/nextgraph-link-language).

Each AD4M perspective maps to one p2panda **topic**. Links are published as
signed, append-only operations that form p2panda's native **per-author op-logs**
— a real partial order (the diff-DAG). Sync rides that partial order directly:
the language sends its per-author log heights (a version vector) as `have`, and
the gateway returns exactly the operations it is missing, as first-class
add / removal diff entries, together with the gateway's own heads and a
**version-vector digest** it uses as the AD4M revision. There is no monotonic
`rev-{seq}` counter and no timestamp snapshot. See
[`gateway/README.md`](gateway/README.md) for the gateway internals.

### Convergence model

- **`currentRevision` is a content hash of per-author op-heads.** The gateway
  digests the sorted vector of `author:seq:op-hash` triples with BLAKE3. This is
  deterministic (same DAG → same revision regardless of arrival order), advances
  whenever a new op lands, and is stable across restarts.
- **The op-log is authoritative.** Folding the log from genesis reproduces the
  exact live link set — the local KV store is just a materialised cache for fast
  `link-pattern` queries and `render()`.
- **Removals are first-class ops carrying the ORIGINAL op-hash.** A removal
  references the exact add it cancels, so it is not a lossy tombstone that has to
  be matched back by heuristic.
- **Merge = p2panda partial order + an OR-Set.** Concurrent edits to the same
  triple key converge via an observed-remove set keyed by op-hash with persistent
  tombstones: `live = adds − removed`. It is commutative and idempotent — a
  removal can even arrive before the add it tombstones and still converge.

## Key Features

- **Append-only P2P logs**: Every link is a signed, immutable operation in a
  per-author log — tamper-evident and replayable
- **P2P sync over iroh**: Direct QUIC connections with gossip, discovery, and
  relay-assisted NAT traversal
- **Sovereign identity**: Ed25519 node keys; AD4M authorship proof carried on
  every operation
- **Encrypted transport**: All peer traffic over TLS 1.3 (QUIC)
- **Content addressed**: BLAKE3 operation hashes form a verifiable hash chain
- **Self-hostable**: Run your own gateway; no brokers or servers required

## Quick Start

### 1. Start the Gateway

```bash
cd gateway/
cargo build --release
PORT=7780 ./target/release/peer2panda-gateway
```

### 2. Build the Language

```bash
deno run --allow-all esbuild.ts
```

### 3. Publish to AD4M

Publish `build/bundle.js` with the template parameters:
- `PEER2PANDA_GATEWAY_URL` — URL of the sidecar gateway (e.g. `http://localhost:7780`)
- `PEER2PANDA_TOPIC_ID` — p2panda topic for this neighbourhood
- `NEIGHBOURHOOD_META` — AD4M neighbourhood metadata

## Template Variables

| Variable | Description | Example |
|----------|-------------|---------|
| `PEER2PANDA_GATEWAY_URL` | URL of the peer2panda sidecar gateway | `http://localhost:7780` |
| `PEER2PANDA_TOPIC_ID` | p2panda topic ID for this neighbourhood | `ad4m-neighbourhood-1` |
| `NEIGHBOURHOOD_META` | AD4M neighbourhood metadata | `My Neighbourhood` |

## Capabilities

| Capability | Status | Notes |
|------------|--------|-------|
| `perspective-commit` | ✅ | Store locally + publish to gateway as signed p2panda operations; removals carry the original op-hash |
| `perspective-sync` | ✅ | Ride the op-log partial order: send per-author heads, fold missing ops, adopt the version-vector digest. **Live C1 verified**: two co-located executors sharing one Rust gateway reach 20/20 links in ~4.1 s, removals converge in ~6.1 s |
| `perspective-query` | ✅ | Local indexed store (by source, target, predicate) |
| `peers` | ✅ | Basic peer tracking |
| `telepresence` | ✅ | Online status, directed signals, and broadcasts over p2panda's native `ephemeral_stream` — a **non-persisted, online-only, signed** gossip overlay on a topic derived from (but distinct from) the op-log topic. Structurally separate from the op-log, so presence traffic **cannot** move `currentRevision` (the ephemeral invariant). Delivery is **best-effort** (ephemeral gossip, no store-and-forward). **Live two-node verified**: mDNS-discovered peers cross-visible, directed signal + broadcast delivered, addressee-only routing honoured, and op-log revision + opCount unchanged by all presence traffic |

## Development

### Run Tests

```bash
npm test
# or
node --experimental-vm-modules --import tsx --test tests/*.test.ts
```

### Type-check

```bash
npm run typecheck
```

### Build

```bash
npm run build
# or
deno run --allow-all esbuild.ts
```

### Project Structure

```
peer2panda-link-language/
├── index.ts              # defineLanguage() entry point
├── esbuild.ts            # Deno esbuild bundler
├── package.json
├── tsconfig.json
├── src/
│   ├── types.ts          # Shared AD4M types
│   ├── adapters.ts       # Transport + Storage adapter interfaces
│   ├── adapters-deno.ts  # Deno adapters (wrap ad4m:host)
│   ├── store.ts          # Local link store with indexes
│   ├── peer2panda-api.ts # Pure HTTP client for the gateway
│   ├── sync.ts           # Head-based sync: send version vector, fold missing ops
│   └── translate.ts      # LinkExpression ↔ p2panda triple translation
├── tests/
│   ├── store.test.ts     # Local store tests
│   ├── translate.test.ts # Translation tests
│   └── sync.test.ts      # Sync tests with mock transport
└── gateway/
    ├── src/
    │   ├── main.rs       # axum server + startup
    │   ├── state.rs      # Shared state + wire types
    │   ├── node.rs       # p2panda node lifecycle + stream processor
    │   └── routes.rs     # REST handlers
    ├── Cargo.toml
    └── README.md
```

## How Data Flows

### Commit (local → remote)

1. `commit(diff)` called by AD4M executor
2. Links stored in local KV store (indexed by source/target/predicate)
3. Links translated to p2panda triples (`linkToTriple`); each removal resolves
   the ORIGINAL add's op-hash from the local `triple-key → op-hash` map and
   carries it as `removedOp`
4. Additions sent via `POST /triples`; removals via `DELETE /triples`
5. Gateway publishes each as a signed, append-only p2panda operation and folds
   it through the OR-Set; it returns the new version-vector digest as the revision
6. p2panda gossips the operation to peers subscribed to the topic

### Sync (remote → local)

1. `sync()` called periodically by AD4M executor
2. The language reads its per-author heads (the version vector) and calls
   `GET /sync?have=<author:seq,...>`
3. The gateway walks the op-log partial order and returns every op beyond the
   caller's head — as first-class additions and removals — plus its own heads
   and the current version-vector digest. An empty `have` (cold start) yields a
   one-time bootstrap of the full folded set
4. Returned triples are translated to LinkExpressions (`tripleToLink`); adds
   record their `opHash`, removals clear it
5. The diff is applied to the local store; the revision and heads are advanced
6. `emitPerspectiveDiff()` notifies local subscribers

On a gateway error the sync returns an **empty diff** and leaves the revision and
heads untouched — there is no timestamp fallback and no fabricated revision;
convergence simply resumes on the next cycle.

## License

MIT
