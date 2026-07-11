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
signed, append-only operations and gossiped to peers on the same topic; the
gateway materialises a monotonic revision log from its processed-operation
stream so the language can pull incremental diffs with a scalar `since` token.
See [`gateway/README.md`](gateway/README.md) for the gateway internals.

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
| `perspective-commit` | ✅ | Store locally + publish to gateway as signed p2panda operations |
| `perspective-sync` | ✅ | Poll gateway for changes since revision, apply diff |
| `perspective-query` | ✅ | Local indexed store (by source, target, predicate) |
| `peers` | ✅ | Basic peer tracking |
| `telepresence` | ❌ | Ephemeral messaging not yet mapped onto p2panda gossip |
| `interactions` | ❌ | Not applicable for link languages |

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
│   ├── sync.ts           # Sync logic (poll + diff)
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
3. Links translated to p2panda triples (`linkToTriple`)
4. Triples sent to gateway via `POST /triples`
5. Gateway publishes each as a signed, append-only p2panda operation
6. p2panda gossips the operation to peers subscribed to the topic

### Sync (remote → local)

1. `sync()` called periodically by AD4M executor
2. Gateway polled via `GET /sync?since=<revision>` for incremental changes
3. Falls back to `GET /triples` full fetch if incremental fails
4. New triples translated to LinkExpressions (`tripleToLink`)
5. Diff computed and applied to local store
6. `emitPerspectiveDiff()` notifies local subscribers

## License

MIT
