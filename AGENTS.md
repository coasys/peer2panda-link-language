# AGENTS.md — peer2panda-link-language

AD4M link language that syncs a Perspective over **p2panda** — a p2p append-only
log stack with a gossip overlay. The native p2panda stack is Rust, so a **Rust
sidecar gateway** (`gateway/`) owns the node and the language talks to it over
HTTP.

## Architecture (the load-bearing idea)

- **Role A — convergence substrate (source of truth).** Per-author p2panda
  append-only logs. Each author's operations chain by hash; the neighbourhood
  state is the union of all authors' logs, folded as an **OR-Set keyed by link
  hash**.
- **Role B — native projection (derived).** None — p2panda has no human-app
  idiom. The local link cache is a derived read model of the folded logs.

Invariants — do not break these:

- `currentRevision()` is a **per-author op-hash head vector** digest — a
  deterministic hash of the set of each author's latest operation hash. **Never**
  a log sequence number, a gossip round counter, or a timestamp.
- Removals are **OR-Set ops carrying the original link hash**, converging against
  their add.
- Sync folds the per-author logs from the gateway; the local cache is never
  authoritative.

## Layout

Language (`src/`):

- `src/peer2panda-api.ts` — gateway REST calls (publish op, fetch logs, heads).
- `src/sync.ts` — head-vector tracking → re-fold → diff.
- `src/translate.ts` — link ↔ p2panda operation translation.
- `src/store.ts` — derived link cache + query indexes.
- `src/{types}.ts` — shared types.
- `src/adapters.ts` / `src/adapters-deno.ts` — injected Transport / Storage /
  Runtime / Signing; `ad4m:host` confined to `adapters-deno.ts` + `index.ts`.

Gateway (`gateway/`) — **Rust** (Cargo):

- `src/main.rs` — HTTP server entry.
- `src/node.rs` — p2panda node + gossip overlay.
- `src/routes.rs` — REST handlers.
- `src/state.rs` — per-base node state.

## Build / test / typecheck

```bash
NODE_ENV=development pnpm install     # NODE_ENV=production skips devDeps — installs look broken
deno run --allow-all esbuild.ts       # bundle → build/ (needs @coasys/ad4m-ldk at ../ad4m/ad4m-ldk/js or AD4M_LDK_ENTRY)
npx tsc --noEmit                      # typecheck — the ONLY type gate; tsx/esbuild transpile without checking
node --experimental-vm-modules --import tsx --test tests/*.test.ts   # language suite

cd gateway && cargo build            # build the Rust gateway
cd gateway && cargo test             # gateway tests
```

ESM imports use explicit `.js` extensions even for `.ts` sources. `npm test`
summary lines are `ℹ tests N` / `ℹ pass N` / `ℹ fail N`.

## What's unit-tested vs what needs a live backend

Hermetic: the head-vector revision, OR-Set fold, translation, and order-
independence against in-memory fixtures. **Not** in CI: a live p2panda node +
gossip swarm across machines through the Rust gateway.

## Gotchas

- The gateway is **Rust, not Node** — build with `cargo`, not `npm`. Its
  `target/` is git-ignored.
- Native-injection (ingesting genuinely native p2panda-authored content as new
  Role-A links) is intentionally **deferred** — do not wire it without an
  explicit decision.
- The gossip overlay *could* carry ephemeral presence signals, but the language
  does not yet expose telepresence — do not claim it does.
