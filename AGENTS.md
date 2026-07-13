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
- **A stale gateway binary silently serves old semantics — always rebuild before
  trusting a run.** `target/` is git-ignored, so a long-lived gateway process can
  outlive several source rewrites. The tells that the running binary predates the
  op-log/OR-Set rework: `/status` (and `/sync`) return `revision: "rev-N"`
  (a counter) instead of a 64-hex BLAKE3 digest, `heads`/`bootstrap` are absent,
  and `/sync` additions carry no `opHash`. A pre-rework binary converges *adds*
  (the language dedups by triple key) but **never removes** — removals need the
  OR-Set the old binary lacks, so the link stays live and re-additions from the
  stale fold defeat every tombstone. Rebuild (`cargo build --release`), restart,
  and confirm `/status.revision` is a hex digest before running C1.
- **Removal convergence depends on the remover knowing the add's op-hash.** The
  language learns each link's winning add op-hash only from the gateway's `opHash`
  stamp on a sync/bootstrap response (`store.setOpHash`), then sends it as
  `removedOp` so the gateway tombstones the *exact* op. Belt-and-braces: when a
  client removes a link it never synced (no local op-hash), the gateway resolves
  the observed add via `observed_add(key)` at publish time (`node.rs`
  `publish_and_wait`). Break either and removals degrade to no-ops.
- **C1 is a shared-node rendezvous: both executors talk to ONE gateway node
  (one signing key).** So every op — from either agent — is authored by the same
  p2panda log id, and the per-author version vector collapses to a single author's
  log height. This is consistent with C1's co-located model; genuine multi-node
  gossip (one gateway per executor) exercises the multi-author vector and is a
  separate, heavier test.
- Native-injection (ingesting genuinely native p2panda-authored content as new
  Role-A links) is intentionally **deferred** — do not wire it without an
  explicit decision.
- **Telepresence rides p2panda's native `ephemeral_stream`, NOT the op-log.** The
  gateway opens a second stream on a topic derived as `BLAKE3(op_topic + ":telepresence")`
  (`node.rs` `ensure_bound`). `ephemeral_stream` is **non-persisted, online-only,
  signed** gossip, so presence messages never enter the op DAG and **cannot** move
  `currentRevision` — the ephemeral invariant is *structural*, not a convention
  (`TelepresenceState` shares no state with `Inner`). Wire: `PresenceMsg`
  (`Status`/`Signal`/`Broadcast`, opaque `serde_json::Value` payloads, CBOR via
  `p2panda_core::cbor`) → single-writer subscriber task folds into `TelepresenceState`
  → REST at `/telepresence/{status,peers,signal,broadcast,inbox}`. The gateway's node
  has ONE signing key, not a DID; the AD4M DID travels *inside* the payload and the
  gateway routes by DID (`self_did` learned from any outgoing call, filters own echo).
  Inbox cursor is a **1-based monotonic `seq`** (`?since=<seq>`, exclusive) — the
  client polls it each sync cycle. **Delivery is best-effort** (ephemeral gossip has
  no store-and-forward; a signal can be dropped during mesh warmup — re-send if it
  must arrive). Do NOT add persistence to "guarantee" delivery: that would defeat the
  ephemeral invariant and is the wrong semantic for presence.

## Verified convergence

C1 (two co-located executors, one shared Rust/p2panda gateway, K=10 links/agent):
**CONVERGED — A=20, B=20 in ~4.1 s, removal converged in ~6.1 s**; the gateway
settles to 20 add + 1 remove ops, a BLAKE3 op-head revision digest (never
`rev-N`), and 19 live triples (the removed link tombstoned). Reproduce from
`ad4m-wind-tunnel`:
`VERBOSE=1 npx tsx src/main.ts --scenario c1 --branch convergence --skip-build --convergence-language peer2panda`
(gateway must be running the CURRENT build: `cd gateway && cargo build --release`
then `PORT=7780 ./target/release/peer2panda-gateway` — confirm `/status.revision`
is a 64-hex digest, not `rev-N`, before trusting the run).
