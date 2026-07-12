# Design: peer2panda diff-DAG convergence rework

Target contract: `~/workspaces/coasys/.specs/.specs/SPEC_LINK_LANGUAGE_DIFFDAG_CONVERGENCE.md`
(two roles; universal recipe; acceptance §5).

## Goal / non-goals

**Goal.** Make the peer2panda link language genuinely honour AD4M `perspective-sync`
by *riding the native p2panda op-log partial order* instead of a synthetic
`rev-{seq}` counter and a `Date.now()` snapshot fallback.

**Non-goals.** Bridging a rich native social view (Role B is empty for a pure
substrate — p2panda is a signed append-only op-log, nothing human-facing to
project). No change to the AD4M-facing wire *shape* of `PandaTriple` beyond
adding the fields convergence needs.

## The two roles for peer2panda

- **Role A (convergence substrate) — NATIVE.** p2panda's per-author append-only
  operation logs. Each op is a signed BLAKE3-hashed header+body; `seq_num` gives
  per-author log height; `verifying_key` identifies the author; the set of logs
  forms a real partial order (a DAG whose per-author chains are total, cross-author
  concurrent). This IS the AD4M source of truth.
- **Role B (native projection) — TRIVIAL/EMPTY.** No chat/notes/RDF idiom to
  render. The materialised link set is the only "view", and it is a *fold* of the
  op-log, not a separate authoritative store.

## What was fake (before)

1. `state.rs Inner::current_revision()` → `format!("rev-{}", self.seq)`: a global
   monotonic counter across ALL authors. Not a hash. Not into the DAG. Two nodes
   that applied the same ops in a different *arrival* order get different `seq`,
   so the "revision" disagrees even at identical state. **Litmus test fails.**
2. `node.rs wait_applied()` returns `rev-{seq}`; the deadline fallback returns
   `current_revision()` (still `rev-N`).
3. `routes.rs sync()` parses `?since=rev-K` as an int and walks `change_log` by
   `seq > K`. A peer's `rev-K` is meaningless on another gateway (different local
   arrival order) — so cross-node incremental sync is unsound.
4. TS `sync.ts performSync()` falls back to `full-sync-${Date.now()}` snapshot
   fetch + set-diff as a *primary* path whenever `/sync` doesn't 2xx, and stamps
   a `Date.now()` revision. Snapshot-diffing the projection = the cardinal error.
5. Removals: the processor removed by triple `key()` (`subject|predicate|object`)
   and the change-log removal carried the triple, but nothing carried the
   ORIGINAL link/op hash, so a removal cannot be matched back to the specific add
   across replicas → OR-Set can't converge; last-writer-by-arrival wins instead.

## Target design

### Authoritative op-log (gateway)

The processor task is the single writer. For every `StreamEvent::Processed` it now
captures, per op:
- `op_hash` = `operation.id().to_hex()` (BLAKE3 op id, the DAG node hash)
- `author` = `operation.author().to_hex()` (verifying key hex; the p2panda log id)
- `seq_num` = `operation.processed().header().seq_num` (per-author log height)
- the `LinkRecord` (op payload: add/remove + triple + AD4M proof)

These land in an append-only `Vec<OpEntry>` — the **authoritative op-log** — plus
a per-author head map `author -> (seq_num, op_hash)` keeping the highest seq_num
seen for that author (the version vector). The materialised `index` (triple set)
is derived by folding the op-log and is a *cache*.

### `current_revision()` = version-vector digest

```
heads := sort_by_author( [ (author, head_op_hash) for each author ] )
revision := blake3( concat( author || ":" || head_op_hash || "\n" ) ).to_hex()
```

- Deterministic for a given state (independent of arrival order — we hash per-author
  *heads*, and a per-author log is a total order so its head is arrival-independent).
- Changes when any author appends a new op (its head moves).
- Stable across restarts: `StreamFrom::Start` replays the full log from the p2panda
  SQLite store, rebuilding identical heads → identical digest.
- Empty state → digest of empty vector (a fixed constant hash), never `rev-0`.

`rev-{seq}` is deleted entirely.

### OR-Set fold (removal convergence + order independence)

Fold the op-log into the link set with **observed-remove semantics keyed by link
hash**:
- `link_hash` = a content hash of the *link identity* the op refers to. We key the
  OR-Set on the triple key PLUS the add-op provenance so a removal references the
  specific observed add. Concretely: an `add` op inserts its `op_hash` into the set
  of live adds for `key`; a `remove` op carries the ORIGINAL add's `op_hash`
  (`removes` set). An element is live iff it has ≥1 add op_hash not shadowed by a
  matching remove.
- Merge = union of adds minus union of removes, per key. Folding in *either order*
  yields the same live set → same materialised index → same revision digest.
- This layers over p2panda's native partial order: within one author the order is
  the log; across authors concurrency is resolved by the commutative OR-Set.

### First-class removals carrying the original hash

`LinkRecord` gains `removed_op` (the op_hash of the add being removed) — empty for
adds. The TS side sends, on a `DELETE /triples`, the original link's op hash so the
gateway records a matchable removal. When the TS side doesn't know the op hash
(e.g. removing a link it only saw via query), the gateway resolves it from the
live-add set for that triple key at apply time (best-effort, deterministic:
newest live add). The op still carries the resolved hash so downstream replicas
converge.

### Sync rides the op-log partial order

`GET /sync?since=<revision-or-heads>`:
- The client sends its **per-author heads** (`?have=<author:seq,...>`), NOT a scalar
  `rev-K`. The gateway returns every op with `seq_num > have[author]` for each
  author (and all ops for authors absent from `have`), in log order, as first-class
  add/remove diff entries — plus the new revision digest.
- No `since` / no `have` ⇒ genuine cold-start bootstrap: return the full folded set
  as additions (clearly the bootstrap path, not the steady-state path).

TS `performSync()`:
- Steady state: send `have` heads, apply returned add/remove ops by folding into the
  local store, adopt the returned revision digest. **No `Date.now()`.**
- Cold start (no local heads yet): bootstrap via the full set once, then switch to
  head-based incremental. The snapshot path is retained ONLY here and is explicitly
  labelled cold-start.

## Files touched

- `gateway/src/state.rs` — `OpEntry`, authoritative `op_log`, `author_heads`,
  OR-Set fold (`materialise`), `revision_digest()`, drop `seq`/`rev-N`.
- `gateway/src/node.rs` — capture author/seq/op_hash in processor; `publish_and_wait`
  returns the digest; `wait_applied` returns digest.
- `gateway/src/routes.rs` — `/sync` takes `?have=`; returns ops since heads + digest;
  `/status` reports heads. Removal path carries original op hash.
- `src/peer2panda-api.ts` — `syncSince` sends `have`; `removeTriples` carries op hash;
  types gain heads/removedOp.
- `src/sync.ts` — head-based reconciliation; cold-start bootstrap clearly separated;
  kill `full-sync-${Date.now()}`.
- `src/store.ts` — revision is the opaque digest (already opaque; ensure no rev-N
  assumptions); track per-link op hash for removals.
- `src/translate.ts` — carry `removedOp` through link↔triple.
- Tests: gateway Rust unit tests (digest determinism, fold reproduces set, removal
  convergence, order-independent merge); TS regression tests (head-based sync, no
  Date.now revision, removal carries hash).
- READMEs (root + gateway) — real architecture, no `rev-N` fiction.

## Acceptance (spec §5) → test mapping

1. currentRevision is content-hash of heads, deterministic, restart-stable →
   Rust `revision_*` tests + TS assertion that revision is the gateway digest.
2. DAG authoritative: fold from genesis reproduces link set → Rust `fold_*` test.
3. Removals converge; concurrent add+remove per OR-Set → Rust `orset_*` tests.
4. Merge order-independent → Rust test applying {d1,d2} both orders → equal digest.

## What needs a live p2panda network (cannot unit-test in CI)

Cross-*node* gossip convergence (two gateways over iroh reaching identical digests)
needs a live network. The op-log fold, digest, OR-Set, and head-diff are pure
functions of the applied op stream and ARE unit-tested by feeding op sequences
directly. Flagged explicitly in the report.
