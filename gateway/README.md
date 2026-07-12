# peer2panda Gateway

A [Rust](https://www.rust-lang.org/) sidecar wrapping the pure-Rust
[p2panda](https://p2panda.org) v0.7 stack, exposing the REST API consumed by
the [peer2panda AD4M Link Language](../README.md).

The Deno-sandboxed link language cannot run p2panda directly (native iroh/QUIC
networking, a SQLite operation store, Ed25519 signing), so that work lives here
in a separate process the language reaches over HTTP.

## What it does

The gateway owns a **single p2panda node**:

- an **Ed25519 signing key** (per node),
- a **SQLite operation store** (`sqlite::memory:` by default),
- an **iroh**-backed peer-to-peer network (QUIC / TLS 1.3, BLAKE3, CBOR).

Each AD4M perspective maps to one p2panda **topic**. Link expressions arrive as
flat triples, are published as **signed, append-only CBOR operations**, and are
gossiped to peers subscribed to the same topic. Those per-author operation logs
are p2panda's native **partial order** (the diff-DAG); the gateway rides it
directly rather than inventing a serial revision counter.

### Op-log materialisation

Writes and reads are decoupled through the operation log:

```
POST/DELETE /triples ─► publisher ─► node.publish() ─► p2panda op-log
                                                           │
                                           stream_from(Start)
                                                           ▼
                                     processor task (single writer)
                                                           │
                    ┌──────────────────┬───────────────────┴───────────────────┐
                    ▼                  ▼                                         ▼
              op-log (ordered)   OR-Set (adds − removed)                 author heads
           (serves /sync walk)   (materialised triple index,          (author → seq_num,
                                  serves /triples + live set)           op-hash of head)
```

The processor task consumes the node's operation stream with
`StreamFrom::Start`, so the **full history is replayed on startup** to rebuild
in-memory state (p2panda's own store accessor is test-gated). Each processed
operation is keyed by its **BLAKE3 op-hash** (`operation.id()`), tagged with its
author (`verifying_key`) and `seq_num`, and folded exactly once:

- appended to the ordered **op-log** (the authoritative diff-DAG),
- folded into the **OR-Set** — an observed-remove set keyed by triple-key where
  `live = adds − removed`, with persistent tombstones so a removal can precede
  the add it cancels and still converge,
- used to advance the per-author **head** (`seq_num` + head op-hash).

The processor is the *only* writer, which keeps lock hold times short and makes
sync ordering deterministic. A `POST`/`DELETE` waits until its own operation has
been processed before returning the new revision, giving read-your-writes
semantics.

### Revision = version-vector digest

`currentRevision` is **not** a counter. The gateway builds the sorted vector of
`author:seq:op-hash` triples across all authors and hashes it with BLAKE3. This
digest is:

- **deterministic** — the same DAG yields the same revision regardless of the
  order operations arrived in (each author's own log is totally ordered by
  `seq_num`, so the vector is arrival-order-independent);
- **live** — it changes whenever any author's head advances;
- **restart-stable** — replaying the log from genesis reproduces the identical
  vector and therefore the identical revision.

## REST API

| Method   | Path         | Body / Query                        | Response                              |
|----------|--------------|-------------------------------------|---------------------------------------|
| `GET`    | `/status`    | —                                   | `{ ok, version, nodeId, topic?, ready, opCount, revision, heads }` |
| `POST`   | `/node/init` | `{ topic?, storagePath? }`          | `{ nodeId, topic, ready }`            |
| `GET`    | `/triples`   | `?subject=&predicate=&object=`      | `{ triples: PandaTriple[] }`          |
| `POST`   | `/triples`   | `{ triples: PandaTriple[] }`        | `{ revision, inserted }`              |
| `DELETE` | `/triples`   | `{ triples: PandaTriple[] }`        | `{ revision, deleted }`               |
| `GET`    | `/sync`      | `?have=<author:seq,...>`            | `{ revision, heads, additions, removals, bootstrap }` |

`PandaTriple` is
`{ subject, predicate, object, author?, timestamp?, signature?, key?, removedOp?, opHash? }`.
The `subject`/`predicate`/`object` carry the AD4M link (source/predicate/target);
`author`/`timestamp`/`signature`/`key` carry the AD4M authorship proof,
round-tripped through the operation payload so the language can reconstruct a
faithful `LinkExpression`. `removedOp` (on a removal) is the op-hash of the add
being cancelled — a **first-class observed-remove**, not a lossy tombstone.
`opHash` (stamped on sync responses) is the op-hash that carried the triple, so a
freshly-synced client can reference it in a future removal.

### Sync rides the partial order

`GET /sync?have=<author:seq,...>` sends the caller's per-author log heights. The
gateway walks the ordered op-log and returns every operation whose `seq_num` is
beyond the caller's head for that author (and all operations from authors the
caller has never seen), split into first-class `additions` and `removals`, each
stamped with its `opHash`. The response also carries the gateway's own `heads`
(so the caller advances its version vector) and the current `revision` digest.

An **absent or empty `have` is a genuine cold start**: the gateway returns
`bootstrap: true` with the full folded live set as additions (each stamped with
its winning add op-hash). Every subsequent call passes `have` and takes the
incremental op-log path. `have` values split the author from the `seq` on the
**last** colon, since DIDs contain colons.

## Configuration

| Variable       | Default           | Meaning                              |
|----------------|-------------------|--------------------------------------|
| `PORT`         | `7780`            | HTTP listen port                     |
| `DATABASE_URL` | `sqlite::memory:` | p2panda operation store (sqlx URL)   |

## Build & run

```bash
cargo build --release
PORT=7780 ./target/release/peer2panda-gateway
```

Health check:

```bash
curl -s http://localhost:7780/status | jq
```

## License

MIT
