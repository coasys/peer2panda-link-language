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
gossiped to peers subscribed to the same topic.

### Event-sourced materialisation

Writes and reads are decoupled through the operation log:

```
POST /triples ──► publisher task ──► node.publish() ──► p2panda op log
                                                            │
                                            stream_from(Start)
                                                            ▼
                                      processor task (single writer)
                                                            │
                                        ┌───────────────────┴───────────────┐
                                        ▼                                   ▼
                                  triple index                       change log (rev-N)
                                  (serves /triples)              (serves /sync?since=)
```

The processor task consumes the node's operation stream with
`StreamFrom::Start`, so the **full history is replayed on startup** to rebuild
in-memory state (p2panda's own store accessor is test-gated). It is the *only*
writer to the index and change log, which keeps lock hold times short and makes
sync ordering deterministic. A `POST`/`DELETE` waits until its own operation has
been processed before returning a revision, giving read-your-writes semantics.

## REST API

| Method   | Path         | Body / Query                        | Response                              |
|----------|--------------|-------------------------------------|---------------------------------------|
| `GET`    | `/status`    | —                                   | `{ ok, version, nodeId, topic?, ready, opCount }` |
| `POST`   | `/node/init` | `{ topic?, storagePath? }`          | `{ nodeId, topic, ready }`            |
| `GET`    | `/triples`   | `?subject=&predicate=&object=`      | `{ triples: PandaTriple[] }`          |
| `POST`   | `/triples`   | `{ triples: PandaTriple[] }`        | `{ revision, inserted }`              |
| `DELETE` | `/triples`   | `{ triples: PandaTriple[] }`        | `{ revision, deleted }`               |
| `GET`    | `/sync`      | `?since=<revision>`                 | `{ revision, additions, removals }`   |

`PandaTriple` is `{ subject, predicate, object, author?, timestamp?, signature?, key? }`.
The `subject`/`predicate`/`object` carry the AD4M link (source/predicate/target);
the remaining fields carry the AD4M authorship proof, round-tripped through the
operation payload so the language can reconstruct a faithful `LinkExpression`.

Revisions are monotonic `rev-N` tokens (N = sequence of the last processed
operation). `GET /sync?since=rev-K` returns every change with sequence `> K`; an
absent or unrecognised token returns the full state.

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
