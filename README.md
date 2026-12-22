# AtlasStore

[![CI](https://github.com/sasidharappalla/atlasstore/actions/workflows/ci.yml/badge.svg)](https://github.com/sasidharappalla/atlasstore/actions/workflows/ci.yml)

A distributed object store in Go. It splits objects into 4 MB chunks, keeps three copies of each on different storage nodes, and rebuilds lost or damaged copies on its own.

- **Self-healing.** Kill a storage node and every chunk is back to three live copies in under a minute.
- **Bit-rot detection.** A background scrub re-reads every copy, and replaces any that no longer match their SHA-256.
- **Safe writes.** A write succeeds only after at least two copies are synced to disk. A new version becomes visible in one atomic step, so a failed upload never damages the old one.
- **Bounded memory.** Objects are streamed. Uploading and downloading a 1 GB object peaked at 65 MB in the gateway.
- **S3-style API** with bearer tokens, HMAC-signed URLs, rate limiting, and Prometheus metrics.

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|HTTP| gateway[Gateway]
    gateway -->|commit and look up versions| metadata[Metadata service]
    gateway -->|chunks, 3 copies| nodes[(Storage nodes)]
    nodes -->|heartbeat every 5s| metadata
    worker[Repair worker] -->|find short or damaged chunks| metadata
    worker -->|copy and verify chunks| nodes
    metadata --- db[(PostgreSQL or memory)]
```

| Service | Job |
|---|---|
| **Gateway** | Authenticates requests, splits and reassembles objects, and fails over between copies |
| **Metadata** | Records object versions, where each chunk lives, and which nodes are alive |
| **Storage node** | Stores chunks on disk with atomic, synced writes |
| **Worker** | Marks silent nodes as down, rebuilds missing copies, and scrubs existing ones |

[docs/architecture.md](docs/architecture.md) explains the guarantees, the failure cases, and the trade-offs. [docs/api.md](docs/api.md) is the API reference.

## Quick start

You need Go 1.22+, or Docker.

```bash
make run-local   # four storage nodes, in-memory metadata
make docker-up   # the same cluster on PostgreSQL
```

```bash
AUTH="Authorization: Bearer atlas-dev-token"
curl -X POST localhost:8080/v1/buckets -H "$AUTH" -H 'Content-Type: application/json' -d '{"name":"photos"}'
curl -X PUT  localhost:8080/v1/buckets/photos/objects/hello.txt -H "$AUTH" --data-binary "hello"
curl         localhost:8080/v1/buckets/photos/objects/hello.txt -H "$AUTH"
```

### Watch it heal

With `make run-local` running, stop node 2 and watch the count of chunks that are short of three copies rise, then return to zero:

```bash
kill $(lsof -ti tcp:8092 -sTCP:LISTEN)
while sleep 2; do curl -s "localhost:8081/chunks/under-replicated?desired=3" | grep -o '"id"' | wc -l; done
```

## Results

Measured on one Apple M5 Pro laptop with four storage nodes sharing its SSD, so these numbers show the software's overhead and not what separate machines would do.

| Test | Result |
|---|---|
| Kill 1 of 4 nodes, wait for full repair | 25–50 s over five runs |
| Then kill 2 more nodes | All 10 files still intact on the last node |
| Upload 8 MB objects, 16 clients | 244–263 MB/s, p50 443–512 ms, p95 701–787 ms |
| Download 8 MB objects, 16 clients | 2.3–3.0 GB/s, p50 37–42 ms, p95 80–116 ms |
| Gateway memory for a 1 GB upload and download | 65 MB peak |

Uploads are much slower than downloads because every copy is synced to disk before the write is acknowledged. Run `make bench` against a running cluster to repeat the throughput test.

## Tests

```bash
make test                  # everything, with the race detector (about a minute)
go test -short ./...       # skips the self-healing test
```

The end-to-end tests start the real services and break them. They kill storage nodes, drop connections mid-upload, corrupt files on disk, overwrite objects with fewer chunks, and forge signed URLs. The metadata tests run against both the in-memory store and PostgreSQL.

## Known limitations

- The metadata service is a single process. It can restart without losing data when it uses PostgreSQL, but the store is unavailable while it is down. Replicating it with Raft would be the next step.
- Copies on a node that is down during a delete stay on its disk. There is no garbage collector for them yet.
- Placement does not know about racks or zones, and data is not rebalanced when a node joins.
- Internal traffic between services is plain HTTP and must stay on a private network.
