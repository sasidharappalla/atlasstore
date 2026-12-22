# AtlasStore Architecture

## Overview

AtlasStore is a distributed object-storage platform built in Go. It demonstrates large-system thinking and backend engineering depth through chunked uploads, replicated metadata, checksum validation, and fault-tolerant storage across multiple nodes.

## System Architecture

```
                          ┌─────────────┐
                          │   Client    │
                          └──────┬──────┘
                                 │
                          ┌──────▼──────┐
                          │  API Gateway │ (:8080)
                          │  - Auth      │
                          │  - Rate Limit│
                          │  - Signed URL│
                          └──────┬──────┘
                                 │
                    ┌────────────┼────────────┐
                    │            │            │
             ┌──────▼──────┐    │     ┌──────▼──────┐
             │  Metadata   │    │     │   Worker    │ (:8083)
             │  Service    │    │     │  - Repair   │
             │  (:8081)    │    │     │  - Verify   │
             │  - Buckets  │    │     │  - Replicate│
             │  - Objects  │    │     └─────────────┘
             │  - Chunks   │    │
             │  - Nodes    │    │
             └──────┬──────┘    │
                    │           │
                    │    ┌──────┼──────┬──────────┐
                    │    │      │      │          │
               ┌────▼────▼┐ ┌──▼───┐ ┌▼────────┐
               │ Storage  │ │Storage│ │Storage  │
               │ Node 1   │ │Node 2│ │Node 3   │
               │ (:8082)  │ │(:8092│ │(:8093)  │
               └──────────┘ └──────┘ └─────────┘
                    │           │          │
               ┌────▼───┐ ┌────▼───┐ ┌────▼───┐
               │  Disk  │ │  Disk  │ │  Disk  │
               └────────┘ └────────┘ └────────┘
```

## Components

### API Gateway (cmd/gateway)
- Client-facing entry point
- Bearer token authentication
- Per-IP rate limiting (token bucket algorithm)
- Signed URL generation and validation (HMAC-SHA256)
- Request routing to internal services
- Concurrent chunk upload/download with context cancellation
- Audit logging for sensitive operations

### Metadata Service (cmd/metadata)
- Manages bucket, object, chunk, and node metadata
- Supports PostgreSQL (production) and in-memory (development) backends
- Object versioning (auto-incrementing)
- Chunk placement tracking (which chunks live on which nodes)
- Node registration and heartbeat processing
- Under-replication detection queries

### Storage Nodes (cmd/storage-node)
- Store raw chunk data on local disk
- 2-level directory hashing for chunk file organization
- Atomic writes via temp-file-then-rename
- SHA-256 checksum computation and verification
- Periodic heartbeats to metadata service
- Internal APIs for put/get/delete/verify/list operations

### Replication Worker (cmd/worker)

> **Status:** work in progress. The worker uses its own in-memory store and is not connected to the metadata service yet, so the repair loop and heartbeat monitoring below do not act on a running cluster.

- Background job processing with bounded worker pool
- Repair loop: periodically scans for under-replicated chunks
- Heartbeat monitoring: marks nodes as suspect/dead based on timeout
- Job types: replicate, repair, verify, cleanup
- Exponential backoff retry with idempotency keys
- Per-job timeout via context cancellation

## Data Flow

### Upload Flow
1. Client sends PUT to gateway with file data
2. Gateway authenticates request
3. Gateway queries metadata service for active storage nodes
4. Gateway splits file into 4MB chunks
5. For each chunk, gateway concurrently uploads to N storage nodes (default 3)
6. Each storage node computes SHA-256 and stores to disk atomically
7. Gateway commits object metadata, recording only the nodes that stored each chunk
8. Gateway stores chunk metadata (chunk ID, node IDs, checksums)

### Download Flow
1. Client sends GET to gateway
2. Gateway validates auth (bearer token or signed URL)
3. Gateway queries metadata for object info and chunk locations
4. Gateway concurrently downloads chunks from storage nodes
5. Each chunk is verified against its stored SHA-256 checksum
6. If a node fails, gateway automatically tries the next replica
7. Chunks are reassembled in order and streamed to client

### Failure Recovery Flow (planned)

Reads already fail over to another replica (see Download Flow). Automatic repair is designed to work as follows, but is not working end to end yet:

1. Storage node stops sending heartbeats
2. Worker marks node as "suspect" after heartbeat timeout
3. Worker marks node as "dead" after 2x timeout
4. Repair loop detects under-replicated chunks
5. Worker submits repair jobs to job queue
6. Repair handler finds a healthy source node and target node
7. Chunk data is copied from source to target
8. Chunk metadata updated with new node list

## Design Tradeoffs

### Consistency vs Availability
- **Choice**: Metadata commits are synchronous (strong consistency for metadata)
- **Tradeoff**: Chunk replication allows eventual consistency for data placement
- **Rationale**: Object existence must be accurate; replica placement can converge

### Sync vs Async Replication
- **Choice**: Initial upload is synchronous to N nodes; repair is async
- **Tradeoff**: Upload latency scales with replica count
- **Rationale**: Writes the replicas up front; background repair is planned to replace any that are lost

### Chunk Size (4MB default)
- **Tradeoff**: Smaller chunks = more metadata overhead, better parallelism; larger chunks = less overhead, worse granularity
- **Rationale**: 4MB balances network round-trips against metadata cost for typical file sizes

### Worker Pool vs Unbounded Goroutines
- **Choice**: Fixed-size worker pool with bounded channel queue
- **Tradeoff**: May delay processing under burst load
- **Rationale**: Prevents goroutine explosion; predictable resource usage

### Retry Strategy
- **Choice**: Exponential backoff with max attempts and idempotency keys
- **Tradeoff**: Failed jobs may take longer to complete
- **Rationale**: Prevents thundering herd; idempotency prevents duplicate work

## Security

- **Token Authentication**: Bearer tokens with scoped permissions (read/write/admin)
- **Signed URLs**: HMAC-SHA256 signed, time-limited download/upload links
- **Rate Limiting**: Per-IP token bucket rate limiter
- **Audit Logging**: Records all sensitive operations (uploads, deletes, signed URL generation)
- **Checksum Validation**: SHA-256 on write, verified on read and replication
- **Request Timeouts**: Per-request context deadlines prevent slow operations from hanging

## Testing Strategy

- **Unit Tests**: Individual package tests with `testing` and `httptest`
- **Integration Tests**: Full request path tests with in-memory backends
- **Concurrency Tests**: Race condition testing with `-race` flag
- **Failure Injection**: Stop a storage node to verify that reads fail over to another replica
- **Benchmark Scripts**: Concurrent upload/download with p50/p95 measurements
