<div align="center">
  <img src="https://raw.githubusercontent.com/MariaLetta/free-gophers-pack/master/characters/png/15.png" alt="AtlasStore Gopher" width="150" />
  
  <h1>🚀 AtlasStore</h1>
  <p><strong>A hyper-resilient, distributed object-storage platform built in Go.</strong></p>

  <p>
    <a href="https://go.dev/"><img alt="Go Version" src="https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=for-the-badge&logo=go"></a>
    <img alt="License" src="https://img.shields.io/badge/License-MIT-blue?style=for-the-badge">
    <img alt="PRs Welcome" src="https://img.shields.io/badge/PRs-welcome-brightgreen.svg?style=for-the-badge">
    <img alt="Architecture" src="https://img.shields.io/badge/Architecture-Distributed-ff69b4?style=for-the-badge">
  </p>
</div>

<br />

> ⚡ **Stop worrying about data loss and massive scale.** AtlasStore handles the heavy lifting of storing, replicating, and repairing your objects across multiple nodes with ease. Built with raw performance and fault-tolerance in mind, it provides an S3-like experience mapped over an internally managed chunking and replication engine.

## 🌟 Why AtlasStore?

AtlasStore isn't just a toy metadata wrapper; it's a fully realized, structurally sound distributed storage layer. From intelligent chunking algorithms to background self-healing workers—AtlasStore is built to survive chaos.

### 🔥 Killer Features

- **📦 Intelligent Chunking**: Automatically slices huge files into manageable 4MB blocks for lightning-fast, parallel distribution across nodes.
- **🛡️ 3-Way Replication**: Sleep peacefully knowing your data is robustly replicated across multiple storage nodes for top-tier durability.
- **🛠️ Self-Healing Engine**: A dedicated background worker hunts for missing heartbeats and under-replicated chunks, triggering automatic data repairs instantly.
- **🔐 Secure by Default**: Built-in HMAC-SHA256 signed URLs offer secure uploads/downloads without ever exposing your permanent credentials.
- **✅ Cryptographic Integrity**: Strict SHA-256 validation guarantees that your data is perfectly identical from write, to replication, to read.
- **🚀 Insanely Concurrent**: Fully leverages Go routines to coordinate parallel chunk IO operations and bounded worker pools seamlessly.
- **📊 Production Ready**: Features comprehensive structured JSON logs, IP-based rate limiting, system audit trails, and Prometheus-compatible metrics out-of-the-box.

---

## 🏗️ Architecture

Under the hood, **AtlasStore** orchestrates a ballet of six distinct components:

1. **🌐 API Gateway** — The client-facing entry point. Handles auth, rate limiting, signed URLs, and dynamic request routing.
2. **🗃️ Metadata Service** — The brain. Stores bucket info, object metadata, chunk physical locations, checksums, and version history.
3. **💾 Storage Nodes** — The muscle. Stores object chunks efficiently on disk via internal APIs (put/get/delete/replicate).
4. **👷 Replication Worker** — The medic. Background jobs for replica creation, node repair, cleanup, and continuous checksum validation.
5. **⚙️ Job Queue** — Coordinates async tasks with bounded worker pools, automatic retries, and rigid idempotency.
6. **📈 Monitoring Dashboard** — Structured logs, deep health checks, and Prometheus-compatible endpoints.

*For a deep dive into design tradeoffs, check out our [Architecture Doc](docs/architecture.md).*

---

## ⚡ Quick Start

Ready to dominate your data? Let's get AtlasStore running locally in under 60 seconds.

### Prerequisites
- **Go 1.22+**
- **Docker & Docker Compose** *(for full cluster mode)*
- **PostgreSQL** *(optional; blazing fast in-memory mode is available)*

### Spin up Locally (In-Memory Mode)

```bash
# 1. Build the fleet
make build

# 2. Launch the entire system locally in the background
# (Metadata :8081 | Storage :8082, :8092, :8093 | Gateway :8080 | Worker :8083)
make run-local
```

### Spin up via Docker Compose

Want the full production feel with PostgreSQL? Easy.

```bash
make docker-up    # 🚀 Launch full cluster 
make docker-down  # 🧹 Stop and clean up
```

---

## 💻 Usage Examples

Interact with AtlasStore just like you would with cloud giants.

#### 🪣 Create a Bucket
```bash
curl -X POST http://localhost:8080/v1/buckets \
  -H "Authorization: Bearer atlas-dev-token" \
  -H "Content-Type: application/json" \
  -d '{"name":"my-bucket"}'
```

#### 📤 Upload an Object
```bash
curl -X PUT http://localhost:8080/v1/buckets/my-bucket/objects/hello.txt \
  -H "Authorization: Bearer atlas-dev-token" \
  -H "Content-Type: text/plain" \
  --data-binary "AtlasStore is insanely fast!"
```

#### 📥 Download it Back
```bash
curl http://localhost:8080/v1/buckets/my-bucket/objects/hello.txt \
  -H "Authorization: Bearer atlas-dev-token"
```

#### 🔐 Generate a Shareable Signed URL 
*(No auth required for the recipient!)*
```bash
curl -X POST http://localhost:8080/v1/buckets/my-bucket/objects/hello.txt/sign \
  -H "Authorization: Bearer atlas-dev-token" \
  -H "Content-Type: application/json" \
  -d '{"method":"GET","expiry_seconds":3600}'
```

---

## 💥 Testing & Benchmarking 

We didn't just build it; we battle-tested it. 

### Run Tests
```bash
make test             # Run test suite with race detection
make test-coverage    # Check your high scores (coverage)
make test-integration # Run End-to-End integration suite
```

### Run Benchmarks
Stress the system.
```bash
make bench

# Or customize your punishment:
CONCURRENCY=50 NUM_OBJECTS=500 OBJECT_SIZE=8388608 ./scripts/benchmark.sh
```

---

## 🚨 Failure Scenarios (Chaos Engineering)

AtlasStore is designed to survive when things go terribly wrong. Try it yourself:

1. **Kill a Node**: `docker stop atlasstore-storage-node-2`
2. **Observe**: The Replication Worker instantly detects the missing heartbeats and marks the node as dead.
3. **Healing**: The background repair loop identifies the under-replicated chunks and seamlessly reconstructs the data across the surviving nodes.
4. **Victory**: Run `curl http://localhost:8080/v1/buckets/test/objects/myfile` — your data never skipped a beat.

---

## 🛠 Project Structure

A clean, modular Go codebase.

```text
atlasstore/
├── cmd/                  # Service entrypoints (Gateway, Metadata, Nodes, Worker)
├── internal/             # Core business logic (Auth, Replication, Chunking, Jobs)
├── tests/                # E2E integration tests
├── deploy/               # Docker & SQL schemas
├── scripts/              # Bash tools and Benchmark suite
├── docs/                 # Arcitecture and API references
└── Makefile              # Your best friend
```

---

<div align="center">
  <b>Built with ❤️ and a whole lot of Go.</b>
</div>
