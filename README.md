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

> ⚡ AtlasStore splits objects into chunks, stores three copies of each across multiple nodes, and keeps serving reads when a node goes down. It provides an S3-like experience mapped over an internally managed chunking and replication engine.

## 🌟 Why AtlasStore?

AtlasStore is a distributed storage layer written in Go. It covers chunking, replication, checksum validation, and reads that fail over to another replica.

### 🔥 Killer Features

- **📦 Intelligent Chunking**: Automatically slices huge files into manageable 4MB blocks for lightning-fast, parallel distribution across nodes.
- **🛡️ 3-Way Replication**: Sleep peacefully knowing your data is robustly replicated across multiple storage nodes for top-tier durability.
- **🛠️ Read Failover**: If a storage node goes down, the gateway reads each chunk from another replica. Automatic repair of lost replicas is not working yet; see [Known Limitations](#-known-limitations).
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
4. **👷 Replication Worker** — Background jobs for replica creation, repair, and cleanup. Work in progress: it is not connected to the metadata service yet.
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

Objects stay readable when a storage node goes down. Try it yourself after `make run-local`:

1. **Store something**: create `my-bucket` and upload `hello.txt` using the [usage examples](#-usage-examples).
2. **Stop node 2**:
   ```bash
   kill $(lsof -ti tcp:8092 -sTCP:LISTEN)
   ```
3. **Read it back**: the gateway serves the object from the remaining replicas.
   ```bash
   curl http://localhost:8080/v1/buckets/my-bucket/objects/hello.txt \
     -H "Authorization: Bearer atlas-dev-token"
   ```

---

## 🚧 Known Limitations

- **No automatic repair yet.** The repair loop is written, but the worker uses its own in-memory store instead of the metadata service, so it never sees the real nodes or chunks. Lost replicas are not rebuilt.
- **Stopped nodes stay listed as active**, for the same reason.
- **Uploads made while a node is down can have fewer than three copies**, and the missing copies are not added later.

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
