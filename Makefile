.PHONY: build test clean run-local docker-up docker-down bench lint

# Build all services
build:
	go build -o bin/gateway ./cmd/gateway
	go build -o bin/metadata ./cmd/metadata
	go build -o bin/storage-node ./cmd/storage-node
	go build -o bin/worker ./cmd/worker

# Run tests
test:
	go test -v -race -count=1 ./...

# Run tests with coverage
test-coverage:
	go test -v -race -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

# Run integration tests
test-integration:
	go test -v -race -tags=integration -count=1 ./tests/integration/...

# Clean build artifacts
clean:
	rm -rf bin/ coverage.out coverage.html
	rm -rf /tmp/atlasstore

# Run all services locally (in-memory mode)
run-local:
	@echo "Starting metadata service..."
	@METADATA_PORT=8081 go run ./cmd/metadata &
	@sleep 1
	@echo "Starting storage nodes..."
	@NODE_ID=node-1 STORAGE_PORT=8082 DATA_DIR=/tmp/atlasstore/node-1 go run ./cmd/storage-node &
	@NODE_ID=node-2 STORAGE_PORT=8092 DATA_DIR=/tmp/atlasstore/node-2 go run ./cmd/storage-node &
	@NODE_ID=node-3 STORAGE_PORT=8093 DATA_DIR=/tmp/atlasstore/node-3 go run ./cmd/storage-node &
	@NODE_ID=node-4 STORAGE_PORT=8094 DATA_DIR=/tmp/atlasstore/node-4 go run ./cmd/storage-node &
	@sleep 1
	@echo "Starting gateway..."
	@GATEWAY_PORT=8080 go run ./cmd/gateway &
	@sleep 1
	@echo "Starting worker..."
	@WORKER_PORT=8083 go run ./cmd/worker &
	@echo "All services running. Gateway: http://localhost:8080"

# Docker compose
docker-up:
	cd deploy && docker compose up --build -d

docker-down:
	cd deploy && docker compose down -v

# Lint
lint:
	golangci-lint run ./...

# Benchmark a running cluster
bench:
	go run ./cmd/bench

# Run race detection tests
race:
	go test -race ./...
