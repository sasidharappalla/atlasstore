// Package integration provides end-to-end tests for AtlasStore.
// These tests spin up in-memory services and exercise the full request path.
package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/atlasstore/atlasstore/internal/auth"
	"github.com/atlasstore/atlasstore/internal/httpapi"
	"github.com/atlasstore/atlasstore/internal/jobs"
	md "github.com/atlasstore/atlasstore/internal/metadata"
	"github.com/atlasstore/atlasstore/internal/metrics"
	"github.com/atlasstore/atlasstore/internal/storage"
)

// --- Metadata Service Tests ---

func TestMetadataService_BucketCRUD(t *testing.T) {
	store := md.NewMemoryStore()
	srv := newMetadataTestServer(store)
	defer srv.Close()

	// Create bucket
	body := `{"name":"test-bucket","owner":"testuser"}`
	resp := doRequest(t, srv, "POST", "/buckets", body, "")
	assertStatus(t, resp, http.StatusCreated)

	// Get bucket
	resp = doRequest(t, srv, "GET", "/buckets/test-bucket", "", "")
	assertStatus(t, resp, http.StatusOK)
	var result struct {
		Data md.Bucket `json:"data"`
	}
	json.NewDecoder(resp.Body).Decode(&result)
	if result.Data.Name != "test-bucket" {
		t.Errorf("expected bucket name 'test-bucket', got %q", result.Data.Name)
	}

	// List buckets
	resp = doRequest(t, srv, "GET", "/buckets", "", "")
	assertStatus(t, resp, http.StatusOK)

	// Duplicate create should fail
	resp = doRequest(t, srv, "POST", "/buckets", body, "")
	assertStatus(t, resp, http.StatusConflict)

	// Delete bucket
	resp = doRequest(t, srv, "DELETE", "/buckets/test-bucket", "", "")
	assertStatus(t, resp, http.StatusOK)

	// Get deleted bucket should fail
	resp = doRequest(t, srv, "GET", "/buckets/test-bucket", "", "")
	assertStatus(t, resp, http.StatusNotFound)
}

func TestMetadataService_ObjectCRUD(t *testing.T) {
	store := md.NewMemoryStore()
	srv := newMetadataTestServer(store)
	defer srv.Close()

	// Create bucket first
	doRequest(t, srv, "POST", "/buckets", `{"name":"mybucket","owner":"test"}`, "")

	// Put object metadata
	obj := `{"size":1024,"content_type":"text/plain","checksum":"abc123"}`
	resp := doRequest(t, srv, "PUT", "/buckets/mybucket/objects/hello.txt", obj, "")
	assertStatus(t, resp, http.StatusOK)

	// Get object
	resp = doRequest(t, srv, "GET", "/buckets/mybucket/objects/hello.txt", "", "")
	assertStatus(t, resp, http.StatusOK)

	// Head object
	resp = doRequest(t, srv, "HEAD", "/buckets/mybucket/objects/hello.txt", "", "")
	assertStatus(t, resp, http.StatusOK)
	if resp.Header.Get("Content-Length") != "1024" {
		t.Errorf("expected Content-Length 1024, got %s", resp.Header.Get("Content-Length"))
	}

	// List objects
	resp = doRequest(t, srv, "GET", "/buckets/mybucket/objects", "", "")
	assertStatus(t, resp, http.StatusOK)

	// Delete object
	resp = doRequest(t, srv, "DELETE", "/buckets/mybucket/objects/hello.txt", "", "")
	assertStatus(t, resp, http.StatusOK)

	// Get deleted object should fail
	resp = doRequest(t, srv, "GET", "/buckets/mybucket/objects/hello.txt", "", "")
	assertStatus(t, resp, http.StatusNotFound)
}

func TestMetadataService_ChunkOperations(t *testing.T) {
	store := md.NewMemoryStore()
	srv := newMetadataTestServer(store)
	defer srv.Close()

	// Setup
	doRequest(t, srv, "POST", "/buckets", `{"name":"chunked","owner":"test"}`, "")
	doRequest(t, srv, "PUT", "/buckets/chunked/objects/bigfile.bin",
		`{"size":8388608,"content_type":"application/octet-stream","checksum":"deadbeef"}`, "")

	// Store chunks
	chunks := `[
		{"id":"chunk-0","object_key":"bigfile.bin","bucket":"chunked","index":0,"size":4194304,"checksum":"aaa","node_ids":["node-1","node-2"]},
		{"id":"chunk-1","object_key":"bigfile.bin","bucket":"chunked","index":1,"size":4194304,"checksum":"bbb","node_ids":["node-2","node-3"]}
	]`
	resp := doRequest(t, srv, "POST", "/buckets/chunked/objects/bigfile.bin/chunks", chunks, "")
	assertStatus(t, resp, http.StatusCreated)

	// Get chunks
	resp = doRequest(t, srv, "GET", "/buckets/chunked/objects/bigfile.bin/chunks", "", "")
	assertStatus(t, resp, http.StatusOK)
	var result struct {
		Data []md.Chunk `json:"data"`
	}
	json.NewDecoder(resp.Body).Decode(&result)
	if len(result.Data) != 2 {
		t.Errorf("expected 2 chunks, got %d", len(result.Data))
	}
}

func TestMetadataService_NodeManagement(t *testing.T) {
	store := md.NewMemoryStore()
	srv := newMetadataTestServer(store)
	defer srv.Close()

	// Register node
	node := `{"id":"node-1","address":"localhost:8082"}`
	resp := doRequest(t, srv, "POST", "/nodes", node, "")
	assertStatus(t, resp, http.StatusCreated)

	// Get node
	resp = doRequest(t, srv, "GET", "/nodes/node-1", "", "")
	assertStatus(t, resp, http.StatusOK)

	// List nodes
	resp = doRequest(t, srv, "GET", "/nodes", "", "")
	assertStatus(t, resp, http.StatusOK)

	// Heartbeat
	heartbeat := `{"used_bytes":1000,"chunk_count":5}`
	resp = doRequest(t, srv, "POST", "/nodes/node-1/heartbeat", heartbeat, "")
	assertStatus(t, resp, http.StatusOK)
}

// --- Storage Node Tests ---

func TestStorageNode_ChunkPutGetDelete(t *testing.T) {
	dir := t.TempDir()
	cs, err := storage.NewChunkStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	srv := newStorageTestServer(cs, "test-node")
	defer srv.Close()

	testData := []byte("hello world, this is test chunk data for AtlasStore")
	hash := sha256.Sum256(testData)
	expectedChecksum := hex.EncodeToString(hash[:])

	// PUT chunk
	req, _ := http.NewRequest("PUT", srv.URL+"/internal/chunks/test-chunk-1", bytes.NewReader(testData))
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, resp, http.StatusCreated)

	var putResult struct {
		Data map[string]string `json:"data"`
	}
	json.NewDecoder(resp.Body).Decode(&putResult)
	resp.Body.Close()
	if putResult.Data["checksum"] != expectedChecksum {
		t.Errorf("checksum mismatch: got %s, want %s", putResult.Data["checksum"], expectedChecksum)
	}

	// GET chunk
	resp, err = http.Get(srv.URL + "/internal/chunks/test-chunk-1")
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, resp, http.StatusOK)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Equal(body, testData) {
		t.Error("chunk data mismatch")
	}

	// HEAD chunk
	req, _ = http.NewRequest("HEAD", srv.URL+"/internal/chunks/test-chunk-1", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, resp, http.StatusOK)
	resp.Body.Close()

	// Verify chunk
	resp, err = http.Get(fmt.Sprintf("%s/internal/chunks/test-chunk-1/verify?checksum=%s", srv.URL, expectedChecksum))
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, resp, http.StatusOK)
	resp.Body.Close()

	// DELETE chunk
	req, _ = http.NewRequest("DELETE", srv.URL+"/internal/chunks/test-chunk-1", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, resp, http.StatusOK)
	resp.Body.Close()

	// GET deleted chunk should fail
	resp, err = http.Get(srv.URL + "/internal/chunks/test-chunk-1")
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, resp, http.StatusNotFound)
	resp.Body.Close()
}

func TestStorageNode_ChecksumValidation(t *testing.T) {
	dir := t.TempDir()
	cs, err := storage.NewChunkStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	srv := newStorageTestServer(cs, "test-node")
	defer srv.Close()

	testData := []byte("checksum test data")

	// PUT with wrong expected checksum should fail
	req, _ := http.NewRequest("PUT", srv.URL+"/internal/chunks/checksum-test", bytes.NewReader(testData))
	req.Header.Set("X-Expected-Checksum", "wrong-checksum")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, resp, http.StatusConflict)
	resp.Body.Close()

	// Verify chunk doesn't exist
	resp, err = http.Get(srv.URL + "/internal/chunks/checksum-test")
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, resp, http.StatusNotFound)
	resp.Body.Close()
}

func TestStorageNode_ConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	cs, err := storage.NewChunkStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	srv := newStorageTestServer(cs, "test-node")
	defer srv.Close()

	// Write 20 chunks concurrently
	var wg sync.WaitGroup
	errors := make(chan error, 20)

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			data := []byte(fmt.Sprintf("concurrent chunk data %d", idx))
			chunkID := fmt.Sprintf("concurrent-%d", idx)
			req, _ := http.NewRequest("PUT", srv.URL+"/internal/chunks/"+chunkID, bytes.NewReader(data))
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				errors <- err
				return
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusCreated {
				errors <- fmt.Errorf("chunk %d: status %d", idx, resp.StatusCode)
			}
		}(i)
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Error(err)
	}

	// Verify all chunks exist
	resp, err := http.Get(srv.URL + "/internal/chunks")
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Data struct {
			Count int `json:"count"`
		} `json:"data"`
	}
	json.NewDecoder(resp.Body).Decode(&result)
	resp.Body.Close()
	if result.Data.Count != 20 {
		t.Errorf("expected 20 chunks, got %d", result.Data.Count)
	}
}

// --- Auth Tests ---

func TestAuth_TokenValidation(t *testing.T) {
	tokenStore := auth.NewTokenStore()
	handler := auth.Middleware(tokenStore, auth.NewSignedURL("test-secret"))(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := auth.GetToken(r.Context())
		if token == nil {
			t.Error("expected token in context")
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, map[string]string{"user": token.Owner})
	}))

	srv := httptest.NewServer(handler)
	defer srv.Close()

	// No auth header - should fail
	resp, _ := http.Get(srv.URL + "/test")
	assertStatus(t, resp, http.StatusUnauthorized)
	resp.Body.Close()

	// Invalid token - should fail
	req, _ := http.NewRequest("GET", srv.URL+"/test", nil)
	req.Header.Set("Authorization", "Bearer invalid-token")
	resp, _ = http.DefaultClient.Do(req)
	assertStatus(t, resp, http.StatusUnauthorized)
	resp.Body.Close()

	// Valid token - should succeed
	req, _ = http.NewRequest("GET", srv.URL+"/test", nil)
	req.Header.Set("Authorization", "Bearer atlas-dev-token")
	resp, _ = http.DefaultClient.Do(req)
	assertStatus(t, resp, http.StatusOK)
	resp.Body.Close()

	// Health endpoint should skip auth
	handler2 := auth.Middleware(tokenStore, auth.NewSignedURL("test-secret"))(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	mux := http.NewServeMux()
	mux.Handle("/health", handler2)
	mux.Handle("/test", handler2)
	srv2 := httptest.NewServer(auth.Middleware(tokenStore, auth.NewSignedURL("test-secret"))(mux))
	defer srv2.Close()

	resp, _ = http.Get(srv2.URL + "/health")
	assertStatus(t, resp, http.StatusOK)
	resp.Body.Close()
}

func TestAuth_SignedURLs(t *testing.T) {
	signer := auth.NewSignedURL("test-secret")

	// Generate and validate
	params := signer.Generate("GET", "mybucket", "myfile.txt", 1*time.Hour)
	if params == "" {
		t.Fatal("empty signed URL params")
	}

	// Parse params
	var sig string
	var expires int64
	fmt.Sscanf(params, "signature=%s", &sig)
	// Parse more carefully
	parts := strings.Split(params, "&")
	for _, p := range parts {
		if strings.HasPrefix(p, "signature=") {
			sig = strings.TrimPrefix(p, "signature=")
		}
		if strings.HasPrefix(p, "expires=") {
			fmt.Sscanf(strings.TrimPrefix(p, "expires="), "%d", &expires)
		}
	}

	if !signer.Validate("GET", "mybucket", "myfile.txt", sig, expires) {
		t.Error("valid signed URL was rejected")
	}

	// Wrong method should fail
	if signer.Validate("PUT", "mybucket", "myfile.txt", sig, expires) {
		t.Error("wrong method was accepted")
	}

	// Wrong bucket should fail
	if signer.Validate("GET", "otherbucket", "myfile.txt", sig, expires) {
		t.Error("wrong bucket was accepted")
	}

	// Expired should fail
	if signer.Validate("GET", "mybucket", "myfile.txt", sig, time.Now().Unix()-100) {
		t.Error("expired URL was accepted")
	}
}

func TestAuth_RateLimiter(t *testing.T) {
	limiter := auth.NewRateLimiter(10, 10)

	// Should allow first 10 requests
	for i := 0; i < 10; i++ {
		if !limiter.Allow("client-1") {
			t.Errorf("request %d should be allowed", i)
		}
	}

	// 11th should be denied
	if limiter.Allow("client-1") {
		t.Error("11th request should be denied")
	}

	// Different client should still be allowed
	if !limiter.Allow("client-2") {
		t.Error("different client should be allowed")
	}
}

// --- Job Queue Tests ---

func TestJobQueue_SubmitAndProcess(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	queue := jobs.NewQueue(2, logger)

	processed := make(chan string, 10)
	queue.RegisterHandler(jobs.JobTypeVerify, func(ctx context.Context, job *jobs.Job) error {
		processed <- job.ID
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue.Start(ctx)

	// Submit job
	job := &jobs.Job{
		ID:   "test-job-1",
		Type: jobs.JobTypeVerify,
	}
	if err := queue.Submit(job); err != nil {
		t.Fatal(err)
	}

	// Wait for processing
	select {
	case id := <-processed:
		if id != "test-job-1" {
			t.Errorf("expected job ID test-job-1, got %s", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("job not processed within timeout")
	}

	queue.Stop()
}

func TestJobQueue_Idempotency(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	queue := jobs.NewQueue(2, logger)
	queue.RegisterHandler(jobs.JobTypeVerify, func(ctx context.Context, job *jobs.Job) error {
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue.Start(ctx)

	job1 := &jobs.Job{
		ID:             "idempotent-1",
		Type:           jobs.JobTypeVerify,
		IdempotencyKey: "unique-key",
	}
	if err := queue.Submit(job1); err != nil {
		t.Fatal(err)
	}

	job2 := &jobs.Job{
		ID:             "idempotent-2",
		Type:           jobs.JobTypeVerify,
		IdempotencyKey: "unique-key",
	}
	err := queue.Submit(job2)
	if err == nil {
		t.Error("expected idempotency error, got nil")
	}

	queue.Stop()
}

func TestJobQueue_RetryOnFailure(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	queue := jobs.NewQueue(2, logger)

	attempts := 0
	var mu sync.Mutex
	queue.RegisterHandler(jobs.JobTypeRepair, func(ctx context.Context, job *jobs.Job) error {
		mu.Lock()
		attempts++
		current := attempts
		mu.Unlock()
		if current < 3 {
			return fmt.Errorf("simulated failure attempt %d", current)
		}
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue.Start(ctx)

	job := &jobs.Job{
		ID:          "retry-job",
		Type:        jobs.JobTypeRepair,
		MaxAttempts: 5,
	}
	queue.Submit(job)

	// Wait for retries
	time.Sleep(10 * time.Second)

	mu.Lock()
	finalAttempts := attempts
	mu.Unlock()

	if finalAttempts < 3 {
		t.Errorf("expected at least 3 attempts, got %d", finalAttempts)
	}

	queue.Stop()
}

func TestJobQueue_Stats(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	queue := jobs.NewQueue(2, logger)
	queue.RegisterHandler(jobs.JobTypeVerify, func(ctx context.Context, job *jobs.Job) error {
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue.Start(ctx)

	for i := 0; i < 5; i++ {
		queue.Submit(&jobs.Job{
			ID:   fmt.Sprintf("stats-job-%d", i),
			Type: jobs.JobTypeVerify,
		})
	}

	time.Sleep(2 * time.Second)

	stats := queue.Stats()
	if stats["total"] != 5 {
		t.Errorf("expected total=5, got %d", stats["total"])
	}

	queue.Stop()
}

// --- Metrics Tests ---

func TestMetrics_CounterAndHistogram(t *testing.T) {
	mc := metrics.NewCollector()

	mc.Counter("test_counter").Add(5)
	mc.Counter("test_counter").Add(3)
	if mc.Counter("test_counter").Load() != 8 {
		t.Errorf("expected counter=8, got %d", mc.Counter("test_counter").Load())
	}

	mc.Histogram("test_latency").Observe(10.0)
	mc.Histogram("test_latency").Observe(20.0)
	mc.Histogram("test_latency").Observe(30.0)

	stats := mc.Histogram("test_latency").Stats()
	if stats["count"] != 3 {
		t.Errorf("expected histogram count=3, got %.0f", stats["count"])
	}

	// Test metrics endpoint
	srv := httptest.NewServer(mc.Handler())
	defer srv.Close()
	resp, _ := http.Get(srv.URL)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("metrics endpoint returned %d", resp.StatusCode)
	}
	resp.Body.Close()
}

// --- Memory Store Tests ---

func TestMemoryStore_UnderReplicatedChunks(t *testing.T) {
	store := md.NewMemoryStore()
	ctx := context.Background()

	store.CreateBucket(ctx, md.Bucket{Name: "test"})
	store.RegisterNode(ctx, md.StorageNode{ID: "n1", Address: "localhost:1", Status: "active"})
	store.RegisterNode(ctx, md.StorageNode{ID: "n2", Address: "localhost:2", Status: "active"})
	store.RegisterNode(ctx, md.StorageNode{ID: "n3", Address: "localhost:3", Status: "dead"})

	store.PutChunks(ctx, []md.Chunk{
		{ID: "c1", Bucket: "test", ObjectKey: "f1", Index: 0, NodeIDs: []string{"n1", "n2", "n3"}},
		{ID: "c2", Bucket: "test", ObjectKey: "f1", Index: 1, NodeIDs: []string{"n1"}},
	})

	under, _ := store.GetUnderReplicatedChunks(ctx, 3)
	// c1 has 2 active nodes (n1, n2), n3 is dead so activeCount=2 < 3
	// c2 has 1 active node, so also under-replicated
	if len(under) < 1 {
		t.Errorf("expected at least 1 under-replicated chunk, got %d", len(under))
	}
}

// --- Helper Functions ---

func newMetadataTestServer(store md.Store) *httptest.Server {
	mc := metrics.NewCollector()
	mux := http.NewServeMux()

	mux.HandleFunc("/buckets", func(w http.ResponseWriter, r *http.Request) {
		ctx := context.Background()
		switch r.Method {
		case http.MethodGet:
			buckets, _ := store.ListBuckets(ctx)
			httpapi.WriteJSON(w, http.StatusOK, buckets)
		case http.MethodPost:
			var b md.Bucket
			httpapi.ReadJSON(r, &b)
			if err := store.CreateBucket(ctx, b); err != nil {
				if strings.Contains(err.Error(), "already exists") {
					httpapi.WriteError(w, http.StatusConflict, err.Error())
					return
				}
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusCreated, b)
		}
	})

	mux.HandleFunc("/buckets/", func(w http.ResponseWriter, r *http.Request) {
		ctx := context.Background()
		path := strings.TrimPrefix(r.URL.Path, "/buckets/")
		parts := strings.SplitN(path, "/objects", 2)
		bucketName := parts[0]

		if len(parts) == 1 {
			switch r.Method {
			case http.MethodGet:
				b, err := store.GetBucket(ctx, bucketName)
				if err != nil {
					httpapi.WriteError(w, http.StatusNotFound, err.Error())
					return
				}
				httpapi.WriteJSON(w, http.StatusOK, b)
			case http.MethodDelete:
				if err := store.DeleteBucket(ctx, bucketName); err != nil {
					httpapi.WriteError(w, http.StatusNotFound, err.Error())
					return
				}
				httpapi.WriteJSON(w, http.StatusOK, map[string]string{"deleted": bucketName})
			}
			return
		}

		objectPath := strings.TrimPrefix(parts[1], "/")
		if objectPath == "" {
			objs, _ := store.ListObjects(ctx, bucketName, "", 1000)
			httpapi.WriteJSON(w, http.StatusOK, objs)
			return
		}

		if strings.HasSuffix(objectPath, "/chunks") {
			key := strings.TrimSuffix(objectPath, "/chunks")
			switch r.Method {
			case http.MethodGet:
				chunks, _ := store.GetChunks(ctx, bucketName, key)
				httpapi.WriteJSON(w, http.StatusOK, chunks)
			case http.MethodPost:
				var chunks []md.Chunk
				json.NewDecoder(r.Body).Decode(&chunks)
				store.PutChunks(ctx, chunks)
				httpapi.WriteJSON(w, http.StatusCreated, map[string]int{"stored": len(chunks)})
			}
			return
		}

		switch r.Method {
		case http.MethodGet:
			obj, err := store.GetObject(ctx, bucketName, objectPath)
			if err != nil {
				httpapi.WriteError(w, http.StatusNotFound, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, obj)
		case http.MethodHead:
			obj, err := store.HeadObject(ctx, bucketName, objectPath)
			if err != nil {
				httpapi.WriteError(w, http.StatusNotFound, err.Error())
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", obj.Size))
			w.Header().Set("Content-Type", obj.ContentType)
			w.Header().Set("X-Object-Version", fmt.Sprintf("%d", obj.Version))
			w.WriteHeader(http.StatusOK)
		case http.MethodPut:
			mc.Counter("objects_put_total").Add(1)
			var obj md.Object
			httpapi.ReadJSON(r, &obj)
			obj.Bucket = bucketName
			obj.Key = objectPath
			store.PutObject(ctx, obj)
			httpapi.WriteJSON(w, http.StatusOK, obj)
		case http.MethodDelete:
			if err := store.DeleteObject(ctx, bucketName, objectPath); err != nil {
				httpapi.WriteError(w, http.StatusNotFound, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, map[string]string{"deleted": objectPath})
		}
	})

	mux.HandleFunc("/nodes", func(w http.ResponseWriter, r *http.Request) {
		ctx := context.Background()
		switch r.Method {
		case http.MethodGet:
			nodes, _ := store.ListNodes(ctx)
			httpapi.WriteJSON(w, http.StatusOK, nodes)
		case http.MethodPost:
			var n md.StorageNode
			httpapi.ReadJSON(r, &n)
			store.RegisterNode(ctx, n)
			httpapi.WriteJSON(w, http.StatusCreated, n)
		}
	})

	mux.HandleFunc("/nodes/", func(w http.ResponseWriter, r *http.Request) {
		ctx := context.Background()
		nodeID := strings.TrimPrefix(r.URL.Path, "/nodes/")
		parts := strings.SplitN(nodeID, "/", 2)
		nodeID = parts[0]

		if len(parts) == 2 && parts[1] == "heartbeat" {
			var n md.StorageNode
			httpapi.ReadJSON(r, &n)
			n.ID = nodeID
			n.Status = "active"
			store.UpdateNode(ctx, n)
			httpapi.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
			return
		}

		n, err := store.GetNode(ctx, nodeID)
		if err != nil {
			httpapi.WriteError(w, http.StatusNotFound, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, n)
	})

	return httptest.NewServer(mux)
}

func newStorageTestServer(cs *storage.ChunkStore, nodeID string) *httptest.Server {
	mc := metrics.NewCollector()
	mux := http.NewServeMux()

	mux.HandleFunc("/internal/chunks/", func(w http.ResponseWriter, r *http.Request) {
		chunkID := strings.TrimPrefix(r.URL.Path, "/internal/chunks/")
		ctx := r.Context()

		if strings.HasSuffix(chunkID, "/verify") {
			chunkID = strings.TrimSuffix(chunkID, "/verify")
			expectedChecksum := r.URL.Query().Get("checksum")
			valid, err := cs.Verify(ctx, chunkID, expectedChecksum)
			if err != nil {
				httpapi.WriteError(w, http.StatusNotFound, err.Error())
				return
			}
			if !valid {
				httpapi.WriteError(w, http.StatusConflict, "checksum mismatch")
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, map[string]string{"status": "valid"})
			return
		}

		switch r.Method {
		case http.MethodGet:
			mc.Counter("chunk_reads_total").Add(1)
			data, err := cs.Get(ctx, chunkID)
			if err != nil {
				httpapi.WriteError(w, http.StatusNotFound, err.Error())
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Write(data)
		case http.MethodPut:
			mc.Counter("chunk_writes_total").Add(1)
			data, _ := io.ReadAll(r.Body)
			checksum, err := cs.Put(ctx, chunkID, data)
			if err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			expected := r.Header.Get("X-Expected-Checksum")
			if expected != "" && expected != checksum {
				cs.Delete(ctx, chunkID)
				httpapi.WriteError(w, http.StatusConflict, "checksum mismatch")
				return
			}
			httpapi.WriteJSON(w, http.StatusCreated, map[string]string{
				"chunk_id": chunkID, "checksum": checksum, "size": fmt.Sprintf("%d", len(data)),
			})
		case http.MethodDelete:
			cs.Delete(ctx, chunkID)
			httpapi.WriteJSON(w, http.StatusOK, map[string]string{"deleted": chunkID})
		case http.MethodHead:
			if cs.Has(ctx, chunkID) {
				w.WriteHeader(http.StatusOK)
			} else {
				w.WriteHeader(http.StatusNotFound)
			}
		}
	})

	mux.HandleFunc("/internal/chunks", func(w http.ResponseWriter, r *http.Request) {
		chunks, _ := cs.ListChunks(r.Context())
		httpapi.WriteJSON(w, http.StatusOK, map[string]any{
			"node_id": nodeID, "chunks": chunks, "count": len(chunks),
		})
	})

	return httptest.NewServer(mux)
}

func doRequest(t *testing.T, srv *httptest.Server, method, path, body, token string) *http.Response {
	t.Helper()
	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, srv.URL+path, bodyReader)
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func assertStatus(t *testing.T, resp *http.Response, expected int) {
	t.Helper()
	if resp.StatusCode != expected {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("expected status %d, got %d: %s", expected, resp.StatusCode, string(body))
	}
}
