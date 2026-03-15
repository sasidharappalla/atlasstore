// API Gateway: handles auth, rate limiting, signed URLs, and routes to internal services.
// This is the client-facing entry point for AtlasStore.
package main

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
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/atlasstore/atlasstore/internal/auth"
	"github.com/atlasstore/atlasstore/internal/httpapi"
	md "github.com/atlasstore/atlasstore/internal/metadata"
	"github.com/atlasstore/atlasstore/internal/metrics"
)

const defaultChunkSize = 4 * 1024 * 1024 // 4MB chunks

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	port := envOr("GATEWAY_PORT", "8080")
	metadataAddr := envOr("METADATA_ADDR", "http://localhost:8081")
	signingSecret := envOr("SIGNING_SECRET", "atlas-dev-secret-change-in-production")

	tokenStore := auth.NewTokenStore()
	signedURL := auth.NewSignedURL(signingSecret)
	rateLimiter := auth.NewRateLimiter(100, 200) // 100 req/s, burst 200
	auditLog := auth.NewAuditLog()
	mc := metrics.NewCollector()
	startTime := time.Now()

	httpClient := &http.Client{Timeout: 30 * time.Second}
	streamClient := &http.Client{Timeout: 5 * time.Minute}

	mux := http.NewServeMux()

	// Health and metrics
	mux.HandleFunc("/health", httpapi.HealthHandler("gateway", startTime))
	mux.HandleFunc("/metrics", mc.Handler())
	mux.HandleFunc("/metrics/prometheus", mc.PrometheusHandler())

	// Audit log endpoint
	mux.HandleFunc("/admin/audit", func(w http.ResponseWriter, r *http.Request) {
		token := auth.GetToken(r.Context())
		if token == nil || !token.HasScope("admin") {
			httpapi.WriteError(w, http.StatusForbidden, "admin access required")
			return
		}
		entries := auditLog.Recent(100)
		httpapi.WriteJSON(w, http.StatusOK, entries)
	})

	// Bucket APIs
	mux.HandleFunc("/v1/buckets", func(w http.ResponseWriter, r *http.Request) {
		mc.Counter("api_requests_total").Add(1)
		start := time.Now()
		defer func() {
			mc.Histogram("api_latency_ms").Observe(float64(time.Since(start).Milliseconds()))
		}()

		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()

		switch r.Method {
		case http.MethodGet:
			resp, err := forwardRequest(ctx, httpClient, metadataAddr+"/buckets", r)
			if err != nil {
				httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
				return
			}
			forwardResponse(w, resp)

		case http.MethodPost:
			token := auth.GetToken(r.Context())
			if token != nil && !token.HasScope("write") {
				httpapi.WriteError(w, http.StatusForbidden, "write access required")
				return
			}
			resp, err := forwardRequest(ctx, httpClient, metadataAddr+"/buckets", r)
			if err != nil {
				httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
				return
			}
			if token != nil {
				auditLog.Record(auth.AuditEntry{
					Action: "create_bucket", User: token.Owner,
					Resource: r.URL.Path, IP: r.RemoteAddr,
				})
			}
			forwardResponse(w, resp)

		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	mux.HandleFunc("/v1/buckets/", func(w http.ResponseWriter, r *http.Request) {
		mc.Counter("api_requests_total").Add(1)
		start := time.Now()
		defer func() {
			mc.Histogram("api_latency_ms").Observe(float64(time.Since(start).Milliseconds()))
		}()

		// Parse: /v1/buckets/{bucket}/objects/{key...}
		path := strings.TrimPrefix(r.URL.Path, "/v1/buckets/")
		parts := strings.SplitN(path, "/objects/", 2)
		bucketName := parts[0]

		// Handle bucket-level operations
		if len(parts) == 1 && !strings.Contains(parts[0], "/objects") {
			// Bucket operations (get/delete bucket, list objects)
			if strings.HasSuffix(path, "/objects") {
				// List objects
				ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
				defer cancel()
				resp, err := forwardRequest(ctx, httpClient, metadataAddr+"/buckets/"+bucketName+"/objects?"+r.URL.RawQuery, r)
				if err != nil {
					httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
					return
				}
				forwardResponse(w, resp)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
			defer cancel()
			resp, err := forwardRequest(ctx, httpClient, metadataAddr+"/buckets/"+bucketName, r)
			if err != nil {
				httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
				return
			}
			forwardResponse(w, resp)
			return
		}

		if len(parts) < 2 {
			httpapi.WriteError(w, http.StatusBadRequest, "invalid path")
			return
		}

		objectKey := parts[1]

		// Handle signed URL requests
		if strings.HasSuffix(objectKey, "/sign") {
			objectKey = strings.TrimSuffix(objectKey, "/sign")
			handleSignedURL(w, r, signedURL, bucketName, objectKey, port, auditLog)
			return
		}

		switch r.Method {
		case http.MethodPut:
			handleUpload(w, r, httpClient, streamClient, metadataAddr, mc, auditLog, bucketName, objectKey, logger)
		case http.MethodGet:
			handleDownload(w, r, httpClient, streamClient, metadataAddr, signedURL, mc, bucketName, objectKey, logger)
		case http.MethodHead:
			handleHead(w, r, httpClient, metadataAddr, bucketName, objectKey)
		case http.MethodDelete:
			handleDelete(w, r, httpClient, metadataAddr, mc, auditLog, bucketName, objectKey)
		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	handler := httpapi.Chain(mux,
		httpapi.LoggingMiddleware(logger),
		httpapi.TimeoutMiddleware(5*time.Minute),
		auth.RateLimitMiddleware(rateLimiter),
		auth.Middleware(tokenStore),
	)

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           handler,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      5 * time.Minute,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	go func() {
		logger.Info("gateway starting", "port", port)
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down gateway")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
}

func handleUpload(w http.ResponseWriter, r *http.Request, httpClient, streamClient *http.Client,
	metadataAddr string, mc *metrics.Collector, auditLog *auth.AuditLog,
	bucket, key string, logger *slog.Logger) {

	mc.Counter("uploads_total").Add(1)
	start := time.Now()

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()

	// Read the full object body
	data, err := io.ReadAll(io.LimitReader(r.Body, 5*1024*1024*1024)) // 5GB max
	if err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, "failed to read body")
		return
	}

	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	// Compute overall checksum
	hash := sha256.Sum256(data)
	checksum := hex.EncodeToString(hash[:])

	// Get placement from metadata service (active nodes)
	nodesResp, err := httpClient.Get(metadataAddr + "/nodes/active")
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
		return
	}
	defer nodesResp.Body.Close()

	var nodesResult struct {
		Data []md.StorageNode `json:"data"`
	}
	json.NewDecoder(nodesResp.Body).Decode(&nodesResult)

	nodes := nodesResult.Data
	if len(nodes) == 0 {
		httpapi.WriteError(w, http.StatusServiceUnavailable, "no storage nodes available")
		return
	}

	// Split into chunks
	chunkSize := defaultChunkSize
	var chunks []md.Chunk
	var chunkMetas []chunkUploadResult

	for offset := 0; offset < len(data); offset += chunkSize {
		end := offset + chunkSize
		if end > len(data) {
			end = len(data)
		}
		chunkData := data[offset:end]
		chunkHash := sha256.Sum256(chunkData)
		chunkChecksum := hex.EncodeToString(chunkHash[:])
		chunkID := fmt.Sprintf("%s-%s-%d", bucket, key, offset/chunkSize)

		// Select nodes for this chunk (round-robin across available nodes)
		replicaCount := 3
		if replicaCount > len(nodes) {
			replicaCount = len(nodes)
		}
		var selectedNodes []md.StorageNode
		for i := 0; i < replicaCount; i++ {
			idx := (offset/chunkSize + i) % len(nodes)
			selectedNodes = append(selectedNodes, nodes[idx])
		}

		// Upload chunk to all selected nodes concurrently
		result := uploadChunkToNodes(ctx, streamClient, chunkID, chunkData, chunkChecksum, selectedNodes, logger)
		chunkMetas = append(chunkMetas, result)

		var nodeIDs []string
		for _, nid := range result.successNodes {
			nodeIDs = append(nodeIDs, nid)
		}

		chunks = append(chunks, md.Chunk{
			ID:        chunkID,
			ObjectKey: key,
			Bucket:    bucket,
			Index:     offset / chunkSize,
			Size:      int64(len(chunkData)),
			Checksum:  chunkChecksum,
			NodeIDs:   nodeIDs,
		})
	}

	// Store object metadata
	objMeta := md.Object{
		Bucket:      bucket,
		Key:         key,
		Size:        int64(len(data)),
		ContentType: contentType,
		Checksum:    checksum,
	}

	objData, _ := json.Marshal(objMeta)
	metaReq, _ := http.NewRequestWithContext(ctx, "PUT",
		fmt.Sprintf("%s/buckets/%s/objects/%s", metadataAddr, bucket, key),
		bytes.NewReader(objData))
	metaReq.Header.Set("Content-Type", "application/json")

	metaResp, err := httpClient.Do(metaReq)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "failed to store object metadata")
		return
	}
	metaResp.Body.Close()

	// Store chunk metadata
	chunkData2, _ := json.Marshal(chunks)
	chunkReq, _ := http.NewRequestWithContext(ctx, "POST",
		fmt.Sprintf("%s/buckets/%s/objects/%s/chunks", metadataAddr, bucket, key),
		bytes.NewReader(chunkData2))
	chunkReq.Header.Set("Content-Type", "application/json")
	chunkResp, err := httpClient.Do(chunkReq)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "failed to store chunk metadata")
		return
	}
	chunkResp.Body.Close()

	mc.Histogram("upload_duration_ms").Observe(float64(time.Since(start).Milliseconds()))
	mc.Counter("bytes_uploaded").Add(int64(len(data)))

	token := auth.GetToken(r.Context())
	if token != nil {
		auditLog.Record(auth.AuditEntry{
			Action: "upload", User: token.Owner,
			Resource: fmt.Sprintf("%s/%s", bucket, key), IP: r.RemoteAddr,
			Details: fmt.Sprintf("size=%d chunks=%d", len(data), len(chunks)),
		})
	}

	httpapi.WriteJSON(w, http.StatusOK, map[string]any{
		"bucket":   bucket,
		"key":      key,
		"size":     len(data),
		"checksum": checksum,
		"chunks":   len(chunks),
		"version":  1,
	})
}

type chunkUploadResult struct {
	chunkID      string
	successNodes []string
	failedNodes  []string
}

func uploadChunkToNodes(ctx context.Context, client *http.Client, chunkID string,
	data []byte, checksum string, nodes []md.StorageNode, logger *slog.Logger) chunkUploadResult {

	result := chunkUploadResult{chunkID: chunkID}
	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, node := range nodes {
		wg.Add(1)
		go func(n md.StorageNode) {
			defer wg.Done()

			url := fmt.Sprintf("http://%s/internal/chunks/%s", n.Address, chunkID)
			req, err := http.NewRequestWithContext(ctx, "PUT", url, bytes.NewReader(data))
			if err != nil {
				mu.Lock()
				result.failedNodes = append(result.failedNodes, n.ID)
				mu.Unlock()
				return
			}
			req.Header.Set("X-Expected-Checksum", checksum)
			req.Header.Set("Content-Type", "application/octet-stream")

			resp, err := client.Do(req)
			if err != nil {
				logger.Error("chunk upload failed", "node", n.ID, "chunk", chunkID, "error", err)
				mu.Lock()
				result.failedNodes = append(result.failedNodes, n.ID)
				mu.Unlock()
				return
			}
			resp.Body.Close()

			if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusOK {
				mu.Lock()
				result.successNodes = append(result.successNodes, n.ID)
				mu.Unlock()
			} else {
				mu.Lock()
				result.failedNodes = append(result.failedNodes, n.ID)
				mu.Unlock()
			}
		}(node)
	}

	wg.Wait()
	return result
}

func handleDownload(w http.ResponseWriter, r *http.Request, httpClient, streamClient *http.Client,
	metadataAddr string, signedURL *auth.SignedURL, mc *metrics.Collector,
	bucket, key string, logger *slog.Logger) {

	mc.Counter("downloads_total").Add(1)
	start := time.Now()

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()

	// Validate signed URL if present
	sig := r.URL.Query().Get("signature")
	if sig != "" {
		expiresStr := r.URL.Query().Get("expires")
		expires, _ := strconv.ParseInt(expiresStr, 10, 64)
		if !signedURL.Validate("GET", bucket, key, sig, expires) {
			httpapi.WriteError(w, http.StatusForbidden, "invalid or expired signed URL")
			return
		}
	}

	// Get object metadata
	metaResp, err := httpClient.Get(fmt.Sprintf("%s/buckets/%s/objects/%s", metadataAddr, bucket, key))
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
		return
	}
	defer metaResp.Body.Close()

	if metaResp.StatusCode != http.StatusOK {
		httpapi.WriteError(w, metaResp.StatusCode, "object not found")
		return
	}

	var objResult struct {
		Data md.Object `json:"data"`
	}
	json.NewDecoder(metaResp.Body).Decode(&objResult)
	obj := objResult.Data

	// Get chunks
	chunksResp, err := httpClient.Get(fmt.Sprintf("%s/buckets/%s/objects/%s/chunks", metadataAddr, bucket, key))
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "failed to get chunk info")
		return
	}
	defer chunksResp.Body.Close()

	var chunksResult struct {
		Data []md.Chunk `json:"data"`
	}
	json.NewDecoder(chunksResp.Body).Decode(&chunksResult)
	chunks := chunksResult.Data

	if len(chunks) == 0 {
		httpapi.WriteError(w, http.StatusNotFound, "no chunks found for object")
		return
	}

	// Download chunks concurrently and reassemble
	chunkDataMap := make(map[int][]byte)
	var mu sync.Mutex
	var wg sync.WaitGroup
	var downloadErr error

	for _, chunk := range chunks {
		wg.Add(1)
		go func(c md.Chunk) {
			defer wg.Done()

			for _, nodeID := range c.NodeIDs {
				// Get node address
				nodeResp, err := httpClient.Get(fmt.Sprintf("%s/nodes/%s", metadataAddr, nodeID))
				if err != nil {
					continue
				}
				var nodeResult struct {
					Data md.StorageNode `json:"data"`
				}
				json.NewDecoder(nodeResp.Body).Decode(&nodeResult)
				nodeResp.Body.Close()
				node := nodeResult.Data

				// Download chunk
				url := fmt.Sprintf("http://%s/internal/chunks/%s", node.Address, c.ID)
				req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
				if err != nil {
					continue
				}
				resp, err := streamClient.Do(req)
				if err != nil {
					logger.Warn("chunk download failed, trying next node",
						"chunk", c.ID, "node", nodeID, "error", err)
					continue
				}
				data, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil {
					continue
				}

				// Verify checksum
				h := sha256.Sum256(data)
				if hex.EncodeToString(h[:]) != c.Checksum {
					logger.Warn("chunk checksum mismatch", "chunk", c.ID, "node", nodeID)
					continue
				}

				mu.Lock()
				chunkDataMap[c.Index] = data
				mu.Unlock()
				return
			}
			mu.Lock()
			downloadErr = fmt.Errorf("failed to download chunk %s from any node", c.ID)
			mu.Unlock()
		}(chunk)
	}

	wg.Wait()

	if downloadErr != nil {
		httpapi.WriteError(w, http.StatusInternalServerError, downloadErr.Error())
		return
	}

	// Reassemble
	w.Header().Set("Content-Type", obj.ContentType)
	w.Header().Set("Content-Length", fmt.Sprintf("%d", obj.Size))
	w.Header().Set("X-Object-Checksum", obj.Checksum)
	w.Header().Set("X-Object-Version", fmt.Sprintf("%d", obj.Version))

	for i := 0; i < len(chunks); i++ {
		data, ok := chunkDataMap[i]
		if !ok {
			httpapi.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("missing chunk %d", i))
			return
		}
		w.Write(data)
	}

	mc.Histogram("download_duration_ms").Observe(float64(time.Since(start).Milliseconds()))
	mc.Counter("bytes_downloaded").Add(obj.Size)
}

func handleHead(w http.ResponseWriter, r *http.Request, httpClient *http.Client, metadataAddr, bucket, key string) {
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, "HEAD",
		fmt.Sprintf("%s/buckets/%s/objects/%s", metadataAddr, bucket, key), nil)
	resp, err := httpClient.Do(req)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
		return
	}
	defer resp.Body.Close()

	for k, v := range resp.Header {
		for _, val := range v {
			w.Header().Set(k, val)
		}
	}
	w.WriteHeader(resp.StatusCode)
}

func handleDelete(w http.ResponseWriter, r *http.Request, httpClient *http.Client,
	metadataAddr string, mc *metrics.Collector, auditLog *auth.AuditLog, bucket, key string) {

	mc.Counter("deletes_total").Add(1)
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	// TODO: also delete chunks from storage nodes
	req, _ := http.NewRequestWithContext(ctx, "DELETE",
		fmt.Sprintf("%s/buckets/%s/objects/%s", metadataAddr, bucket, key), nil)
	resp, err := httpClient.Do(req)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
		return
	}
	defer resp.Body.Close()

	token := auth.GetToken(r.Context())
	if token != nil {
		auditLog.Record(auth.AuditEntry{
			Action: "delete", User: token.Owner,
			Resource: fmt.Sprintf("%s/%s", bucket, key), IP: r.RemoteAddr,
		})
	}

	forwardResponse(w, resp)
}

func handleSignedURL(w http.ResponseWriter, r *http.Request, signedURL *auth.SignedURL,
	bucket, key, port string, auditLog *auth.AuditLog) {

	if r.Method != http.MethodPost {
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "POST required")
		return
	}

	var req struct {
		Method  string `json:"method"`
		Expiry  int    `json:"expiry_seconds"`
	}
	if err := httpapi.ReadJSON(r, &req); err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, "invalid body")
		return
	}

	if req.Method == "" {
		req.Method = "GET"
	}
	if req.Expiry == 0 {
		req.Expiry = 3600 // 1 hour default
	}

	queryParams := signedURL.Generate(req.Method, bucket, key, time.Duration(req.Expiry)*time.Second)
	url := fmt.Sprintf("http://localhost:%s/v1/buckets/%s/objects/%s?%s", port, bucket, key, queryParams)

	token := auth.GetToken(r.Context())
	if token != nil {
		auditLog.Record(auth.AuditEntry{
			Action: "generate_signed_url", User: token.Owner,
			Resource: fmt.Sprintf("%s/%s", bucket, key), IP: r.RemoteAddr,
			Details: fmt.Sprintf("method=%s expiry=%ds", req.Method, req.Expiry),
		})
	}

	httpapi.WriteJSON(w, http.StatusOK, map[string]string{
		"url":    url,
		"method": req.Method,
		"expires_in": fmt.Sprintf("%ds", req.Expiry),
	})
}

func forwardRequest(ctx context.Context, client *http.Client, url string, r *http.Request) (*http.Response, error) {
	var body io.Reader
	if r.Body != nil && r.Method != http.MethodGet && r.Method != http.MethodHead {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, r.Method, url, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	return client.Do(req)
}

func forwardResponse(w http.ResponseWriter, resp *http.Response) {
	defer resp.Body.Close()
	for k, v := range resp.Header {
		for _, val := range v {
			w.Header().Set(k, val)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
