// Storage Node: stores object chunks on disk and exposes internal APIs for put/get/delete/replicate.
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
	"strings"
	"syscall"
	"time"

	"github.com/atlasstore/atlasstore/internal/httpapi"
	"github.com/atlasstore/atlasstore/internal/metrics"
	"github.com/atlasstore/atlasstore/internal/storage"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	port := envOr("STORAGE_PORT", "8082")
	nodeID := envOr("NODE_ID", "node-1")
	dataDir := envOr("DATA_DIR", "/tmp/atlasstore/"+nodeID)
	metadataAddr := envOr("METADATA_ADDR", "http://localhost:8081")
	advertiseAddr := envOr("ADVERTISE_ADDR", "localhost:"+port) // where other services reach this node

	cs, err := storage.NewChunkStore(dataDir)
	if err != nil {
		logger.Error("failed to create chunk store", "error", err)
		os.Exit(1)
	}

	mc := metrics.NewCollector()
	startTime := time.Now()

	mux := http.NewServeMux()

	// Health and metrics
	mux.HandleFunc("/health", httpapi.HealthHandler("storage-node-"+nodeID, startTime))
	mux.HandleFunc("/metrics", mc.Handler())

	// Internal chunk API - used by gateway and replication worker
	mux.HandleFunc("/internal/chunks/", func(w http.ResponseWriter, r *http.Request) {
		chunkID := strings.TrimPrefix(r.URL.Path, "/internal/chunks/")

		// Handle /verify suffix
		if strings.HasSuffix(chunkID, "/verify") {
			chunkID = strings.TrimSuffix(chunkID, "/verify")
			handleVerify(w, r, cs, mc, chunkID)
			return
		}

		if chunkID == "" {
			httpapi.WriteError(w, http.StatusBadRequest, "chunk ID required")
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
		defer cancel()

		switch r.Method {
		case http.MethodGet:
			// Get chunk data
			mc.Counter("chunk_reads_total").Add(1)
			start := time.Now()
			data, err := cs.Get(ctx, chunkID)
			if err != nil {
				mc.Counter("chunk_read_errors").Add(1)
				httpapi.WriteError(w, http.StatusNotFound, err.Error())
				return
			}
			mc.Histogram("chunk_read_duration_ms").Observe(float64(time.Since(start).Milliseconds()))
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			h := sha256.Sum256(data)
			w.Header().Set("X-Chunk-Checksum", hex.EncodeToString(h[:]))
			w.Write(data)

		case http.MethodPut:
			// Store chunk data
			mc.Counter("chunk_writes_total").Add(1)
			start := time.Now()

			data, err := io.ReadAll(io.LimitReader(r.Body, 64*1024*1024)) // 64MB max chunk
			if err != nil {
				mc.Counter("chunk_write_errors").Add(1)
				httpapi.WriteError(w, http.StatusBadRequest, "failed to read body")
				return
			}

			checksum, err := cs.Put(ctx, chunkID, data)
			if err != nil {
				mc.Counter("chunk_write_errors").Add(1)
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}

			// Verify checksum if provided
			expectedChecksum := r.Header.Get("X-Expected-Checksum")
			if expectedChecksum != "" && expectedChecksum != checksum {
				cs.Delete(ctx, chunkID)
				httpapi.WriteError(w, http.StatusConflict, "checksum mismatch")
				return
			}

			mc.Histogram("chunk_write_duration_ms").Observe(float64(time.Since(start).Milliseconds()))
			httpapi.WriteJSON(w, http.StatusCreated, map[string]string{
				"chunk_id": chunkID,
				"checksum": checksum,
				"size":     fmt.Sprintf("%d", len(data)),
			})

		case http.MethodDelete:
			mc.Counter("chunk_deletes_total").Add(1)
			if err := cs.Delete(ctx, chunkID); err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, map[string]string{"deleted": chunkID})

		case http.MethodHead:
			if cs.Has(ctx, chunkID) {
				w.WriteHeader(http.StatusOK)
			} else {
				w.WriteHeader(http.StatusNotFound)
			}

		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	// List all chunks on this node
	mux.HandleFunc("/internal/chunks", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		chunks, err := cs.ListChunks(ctx)
		if err != nil {
			httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, map[string]any{
			"node_id": nodeID,
			"chunks":  chunks,
			"count":   len(chunks),
		})
	})

	// Stats endpoint
	mux.HandleFunc("/internal/stats", func(w http.ResponseWriter, r *http.Request) {
		stats := cs.Stats()
		stats["node_id_hash"] = 0 // placeholder
		httpapi.WriteJSON(w, http.StatusOK, map[string]any{
			"node_id": nodeID,
			"storage": stats,
		})
	})

	handler := httpapi.Chain(mux,
		httpapi.LoggingMiddleware(logger),
		httpapi.TimeoutMiddleware(3*time.Minute),
	)

	srv := &http.Server{
		Addr:           ":" + port,
		Handler:        handler,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   3 * time.Minute,
		IdleTimeout:    120 * time.Second,
		MaxHeaderBytes: 1 << 20,
	}

	// Start heartbeat to metadata service
	go heartbeatLoop(logger, metadataAddr, nodeID, advertiseAddr, cs)

	go func() {
		logger.Info("storage node starting", "port", port, "node_id", nodeID, "data_dir", dataDir)
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down storage node")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
}

func handleVerify(w http.ResponseWriter, r *http.Request, cs *storage.ChunkStore, mc *metrics.Collector, chunkID string) {
	expectedChecksum := r.URL.Query().Get("checksum")
	if expectedChecksum == "" {
		httpapi.WriteError(w, http.StatusBadRequest, "checksum query parameter required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	mc.Counter("chunk_verifications_total").Add(1)
	valid, err := cs.Verify(ctx, chunkID, expectedChecksum)
	if err != nil {
		mc.Counter("chunk_verification_errors").Add(1)
		httpapi.WriteError(w, http.StatusNotFound, err.Error())
		return
	}

	if !valid {
		mc.Counter("chunk_verification_failures").Add(1)
		httpapi.WriteError(w, http.StatusConflict, "checksum mismatch")
		return
	}

	httpapi.WriteJSON(w, http.StatusOK, map[string]string{
		"chunk_id": chunkID,
		"status":   "valid",
	})
}

func heartbeatLoop(logger *slog.Logger, metadataAddr, nodeID, advertiseAddr string, cs *storage.ChunkStore) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	client := &http.Client{Timeout: 5 * time.Second}

	for ; ; <-ticker.C {
		stats := cs.Stats()
		payload := map[string]any{
			"id":          nodeID,
			"address":     advertiseAddr,
			"used_bytes":  stats["used_bytes"],
			"chunk_count": stats["chunk_count"],
		}
		data, _ := json.Marshal(payload)

		url := fmt.Sprintf("%s/nodes/%s/heartbeat", metadataAddr, nodeID)
		resp, err := client.Post(url, "application/json", bytes.NewReader(data))
		if err != nil {
			logger.Debug("heartbeat failed", "error", err)
			continue
		}
		resp.Body.Close()
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
