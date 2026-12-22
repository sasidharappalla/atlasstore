// Metadata Service: stores bucket info, object metadata, chunk locations, checksums, versions.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/atlasstore/atlasstore/internal/httpapi"
	md "github.com/atlasstore/atlasstore/internal/metadata"
	"github.com/atlasstore/atlasstore/internal/metrics"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	port := envOr("METADATA_PORT", "8081")
	dbURL := envOr("DATABASE_URL", "")

	var store md.Store
	if dbURL != "" {
		db, err := sql.Open("postgres", dbURL)
		if err != nil {
			logger.Error("failed to connect to database", "error", err)
			os.Exit(1)
		}
		defer db.Close()
		if err := db.Ping(); err != nil {
			logger.Error("database ping failed", "error", err)
			os.Exit(1)
		}
		store = md.NewPGStore(db)
		logger.Info("using PostgreSQL metadata store")
	} else {
		store = md.NewMemoryStore()
		logger.Info("using in-memory metadata store")
	}

	mc := metrics.NewCollector()
	startTime := time.Now()

	mux := http.NewServeMux()

	// Health and metrics
	mux.HandleFunc("/health", httpapi.HealthHandler("metadata", startTime))
	mux.HandleFunc("/metrics", mc.Handler())

	// Bucket endpoints
	mux.HandleFunc("/buckets", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()

		switch r.Method {
		case http.MethodGet:
			mc.Counter("buckets_list_total").Add(1)
			buckets, err := store.ListBuckets(ctx)
			if err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, buckets)

		case http.MethodPost:
			mc.Counter("buckets_create_total").Add(1)
			var bucket md.Bucket
			if err := httpapi.ReadJSON(r, &bucket); err != nil {
				httpapi.WriteError(w, http.StatusBadRequest, "invalid request body")
				return
			}
			if bucket.Name == "" {
				httpapi.WriteError(w, http.StatusBadRequest, "bucket name required")
				return
			}
			if err := store.CreateBucket(ctx, bucket); err != nil {
				if strings.Contains(err.Error(), "already exists") {
					httpapi.WriteError(w, http.StatusConflict, err.Error())
					return
				}
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusCreated, bucket)

		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	mux.HandleFunc("/buckets/", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()

		// Parse: /buckets/{name}
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/buckets/"), "/")
		bucketName := parts[0]

		if len(parts) >= 3 && parts[1] == "objects" {
			// /buckets/{name}/objects or /buckets/{name}/objects/{key...}
			handleObjectRoutes(w, r, ctx, store, mc, bucketName, parts[2:])
			return
		}

		if len(parts) == 2 && parts[1] == "objects" {
			// /buckets/{name}/objects - list objects
			handleObjectRoutes(w, r, ctx, store, mc, bucketName, nil)
			return
		}

		switch r.Method {
		case http.MethodGet:
			bucket, err := store.GetBucket(ctx, bucketName)
			if err != nil {
				httpapi.WriteError(w, http.StatusNotFound, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, bucket)

		case http.MethodDelete:
			if err := store.DeleteBucket(ctx, bucketName); err != nil {
				if strings.Contains(err.Error(), "not empty") {
					httpapi.WriteError(w, http.StatusConflict, err.Error())
					return
				}
				httpapi.WriteError(w, http.StatusNotFound, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, map[string]string{"deleted": bucketName})

		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	// Node management endpoints
	mux.HandleFunc("/nodes", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()

		switch r.Method {
		case http.MethodGet:
			nodes, err := store.ListNodes(ctx)
			if err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, nodes)

		case http.MethodPost:
			var node md.StorageNode
			if err := httpapi.ReadJSON(r, &node); err != nil {
				httpapi.WriteError(w, http.StatusBadRequest, "invalid request body")
				return
			}
			if err := store.RegisterNode(ctx, node); err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusCreated, node)

		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	mux.HandleFunc("/nodes/", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()

		nodeID := strings.TrimPrefix(r.URL.Path, "/nodes/")
		parts := strings.SplitN(nodeID, "/", 2)
		nodeID = parts[0]

		if len(parts) == 2 && parts[1] == "heartbeat" && r.Method == http.MethodPost {
			var node md.StorageNode
			if err := httpapi.ReadJSON(r, &node); err != nil {
				httpapi.WriteError(w, http.StatusBadRequest, "invalid body")
				return
			}
			node.ID = nodeID
			node.Status = "active"
			if err := store.UpdateNode(ctx, node); err != nil {
				// Try register if not found
				node.Status = "active"
				if err2 := store.RegisterNode(ctx, node); err2 != nil {
					httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
					return
				}
			}
			httpapi.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
			return
		}

		switch r.Method {
		case http.MethodGet:
			node, err := store.GetNode(ctx, nodeID)
			if err != nil {
				httpapi.WriteError(w, http.StatusNotFound, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, node)

		case http.MethodPut:
			var node md.StorageNode
			if err := httpapi.ReadJSON(r, &node); err != nil {
				httpapi.WriteError(w, http.StatusBadRequest, "invalid body")
				return
			}
			node.ID = nodeID
			if err := store.UpdateNode(ctx, node); err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, node)

		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	// Chunk metadata endpoints
	mux.HandleFunc("/chunks", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()

		switch r.Method {
		case http.MethodPost:
			var chunks []md.Chunk
			if err := httpapi.ReadJSON(r, &chunks); err != nil {
				httpapi.WriteError(w, http.StatusBadRequest, "invalid body")
				return
			}
			if err := store.PutChunks(ctx, chunks); err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusCreated, map[string]int{"stored": len(chunks)})
		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	mux.HandleFunc("/chunks/nodes", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()

		var update md.ChunkNodes
		if err := httpapi.ReadJSON(r, &update); err != nil {
			httpapi.WriteError(w, http.StatusBadRequest, "invalid body")
			return
		}
		if err := store.UpdateChunkNodes(ctx, update.ChunkID, update.NodeIDs); err != nil {
			httpapi.WriteError(w, http.StatusNotFound, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, update)
	})

	mux.HandleFunc("/chunks/under-replicated", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()

		desiredStr := r.URL.Query().Get("desired")
		desired := 3
		if desiredStr != "" {
			fmt.Sscanf(desiredStr, "%d", &desired)
		}

		chunks, err := store.GetUnderReplicatedChunks(ctx, desired)
		if err != nil {
			httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, chunks)
	})

	// Active nodes
	mux.HandleFunc("/nodes/active", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		nodes, err := store.GetActiveNodes(ctx)
		if err != nil {
			httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, nodes)
	})

	handler := httpapi.Chain(mux,
		httpapi.LoggingMiddleware(logger),
		httpapi.TimeoutMiddleware(30*time.Second),
	)

	srv := &http.Server{
		Addr:         ":" + port,
		Handler:      handler,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		logger.Info("metadata service starting", "port", port)
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down metadata service")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
}

func handleObjectRoutes(w http.ResponseWriter, r *http.Request, ctx context.Context, store md.Store, mc *metrics.Collector, bucket string, keyParts []string) {
	if keyParts == nil || len(keyParts) == 0 {
		// List objects
		if r.Method == http.MethodGet {
			mc.Counter("objects_list_total").Add(1)
			prefix := r.URL.Query().Get("prefix")
			objs, err := store.ListObjects(ctx, bucket, prefix, 1000)
			if err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, objs)
			return
		}
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	key := strings.Join(keyParts, "/")

	// Check for /chunks suffix
	if strings.HasSuffix(key, "/chunks") {
		objectKey := strings.TrimSuffix(key, "/chunks")
		switch r.Method {
		case http.MethodGet:
			chunks, err := store.GetChunks(ctx, bucket, objectKey)
			if err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusOK, chunks)
		case http.MethodPost:
			var chunks []md.Chunk
			if err := json.NewDecoder(r.Body).Decode(&chunks); err != nil {
				httpapi.WriteError(w, http.StatusBadRequest, "invalid body")
				return
			}
			if err := store.PutChunks(ctx, chunks); err != nil {
				httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
			httpapi.WriteJSON(w, http.StatusCreated, map[string]int{"stored": len(chunks)})
		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
		return
	}

	switch r.Method {
	case http.MethodGet:
		mc.Counter("objects_get_total").Add(1)
		obj, err := store.GetObject(ctx, bucket, key)
		if err != nil {
			httpapi.WriteError(w, http.StatusNotFound, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, obj)

	case http.MethodHead:
		mc.Counter("objects_head_total").Add(1)
		obj, err := store.HeadObject(ctx, bucket, key)
		if err != nil {
			httpapi.WriteError(w, http.StatusNotFound, err.Error())
			return
		}
		w.Header().Set("Content-Length", fmt.Sprintf("%d", obj.Size))
		w.Header().Set("Content-Type", obj.ContentType)
		w.Header().Set("X-Object-Version", fmt.Sprintf("%d", obj.Version))
		w.Header().Set("X-Object-Checksum", obj.Checksum)
		w.WriteHeader(http.StatusOK)

	case http.MethodPut:
		mc.Counter("objects_put_total").Add(1)
		var obj md.Object
		if err := httpapi.ReadJSON(r, &obj); err != nil {
			httpapi.WriteError(w, http.StatusBadRequest, "invalid body")
			return
		}
		obj.Bucket = bucket
		obj.Key = key
		if err := store.PutObject(ctx, obj); err != nil {
			httpapi.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, obj)

	case http.MethodDelete:
		mc.Counter("objects_delete_total").Add(1)
		if err := store.DeleteObject(ctx, bucket, key); err != nil {
			httpapi.WriteError(w, http.StatusNotFound, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, map[string]string{"deleted": key})

	default:
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
