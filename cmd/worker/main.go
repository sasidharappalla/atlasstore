// Replication Worker: runs background jobs for replica creation, repair, cleanup, and checksum validation.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/atlasstore/atlasstore/internal/httpapi"
	"github.com/atlasstore/atlasstore/internal/jobs"
	md "github.com/atlasstore/atlasstore/internal/metadata"
	"github.com/atlasstore/atlasstore/internal/metrics"
	"github.com/atlasstore/atlasstore/internal/replication"

	"net/http"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	port := envOr("WORKER_PORT", "8083")
	workerCount := 8
	metadataAddr := envOr("METADATA_ADDR", "http://localhost:8081")
	store := md.NewClient(metadataAddr)

	mc := metrics.NewCollector()
	startTime := time.Now()

	// Create job queue with worker pool
	queue := jobs.NewQueue(workerCount, logger)

	scrubInterval, err := time.ParseDuration(envOr("SCRUB_INTERVAL", "1h"))
	if err != nil {
		logger.Error("invalid SCRUB_INTERVAL", "error", err)
		os.Exit(1)
	}

	// Create replication manager
	repConfig := replication.Config{
		ReplicaCount:     3,
		RepairInterval:   30 * time.Second,
		HeartbeatTimeout: 15 * time.Second,
		VerifyInterval:   scrubInterval, // reads every live copy, so keep it infrequent
	}
	repManager := replication.NewManager(repConfig, store, queue, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start systems
	queue.Start(ctx)
	repManager.Start(ctx)

	mux := http.NewServeMux()

	// Health and metrics
	mux.HandleFunc("/health", httpapi.HealthHandler("worker", startTime))
	mux.HandleFunc("/metrics", mc.Handler())

	// Job submission endpoint
	mux.HandleFunc("/jobs", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			var job jobs.Job
			if err := httpapi.ReadJSON(r, &job); err != nil {
				httpapi.WriteError(w, http.StatusBadRequest, "invalid body")
				return
			}
			if err := queue.Submit(&job); err != nil {
				httpapi.WriteError(w, http.StatusConflict, err.Error())
				return
			}
			mc.Counter("jobs_submitted").Add(1)
			httpapi.WriteJSON(w, http.StatusAccepted, map[string]string{
				"job_id": job.ID,
				"status": string(job.Status),
			})

		case http.MethodGet:
			status := jobs.JobStatus(r.URL.Query().Get("status"))
			jobList := queue.ListJobs(status)
			httpapi.WriteJSON(w, http.StatusOK, jobList)

		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	// Job details
	mux.HandleFunc("/jobs/", func(w http.ResponseWriter, r *http.Request) {
		jobID := r.URL.Path[len("/jobs/"):]
		job, err := queue.GetJob(jobID)
		if err != nil {
			httpapi.WriteError(w, http.StatusNotFound, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, job)
	})

	// Queue stats
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		stats := queue.Stats()
		stats["pending_queue"] = queue.PendingCount()
		httpapi.WriteJSON(w, http.StatusOK, stats)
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
	}

	go func() {
		logger.Info("worker starting", "port", port, "workers", workerCount)
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down worker")
	repManager.Stop()
	queue.Stop()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	srv.Shutdown(shutCtx)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
