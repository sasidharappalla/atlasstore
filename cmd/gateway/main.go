// API Gateway: handles auth, rate limiting, signed URLs, and routes to internal services.
// This is the client-facing entry point for AtlasStore.
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/atlasstore/atlasstore/internal/auth"
	"github.com/atlasstore/atlasstore/internal/httpapi"
	md "github.com/atlasstore/atlasstore/internal/metadata"
	"github.com/atlasstore/atlasstore/internal/metrics"
)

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
	objects := &objectAPI{
		meta:     md.NewClient(metadataAddr),
		nodes:    &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}},
		metrics:  mc,
		auditLog: auditLog,
		logger:   logger,
	}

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
			objects.upload(w, r, bucketName, objectKey)
		case http.MethodGet:
			objects.download(w, r, bucketName, objectKey)
		case http.MethodHead:
			handleHead(w, r, httpClient, metadataAddr, bucketName, objectKey)
		case http.MethodDelete:
			objects.delete(w, r, bucketName, objectKey)
		default:
			httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	handler := httpapi.Chain(mux,
		httpapi.LoggingMiddleware(logger),
		httpapi.TimeoutMiddleware(5*time.Minute),
		auth.RateLimitMiddleware(rateLimiter),
		auth.Middleware(tokenStore, signedURL),
	)

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       5 * time.Minute, // the whole upload, not just the headers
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

func handleSignedURL(w http.ResponseWriter, r *http.Request, signedURL *auth.SignedURL,
	bucket, key, port string, auditLog *auth.AuditLog) {

	if r.Method != http.MethodPost {
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "POST required")
		return
	}

	var req struct {
		Method string `json:"method"`
		Expiry int    `json:"expiry_seconds"`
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
		"url":        url,
		"method":     req.Method,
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
