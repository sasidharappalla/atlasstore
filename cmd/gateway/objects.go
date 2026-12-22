package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/atlasstore/atlasstore/internal/auth"
	"github.com/atlasstore/atlasstore/internal/httpapi"
	md "github.com/atlasstore/atlasstore/internal/metadata"
	"github.com/atlasstore/atlasstore/internal/metrics"
)

const (
	chunkSize      = 4 * 1024 * 1024 // 4MB chunks
	replicaCount   = 3
	writeQuorum    = 2 // copies that must be on disk before a write is acknowledged
	downloadWindow = 4 // chunks fetched ahead of the client
	nodeTimeout    = 30 * time.Second
)

// objectAPI serves object uploads, downloads and deletes. It holds at most a few
// chunks in memory per request, whatever the object's size.
type objectAPI struct {
	meta     *md.Client
	nodes    *http.Client
	metrics  *metrics.Collector
	auditLog *auth.AuditLog
	logger   *slog.Logger
}

// upload streams the body into chunks, stores each on up to replicaCount nodes,
// and then commits them as one new version. The object changes only at the commit,
// so a failed upload leaves the previous version untouched.
func (a *objectAPI) upload(w http.ResponseWriter, r *http.Request, bucket, key string) {
	a.metrics.Counter("uploads_total").Add(1)
	start := time.Now()
	ctx := r.Context()

	nodes, err := a.meta.GetActiveNodes(ctx)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
		return
	}
	if len(nodes) < writeQuorum {
		httpapi.WriteError(w, http.StatusServiceUnavailable, "not enough storage nodes available")
		return
	}

	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	manifest := md.Manifest{Object: md.Object{Bucket: bucket, Key: key, ContentType: contentType}}
	discard := true
	defer func() {
		if discard {
			a.deleteChunks(manifest.Chunks)
		}
	}()

	hash := sha256.New()
	first := mrand.IntN(len(nodes)) // spread small objects across the cluster
	for {
		data, readErr := readChunk(r.Body)
		if readErr != nil && readErr != io.EOF {
			httpapi.WriteError(w, http.StatusBadRequest, "upload ended before the full body arrived")
			return
		}
		if len(data) > 0 {
			index := len(manifest.Chunks)
			targets := make([]md.StorageNode, 0, replicaCount)
			for i := range min(replicaCount, len(nodes)) {
				targets = append(targets, nodes[(first+index+i)%len(nodes)])
			}
			chunk := a.storeChunk(ctx, data, targets)
			chunk.Bucket, chunk.ObjectKey, chunk.Index = bucket, key, index
			manifest.Chunks = append(manifest.Chunks, chunk)
			if len(chunk.NodeIDs) < writeQuorum {
				a.metrics.Counter("upload_quorum_failures").Add(1)
				httpapi.WriteError(w, http.StatusServiceUnavailable,
					fmt.Sprintf("stored %d of %d required copies", len(chunk.NodeIDs), writeQuorum))
				return
			}
			hash.Write(data)
			manifest.Object.Size += int64(len(data))
		}
		if readErr == io.EOF {
			break
		}
	}
	manifest.Object.Checksum = hex.EncodeToString(hash.Sum(nil))

	result, err := a.meta.CommitObject(ctx, manifest)
	if errors.Is(err, md.ErrNotFound) {
		httpapi.WriteError(w, http.StatusNotFound, "bucket not found")
		return
	}
	// After any other error the commit may still have been applied, so the chunks
	// must be kept: losing track of a few is better than deleting live data.
	discard = false
	if err != nil {
		a.logger.Error("commit failed", "bucket", bucket, "key", key, "error", err)
		httpapi.WriteError(w, http.StatusBadGateway, "failed to store object metadata")
		return
	}
	a.deleteChunks(result.Replaced)

	size := manifest.Object.Size
	a.metrics.Histogram("upload_duration_ms").Observe(float64(time.Since(start).Milliseconds()))
	a.metrics.Counter("bytes_uploaded").Add(size)
	a.audit(r, "upload", bucket, key, fmt.Sprintf("size=%d chunks=%d", size, len(manifest.Chunks)))
	httpapi.WriteJSON(w, http.StatusOK, map[string]any{
		"bucket":   bucket,
		"key":      key,
		"size":     size,
		"checksum": manifest.Object.Checksum,
		"chunks":   len(manifest.Chunks),
		"version":  result.Version,
	})
}

// readChunk reads up to chunkSize bytes. It returns io.EOF only at the real end of
// the body. A dropped connection gives io.ErrUnexpectedEOF, which io.ReadFull would
// also return for a short last chunk.
func readChunk(body io.Reader) ([]byte, error) {
	data := make([]byte, chunkSize)
	n := 0
	for n < len(data) {
		m, err := body.Read(data[n:])
		n += m
		if err != nil {
			return data[:n], err
		}
	}
	return data, nil
}

// storeChunk writes one chunk to all targets at once and reports which succeeded.
// The ID is random, so new versions never overwrite chunks that are being read.
func (a *objectAPI) storeChunk(ctx context.Context, data []byte, targets []md.StorageNode) md.Chunk {
	id := make([]byte, 16)
	rand.Read(id)
	chunk := md.Chunk{ID: hex.EncodeToString(id), Size: int64(len(data)), Checksum: md.ComputeChecksum(data)}

	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, node := range targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := a.nodeRequest(ctx, http.MethodPut, node.Address, chunk.ID, chunk.Checksum, data)
			if err != nil {
				a.logger.Warn("chunk write failed", "node", node.ID, "chunk", chunk.ID, "error", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			chunk.NodeIDs = append(chunk.NodeIDs, node.ID)
		}()
	}
	wg.Wait()
	return chunk
}

// download streams an object in order while fetching a few chunks ahead.
func (a *objectAPI) download(w http.ResponseWriter, r *http.Request, bucket, key string) {
	a.metrics.Counter("downloads_total").Add(1)
	start := time.Now()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	manifest, err := a.meta.GetManifest(ctx, bucket, key)
	if errors.Is(err, md.ErrNotFound) {
		httpapi.WriteError(w, http.StatusNotFound, "object not found")
		return
	}
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
		return
	}
	nodes, err := a.meta.ListNodes(ctx)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
		return
	}
	// Try nodes believed to be up first.
	slices.SortStableFunc(nodes, func(x, y md.StorageNode) int {
		return rank(x) - rank(y)
	})

	type fetched struct {
		data []byte
		err  error
	}
	pending := make(chan chan fetched, downloadWindow)
	go func() {
		defer close(pending)
		for _, chunk := range manifest.Chunks {
			result := make(chan fetched, 1)
			select {
			case pending <- result:
			case <-ctx.Done():
				return
			}
			go func() {
				data, err := a.fetchChunk(ctx, chunk, nodes)
				result <- fetched{data, err}
			}()
		}
	}()

	obj := manifest.Object
	var sent int64
	sendHeaders := func() {
		w.Header().Set("Content-Type", obj.ContentType)
		w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
		w.Header().Set("X-Object-Checksum", obj.Checksum)
		w.Header().Set("X-Object-Version", strconv.Itoa(obj.Version))
	}
	for result := range pending {
		chunk := <-result
		if chunk.err != nil {
			a.logger.Error("download failed", "bucket", bucket, "key", key, "error", chunk.err)
			if sent == 0 {
				httpapi.WriteError(w, http.StatusBadGateway, "object data unavailable")
				return
			}
			panic(http.ErrAbortHandler) // too late for an error status: drop the connection
		}
		if sent == 0 {
			sendHeaders()
		}
		n, err := w.Write(chunk.data)
		sent += int64(n)
		if err != nil {
			return
		}
	}
	if obj.Size == 0 {
		sendHeaders()
	}

	a.metrics.Histogram("download_duration_ms").Observe(float64(time.Since(start).Milliseconds()))
	a.metrics.Counter("bytes_downloaded").Add(sent)
}

func rank(n md.StorageNode) int {
	if n.Status == "active" {
		return 0
	}
	return 1
}

// fetchChunk returns the first copy that matches the chunk's checksum.
func (a *objectAPI) fetchChunk(ctx context.Context, chunk md.Chunk, nodes []md.StorageNode) ([]byte, error) {
	for _, node := range nodes {
		if !slices.Contains(chunk.NodeIDs, node.ID) {
			continue
		}
		data, err := a.nodeRequest(ctx, http.MethodGet, node.Address, chunk.ID, "", nil)
		if err == nil && md.ComputeChecksum(data) != chunk.Checksum {
			err = errors.New("checksum mismatch")
		}
		if err == nil {
			return data, nil
		}
		a.metrics.Counter("chunk_read_failovers").Add(1)
		a.logger.Warn("chunk read failed, trying next copy", "chunk", chunk.ID, "node", node.ID, "error", err)
	}
	return nil, fmt.Errorf("no readable copy of chunk %s", chunk.ID)
}

func (a *objectAPI) delete(w http.ResponseWriter, r *http.Request, bucket, key string) {
	a.metrics.Counter("deletes_total").Add(1)
	manifest, err := a.meta.DeleteManifest(r.Context(), bucket, key)
	if errors.Is(err, md.ErrNotFound) {
		httpapi.WriteError(w, http.StatusNotFound, "object not found")
		return
	}
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, "metadata service unavailable")
		return
	}
	a.deleteChunks(manifest.Chunks)
	a.audit(r, "delete", bucket, key, "")
	httpapi.WriteJSON(w, http.StatusOK, map[string]string{"deleted": key})
}

// deleteChunks removes chunk copies in the background. Copies on nodes that are
// down are left behind.
func (a *objectAPI) deleteChunks(chunks []md.Chunk) {
	if len(chunks) == 0 {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		nodes, err := a.meta.ListNodes(ctx)
		if err != nil {
			a.logger.Warn("could not delete old chunks", "count", len(chunks), "error", err)
			return
		}
		for _, chunk := range chunks {
			for _, node := range nodes {
				if !slices.Contains(chunk.NodeIDs, node.ID) {
					continue
				}
				if _, err := a.nodeRequest(ctx, http.MethodDelete, node.Address, chunk.ID, "", nil); err != nil {
					a.logger.Warn("could not delete chunk", "chunk", chunk.ID, "node", node.ID, "error", err)
				}
			}
		}
	}()
}

func (a *objectAPI) nodeRequest(ctx context.Context, method, address, chunkID, checksum string, body []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, nodeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method,
		fmt.Sprintf("http://%s/internal/chunks/%s", address, chunkID), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if checksum != "" {
		req.Header.Set("X-Expected-Checksum", checksum)
	}
	resp, err := a.nodes.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	return data, nil
}

func (a *objectAPI) audit(r *http.Request, action, bucket, key, details string) {
	entry := auth.AuditEntry{Action: action, User: "signed-url", Resource: bucket + "/" + key, IP: r.RemoteAddr, Details: details}
	if token := auth.GetToken(r.Context()); token != nil {
		entry.User = token.Owner
	}
	a.auditLog.Record(entry)
}
