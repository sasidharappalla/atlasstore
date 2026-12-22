// Package replication manages chunk replication, repair, and consistency for AtlasStore.
package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/atlasstore/atlasstore/internal/jobs"
	"github.com/atlasstore/atlasstore/internal/metadata"
)

// Config controls replication behavior.
type Config struct {
	ReplicaCount     int           // Desired number of replicas per chunk
	RepairInterval   time.Duration // How often to scan for under-replicated chunks
	HeartbeatTimeout time.Duration // How long before a node is marked suspect/dead
	VerifyInterval   time.Duration // How often to verify chunk checksums
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() Config {
	return Config{
		ReplicaCount:     3,
		RepairInterval:   30 * time.Second,
		HeartbeatTimeout: 15 * time.Second,
		VerifyInterval:   5 * time.Minute,
	}
}

// Store is the cluster metadata the manager works on. metadata.Client provides
// it over HTTP, and any metadata.Store can be used directly.
type Store interface {
	GetUnderReplicatedChunks(ctx context.Context, desiredCount int) ([]metadata.Chunk, error)
	UpdateChunkNodes(ctx context.Context, chunkID string, nodeIDs []string) error
	ListChunks(ctx context.Context) ([]metadata.Chunk, error)
	ListNodes(ctx context.Context) ([]metadata.StorageNode, error)
	GetActiveNodes(ctx context.Context) ([]metadata.StorageNode, error)
	GetNode(ctx context.Context, id string) (*metadata.StorageNode, error)
	UpdateNode(ctx context.Context, node metadata.StorageNode) error
}

// Manager orchestrates replication operations.
type Manager struct {
	config    Config
	store     Store
	queue     *jobs.Queue
	logger    *slog.Logger
	mu        sync.Mutex
	repairing map[string]bool // chunks with a repair job queued or running
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// NewManager creates a replication manager.
func NewManager(config Config, store Store, queue *jobs.Queue, logger *slog.Logger) *Manager {
	return &Manager{
		config:    config,
		store:     store,
		queue:     queue,
		logger:    logger,
		repairing: make(map[string]bool),
	}
}

// Start begins the replication manager's background loops.
func (m *Manager) Start(ctx context.Context) {
	ctx, m.cancel = context.WithCancel(ctx)

	// Register job handlers
	m.queue.RegisterHandler(jobs.JobTypeReplicate, m.handleReplicate)
	m.queue.RegisterHandler(jobs.JobTypeRepair, m.handleRepair)
	m.queue.RegisterHandler(jobs.JobTypeVerify, m.handleVerify)

	// Start background loops
	m.wg.Add(2)
	go m.repairLoop(ctx)
	go m.heartbeatLoop(ctx)
	if m.config.VerifyInterval > 0 {
		m.wg.Add(1)
		go m.verifyLoop(ctx)
	}

	m.logger.Info("replication manager started",
		"replica_count", m.config.ReplicaCount,
		"repair_interval", m.config.RepairInterval.String())
}

// Stop shuts down the replication manager.
func (m *Manager) Stop() {
	if m.cancel != nil {
		m.cancel()
	}
	m.wg.Wait()
}

// repairLoop periodically scans for under-replicated chunks and submits repair jobs.
func (m *Manager) repairLoop(ctx context.Context) {
	defer m.wg.Done()
	ticker := time.NewTicker(m.config.RepairInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.scanAndRepair(ctx)
		}
	}
}

func (m *Manager) scanAndRepair(ctx context.Context) {
	chunks, err := m.store.GetUnderReplicatedChunks(ctx, m.config.ReplicaCount)
	if err != nil {
		m.logger.Error("failed to get under-replicated chunks", "error", err)
		return
	}

	if len(chunks) > 0 {
		m.logger.Info("found under-replicated chunks", "count", len(chunks))
	}

	activeNodes, err := m.store.GetActiveNodes(ctx)
	if err != nil {
		m.logger.Error("failed to get active nodes", "error", err)
		return
	}

	for _, chunk := range chunks {
		copies := 0
		for _, node := range activeNodes {
			if slices.Contains(chunk.NodeIDs, node.ID) {
				copies++
			}
		}
		if copies == 0 {
			m.logger.Error("no active node holds this chunk", "chunk_id", chunk.ID, "nodes", chunk.NodeIDs)
			continue
		}
		if copies == len(activeNodes) {
			continue // no spare node to copy to
		}
		if !m.beginRepair(chunk.ID) {
			continue
		}

		payload, _ := json.Marshal(jobs.RepairPayload{
			ChunkID:      chunk.ID,
			DesiredCount: m.config.ReplicaCount,
			CurrentNodes: chunk.NodeIDs,
			Checksum:     chunk.Checksum,
		})

		job := &jobs.Job{
			ID:          fmt.Sprintf("repair-%s-%d", chunk.ID, time.Now().UnixNano()),
			Type:        jobs.JobTypeRepair,
			Payload:     payload,
			MaxAttempts: 1, // the next scan retries with fresh metadata
		}

		if err := m.queue.Submit(job); err != nil {
			m.endRepair(chunk.ID)
			m.logger.Warn("could not submit repair job", "chunk_id", chunk.ID, "error", err)
		}
	}
}

// beginRepair claims a chunk for repair. It returns false if a repair is already
// queued or running.
func (m *Manager) beginRepair(chunkID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.repairing[chunkID] {
		return false
	}
	m.repairing[chunkID] = true
	return true
}

func (m *Manager) endRepair(chunkID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.repairing, chunkID)
}

// heartbeatLoop monitors node health and marks nodes as suspect/dead.
func (m *Manager) heartbeatLoop(ctx context.Context) {
	defer m.wg.Done()
	ticker := time.NewTicker(m.config.HeartbeatTimeout / 2)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.checkNodeHealth(ctx)
		}
	}
}

func (m *Manager) checkNodeHealth(ctx context.Context) {
	nodes, err := m.store.ListNodes(ctx)
	if err != nil {
		m.logger.Error("failed to list nodes", "error", err)
		return
	}

	for _, node := range nodes {
		if node.Status == "dead" {
			continue
		}

		elapsed := time.Since(node.LastSeen)
		if elapsed > m.config.HeartbeatTimeout*2 {
			if node.Status != "dead" {
				m.logger.Warn("marking node as dead", "node_id", node.ID, "last_seen", elapsed.String())
				node.Status = "dead"
				m.store.UpdateNode(ctx, node)
			}
		} else if elapsed > m.config.HeartbeatTimeout {
			if node.Status != "suspect" {
				m.logger.Warn("marking node as suspect", "node_id", node.ID, "last_seen", elapsed.String())
				node.Status = "suspect"
				m.store.UpdateNode(ctx, node)
			}
		}
	}
}

// handleReplicate processes a replication job - copies a chunk from source to target node.
func (m *Manager) handleReplicate(ctx context.Context, job *jobs.Job) error {
	var payload jobs.ReplicatePayload
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal payload: %w", err)
	}
	return m.replicate(ctx, payload)
}

func (m *Manager) replicate(ctx context.Context, payload jobs.ReplicatePayload) error {
	m.logger.Info("replicating chunk",
		"chunk_id", payload.ChunkID,
		"source", payload.SourceNode,
		"target", payload.TargetNode)

	// Fetch chunk from source node
	sourceURL := fmt.Sprintf("http://%s/internal/chunks/%s", payload.SourceNode, payload.ChunkID)
	req, err := http.NewRequestWithContext(ctx, "GET", sourceURL, nil)
	if err != nil {
		return err
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("fetch from source: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("source returned status %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read source data: %w", err)
	}

	// Push chunk to target node
	targetURL := fmt.Sprintf("http://%s/internal/chunks/%s", payload.TargetNode, payload.ChunkID)
	putReq, err := http.NewRequestWithContext(ctx, "PUT", targetURL, bytes.NewReader(data))
	if err != nil {
		return err
	}
	putReq.Header.Set("X-Expected-Checksum", payload.Checksum)

	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		return fmt.Errorf("push to target: %w", err)
	}
	defer putResp.Body.Close()

	if putResp.StatusCode != http.StatusOK && putResp.StatusCode != http.StatusCreated {
		return fmt.Errorf("target returned status %d", putResp.StatusCode)
	}

	m.logger.Info("chunk replicated successfully", "chunk_id", payload.ChunkID)
	return nil
}

// handleRepair processes a repair job - copies a chunk to enough new nodes and
// records where the copies are.
func (m *Manager) handleRepair(ctx context.Context, job *jobs.Job) error {
	var payload jobs.RepairPayload
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal payload: %w", err)
	}

	defer m.endRepair(payload.ChunkID)

	m.logger.Info("repairing chunk",
		"chunk_id", payload.ChunkID,
		"desired", payload.DesiredCount,
		"current_nodes", payload.CurrentNodes)

	// Find active nodes holding the chunk
	var activeSourceNodes []string
	for _, nodeID := range payload.CurrentNodes {
		node, err := m.store.GetNode(ctx, nodeID)
		if err != nil {
			continue
		}
		if node.Status == "active" {
			activeSourceNodes = append(activeSourceNodes, nodeID)
		}
	}

	if len(activeSourceNodes) == 0 {
		return fmt.Errorf("no active source nodes for chunk %s", payload.ChunkID)
	}

	// Get all active nodes
	allNodes, err := m.store.GetActiveNodes(ctx)
	if err != nil {
		return err
	}

	// Find candidate target nodes (not already holding the chunk)
	currentSet := make(map[string]bool)
	for _, n := range payload.CurrentNodes {
		currentSet[n] = true
	}

	var candidates []metadata.StorageNode
	for _, n := range allNodes {
		if !currentSet[n.ID] {
			candidates = append(candidates, n)
		}
	}

	needed := payload.DesiredCount - len(activeSourceNodes)
	if needed <= 0 {
		m.logger.Info("chunk already has enough active replicas", "chunk_id", payload.ChunkID)
		return nil
	}

	if len(candidates) < needed {
		m.logger.Warn("not enough candidate nodes for full repair",
			"chunk_id", payload.ChunkID,
			"needed", needed,
			"available", len(candidates))
		needed = len(candidates)
	}

	// Shuffle candidates and pick targets
	rand.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})

	sourceNode, err := m.store.GetNode(ctx, activeSourceNodes[0])
	if err != nil {
		return err
	}

	// Nodes that are down stay in the list: their copies count again if they return.
	nodeIDs := slices.Clone(payload.CurrentNodes)
	for _, target := range candidates[:needed] {
		if err := m.replicate(ctx, jobs.ReplicatePayload{
			ChunkID:    payload.ChunkID,
			SourceNode: sourceNode.Address,
			TargetNode: target.Address,
			Checksum:   payload.Checksum,
		}); err != nil {
			return err
		}
		nodeIDs = append(nodeIDs, target.ID)
		if err := m.store.UpdateChunkNodes(ctx, payload.ChunkID, nodeIDs); err != nil {
			return fmt.Errorf("record new copy: %w", err)
		}
	}

	return nil
}

// handleVerify processes a verification job - checks chunk integrity on a node.
func (m *Manager) handleVerify(ctx context.Context, job *jobs.Job) error {
	var payload jobs.VerifyPayload
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal payload: %w", err)
	}

	node, err := m.store.GetNode(ctx, payload.NodeID)
	if err != nil {
		return err
	}

	intact, err := m.verifyCopy(ctx, node.Address, payload.ChunkID, payload.Checksum)
	if err != nil {
		return err
	}
	if !intact {
		return fmt.Errorf("chunk verification failed on node %s", payload.NodeID)
	}
	return nil
}

// verifyLoop periodically checks every live copy for damage (bit rot, lost files).
func (m *Manager) verifyLoop(ctx context.Context) {
	defer m.wg.Done()
	ticker := time.NewTicker(m.config.VerifyInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.verifyAll(ctx)
		}
	}
}

func (m *Manager) verifyAll(ctx context.Context) {
	chunks, err := m.store.ListChunks(ctx)
	if err != nil {
		m.logger.Error("failed to list chunks", "error", err)
		return
	}
	activeNodes, err := m.store.GetActiveNodes(ctx)
	if err != nil {
		m.logger.Error("failed to get active nodes", "error", err)
		return
	}
	for _, chunk := range chunks {
		if ctx.Err() != nil {
			return
		}
		if m.beginRepair(chunk.ID) {
			m.verifyChunk(ctx, chunk, activeNodes)
			m.endRepair(chunk.ID)
		}
	}
}

// verifyChunk drops damaged copies from the chunk's node list. The repair loop then
// replaces them from a good copy.
func (m *Manager) verifyChunk(ctx context.Context, chunk metadata.Chunk, activeNodes []metadata.StorageNode) {
	var damaged []metadata.StorageNode
	for _, node := range activeNodes {
		if !slices.Contains(chunk.NodeIDs, node.ID) {
			continue
		}
		intact, err := m.verifyCopy(ctx, node.Address, chunk.ID, chunk.Checksum)
		if err != nil {
			m.logger.Warn("could not verify copy", "chunk_id", chunk.ID, "node_id", node.ID, "error", err)
		} else if !intact {
			m.logger.Error("damaged copy found", "chunk_id", chunk.ID, "node_id", node.ID)
			damaged = append(damaged, node)
		}
	}
	if len(damaged) == 0 {
		return
	}

	good := slices.DeleteFunc(slices.Clone(chunk.NodeIDs), func(id string) bool {
		return slices.ContainsFunc(damaged, func(n metadata.StorageNode) bool { return n.ID == id })
	})
	if len(good) == 0 {
		m.logger.Error("every copy of this chunk is damaged", "chunk_id", chunk.ID)
		return
	}
	if err := m.store.UpdateChunkNodes(ctx, chunk.ID, good); err != nil {
		m.logger.Error("failed to drop damaged copies", "chunk_id", chunk.ID, "error", err)
	}
}

// verifyCopy reports whether a node's copy exists and matches the checksum. An error
// means the node could not be asked.
func (m *Manager) verifyCopy(ctx context.Context, address, chunkID, checksum string) (bool, error) {
	url := fmt.Sprintf("http://%s/internal/chunks/%s/verify?checksum=%s", address, chunkID, checksum)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return false, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false, fmt.Errorf("verify request failed: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound, http.StatusConflict:
		return false, nil
	default:
		return false, fmt.Errorf("verify returned status %d", resp.StatusCode)
	}
}

// PlaceChunk selects nodes for a new chunk using round-robin with load awareness.
func (m *Manager) PlaceChunk(ctx context.Context) ([]metadata.StorageNode, error) {
	activeNodes, err := m.store.GetActiveNodes(ctx)
	if err != nil {
		return nil, err
	}

	if len(activeNodes) == 0 {
		return nil, fmt.Errorf("no active storage nodes available")
	}

	count := m.config.ReplicaCount
	if count > len(activeNodes) {
		count = len(activeNodes)
	}

	// Simple: sort by used bytes (least loaded first), pick top N
	for i := 0; i < len(activeNodes)-1; i++ {
		for j := i + 1; j < len(activeNodes); j++ {
			if activeNodes[j].UsedBytes < activeNodes[i].UsedBytes {
				activeNodes[i], activeNodes[j] = activeNodes[j], activeNodes[i]
			}
		}
	}

	return activeNodes[:count], nil
}
