// Package metadata manages bucket and object metadata for AtlasStore.
// It supports both PostgreSQL and in-memory backends.
package metadata

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Bucket represents a storage bucket.
type Bucket struct {
	Name      string    `json:"name"`
	Owner     string    `json:"owner"`
	CreatedAt time.Time `json:"created_at"`
}

// Object represents stored object metadata.
type Object struct {
	Bucket      string    `json:"bucket"`
	Key         string    `json:"key"`
	Size        int64     `json:"size"`
	ContentType string    `json:"content_type"`
	Checksum    string    `json:"checksum"` // SHA-256
	Version     int       `json:"version"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Chunk represents a piece of an object stored on one or more nodes.
type Chunk struct {
	ID        string   `json:"id"`
	ObjectKey string   `json:"object_key"`
	Bucket    string   `json:"bucket"`
	Index     int      `json:"index"`
	Size      int64    `json:"size"`
	Checksum  string   `json:"checksum"`
	NodeIDs   []string `json:"node_ids"` // nodes holding this chunk
}

// ChunkNodes is the request body for updating which nodes hold a chunk.
type ChunkNodes struct {
	ChunkID string   `json:"chunk_id"`
	NodeIDs []string `json:"node_ids"`
}

// StorageNode represents a storage node in the cluster.
type StorageNode struct {
	ID          string    `json:"id"`
	Address     string    `json:"address"`
	Status      string    `json:"status"` // "active", "suspect", "dead"
	LastSeen    time.Time `json:"last_seen"`
	TotalBytes  int64     `json:"total_bytes"`
	UsedBytes   int64     `json:"used_bytes"`
	ChunkCount  int64     `json:"chunk_count"`
}

// ReplicationState tracks replication status of chunks.
type ReplicationState struct {
	ChunkID       string `json:"chunk_id"`
	DesiredCount  int    `json:"desired_count"`
	CurrentCount  int    `json:"current_count"`
	Status        string `json:"status"` // "ok", "under-replicated", "over-replicated"
}

// Store is the metadata store interface.
type Store interface {
	// Bucket operations
	CreateBucket(ctx context.Context, bucket Bucket) error
	GetBucket(ctx context.Context, name string) (*Bucket, error)
	ListBuckets(ctx context.Context) ([]Bucket, error)
	DeleteBucket(ctx context.Context, name string) error

	// Object operations
	PutObject(ctx context.Context, obj Object) error
	GetObject(ctx context.Context, bucket, key string) (*Object, error)
	ListObjects(ctx context.Context, bucket string, prefix string, limit int) ([]Object, error)
	DeleteObject(ctx context.Context, bucket, key string) error
	HeadObject(ctx context.Context, bucket, key string) (*Object, error)

	// Chunk operations
	PutChunks(ctx context.Context, chunks []Chunk) error
	GetChunks(ctx context.Context, bucket, key string) ([]Chunk, error)
	UpdateChunkNodes(ctx context.Context, chunkID string, nodeIDs []string) error
	GetUnderReplicatedChunks(ctx context.Context, desiredCount int) ([]Chunk, error)

	// Node operations
	RegisterNode(ctx context.Context, node StorageNode) error
	// UpdateNode sets LastSeen to now (a heartbeat) unless node.LastSeen is given.
	UpdateNode(ctx context.Context, node StorageNode) error
	GetNode(ctx context.Context, id string) (*StorageNode, error)
	ListNodes(ctx context.Context) ([]StorageNode, error)
	GetActiveNodes(ctx context.Context) ([]StorageNode, error)
}

// --- In-Memory Implementation ---

// MemoryStore is an in-memory metadata store for testing and development.
type MemoryStore struct {
	mu      sync.RWMutex
	buckets map[string]*Bucket
	objects map[string]map[string]*Object // bucket -> key -> object
	chunks  map[string]map[string][]Chunk // bucket -> key -> chunks
	nodes   map[string]*StorageNode
}

// NewMemoryStore creates a new in-memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		buckets: make(map[string]*Bucket),
		objects: make(map[string]map[string]*Object),
		chunks:  make(map[string]map[string][]Chunk),
		nodes:   make(map[string]*StorageNode),
	}
}

func (m *MemoryStore) CreateBucket(ctx context.Context, bucket Bucket) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.buckets[bucket.Name]; exists {
		return fmt.Errorf("bucket %q already exists", bucket.Name)
	}
	bucket.CreatedAt = time.Now()
	m.buckets[bucket.Name] = &bucket
	m.objects[bucket.Name] = make(map[string]*Object)
	m.chunks[bucket.Name] = make(map[string][]Chunk)
	return nil
}

func (m *MemoryStore) GetBucket(ctx context.Context, name string) (*Bucket, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.buckets[name]
	if !ok {
		return nil, fmt.Errorf("bucket %q not found", name)
	}
	return b, nil
}

func (m *MemoryStore) ListBuckets(ctx context.Context) ([]Bucket, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]Bucket, 0, len(m.buckets))
	for _, b := range m.buckets {
		result = append(result, *b)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (m *MemoryStore) DeleteBucket(ctx context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.buckets[name]; !ok {
		return fmt.Errorf("bucket %q not found", name)
	}
	if len(m.objects[name]) > 0 {
		return fmt.Errorf("bucket %q is not empty", name)
	}
	delete(m.buckets, name)
	delete(m.objects, name)
	delete(m.chunks, name)
	return nil
}

func (m *MemoryStore) PutObject(ctx context.Context, obj Object) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.buckets[obj.Bucket]; !ok {
		return fmt.Errorf("bucket %q not found", obj.Bucket)
	}
	existing, exists := m.objects[obj.Bucket][obj.Key]
	if exists {
		obj.Version = existing.Version + 1
	} else {
		obj.Version = 1
	}
	obj.UpdatedAt = time.Now()
	if obj.CreatedAt.IsZero() {
		obj.CreatedAt = obj.UpdatedAt
	}
	m.objects[obj.Bucket][obj.Key] = &obj
	return nil
}

func (m *MemoryStore) GetObject(ctx context.Context, bucket, key string) (*Object, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	objs, ok := m.objects[bucket]
	if !ok {
		return nil, fmt.Errorf("bucket %q not found", bucket)
	}
	obj, ok := objs[key]
	if !ok {
		return nil, fmt.Errorf("object %q not found in bucket %q", key, bucket)
	}
	return obj, nil
}

func (m *MemoryStore) HeadObject(ctx context.Context, bucket, key string) (*Object, error) {
	return m.GetObject(ctx, bucket, key)
}

func (m *MemoryStore) ListObjects(ctx context.Context, bucket string, prefix string, limit int) ([]Object, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	objs, ok := m.objects[bucket]
	if !ok {
		return nil, fmt.Errorf("bucket %q not found", bucket)
	}
	result := make([]Object, 0)
	for key, obj := range objs {
		if prefix == "" || len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			result = append(result, *obj)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Key < result[j].Key })
	if limit > 0 && len(result) > limit {
		result = result[:limit]
	}
	return result, nil
}

func (m *MemoryStore) DeleteObject(ctx context.Context, bucket, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	objs, ok := m.objects[bucket]
	if !ok {
		return fmt.Errorf("bucket %q not found", bucket)
	}
	if _, ok := objs[key]; !ok {
		return fmt.Errorf("object %q not found", key)
	}
	delete(m.objects[bucket], key)
	delete(m.chunks[bucket], key)
	return nil
}

func (m *MemoryStore) PutChunks(ctx context.Context, chunks []Chunk) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range chunks {
		if _, ok := m.chunks[c.Bucket]; !ok {
			m.chunks[c.Bucket] = make(map[string][]Chunk)
		}
		m.chunks[c.Bucket][c.ObjectKey] = append(m.chunks[c.Bucket][c.ObjectKey], c)
	}
	return nil
}

func (m *MemoryStore) GetChunks(ctx context.Context, bucket, key string) ([]Chunk, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	chunks, ok := m.chunks[bucket]
	if !ok {
		return nil, nil
	}
	result := chunks[key]
	sort.Slice(result, func(i, j int) bool { return result[i].Index < result[j].Index })
	return result, nil
}

func (m *MemoryStore) UpdateChunkNodes(ctx context.Context, chunkID string, nodeIDs []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for bkt := range m.chunks {
		for key := range m.chunks[bkt] {
			for i := range m.chunks[bkt][key] {
				if m.chunks[bkt][key][i].ID == chunkID {
					m.chunks[bkt][key][i].NodeIDs = nodeIDs
					return nil
				}
			}
		}
	}
	return fmt.Errorf("chunk %q not found", chunkID)
}

func (m *MemoryStore) GetUnderReplicatedChunks(ctx context.Context, desiredCount int) ([]Chunk, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var result []Chunk
	for bkt := range m.chunks {
		for key := range m.chunks[bkt] {
			for _, c := range m.chunks[bkt][key] {
				activeNodes := 0
				for _, nid := range c.NodeIDs {
					if n, ok := m.nodes[nid]; ok && n.Status == "active" {
						activeNodes++
					}
				}
				if activeNodes < desiredCount {
					result = append(result, c)
				}
			}
		}
	}
	return result, nil
}

func (m *MemoryStore) RegisterNode(ctx context.Context, node StorageNode) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	node.LastSeen = time.Now()
	if node.Status == "" {
		node.Status = "active"
	}
	m.nodes[node.ID] = &node
	return nil
}

func (m *MemoryStore) UpdateNode(ctx context.Context, node StorageNode) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, ok := m.nodes[node.ID]
	if !ok {
		return fmt.Errorf("node %q not found", node.ID)
	}
	if node.Address != "" {
		existing.Address = node.Address
	}
	if node.Status != "" {
		existing.Status = node.Status
	}
	existing.LastSeen = node.LastSeen
	if existing.LastSeen.IsZero() {
		existing.LastSeen = time.Now()
	}
	existing.TotalBytes = node.TotalBytes
	existing.UsedBytes = node.UsedBytes
	existing.ChunkCount = node.ChunkCount
	return nil
}

func (m *MemoryStore) GetNode(ctx context.Context, id string) (*StorageNode, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n, ok := m.nodes[id]
	if !ok {
		return nil, fmt.Errorf("node %q not found", id)
	}
	return n, nil
}

func (m *MemoryStore) ListNodes(ctx context.Context) ([]StorageNode, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]StorageNode, 0, len(m.nodes))
	for _, n := range m.nodes {
		result = append(result, *n)
	}
	return result, nil
}

func (m *MemoryStore) GetActiveNodes(ctx context.Context) ([]StorageNode, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var result []StorageNode
	for _, n := range m.nodes {
		if n.Status == "active" {
			result = append(result, *n)
		}
	}
	return result, nil
}

// --- PostgreSQL Implementation ---

// PGStore is a PostgreSQL-backed metadata store.
type PGStore struct {
	db *sql.DB
}

// NewPGStore creates a new PostgreSQL store.
func NewPGStore(db *sql.DB) *PGStore {
	return &PGStore{db: db}
}

func (p *PGStore) CreateBucket(ctx context.Context, bucket Bucket) error {
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO buckets (name, owner, created_at) VALUES ($1, $2, $3)`,
		bucket.Name, bucket.Owner, time.Now())
	return err
}

func (p *PGStore) GetBucket(ctx context.Context, name string) (*Bucket, error) {
	var b Bucket
	err := p.db.QueryRowContext(ctx,
		`SELECT name, owner, created_at FROM buckets WHERE name = $1`, name).
		Scan(&b.Name, &b.Owner, &b.CreatedAt)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("bucket %q not found", name)
	}
	return &b, err
}

func (p *PGStore) ListBuckets(ctx context.Context) ([]Bucket, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT name, owner, created_at FROM buckets ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Bucket
	for rows.Next() {
		var b Bucket
		if err := rows.Scan(&b.Name, &b.Owner, &b.CreatedAt); err != nil {
			return nil, err
		}
		result = append(result, b)
	}
	return result, rows.Err()
}

func (p *PGStore) DeleteBucket(ctx context.Context, name string) error {
	res, err := p.db.ExecContext(ctx, `DELETE FROM buckets WHERE name = $1`, name)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("bucket %q not found", name)
	}
	return nil
}

func (p *PGStore) PutObject(ctx context.Context, obj Object) error {
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO objects (bucket, key, size, content_type, checksum, version, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, COALESCE((SELECT MAX(version) FROM objects WHERE bucket=$1 AND key=$2), 0) + 1, $6, $7)
		ON CONFLICT (bucket, key) DO UPDATE SET
			size = EXCLUDED.size, content_type = EXCLUDED.content_type, checksum = EXCLUDED.checksum,
			version = objects.version + 1, updated_at = EXCLUDED.updated_at`,
		obj.Bucket, obj.Key, obj.Size, obj.ContentType, obj.Checksum, time.Now(), time.Now())
	return err
}

func (p *PGStore) GetObject(ctx context.Context, bucket, key string) (*Object, error) {
	var obj Object
	err := p.db.QueryRowContext(ctx,
		`SELECT bucket, key, size, content_type, checksum, version, created_at, updated_at
		FROM objects WHERE bucket = $1 AND key = $2`, bucket, key).
		Scan(&obj.Bucket, &obj.Key, &obj.Size, &obj.ContentType, &obj.Checksum, &obj.Version, &obj.CreatedAt, &obj.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("object %q not found in bucket %q", key, bucket)
	}
	return &obj, err
}

func (p *PGStore) HeadObject(ctx context.Context, bucket, key string) (*Object, error) {
	return p.GetObject(ctx, bucket, key)
}

func (p *PGStore) ListObjects(ctx context.Context, bucket string, prefix string, limit int) ([]Object, error) {
	if limit <= 0 {
		limit = 1000
	}
	rows, err := p.db.QueryContext(ctx,
		`SELECT bucket, key, size, content_type, checksum, version, created_at, updated_at
		FROM objects WHERE bucket = $1 AND key LIKE $2 ORDER BY key LIMIT $3`,
		bucket, prefix+"%", limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Object
	for rows.Next() {
		var obj Object
		if err := rows.Scan(&obj.Bucket, &obj.Key, &obj.Size, &obj.ContentType, &obj.Checksum, &obj.Version, &obj.CreatedAt, &obj.UpdatedAt); err != nil {
			return nil, err
		}
		result = append(result, obj)
	}
	return result, rows.Err()
}

func (p *PGStore) DeleteObject(ctx context.Context, bucket, key string) error {
	_, err := p.db.ExecContext(ctx, `DELETE FROM objects WHERE bucket = $1 AND key = $2`, bucket, key)
	return err
}

func (p *PGStore) PutChunks(ctx context.Context, chunks []Chunk) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, c := range chunks {
		nodeList := ""
		for i, n := range c.NodeIDs {
			if i > 0 {
				nodeList += ","
			}
			nodeList += n
		}
		_, err := tx.ExecContext(ctx,
			`INSERT INTO chunks (id, object_key, bucket, chunk_index, size, checksum, node_ids)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (id) DO UPDATE SET node_ids = EXCLUDED.node_ids`,
			c.ID, c.ObjectKey, c.Bucket, c.Index, c.Size, c.Checksum, nodeList)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (p *PGStore) GetChunks(ctx context.Context, bucket, key string) ([]Chunk, error) {
	rows, err := p.db.QueryContext(ctx,
		`SELECT id, object_key, bucket, chunk_index, size, checksum, node_ids
		FROM chunks WHERE bucket = $1 AND object_key = $2 ORDER BY chunk_index`, bucket, key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Chunk
	for rows.Next() {
		var c Chunk
		var nodeList string
		if err := rows.Scan(&c.ID, &c.ObjectKey, &c.Bucket, &c.Index, &c.Size, &c.Checksum, &nodeList); err != nil {
			return nil, err
		}
		if nodeList != "" {
			for _, part := range splitString(nodeList, ",") {
				if part != "" {
					c.NodeIDs = append(c.NodeIDs, part)
				}
			}
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func (p *PGStore) UpdateChunkNodes(ctx context.Context, chunkID string, nodeIDs []string) error {
	nodeList := ""
	for i, n := range nodeIDs {
		if i > 0 {
			nodeList += ","
		}
		nodeList += n
	}
	_, err := p.db.ExecContext(ctx, `UPDATE chunks SET node_ids = $1 WHERE id = $2`, nodeList, chunkID)
	return err
}

func (p *PGStore) GetUnderReplicatedChunks(ctx context.Context, desiredCount int) ([]Chunk, error) {
	// This is a simplified query - in production you'd want something more sophisticated
	rows, err := p.db.QueryContext(ctx,
		`SELECT id, object_key, bucket, chunk_index, size, checksum, node_ids FROM chunks`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Chunk
	for rows.Next() {
		var c Chunk
		var nodeList string
		if err := rows.Scan(&c.ID, &c.ObjectKey, &c.Bucket, &c.Index, &c.Size, &c.Checksum, &nodeList); err != nil {
			return nil, err
		}
		if nodeList != "" {
			for _, part := range splitString(nodeList, ",") {
				if part != "" {
					c.NodeIDs = append(c.NodeIDs, part)
				}
			}
		}
		if len(c.NodeIDs) < desiredCount {
			result = append(result, c)
		}
	}
	return result, rows.Err()
}

func (p *PGStore) RegisterNode(ctx context.Context, node StorageNode) error {
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO storage_nodes (id, address, status, last_seen, total_bytes, used_bytes, chunk_count)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (id) DO UPDATE SET address = EXCLUDED.address, status = EXCLUDED.status, last_seen = EXCLUDED.last_seen`,
		node.ID, node.Address, "active", time.Now(), node.TotalBytes, node.UsedBytes, node.ChunkCount)
	return err
}

func (p *PGStore) UpdateNode(ctx context.Context, node StorageNode) error {
	_, err := p.db.ExecContext(ctx,
		`UPDATE storage_nodes SET status = $1, last_seen = $2, total_bytes = $3, used_bytes = $4, chunk_count = $5 WHERE id = $6`,
		node.Status, time.Now(), node.TotalBytes, node.UsedBytes, node.ChunkCount, node.ID)
	return err
}

func (p *PGStore) GetNode(ctx context.Context, id string) (*StorageNode, error) {
	var n StorageNode
	err := p.db.QueryRowContext(ctx,
		`SELECT id, address, status, last_seen, total_bytes, used_bytes, chunk_count FROM storage_nodes WHERE id = $1`, id).
		Scan(&n.ID, &n.Address, &n.Status, &n.LastSeen, &n.TotalBytes, &n.UsedBytes, &n.ChunkCount)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("node %q not found", id)
	}
	return &n, err
}

func (p *PGStore) ListNodes(ctx context.Context) ([]StorageNode, error) {
	rows, err := p.db.QueryContext(ctx,
		`SELECT id, address, status, last_seen, total_bytes, used_bytes, chunk_count FROM storage_nodes ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []StorageNode
	for rows.Next() {
		var n StorageNode
		if err := rows.Scan(&n.ID, &n.Address, &n.Status, &n.LastSeen, &n.TotalBytes, &n.UsedBytes, &n.ChunkCount); err != nil {
			return nil, err
		}
		result = append(result, n)
	}
	return result, rows.Err()
}

func (p *PGStore) GetActiveNodes(ctx context.Context) ([]StorageNode, error) {
	rows, err := p.db.QueryContext(ctx,
		`SELECT id, address, status, last_seen, total_bytes, used_bytes, chunk_count FROM storage_nodes WHERE status = 'active' ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []StorageNode
	for rows.Next() {
		var n StorageNode
		if err := rows.Scan(&n.ID, &n.Address, &n.Status, &n.LastSeen, &n.TotalBytes, &n.UsedBytes, &n.ChunkCount); err != nil {
			return nil, err
		}
		result = append(result, n)
	}
	return result, rows.Err()
}

// Helper: compute SHA-256 checksum.
func ComputeChecksum(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func splitString(s string, sep string) []string {
	if s == "" {
		return nil
	}
	var result []string
	start := 0
	for i := 0; i < len(s); i++ {
		if string(s[i]) == sep {
			result = append(result, s[start:i])
			start = i + 1
		}
	}
	result = append(result, s[start:])
	return result
}
