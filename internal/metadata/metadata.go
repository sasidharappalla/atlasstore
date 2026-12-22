// Package metadata manages bucket and object metadata for AtlasStore.
// It supports both PostgreSQL and in-memory backends.
package metadata

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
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

// ErrNotFound is returned when a bucket, object, chunk or node does not exist.
var ErrNotFound = errors.New("not found")

// Manifest is one version of an object together with its chunks. Object and chunks
// are always read and written as a unit, so readers never see a mix of versions.
type Manifest struct {
	Object Object  `json:"object"`
	Chunks []Chunk `json:"chunks"`
}

// CommitResult reports the new version and the chunks it replaced.
type CommitResult struct {
	Version  int     `json:"version"`
	Replaced []Chunk `json:"replaced"`
}

// ChunkNodes is the request body for updating which nodes hold a chunk.
type ChunkNodes struct {
	ChunkID string   `json:"chunk_id"`
	NodeIDs []string `json:"node_ids"`
}

// StorageNode represents a storage node in the cluster.
type StorageNode struct {
	ID         string    `json:"id"`
	Address    string    `json:"address"`
	Status     string    `json:"status"` // "active", "suspect", "dead"
	LastSeen   time.Time `json:"last_seen"`
	TotalBytes int64     `json:"total_bytes"`
	UsedBytes  int64     `json:"used_bytes"`
	ChunkCount int64     `json:"chunk_count"`
}

// ReplicationState tracks replication status of chunks.
type ReplicationState struct {
	ChunkID      string `json:"chunk_id"`
	DesiredCount int    `json:"desired_count"`
	CurrentCount int    `json:"current_count"`
	Status       string `json:"status"` // "ok", "under-replicated", "over-replicated"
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

	// Whole-object operations. Each is atomic.
	CommitObject(ctx context.Context, m Manifest) (*CommitResult, error)
	GetManifest(ctx context.Context, bucket, key string) (*Manifest, error)
	DeleteManifest(ctx context.Context, bucket, key string) (*Manifest, error)

	// Chunk operations
	ListChunks(ctx context.Context) ([]Chunk, error)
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

func (m *MemoryStore) CommitObject(ctx context.Context, manifest Manifest) (*CommitResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	obj := manifest.Object
	if _, ok := m.buckets[obj.Bucket]; !ok {
		return nil, fmt.Errorf("bucket %q: %w", obj.Bucket, ErrNotFound)
	}
	obj.Version = 1
	obj.UpdatedAt = time.Now()
	obj.CreatedAt = obj.UpdatedAt
	if existing, ok := m.objects[obj.Bucket][obj.Key]; ok {
		obj.Version = existing.Version + 1
		obj.CreatedAt = existing.CreatedAt
	}
	replaced := m.chunks[obj.Bucket][obj.Key]
	m.objects[obj.Bucket][obj.Key] = &obj
	m.chunks[obj.Bucket][obj.Key] = slices.Clone(manifest.Chunks)
	return &CommitResult{Version: obj.Version, Replaced: replaced}, nil
}

func (m *MemoryStore) GetManifest(ctx context.Context, bucket, key string) (*Manifest, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	obj, ok := m.objects[bucket][key]
	if !ok {
		return nil, fmt.Errorf("object %q in bucket %q: %w", key, bucket, ErrNotFound)
	}
	return &Manifest{Object: *obj, Chunks: slices.Clone(m.chunks[bucket][key])}, nil
}

func (m *MemoryStore) DeleteManifest(ctx context.Context, bucket, key string) (*Manifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	obj, ok := m.objects[bucket][key]
	if !ok {
		return nil, fmt.Errorf("object %q in bucket %q: %w", key, bucket, ErrNotFound)
	}
	deleted := &Manifest{Object: *obj, Chunks: m.chunks[bucket][key]}
	delete(m.objects[bucket], key)
	delete(m.chunks[bucket], key)
	return deleted, nil
}

func (m *MemoryStore) ListChunks(ctx context.Context) ([]Chunk, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var result []Chunk
	for _, objects := range m.chunks {
		for _, chunks := range objects {
			result = append(result, chunks...)
		}
	}
	return result, nil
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
	return fmt.Errorf("chunk %q: %w", chunkID, ErrNotFound)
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
	node := *n // heartbeats update the stored node in place
	return &node, nil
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
	_, err := p.DeleteManifest(ctx, bucket, key)
	return err
}

func (p *PGStore) CommitObject(ctx context.Context, m Manifest) (*CommitResult, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	obj := m.Object
	var name string
	err = tx.QueryRowContext(ctx, `SELECT name FROM buckets WHERE name = $1 FOR KEY SHARE`, obj.Bucket).Scan(&name)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("bucket %q: %w", obj.Bucket, ErrNotFound)
	}
	if err != nil {
		return nil, err
	}

	// The upsert locks the object's row, so commits to the same key run one at a time.
	var result CommitResult
	err = tx.QueryRowContext(ctx,
		`INSERT INTO objects (bucket, key, size, content_type, checksum, version, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, 1, now(), now())
		ON CONFLICT (bucket, key) DO UPDATE SET
			size = EXCLUDED.size, content_type = EXCLUDED.content_type, checksum = EXCLUDED.checksum,
			version = objects.version + 1, updated_at = EXCLUDED.updated_at
		RETURNING version`,
		obj.Bucket, obj.Key, obj.Size, obj.ContentType, obj.Checksum).Scan(&result.Version)
	if err != nil {
		return nil, err
	}
	result.Replaced, err = queryChunks(ctx, tx,
		`DELETE FROM chunks WHERE bucket = $1 AND object_key = $2 RETURNING `+chunkColumns, obj.Bucket, obj.Key)
	if err != nil {
		return nil, err
	}
	for _, c := range m.Chunks {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO chunks (id, object_key, bucket, chunk_index, size, checksum, node_ids)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			c.ID, obj.Key, obj.Bucket, c.Index, c.Size, c.Checksum, strings.Join(c.NodeIDs, ",")); err != nil {
			return nil, err
		}
	}
	return &result, tx.Commit()
}

func (p *PGStore) GetManifest(ctx context.Context, bucket, key string) (*Manifest, error) {
	// One snapshot for both reads, so object and chunks belong to the same version.
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	m, err := scanManifest(tx.QueryRowContext(ctx,
		`SELECT `+objectColumns+` FROM objects WHERE bucket = $1 AND key = $2`, bucket, key), bucket, key)
	if err != nil {
		return nil, err
	}
	m.Chunks, err = queryChunks(ctx, tx,
		`SELECT `+chunkColumns+` FROM chunks WHERE bucket = $1 AND object_key = $2 ORDER BY chunk_index`, bucket, key)
	return m, err
}

func (p *PGStore) DeleteManifest(ctx context.Context, bucket, key string) (*Manifest, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	m, err := scanManifest(tx.QueryRowContext(ctx,
		`DELETE FROM objects WHERE bucket = $1 AND key = $2 RETURNING `+objectColumns, bucket, key), bucket, key)
	if err != nil {
		return nil, err
	}
	m.Chunks, err = queryChunks(ctx, tx,
		`DELETE FROM chunks WHERE bucket = $1 AND object_key = $2 RETURNING `+chunkColumns, bucket, key)
	if err != nil {
		return nil, err
	}
	return m, tx.Commit()
}

const (
	objectColumns = `bucket, key, size, content_type, checksum, version, created_at, updated_at`
	chunkColumns  = `id, object_key, bucket, chunk_index, size, checksum, node_ids`
)

func scanManifest(row *sql.Row, bucket, key string) (*Manifest, error) {
	var m Manifest
	o := &m.Object
	err := row.Scan(&o.Bucket, &o.Key, &o.Size, &o.ContentType, &o.Checksum, &o.Version, &o.CreatedAt, &o.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("object %q in bucket %q: %w", key, bucket, ErrNotFound)
	}
	return &m, err
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func queryChunks(ctx context.Context, q querier, query string, args ...any) ([]Chunk, error) {
	rows, err := q.QueryContext(ctx, query, args...)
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
			c.NodeIDs = strings.Split(nodeList, ",")
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func (p *PGStore) ListChunks(ctx context.Context) ([]Chunk, error) {
	return queryChunks(ctx, p.db, `SELECT `+chunkColumns+` FROM chunks`)
}

func (p *PGStore) PutChunks(ctx context.Context, chunks []Chunk) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, c := range chunks {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO chunks (id, object_key, bucket, chunk_index, size, checksum, node_ids)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (id) DO UPDATE SET node_ids = EXCLUDED.node_ids`,
			c.ID, c.ObjectKey, c.Bucket, c.Index, c.Size, c.Checksum, strings.Join(c.NodeIDs, ","))
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (p *PGStore) GetChunks(ctx context.Context, bucket, key string) ([]Chunk, error) {
	return queryChunks(ctx, p.db,
		`SELECT `+chunkColumns+` FROM chunks WHERE bucket = $1 AND object_key = $2 ORDER BY chunk_index`, bucket, key)
}

func (p *PGStore) UpdateChunkNodes(ctx context.Context, chunkID string, nodeIDs []string) error {
	res, err := p.db.ExecContext(ctx, `UPDATE chunks SET node_ids = $1 WHERE id = $2`, strings.Join(nodeIDs, ","), chunkID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("chunk %q: %w", chunkID, ErrNotFound)
	}
	return nil
}

func (p *PGStore) GetUnderReplicatedChunks(ctx context.Context, desiredCount int) ([]Chunk, error) {
	// Only copies on active nodes count.
	return queryChunks(ctx, p.db,
		`SELECT `+chunkColumns+` FROM chunks WHERE (
			SELECT count(*) FROM storage_nodes n
			WHERE n.status = 'active' AND n.id = ANY(string_to_array(chunks.node_ids, ','))
		) < $1`, desiredCount)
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
	if node.LastSeen.IsZero() {
		node.LastSeen = time.Now()
	}
	res, err := p.db.ExecContext(ctx,
		`UPDATE storage_nodes SET
			address = COALESCE(NULLIF($1, ''), address), status = COALESCE(NULLIF($2, ''), status),
			last_seen = $3, total_bytes = $4, used_bytes = $5, chunk_count = $6
		WHERE id = $7`,
		node.Address, node.Status, node.LastSeen, node.TotalBytes, node.UsedBytes, node.ChunkCount, node.ID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("node %q: %w", node.ID, ErrNotFound)
	}
	return nil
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
