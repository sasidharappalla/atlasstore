// Package storage handles chunk-level storage operations on disk.
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

// ChunkStore manages chunks on local disk.
type ChunkStore struct {
	baseDir    string
	mu         sync.RWMutex
	totalBytes atomic.Int64
	usedBytes  atomic.Int64
	chunkCount atomic.Int64
}

const tmpSuffix = ".tmp" // files still being written

// NewChunkStore creates a chunk store rooted at baseDir.
func NewChunkStore(baseDir string) (*ChunkStore, error) {
	if err := os.MkdirAll(baseDir, 0755); err != nil {
		return nil, fmt.Errorf("create storage dir: %w", err)
	}
	cs := &ChunkStore{baseDir: baseDir}
	// Scan existing chunks on startup
	cs.scanExisting()
	return cs, nil
}

func (cs *ChunkStore) scanExisting() {
	var total int64
	var count int64
	filepath.Walk(cs.baseDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		if strings.HasSuffix(path, tmpSuffix) {
			os.Remove(path) // left by a write that never finished
			return nil
		}
		total += info.Size()
		count++
		return nil
	})
	cs.usedBytes.Store(total)
	cs.chunkCount.Store(count)
}

// chunkPath returns the file path for a chunk, using 2-level directory hashing.
func (cs *ChunkStore) chunkPath(chunkID string) string {
	// Use first 4 chars for 2-level directory structure
	if len(chunkID) < 4 {
		return filepath.Join(cs.baseDir, chunkID)
	}
	return filepath.Join(cs.baseDir, chunkID[:2], chunkID[2:4], chunkID)
}

// Put stores a chunk on disk. Returns the checksum.
func (cs *ChunkStore) Put(ctx context.Context, chunkID string, data []byte) (string, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	default:
	}

	path := cs.chunkPath(chunkID)
	dir := filepath.Dir(path)
	_, dirErr := os.Stat(dir)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", fmt.Errorf("create chunk dir: %w", err)
	}

	// Compute checksum
	h := sha256.Sum256(data)
	checksum := hex.EncodeToString(h[:])

	// Write and sync a temp file, then rename it into place and sync the directory.
	// Once Put returns, the chunk survives a crash or power loss.
	tmp, err := os.CreateTemp(dir, "*"+tmpSuffix)
	if err != nil {
		return "", fmt.Errorf("write chunk: %w", err)
	}
	defer os.Remove(tmp.Name()) // does nothing after the rename
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return "", fmt.Errorf("write chunk: %w", err)
	}

	previous, statErr := os.Stat(path)
	if err := os.Rename(tmp.Name(), path); err != nil {
		return "", fmt.Errorf("rename chunk: %w", err)
	}
	toSync := []string{dir}
	if dirErr != nil { // the directories are new, so their parents changed too
		toSync = append(toSync, filepath.Dir(dir), cs.baseDir)
	}
	for _, d := range toSync {
		if err := syncDir(d); err != nil {
			return "", fmt.Errorf("sync chunk dir: %w", err)
		}
	}

	cs.usedBytes.Add(int64(len(data)))
	if statErr == nil {
		cs.usedBytes.Add(-previous.Size())
	} else {
		cs.chunkCount.Add(1)
	}

	return checksum, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Get reads a chunk from disk.
func (cs *ChunkStore) Get(ctx context.Context, chunkID string) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	path := cs.chunkPath(chunkID)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("chunk %q not found", chunkID)
		}
		return nil, fmt.Errorf("read chunk: %w", err)
	}
	return data, nil
}

// GetReader returns an io.ReadCloser for streaming a chunk.
func (cs *ChunkStore) GetReader(ctx context.Context, chunkID string) (io.ReadCloser, int64, error) {
	select {
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	default:
	}

	path := cs.chunkPath(chunkID)
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, fmt.Errorf("chunk %q not found", chunkID)
		}
		return nil, 0, fmt.Errorf("open chunk: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	return f, info.Size(), nil
}

// Delete removes a chunk from disk.
func (cs *ChunkStore) Delete(ctx context.Context, chunkID string) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	path := cs.chunkPath(chunkID)
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // Already deleted
		}
		return err
	}
	size := info.Size()
	if err := os.Remove(path); err != nil {
		return err
	}
	cs.usedBytes.Add(-size)
	cs.chunkCount.Add(-1)
	return nil
}

// Verify checks a chunk's integrity by comparing its checksum.
func (cs *ChunkStore) Verify(ctx context.Context, chunkID, expectedChecksum string) (bool, error) {
	data, err := cs.Get(ctx, chunkID)
	if err != nil {
		return false, err
	}
	h := sha256.Sum256(data)
	actual := hex.EncodeToString(h[:])
	return actual == expectedChecksum, nil
}

// Stats returns storage statistics.
func (cs *ChunkStore) Stats() map[string]int64 {
	return map[string]int64{
		"used_bytes":  cs.usedBytes.Load(),
		"chunk_count": cs.chunkCount.Load(),
	}
}

// Has checks if a chunk exists.
func (cs *ChunkStore) Has(ctx context.Context, chunkID string) bool {
	path := cs.chunkPath(chunkID)
	_, err := os.Stat(path)
	return err == nil
}

// ListChunks lists all chunk IDs on this node.
func (cs *ChunkStore) ListChunks(ctx context.Context) ([]string, error) {
	var chunks []string
	err := filepath.Walk(cs.baseDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || strings.HasSuffix(path, tmpSuffix) {
			return nil
		}
		// The chunk ID is the filename
		chunks = append(chunks, info.Name())
		return nil
	})
	return chunks, err
}
