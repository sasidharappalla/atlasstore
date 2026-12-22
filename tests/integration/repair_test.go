package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/atlasstore/atlasstore/internal/jobs"
	md "github.com/atlasstore/atlasstore/internal/metadata"
	"github.com/atlasstore/atlasstore/internal/replication"
	"github.com/atlasstore/atlasstore/internal/storage"
)

// waitFor polls until ok returns true or the timeout passes.
func waitFor(t *testing.T, what string, timeout time.Duration, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestRepair_HealsEachNodeFailure checks that a chunk gets back to three live
// copies after a node dies, and again after a second node dies.
func TestRepair_HealsEachNodeFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := md.NewMemoryStore()
	data := []byte("chunk data")

	disks := map[string]*storage.ChunkStore{}
	for i := 1; i <= 5; i++ {
		id := fmt.Sprintf("n%d", i)
		cs, err := storage.NewChunkStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		srv := newStorageTestServer(cs, id)
		defer srv.Close()
		disks[id] = cs
		store.RegisterNode(ctx, md.StorageNode{ID: id, Address: srv.Listener.Addr().String()})
	}
	for _, id := range []string{"n1", "n2", "n3"} {
		disks[id].Put(ctx, "c1", data)
	}
	store.PutChunks(ctx, []md.Chunk{{
		ID: "c1", Bucket: "b", ObjectKey: "k", Checksum: md.ComputeChecksum(data),
		NodeIDs: []string{"n1", "n2", "n3"},
	}})

	queue := jobs.NewQueue(4, logger)
	queue.Start(ctx)
	manager := replication.NewManager(replication.Config{
		ReplicaCount: 3, RepairInterval: 50 * time.Millisecond, HeartbeatTimeout: time.Hour,
	}, store, queue, logger)
	manager.Start(ctx)

	for _, dead := range []string{"n1", "n2"} {
		store.UpdateNode(ctx, md.StorageNode{ID: dead, Status: "dead"})
		waitFor(t, "three live copies after "+dead+" died", 5*time.Second, func() bool {
			under, _ := store.GetUnderReplicatedChunks(ctx, 3)
			return len(under) == 0
		})
	}

	// The metadata must match what is really on disk.
	for _, id := range []string{"n3", "n4", "n5"} {
		if got, err := disks[id].Get(ctx, "c1"); err != nil || !bytes.Equal(got, data) {
			t.Errorf("node %s: got %q, err %v", id, got, err)
		}
	}
}

// TestRepair_ReplacesDamagedCopy corrupts one copy on disk and deletes another. Both
// must be found and rebuilt from the good one.
func TestRepair_ReplacesDamagedCopy(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := md.NewMemoryStore()
	data := []byte("chunk data")

	disks := map[string]*storage.ChunkStore{}
	for _, id := range []string{"n1", "n2", "n3"} {
		cs, err := storage.NewChunkStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		cs.Put(ctx, "c1", data)
		srv := newStorageTestServer(cs, id)
		defer srv.Close()
		disks[id] = cs
		store.RegisterNode(ctx, md.StorageNode{ID: id, Address: srv.Listener.Addr().String()})
	}
	store.PutChunks(ctx, []md.Chunk{{
		ID: "c1", Bucket: "b", ObjectKey: "k", Checksum: md.ComputeChecksum(data),
		NodeIDs: []string{"n1", "n2", "n3"},
	}})
	disks["n1"].Put(ctx, "c1", []byte("chunk dAta"))
	disks["n2"].Delete(ctx, "c1")

	queue := jobs.NewQueue(4, logger)
	queue.Start(ctx)
	replication.NewManager(replication.Config{
		ReplicaCount: 3, RepairInterval: 50 * time.Millisecond,
		HeartbeatTimeout: time.Hour, VerifyInterval: 70 * time.Millisecond,
	}, store, queue, logger).Start(ctx)

	waitFor(t, "both damaged copies to be rebuilt", 15*time.Second, func() bool {
		for _, disk := range disks {
			if got, err := disk.Get(ctx, "c1"); err != nil || !bytes.Equal(got, data) {
				return false
			}
		}
		return true
	})
}

// TestEndToEnd_SelfHealing kills one of four storage nodes and waits for every chunk
// to have three live copies again. It then kills two more nodes: the last one can
// only serve every file if the repair was real.
func TestEndToEnd_SelfHealing(t *testing.T) {
	if testing.Short() {
		t.Skip("takes about 30 seconds")
	}
	t.Parallel()
	c := startCluster(t, 4)

	const files = 10
	content := func(i int) []byte { return bytes.Repeat([]byte{byte('a' + i)}, 6<<20) } // two chunks each
	for i := range files {
		c.put(fmt.Sprintf("f%d", i), content(i))
	}

	c.kill("node-2")
	killed := time.Now()
	waitFor(t, "node-2 to be noticed", 30*time.Second, func() bool { return c.activeNodes() == 3 })
	t.Logf("node-2 noticed after %s", time.Since(killed).Round(time.Second))
	waitFor(t, "three live copies of every chunk", 45*time.Second, func() bool {
		under, err := c.meta.GetUnderReplicatedChunks(context.Background(), 3)
		return err == nil && len(under) == 0
	})
	t.Logf("all chunks back to three copies after %s", time.Since(killed).Round(time.Second))

	c.kill("node-1")
	c.kill("node-3")
	for i := range files {
		c.expect(fmt.Sprintf("f%d", i), content(i))
	}
}
