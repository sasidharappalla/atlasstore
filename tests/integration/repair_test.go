package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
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

// TestEndToEnd_SelfHealing runs the real services, kills one of four storage
// nodes and waits for every chunk to have three live copies again. It then kills
// two more nodes: the last one can only serve every file if the repair was real.
func TestEndToEnd_SelfHealing(t *testing.T) {
	if testing.Short() {
		t.Skip("takes about a minute")
	}
	t.Parallel()

	bin := t.TempDir()
	build := exec.Command("go", "build", "-o", bin, "./cmd/...")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	start := func(name string, env ...string) *exec.Cmd {
		cmd := exec.Command(filepath.Join(bin, name))
		cmd.Env = append(os.Environ(), env...)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
		return cmd
	}

	metaPort, gatePort := freePort(t), freePort(t)
	meta, gate := "http://localhost:"+metaPort, "http://localhost:"+gatePort
	start("metadata", "METADATA_PORT="+metaPort)
	start("gateway", "GATEWAY_PORT="+gatePort, "METADATA_ADDR="+meta)
	start("worker", "WORKER_PORT="+freePort(t), "METADATA_ADDR="+meta)
	nodes := map[string]*exec.Cmd{}
	for i := 1; i <= 4; i++ {
		id := fmt.Sprintf("node-%d", i)
		nodes[id] = start("storage-node", "NODE_ID="+id, "STORAGE_PORT="+freePort(t),
			"DATA_DIR="+t.TempDir(), "METADATA_ADDR="+meta)
	}
	kill := func(id string) {
		nodes[id].Process.Kill()
		nodes[id].Wait()
	}

	client := md.NewClient(meta)
	activeNodes := func() int {
		nodes, _ := client.GetActiveNodes(context.Background())
		return len(nodes)
	}
	waitFor(t, "four storage nodes", 20*time.Second, func() bool { return activeNodes() == 4 })

	call := func(method, path string, body []byte) (int, []byte) {
		req, _ := http.NewRequest(method, gate+path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer atlas-dev-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		got, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, got
	}
	call("POST", "/v1/buckets", []byte(`{"name":"heal"}`))
	const files = 10
	content := func(i int) []byte { return bytes.Repeat([]byte{byte('a' + i)}, 6<<20) } // two chunks each
	for i := 0; i < files; i++ {
		if code, msg := call("PUT", fmt.Sprintf("/v1/buckets/heal/objects/f%d", i), content(i)); code != http.StatusOK {
			t.Fatalf("upload %d: %d %s", i, code, msg)
		}
	}

	kill("node-2")
	killed := time.Now()
	waitFor(t, "node-2 to be noticed", 30*time.Second, func() bool { return activeNodes() == 3 })
	t.Logf("node-2 noticed after %s", time.Since(killed).Round(time.Second))
	waitFor(t, "three live copies of every chunk", 45*time.Second, func() bool {
		under, err := client.GetUnderReplicatedChunks(context.Background(), 3)
		return err == nil && len(under) == 0
	})
	t.Logf("all chunks back to three copies after %s", time.Since(killed).Round(time.Second))

	kill("node-1")
	kill("node-3")
	for i := 0; i < files; i++ {
		if code, got := call("GET", fmt.Sprintf("/v1/buckets/heal/objects/f%d", i), nil); code != http.StatusOK || !bytes.Equal(got, content(i)) {
			t.Errorf("file %d not intact on the last node: status %d, %d bytes", i, code, len(got))
		}
	}
}

func freePort(t *testing.T) string {
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	_, port, _ := net.SplitHostPort(l.Addr().String())
	return port
}
