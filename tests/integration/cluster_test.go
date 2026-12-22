package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	md "github.com/atlasstore/atlasstore/internal/metadata"
)

// cluster is a set of real AtlasStore processes on free local ports.
type cluster struct {
	t     *testing.T
	gate  string
	meta  *md.Client
	nodes map[string]*exec.Cmd
	disks map[string]string
}

var buildServices = sync.OnceValues(func() (string, error) {
	dir, err := os.MkdirTemp("", "atlasstore-bin")
	if err != nil {
		return "", err
	}
	cmd := exec.Command("go", "build", "-o", dir, "./cmd/...")
	cmd.Dir = "../.."
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build: %w\n%s", err, out)
	}
	return dir, nil
})

func TestMain(m *testing.M) {
	code := m.Run()
	if dir, err := buildServices(); err == nil {
		os.RemoveAll(dir)
	}
	os.Exit(code)
}

func startCluster(t *testing.T, nodeCount int) *cluster {
	t.Helper()
	bin, err := buildServices()
	if err != nil {
		t.Fatal(err)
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
	metaAddr := "http://localhost:" + metaPort
	c := &cluster{
		t:     t,
		gate:  "http://localhost:" + gatePort,
		meta:  md.NewClient(metaAddr),
		nodes: map[string]*exec.Cmd{},
		disks: map[string]string{},
	}
	start("metadata", "METADATA_PORT="+metaPort)
	waitFor(t, "metadata service", 10*time.Second, func() bool {
		_, err := c.meta.ListNodes(context.Background())
		return err == nil
	})
	for i := 1; i <= nodeCount; i++ {
		id := fmt.Sprintf("node-%d", i)
		c.disks[id] = t.TempDir()
		c.nodes[id] = start("storage-node", "NODE_ID="+id, "STORAGE_PORT="+freePort(t),
			"DATA_DIR="+c.disks[id], "METADATA_ADDR="+metaAddr)
	}
	start("gateway", "GATEWAY_PORT="+gatePort, "METADATA_ADDR="+metaAddr)
	start("worker", "WORKER_PORT="+freePort(t), "METADATA_ADDR="+metaAddr)
	waitFor(t, "all services", 20*time.Second, func() bool {
		resp, err := http.Get(c.gate + "/health")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return c.activeNodes() == nodeCount
	})
	if code, body := c.call("POST", "/v1/buckets", []byte(`{"name":"b"}`)); code != http.StatusCreated {
		t.Fatalf("create bucket: %d %s", code, body)
	}
	return c
}

func (c *cluster) kill(id string) {
	c.nodes[id].Process.Kill()
	c.nodes[id].Wait()
}

func (c *cluster) activeNodes() int {
	nodes, _ := c.meta.GetActiveNodes(context.Background())
	return len(nodes)
}

func (c *cluster) call(method, path string, body []byte) (int, []byte) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.gate+path, bytes.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer atlas-dev-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return resp.StatusCode, got
}

// put uploads an object and returns its new version.
func (c *cluster) put(key string, data []byte) int {
	c.t.Helper()
	code, body := c.call("PUT", "/v1/buckets/b/objects/"+key, data)
	if code != http.StatusOK {
		c.t.Fatalf("PUT %s: %d %s", key, code, body)
	}
	var result struct{ Data struct{ Version int } }
	json.Unmarshal(body, &result)
	return result.Data.Version
}

func (c *cluster) expect(key string, want []byte) {
	c.t.Helper()
	if code, got := c.call("GET", "/v1/buckets/b/objects/"+key, nil); code != http.StatusOK || !bytes.Equal(got, want) {
		c.t.Errorf("GET %s: status %d, %d bytes, want %d matching bytes", key, code, len(got), len(want))
	}
}

// filesOnDisk counts chunk files across all storage nodes.
func (c *cluster) filesOnDisk() int {
	count := 0
	for _, dir := range c.disks {
		filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
			if err == nil && !entry.IsDir() {
				count++
			}
			return nil
		})
	}
	return count
}

func TestEndToEnd_ObjectLifecycle(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 3)
	large, small := bytes.Repeat([]byte("large"), 2<<20), []byte("small") // three chunks, one chunk

	// Overwriting with fewer and more chunks must never mix versions.
	for i, data := range [][]byte{large, small, large} {
		if version := c.put("file", data); version != i+1 {
			t.Errorf("version = %d, want %d", version, i+1)
		}
		c.expect("file", data)
	}
	waitFor(t, "chunks of replaced versions to be deleted", 5*time.Second, func() bool {
		return c.filesOnDisk() == 3*3
	})

	for _, key := range []string{"empty", "dir/with%20space%3F.txt", "ends/in/chunks"} {
		data := []byte(key)
		if key == "empty" {
			data = nil
		}
		c.put(key, data)
		c.expect(key, data)
	}

	for _, key := range []string{"file", "empty", "dir/with%20space%3F.txt", "ends/in/chunks"} {
		if code, body := c.call("DELETE", "/v1/buckets/b/objects/"+key, nil); code != http.StatusOK {
			t.Errorf("DELETE %s: %d %s", key, code, body)
		}
		if code, _ := c.call("GET", "/v1/buckets/b/objects/"+key, nil); code != http.StatusNotFound {
			t.Errorf("GET %s after delete: %d, want 404", key, code)
		}
	}
	waitFor(t, "deleted data to leave the disks", 5*time.Second, func() bool { return c.filesOnDisk() == 0 })

	if code, _ := c.call("PUT", "/v1/buckets/missing/objects/x", small); code != http.StatusNotFound {
		t.Errorf("PUT to a missing bucket: %d, want 404", code)
	}
}

// A write that cannot be completed must be refused and leave the old version alone.
func TestEndToEnd_FailedUploadKeepsOldVersion(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 3)
	old := bytes.Repeat([]byte("old"), 2<<20)
	c.put("file", old)

	// The client promises 10 MB, sends 5 MB and disconnects.
	conn, err := net.Dial("tcp", strings.TrimPrefix(c.gate, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(conn, "PUT /v1/buckets/b/objects/file HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer atlas-dev-token\r\nContent-Length: %d\r\n\r\n", 10<<20)
	conn.Write(make([]byte, 5<<20))
	conn.Close()
	waitFor(t, "partial upload to be cleaned up", 10*time.Second, func() bool {
		return c.filesOnDisk() == 2*3
	})
	c.expect("file", old)

	// With one node left, two copies are impossible.
	c.kill("node-1")
	c.kill("node-2")
	if code, body := c.call("PUT", "/v1/buckets/b/objects/file", []byte("new")); code != http.StatusServiceUnavailable {
		t.Errorf("PUT without a quorum: %d %s, want 503", code, body)
	}
	c.expect("file", old)
}

// A signature must be valid, and must only unlock the request it was made for.
func TestEndToEnd_SignedURLsAreChecked(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 3)
	c.put("file", []byte("secret"))
	c.put("other", []byte("secret"))

	_, body := c.call("POST", "/v1/buckets/b/objects/file/sign", []byte(`{"method":"GET","expiry_seconds":60}`))
	var signed struct{ Data struct{ URL string } }
	json.Unmarshal(body, &signed)
	_, query, ok := strings.Cut(signed.Data.URL, "?")
	if !ok {
		t.Fatalf("no signed URL in %s", body)
	}

	for _, test := range []struct {
		method, path, query string
		want                int
	}{
		{"GET", "/v1/buckets/b/objects/file", query, http.StatusOK},
		{"GET", "/v1/buckets/b/objects/other", query, http.StatusForbidden},
		{"DELETE", "/v1/buckets/b/objects/file", query, http.StatusForbidden},
		{"PUT", "/v1/buckets/b/objects/file", "signature=x&expires=9999999999", http.StatusForbidden},
		{"DELETE", "/v1/buckets/b/objects/file", "signature=x", http.StatusForbidden},
		{"GET", "/v1/buckets", "signature=x", http.StatusForbidden},
		{"GET", "/v1/buckets", "signature=", http.StatusForbidden},
	} {
		req, _ := http.NewRequest(test.method, c.gate+test.path+"?"+test.query, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != test.want {
			t.Errorf("%s %s?%.20s: %d, want %d", test.method, test.path, test.query, resp.StatusCode, test.want)
		}
	}
	c.expect("file", []byte("secret"))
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
