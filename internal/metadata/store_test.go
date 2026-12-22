package metadata

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	_ "github.com/lib/pq"
)

// forEachStore runs a test against the in-memory store and, when TEST_DATABASE_URL is
// set, against an empty PostgreSQL database with deploy/schema.sql applied.
func forEachStore(t *testing.T, test func(t *testing.T, store Store)) {
	t.Run("memory", func(t *testing.T) { test(t, NewMemoryStore()) })
	t.Run("postgres", func(t *testing.T) {
		url := os.Getenv("TEST_DATABASE_URL")
		if url == "" {
			t.Skip("TEST_DATABASE_URL is not set")
		}
		db, err := sql.Open("postgres", url)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := db.Exec(`TRUNCATE buckets, objects, chunks, storage_nodes CASCADE`); err != nil {
			t.Fatal(err)
		}
		test(t, NewPGStore(db))
	})
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func chunkIDs(chunks []Chunk) []string {
	ids := []string{}
	for _, c := range chunks {
		ids = append(ids, c.ID)
	}
	slices.Sort(ids)
	return ids
}

func TestStore_CommitReplacesWholeObject(t *testing.T) {
	forEachStore(t, func(t *testing.T, store Store) {
		ctx := context.Background()
		commit := func(size int64, ids ...string) (*CommitResult, error) {
			m := Manifest{Object: Object{Bucket: "b", Key: "k", Size: size}}
			for i, id := range ids {
				m.Chunks = append(m.Chunks, Chunk{ID: id, Bucket: "b", ObjectKey: "k", Index: i, NodeIDs: []string{"n1", "n2"}})
			}
			return store.CommitObject(ctx, m)
		}

		if _, err := commit(1, "a"); !errors.Is(err, ErrNotFound) {
			t.Errorf("commit to a missing bucket: %v, want ErrNotFound", err)
		}
		check(t, store.CreateBucket(ctx, Bucket{Name: "b"}))

		_, err := commit(3, "a0", "a1", "a2")
		check(t, err)
		result, err := commit(1, "b0")
		check(t, err)
		if want := []string{"a0", "a1", "a2"}; result.Version != 2 || !slices.Equal(chunkIDs(result.Replaced), want) {
			t.Errorf("second commit = version %d, replaced %v", result.Version, chunkIDs(result.Replaced))
		}

		m, err := store.GetManifest(ctx, "b", "k")
		check(t, err)
		if m.Object.Version != 2 || m.Object.Size != 1 || !slices.Equal(chunkIDs(m.Chunks), []string{"b0"}) {
			t.Errorf("manifest mixes versions: %+v", m)
		}
		if !slices.Equal(m.Chunks[0].NodeIDs, []string{"n1", "n2"}) {
			t.Errorf("node IDs = %v", m.Chunks[0].NodeIDs)
		}

		deleted, err := store.DeleteManifest(ctx, "b", "k")
		check(t, err)
		if !slices.Equal(chunkIDs(deleted.Chunks), []string{"b0"}) {
			t.Errorf("deleted chunks = %v", chunkIDs(deleted.Chunks))
		}
		if _, err := store.GetManifest(ctx, "b", "k"); !errors.Is(err, ErrNotFound) {
			t.Errorf("get after delete: %v, want ErrNotFound", err)
		}
		if left, err := store.ListChunks(ctx); err != nil || len(left) != 0 {
			t.Errorf("chunks left after delete: %v, %v", left, err)
		}
	})
}

func TestStore_ConcurrentCommitsKeepOneVersion(t *testing.T) {
	forEachStore(t, func(t *testing.T, store Store) {
		ctx := context.Background()
		check(t, store.CreateBucket(ctx, Bucket{Name: "b"}))
		const writers = 8
		errs := make(chan error, writers)
		for i := range writers {
			go func() {
				id := string(rune('a' + i))
				_, err := store.CommitObject(ctx, Manifest{
					Object: Object{Bucket: "b", Key: "k", Checksum: id},
					Chunks: []Chunk{{ID: id + "0", Index: 0}, {ID: id + "1", Index: 1}},
				})
				errs <- err
			}()
		}
		for range writers {
			check(t, <-errs)
		}
		m, err := store.GetManifest(ctx, "b", "k")
		check(t, err)
		want := []string{m.Object.Checksum + "0", m.Object.Checksum + "1"}
		if m.Object.Version != writers || !slices.Equal(chunkIDs(m.Chunks), want) {
			t.Errorf("version %d with chunks %v, want version %d with %v", m.Object.Version, chunkIDs(m.Chunks), writers, want)
		}
	})
}

func TestStore_OnlyActiveNodesCountAsCopies(t *testing.T) {
	forEachStore(t, func(t *testing.T, store Store) {
		ctx := context.Background()
		if err := store.UpdateNode(ctx, StorageNode{ID: "n1", Status: "active"}); err == nil {
			t.Error("updating an unknown node must fail, so that heartbeats register it")
		}
		for _, id := range []string{"n1", "n2"} {
			check(t, store.RegisterNode(ctx, StorageNode{ID: id, Address: id + ":1", Status: "active"}))
		}
		check(t, store.CreateBucket(ctx, Bucket{Name: "b"}))
		_, err := store.CommitObject(ctx, Manifest{
			Object: Object{Bucket: "b", Key: "k"},
			Chunks: []Chunk{{ID: "c", Bucket: "b", ObjectKey: "k", NodeIDs: []string{"n1", "n2"}}},
		})
		check(t, err)
		under := func() []string {
			chunks, err := store.GetUnderReplicatedChunks(ctx, 2)
			check(t, err)
			return chunkIDs(chunks)
		}
		if got := under(); len(got) != 0 {
			t.Errorf("under-replicated with both nodes up: %v", got)
		}

		// A status change keeps the last heartbeat time; a heartbeat renews it.
		seen := time.Now().Add(-time.Minute)
		check(t, store.UpdateNode(ctx, StorageNode{ID: "n2", Status: "dead", LastSeen: seen}))
		node, err := store.GetNode(ctx, "n2")
		check(t, err)
		if node.Address != "n2:1" || node.LastSeen.Sub(seen).Abs() > time.Second {
			t.Errorf("status change altered the node: %+v", node)
		}
		if got := under(); !slices.Equal(got, []string{"c"}) {
			t.Errorf("under-replicated with a dead node: %v", got)
		}

		check(t, store.UpdateChunkNodes(ctx, "c", []string{"n1"}))
		check(t, store.UpdateNode(ctx, StorageNode{ID: "n2", Address: "n2:2", Status: "active"}))
		node, err = store.GetNode(ctx, "n2")
		check(t, err)
		if node.Address != "n2:2" || time.Since(node.LastSeen) > 10*time.Second {
			t.Errorf("heartbeat did not update the node: %+v", node)
		}
		if err := store.UpdateChunkNodes(ctx, "missing", nil); !errors.Is(err, ErrNotFound) {
			t.Errorf("update of a missing chunk: %v, want ErrNotFound", err)
		}
	})
}
