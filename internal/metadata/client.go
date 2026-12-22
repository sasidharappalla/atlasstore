package metadata

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// Client reads and updates cluster metadata through the metadata service's
// HTTP API. The replication worker uses it.
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient creates a client for the metadata service at baseURL.
func NewClient(baseURL string) *Client {
	return &Client{baseURL: baseURL, http: &http.Client{Timeout: 10 * time.Second}}
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	envelope := struct {
		Data  any    `json:"data"`
		Error string `json:"error"`
	}{Data: out}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		return fmt.Errorf("%s %s: decode response: %w", method, path, err)
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: status %d: %s", method, path, resp.StatusCode, envelope.Error)
	}
	return nil
}

func (c *Client) ListNodes(ctx context.Context) ([]StorageNode, error) {
	var nodes []StorageNode
	err := c.do(ctx, http.MethodGet, "/nodes", nil, &nodes)
	return nodes, err
}

func (c *Client) GetActiveNodes(ctx context.Context) ([]StorageNode, error) {
	var nodes []StorageNode
	err := c.do(ctx, http.MethodGet, "/nodes/active", nil, &nodes)
	return nodes, err
}

func (c *Client) GetNode(ctx context.Context, id string) (*StorageNode, error) {
	var node StorageNode
	if err := c.do(ctx, http.MethodGet, "/nodes/"+url.PathEscape(id), nil, &node); err != nil {
		return nil, err
	}
	return &node, nil
}

func (c *Client) UpdateNode(ctx context.Context, node StorageNode) error {
	return c.do(ctx, http.MethodPut, "/nodes/"+url.PathEscape(node.ID), node, nil)
}

func (c *Client) GetUnderReplicatedChunks(ctx context.Context, desiredCount int) ([]Chunk, error) {
	var chunks []Chunk
	err := c.do(ctx, http.MethodGet, fmt.Sprintf("/chunks/under-replicated?desired=%d", desiredCount), nil, &chunks)
	return chunks, err
}

func (c *Client) UpdateChunkNodes(ctx context.Context, chunkID string, nodeIDs []string) error {
	return c.do(ctx, http.MethodPut, "/chunks/nodes", ChunkNodes{ChunkID: chunkID, NodeIDs: nodeIDs}, nil)
}
