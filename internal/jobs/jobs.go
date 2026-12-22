// Package jobs provides a distributed job queue with worker pools for AtlasStore.
package jobs

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// JobType identifies the kind of job.
type JobType string

const (
	JobTypeReplicate    JobType = "replicate"
	JobTypeRepair       JobType = "repair"
	JobTypeCompact      JobType = "compact"
	JobTypeVerify       JobType = "verify"
	JobTypeCleanup      JobType = "cleanup"
	JobTypeDeleteChunks JobType = "delete_chunks"
)

// JobStatus tracks job progress.
type JobStatus string

const (
	StatusPending   JobStatus = "pending"
	StatusRunning   JobStatus = "running"
	StatusCompleted JobStatus = "completed"
	StatusFailed    JobStatus = "failed"
	StatusRetrying  JobStatus = "retrying"
)

// Job represents a unit of work.
type Job struct {
	ID             string          `json:"id"`
	Type           JobType         `json:"type"`
	Status         JobStatus       `json:"status"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAt      time.Time       `json:"created_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	CompletedAt    *time.Time      `json:"completed_at,omitempty"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	Error          string          `json:"error,omitempty"`
	IdempotencyKey string          `json:"idempotency_key"`
}

// ReplicatePayload is the payload for replication jobs.
type ReplicatePayload struct {
	ChunkID    string `json:"chunk_id"`
	SourceNode string `json:"source_node"`
	TargetNode string `json:"target_node"`
	Checksum   string `json:"checksum"`
}

// RepairPayload is the payload for repair jobs.
type RepairPayload struct {
	ChunkID      string   `json:"chunk_id"`
	DesiredCount int      `json:"desired_count"`
	CurrentNodes []string `json:"current_nodes"`
	Checksum     string   `json:"checksum"`
}

// VerifyPayload is the payload for verification jobs.
type VerifyPayload struct {
	ChunkID  string `json:"chunk_id"`
	NodeID   string `json:"node_id"`
	Checksum string `json:"checksum"`
}

// Handler processes a job.
type Handler func(ctx context.Context, job *Job) error

// Queue manages job submission and processing.
type Queue struct {
	mu              sync.Mutex
	jobs            map[string]*Job
	pending         chan *Job
	handlers        map[JobType]Handler
	idempotencyKeys map[string]bool
	logger          *slog.Logger
	wg              sync.WaitGroup
	cancel          context.CancelFunc
	workerCount     int
	maxRetries      int
}

// NewQueue creates a job queue with the given number of workers.
func NewQueue(workerCount int, logger *slog.Logger) *Queue {
	if workerCount <= 0 {
		workerCount = 4
	}
	return &Queue{
		jobs:            make(map[string]*Job),
		pending:         make(chan *Job, 10000),
		handlers:        make(map[JobType]Handler),
		idempotencyKeys: make(map[string]bool),
		logger:          logger,
		workerCount:     workerCount,
		maxRetries:      3,
	}
}

// RegisterHandler sets the handler for a job type.
func (q *Queue) RegisterHandler(jobType JobType, handler Handler) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.handlers[jobType] = handler
}

// Submit adds a job to the queue. Returns error if idempotency key already processed.
func (q *Queue) Submit(job *Job) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	// Idempotency check
	if job.IdempotencyKey != "" {
		if q.idempotencyKeys[job.IdempotencyKey] {
			return fmt.Errorf("job with idempotency key %q already processed", job.IdempotencyKey)
		}
	}

	if job.MaxAttempts == 0 {
		job.MaxAttempts = q.maxRetries
	}
	job.Status = StatusPending
	job.CreatedAt = time.Now()
	q.jobs[job.ID] = job

	if job.IdempotencyKey != "" {
		q.idempotencyKeys[job.IdempotencyKey] = true
	}

	select {
	case q.pending <- job:
	default:
		return fmt.Errorf("job queue full")
	}
	return nil
}

// Start begins processing jobs with a worker pool.
func (q *Queue) Start(ctx context.Context) {
	ctx, q.cancel = context.WithCancel(ctx)
	for i := 0; i < q.workerCount; i++ {
		q.wg.Add(1)
		go q.worker(ctx, i)
	}
	q.logger.Info("job queue started", "workers", q.workerCount)
}

// Stop gracefully shuts down the queue.
func (q *Queue) Stop() {
	if q.cancel != nil {
		q.cancel()
	}
	q.wg.Wait()
	q.logger.Info("job queue stopped")
}

func (q *Queue) worker(ctx context.Context, id int) {
	defer q.wg.Done()
	q.logger.Info("worker started", "worker_id", id)

	for {
		select {
		case <-ctx.Done():
			return
		case job := <-q.pending:
			q.processJob(ctx, job)
		}
	}
}

func (q *Queue) processJob(ctx context.Context, job *Job) {
	q.mu.Lock()
	handler, ok := q.handlers[job.Type]
	if !ok {
		q.logger.Error("no handler for job type", "type", job.Type, "job_id", job.ID)
		job.Status = StatusFailed
		job.Error = fmt.Sprintf("no handler for job type %s", job.Type)
		q.mu.Unlock()
		return
	}

	now := time.Now()
	job.StartedAt = &now
	job.Status = StatusRunning
	job.Attempts++
	attempts := job.Attempts
	maxAttempts := job.MaxAttempts
	q.mu.Unlock()

	// Per-job timeout
	jobCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	q.logger.Info("processing job", "job_id", job.ID, "type", job.Type, "attempt", attempts)

	err := handler(jobCtx, job)

	q.mu.Lock()
	defer q.mu.Unlock()

	if err != nil {
		q.logger.Error("job failed", "job_id", job.ID, "error", err, "attempt", job.Attempts)
		job.Error = err.Error()

		if job.Attempts < maxAttempts {
			job.Status = StatusRetrying
			// Exponential backoff
			delay := time.Duration(job.Attempts*job.Attempts) * time.Second
			go func() {
				select {
				case <-time.After(delay):
					select {
					case q.pending <- job:
					default:
					}
				case <-ctx.Done():
				}
			}()
		} else {
			job.Status = StatusFailed
		}
	} else {
		completed := time.Now()
		job.CompletedAt = &completed
		job.Status = StatusCompleted
		q.logger.Info("job completed", "job_id", job.ID, "type", job.Type,
			"duration", completed.Sub(now).String())
	}
}

// GetJob returns a job by ID.
func (q *Queue) GetJob(id string) (*Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	job, ok := q.jobs[id]
	if !ok {
		return nil, fmt.Errorf("job %q not found", id)
	}
	return job, nil
}

// Stats returns queue statistics.
func (q *Queue) Stats() map[string]int {
	q.mu.Lock()
	defer q.mu.Unlock()
	stats := map[string]int{
		"total":     len(q.jobs),
		"pending":   0,
		"running":   0,
		"completed": 0,
		"failed":    0,
		"retrying":  0,
	}
	for _, j := range q.jobs {
		switch j.Status {
		case StatusPending:
			stats["pending"]++
		case StatusRunning:
			stats["running"]++
		case StatusCompleted:
			stats["completed"]++
		case StatusFailed:
			stats["failed"]++
		case StatusRetrying:
			stats["retrying"]++
		}
	}
	return stats
}

// ListJobs returns all jobs optionally filtered by status.
func (q *Queue) ListJobs(status JobStatus) []*Job {
	q.mu.Lock()
	defer q.mu.Unlock()
	var result []*Job
	for _, j := range q.jobs {
		if status == "" || j.Status == status {
			result = append(result, j)
		}
	}
	return result
}

// PendingCount returns the number of pending jobs.
func (q *Queue) PendingCount() int {
	return len(q.pending)
}
