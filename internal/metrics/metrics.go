// Package metrics provides Prometheus-compatible metrics collection for AtlasStore.
package metrics

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Collector aggregates metrics across the service.
type Collector struct {
	mu        sync.RWMutex
	counters  map[string]*atomic.Int64
	gauges    map[string]*atomic.Int64
	histBuf   map[string]*HistogramBucket
	startTime time.Time
}

// HistogramBucket tracks latency distribution.
type HistogramBucket struct {
	mu     sync.Mutex
	values []float64
	count  int64
	sum    float64
}

func (h *HistogramBucket) Observe(v float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.values = append(h.values, v)
	h.count++
	h.sum += v
	// Keep a sliding window of 10000 values
	if len(h.values) > 10000 {
		h.values = h.values[len(h.values)-10000:]
	}
}

func (h *HistogramBucket) Percentile(p float64) float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.values) == 0 {
		return 0
	}
	sorted := make([]float64, len(h.values))
	copy(sorted, h.values)
	sort.Float64s(sorted)
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

func (h *HistogramBucket) Stats() map[string]float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return map[string]float64{"count": 0, "sum": 0, "p50": 0, "p95": 0, "p99": 0}
	}
	sorted := make([]float64, len(h.values))
	copy(sorted, h.values)
	sort.Float64s(sorted)
	percentile := func(p float64) float64 {
		idx := int(float64(len(sorted)-1) * p)
		return sorted[idx]
	}
	return map[string]float64{
		"count": float64(h.count),
		"sum":   h.sum,
		"p50":   percentile(0.50),
		"p95":   percentile(0.95),
		"p99":   percentile(0.99),
	}
}

// NewCollector creates a new metrics collector.
func NewCollector() *Collector {
	return &Collector{
		counters:  make(map[string]*atomic.Int64),
		gauges:    make(map[string]*atomic.Int64),
		histBuf:   make(map[string]*HistogramBucket),
		startTime: time.Now(),
	}
}

// Counter returns or creates a counter metric.
func (c *Collector) Counter(name string) *atomic.Int64 {
	c.mu.RLock()
	if v, ok := c.counters[name]; ok {
		c.mu.RUnlock()
		return v
	}
	c.mu.RUnlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.counters[name]; ok {
		return v
	}
	v := &atomic.Int64{}
	c.counters[name] = v
	return v
}

// Gauge returns or creates a gauge metric.
func (c *Collector) Gauge(name string) *atomic.Int64 {
	c.mu.RLock()
	if v, ok := c.gauges[name]; ok {
		c.mu.RUnlock()
		return v
	}
	c.mu.RUnlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.gauges[name]; ok {
		return v
	}
	v := &atomic.Int64{}
	c.gauges[name] = v
	return v
}

// Histogram returns or creates a histogram metric.
func (c *Collector) Histogram(name string) *HistogramBucket {
	c.mu.RLock()
	if v, ok := c.histBuf[name]; ok {
		c.mu.RUnlock()
		return v
	}
	c.mu.RUnlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.histBuf[name]; ok {
		return v
	}
	v := &HistogramBucket{}
	c.histBuf[name] = v
	return v
}

// Handler returns an HTTP handler for the /metrics endpoint.
func (c *Collector) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c.mu.RLock()
		defer c.mu.RUnlock()

		result := map[string]any{
			"uptime_seconds": time.Since(c.startTime).Seconds(),
		}

		counters := make(map[string]int64)
		for k, v := range c.counters {
			counters[k] = v.Load()
		}
		result["counters"] = counters

		gauges := make(map[string]int64)
		for k, v := range c.gauges {
			gauges[k] = v.Load()
		}
		result["gauges"] = gauges

		histograms := make(map[string]map[string]float64)
		for k, v := range c.histBuf {
			histograms[k] = v.Stats()
		}
		result["histograms"] = histograms

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(result)
	}
}

// PrometheusHandler returns metrics in Prometheus exposition format.
func (c *Collector) PrometheusHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c.mu.RLock()
		defer c.mu.RUnlock()

		w.Header().Set("Content-Type", "text/plain; version=0.0.4")

		for k, v := range c.counters {
			fmt.Fprintf(w, "# TYPE %s counter\n%s %d\n", k, k, v.Load())
		}
		for k, v := range c.gauges {
			fmt.Fprintf(w, "# TYPE %s gauge\n%s %d\n", k, k, v.Load())
		}
		for k, v := range c.histBuf {
			stats := v.Stats()
			fmt.Fprintf(w, "# TYPE %s histogram\n", k)
			fmt.Fprintf(w, "%s_count %.0f\n", k, stats["count"])
			fmt.Fprintf(w, "%s_sum %.6f\n", k, stats["sum"])
			fmt.Fprintf(w, "%s{quantile=\"0.5\"} %.6f\n", k, stats["p50"])
			fmt.Fprintf(w, "%s{quantile=\"0.95\"} %.6f\n", k, stats["p95"])
			fmt.Fprintf(w, "%s{quantile=\"0.99\"} %.6f\n", k, stats["p99"])
		}

		fmt.Fprintf(w, "# TYPE uptime_seconds gauge\nuptime_seconds %.2f\n", time.Since(c.startTime).Seconds())
	}
}
