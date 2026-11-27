package health

import (
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Backend struct {
	URL        string
	Alive      bool
	mu         sync.RWMutex
	requests   uint64
	errors     uint64
	activeConn int64
}

type Stats struct {
	URL        string `json:"url"`
	Alive      bool   `json:"alive"`
	Requests   uint64 `json:"requests"`
	Errors     uint64 `json:"errors"`
	ActiveConn int64  `json:"active_connections"`
}

var healthClient = &http.Client{
	Timeout: 2 * time.Second,
}

func (b *Backend) SetAlive(alive bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.Alive = alive
}

func (b *Backend) IsAlive() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()

	return b.Alive
}

func (b *Backend) IncrRequests() {
	atomic.AddUint64(&b.requests, 1)
}

func (b *Backend) IncrErrors() {
	atomic.AddUint64(&b.errors, 1)
}

func (b *Backend) IncrActiveConn() {
	atomic.AddInt64(&b.activeConn, 1)
}

func (b *Backend) DecrActiveConn() {
	atomic.AddInt64(&b.activeConn, -1)
}

func (b *Backend) ActiveConn() int64 {
	return atomic.LoadInt64(&b.activeConn)
}

func (b *Backend) Stats() Stats {
	return Stats{
		URL:        b.URL,
		Alive:      b.IsAlive(),
		Requests:   atomic.LoadUint64(&b.requests),
		Errors:     atomic.LoadUint64(&b.errors),
		ActiveConn: atomic.LoadInt64(&b.activeConn),
	}
}

// Check verifies whether the backend is healthy.
// It automatically marks the backend alive or dead.
func (b *Backend) Check() bool {
	healthURL := strings.TrimRight(b.URL, "/") + "/health"

	resp, err := healthClient.Get(healthURL)

	if err != nil {
		b.SetAlive(false)
		return false
	}

	defer resp.Body.Close()

	alive := resp.StatusCode == http.StatusOK

	b.SetAlive(alive)

	return alive
}
