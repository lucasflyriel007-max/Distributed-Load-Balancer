package balancer

import (
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"distributed-lb/internal/health"
)

const (
	maxAttempts         = 3
	healthCheckInterval = 3 * time.Second
)

type Balancer struct {
	servers []*health.Backend

	counter uint64

	selectionMu sync.Mutex

	stopCh    chan struct{}
	monitorWg sync.WaitGroup
	closeOnce sync.Once
}

func New(backendURLs []string) (*Balancer, error) {
	b := &Balancer{
		stopCh: make(chan struct{}),
	}

	for _, address := range backendURLs {
		target, err := url.Parse(address)
		if err != nil {
			return nil, fmt.Errorf("invalid backend URL %s: %w", address, err)
		}

		if target.Scheme == "" || target.Host == "" {
			return nil, fmt.Errorf("invalid backend URL: %s", address)
		}

		backend := &health.Backend{
			URL: address,
		}

		alive := backend.Check()

		log.Printf("Backend registered: %s alive=%t", address, alive)

		b.servers = append(b.servers, backend)
	}

	for _, backend := range b.servers {
		b.monitorWg.Add(1)
		go b.monitorBackend(backend)
	}

	return b, nil
}

func (b *Balancer) monitorBackend(server *health.Backend) {
	defer b.monitorWg.Done()

	ticker := time.NewTicker(healthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-b.stopCh:
			log.Printf("Stopping health monitor: %s", server.URL)
			return

		case <-ticker.C:
			wasAlive := server.IsAlive()
			isAlive := server.Check()

			if !wasAlive && isAlive {
				log.Printf("BACKEND RECOVERED: %s", server.URL)
			}

			if wasAlive && !isAlive {
				log.Printf("BACKEND FAILED: %s", server.URL)
			}
		}
	}
}

// Close stops and waits for all background health monitors.
func (b *Balancer) Close() {
	b.closeOnce.Do(func() {
		log.Println("Stopping load balancer background workers...")

		close(b.stopCh)
		b.monitorWg.Wait()

		log.Println("All background workers stopped.")
	})
}

func (b *Balancer) Stats() []health.Stats {
	out := make([]health.Stats, len(b.servers))

	for i, server := range b.servers {
		out[i] = server.Stats()
	}

	return out
}

// Least Connections with Round Robin tie-breaking.
func (b *Balancer) selectBackend(
	attempted map[*health.Backend]bool,
) *health.Backend {

	b.selectionMu.Lock()
	defer b.selectionMu.Unlock()

	if len(b.servers) == 0 {
		return nil
	}

	start := atomic.AddUint64(&b.counter, 1) - 1

	var selected *health.Backend
	minConnections := int64(^uint64(0) >> 1)

	for i := 0; i < len(b.servers); i++ {
		index := (start + uint64(i)) % uint64(len(b.servers))
		server := b.servers[index]

		if attempted[server] || !server.IsAlive() {
			continue
		}

		active := server.ActiveConn()

		if selected == nil || active < minConnections {
			selected = server
			minConnections = active
		}
	}

	if selected != nil {
		selected.IncrActiveConn()
	}

	return selected
}

func (b *Balancer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if len(b.servers) == 0 {
		http.Error(w, "No backend servers configured",
			http.StatusServiceUnavailable)
		return
	}

	retryAllowed := r.Method == http.MethodGet ||
		r.Method == http.MethodHead

	attemptLimit := maxAttempts

	if !retryAllowed {
		attemptLimit = 1
	}

	if attemptLimit > len(b.servers) {
		attemptLimit = len(b.servers)
	}

	attempted := make(map[*health.Backend]bool)

	for attempt := 1; attempt <= attemptLimit; attempt++ {
		if r.Context().Err() != nil {
			return
		}

		server := b.selectBackend(attempted)

		if server == nil {
			if attempt == 1 {
				http.Error(w, "No healthy backend available",
					http.StatusServiceUnavailable)
			}
			return
		}

		attempted[server] = true

		func() {
			defer server.DecrActiveConn()

			target, err := url.Parse(server.URL)
			if err != nil {
				server.IncrErrors()
				server.SetAlive(false)

				log.Printf("Invalid backend URL %s: %v", server.URL, err)
				return
			}

			log.Printf(
				"Attempt %d/%d: forwarding to %s (active connections: %d)",
				attempt,
				attemptLimit,
				target.Host,
				server.ActiveConn(),
			)

			proxy := httputil.NewSingleHostReverseProxy(target)

			var proxyErr error

			proxy.ErrorHandler = func(
				rw http.ResponseWriter,
				req *http.Request,
				err error,
			) {
				proxyErr = err
			}

			server.IncrRequests()
			proxy.ServeHTTP(w, r)

			if proxyErr == nil {
				return
			}

			server.IncrErrors()

			log.Printf("Backend %s failed: %v", target.Host, proxyErr)
			server.SetAlive(false)
		}()

		if r.Context().Err() != nil {
			return
		}

		if !serverHealthyForAttempt(attempted) {
			if attempt < attemptLimit {
				log.Println("Retrying with another backend...")
			}
			continue
		}

		return
	}

	http.Error(
		w,
		"Unable to reach a healthy backend",
		http.StatusBadGateway,
	)
}

func serverHealthyForAttempt(
	attempted map[*health.Backend]bool,
) bool {
	for server := range attempted {
		if server.IsAlive() {
			return true
		}
	}

	return false
}
