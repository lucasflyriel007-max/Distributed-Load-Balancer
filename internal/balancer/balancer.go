package balancer

import (
	"context"
	"errors"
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

type Options struct {
	MaxAttempts         int
	HealthCheckInterval time.Duration
	HealthCheckTimeout  time.Duration

	// OnAttempt is optional. It is called after every backend attempt
	// (not for client disconnects).
	OnAttempt func(backend string, duration time.Duration, failed bool)
}

func DefaultOptions() Options {
	return Options{
		MaxAttempts:         3,
		HealthCheckInterval: 3 * time.Second,
		HealthCheckTimeout:  2 * time.Second,
	}
}

type statusError struct{ code int }

func (e *statusError) Error() string {
	return fmt.Sprintf("backend returned status %d", e.code)
}

type Balancer struct {
	servers   []*health.Backend
	options   Options
	transport *http.Transport

	counter uint64

	selectionMu sync.Mutex
	stopCh      chan struct{}
	monitorWg   sync.WaitGroup
	closeOnce   sync.Once
}

func New(backendURLs []string) (*Balancer, error) {
	return NewWithOptions(backendURLs, DefaultOptions())
}

func NewWithOptions(
	backendURLs []string,
	options Options,
) (*Balancer, error) {
	if options.MaxAttempts < 1 {
		return nil, fmt.Errorf("max attempts must be at least 1")
	}

	if options.HealthCheckInterval <= 0 ||
		options.HealthCheckTimeout <= 0 {
		return nil, fmt.Errorf("health check durations must be positive")
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 256
	transport.MaxIdleConnsPerHost = 64
	transport.IdleConnTimeout = 90 * time.Second
	transport.ResponseHeaderTimeout = 30 * time.Second

	b := &Balancer{
		stopCh:    make(chan struct{}),
		options:   options,
		transport: transport,
	}

	for _, address := range backendURLs {
		target, err := url.ParseRequestURI(address)
		if err != nil || target.Hostname() == "" ||
			target.Port() == "" ||
			(target.Scheme != "http" && target.Scheme != "https") {
			return nil, fmt.Errorf("invalid backend URL: %s", address)
		}

		backend := &health.Backend{URL: address}

		alive := backend.CheckWithTimeout(options.HealthCheckTimeout)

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

	ticker := time.NewTicker(b.options.HealthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-b.stopCh:
			log.Printf("Stopping health monitor: %s", server.URL)
			return

		case <-ticker.C:
			wasAlive := server.IsAlive()
			isAlive := server.CheckWithTimeout(
				b.options.HealthCheckTimeout,
			)

			if !wasAlive && isAlive {
				log.Printf("BACKEND RECOVERED: %s", server.URL)
			}

			if wasAlive && !isAlive {
				log.Printf("BACKEND FAILED: %s", server.URL)
			}
		}
	}
}

func (b *Balancer) Close() {
	b.closeOnce.Do(func() {
		log.Println("Stopping load balancer background workers...")
		close(b.stopCh)
		b.monitorWg.Wait()
		b.transport.CloseIdleConnections()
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

	attemptLimit := b.options.MaxAttempts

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
			} else {
				http.Error(w, "Unable to reach a healthy backend",
					http.StatusBadGateway)
			}
			return
		}

		attempted[server] = true

		var proxyErr error
		clientGone := false

		func() {
			defer server.DecrActiveConn()

			target, err := url.Parse(server.URL)
			if err != nil {
				proxyErr = err
				server.IncrErrors()
				server.SetAlive(false)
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
			proxy.Transport = b.transport

			// Returning an error here happens before anything is written
			// to the client, so GET/HEAD requests can be retried.
			proxy.ModifyResponse = func(resp *http.Response) error {
				switch resp.StatusCode {
				case http.StatusBadGateway,
					http.StatusServiceUnavailable,
					http.StatusGatewayTimeout:
					return &statusError{code: resp.StatusCode}
				}
				return nil
			}

			proxy.ErrorHandler = func(
				_ http.ResponseWriter,
				_ *http.Request,
				err error,
			) {
				proxyErr = err
			}

			server.IncrRequests()

			start := time.Now()
			proxy.ServeHTTP(w, r)
			elapsed := time.Since(start)

			clientGone = r.Context().Err() != nil ||
				errors.Is(proxyErr, context.Canceled)

			if clientGone {
				// Client hung up: not the backend's fault.
				return
			}

			failed := proxyErr != nil

			if b.options.OnAttempt != nil {
				b.options.OnAttempt(server.URL, elapsed, failed)
			}

			if failed {
				server.IncrErrors()

				var se *statusError
				if !errors.As(proxyErr, &se) {
					// Transport failure: take it out of rotation until
					// the next health check. A 5xx alone does not.
					server.SetAlive(false)
				}

				log.Printf("Backend %s failed: %v", target.Host, proxyErr)
			}
		}()

		if clientGone || proxyErr == nil {
			return
		}

		if attempt < attemptLimit {
			log.Println("Retrying with another backend...")
		}
	}

	http.Error(
		w,
		"Unable to reach a healthy backend",
		http.StatusBadGateway,
	)
}
