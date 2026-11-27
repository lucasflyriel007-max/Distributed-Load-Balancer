package balancer

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func startMockBackend(t *testing.T, status int, body string, delay time.Duration) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if delay > 0 {
			time.Sleep(delay)
		}
		if r.URL.Path == "/health" {
			w.WriteHeader(status)
			w.Write([]byte("OK"))
			return
		}
		w.WriteHeader(status)
		w.Write([]byte(body))
	}))
}

func TestNew_InvalidURL(t *testing.T) {
	_, err := New([]string{"not-a-url"})
	if err == nil {
		t.Error("expected error for invalid URL")
	}
}

func TestNew_EmptyBackends(t *testing.T) {
	lb, err := New([]string{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer lb.Close()

	req := httptest.NewRequest("GET", "/", nil)
	rr := httptest.NewRecorder()
	lb.ServeHTTP(rr, req)

	if rr.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503, got %d", rr.Code)
	}
}

func TestBalancer_BasicProxy(t *testing.T) {
	backend := startMockBackend(t, http.StatusOK, "hello from backend", 0)
	defer backend.Close()

	lb, err := New([]string{backend.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer lb.Close()

	// Wait a bit for health check
	time.Sleep(100 * time.Millisecond)

	req := httptest.NewRequest("GET", "/", nil)
	rr := httptest.NewRecorder()
	lb.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "hello from backend") {
		t.Errorf("unexpected body: %s", rr.Body.String())
	}
}

func TestBalancer_LeastConnections(t *testing.T) {
	var hits1, hits2 int64

	b1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(200)
			return
		}
		atomic.AddInt64(&hits1, 1)
		time.Sleep(50 * time.Millisecond) // hold connection a bit
		w.Write([]byte("b1"))
	}))
	defer b1.Close()

	b2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(200)
			return
		}
		atomic.AddInt64(&hits2, 1)
		w.Write([]byte("b2"))
	}))
	defer b2.Close()

	lb, err := New([]string{b1.URL, b2.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer lb.Close()

	time.Sleep(150 * time.Millisecond) // let health checks pass

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest("GET", "/", nil)
			rr := httptest.NewRecorder()
			lb.ServeHTTP(rr, req)
		}()
	}
	wg.Wait()

	h1 := atomic.LoadInt64(&hits1)
	h2 := atomic.LoadInt64(&hits2)

	t.Logf("hits backend1=%d backend2=%d", h1, h2)

	// Both should receive some traffic
	if h1 == 0 || h2 == 0 {
		t.Error("expected both backends to receive traffic")
	}
}

func TestBalancer_UnhealthyBackendSkipped(t *testing.T) {
	good := startMockBackend(t, http.StatusOK, "good", 0)
	defer good.Close()

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(500)
	}))
	defer bad.Close()

	lb, err := New([]string{bad.URL, good.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer lb.Close()

	time.Sleep(200 * time.Millisecond)

	for i := 0; i < 5; i++ {
		req := httptest.NewRequest("GET", "/", nil)
		rr := httptest.NewRecorder()
		lb.ServeHTTP(rr, req)

		if rr.Code != 200 {
			t.Errorf("request %d: expected 200, got %d", i, rr.Code)
		}
		if !strings.Contains(rr.Body.String(), "good") {
			t.Errorf("request %d: expected response from good backend", i)
		}
	}
}

func TestBalancer_RetryOnFailure(t *testing.T) {
	var attempts int64

	failThenOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(200)
			return
		}
		n := atomic.AddInt64(&attempts, 1)
		if n == 1 {
			// Simulate connection failure by closing
			hj, ok := w.(http.Hijacker)
			if ok {
				conn, _, _ := hj.Hijack()
				conn.Close()
			}
			return
		}
		w.WriteHeader(200)
		w.Write([]byte("recovered"))
	}))
	defer failThenOK.Close()

	good := startMockBackend(t, http.StatusOK, "always-good", 0)
	defer good.Close()

	lb, err := New([]string{failThenOK.URL, good.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer lb.Close()

	time.Sleep(150 * time.Millisecond)

	req := httptest.NewRequest("GET", "/", nil)
	rr := httptest.NewRecorder()
	lb.ServeHTTP(rr, req)

	// Should succeed via retry or the second backend
	if rr.Code != 200 {
		t.Errorf("expected 200 after retry, got %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestBalancer_Stats(t *testing.T) {
	backend := startMockBackend(t, http.StatusOK, "ok", 0)
	defer backend.Close()

	lb, err := New([]string{backend.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer lb.Close()

	time.Sleep(100 * time.Millisecond)

	req := httptest.NewRequest("GET", "/", nil)
	rr := httptest.NewRecorder()
	lb.ServeHTTP(rr, req)

	stats := lb.Stats()
	if len(stats) != 1 {
		t.Fatalf("expected 1 stat entry, got %d", len(stats))
	}
	if stats[0].Requests < 1 {
		t.Error("expected at least 1 request counted")
	}
}

func TestBalancer_NoHealthyBackends(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer bad.Close()

	lb, err := New([]string{bad.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer lb.Close()

	time.Sleep(150 * time.Millisecond)

	req := httptest.NewRequest("GET", "/", nil)
	rr := httptest.NewRecorder()
	lb.ServeHTTP(rr, req)

	if rr.Code != http.StatusServiceUnavailable && rr.Code != http.StatusBadGateway {
		t.Errorf("expected 503 or 502, got %d", rr.Code)
	}
}

func TestBalancer_ConcurrentRequests(t *testing.T) {
	backend := startMockBackend(t, http.StatusOK, "ok", 0)
	defer backend.Close()

	lb, err := New([]string{backend.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer lb.Close()

	time.Sleep(100 * time.Millisecond)

	var wg sync.WaitGroup
	var success int64

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest("GET", "/", nil)
			rr := httptest.NewRecorder()
			lb.ServeHTTP(rr, req)
			if rr.Code == 200 {
				atomic.AddInt64(&success, 1)
			}
		}()
	}
	wg.Wait()

	if success != 50 {
		t.Errorf("expected 50 successful requests, got %d", success)
	}
}

func TestBalancer_Close(t *testing.T) {
	backend := startMockBackend(t, http.StatusOK, "ok", 0)
	defer backend.Close()

	lb, err := New([]string{backend.URL})
	if err != nil {
		t.Fatal(err)
	}

	// Close should not panic and should be idempotent
	lb.Close()
	lb.Close()
}