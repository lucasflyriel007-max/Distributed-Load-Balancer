package health

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestBackend_SetAlive_IsAlive(t *testing.T) {
	b := &Backend{URL: "http://example.com"}

	if b.IsAlive() {
		t.Error("expected Alive=false by default")
	}

	b.SetAlive(true)
	if !b.IsAlive() {
		t.Error("expected Alive=true after SetAlive(true)")
	}

	b.SetAlive(false)
	if b.IsAlive() {
		t.Error("expected Alive=false after SetAlive(false)")
	}
}

func TestBackend_Counters(t *testing.T) {
	b := &Backend{URL: "http://example.com"}

	b.IncrRequests()
	b.IncrRequests()
	b.IncrErrors()
	b.IncrActiveConn()
	b.IncrActiveConn()
	b.DecrActiveConn()

	stats := b.Stats()

	if stats.Requests != 2 {
		t.Errorf("expected Requests=2, got %d", stats.Requests)
	}
	if stats.Errors != 1 {
		t.Errorf("expected Errors=1, got %d", stats.Errors)
	}
	if stats.ActiveConn != 1 {
		t.Errorf("expected ActiveConn=1, got %d", stats.ActiveConn)
	}
}

func TestBackend_Check_Healthy(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}))
	defer ts.Close()

	b := &Backend{URL: ts.URL}
	alive := b.Check()

	if !alive {
		t.Error("expected backend to be healthy")
	}
	if !b.IsAlive() {
		t.Error("expected IsAlive() == true")
	}
}

func TestBackend_Check_Unhealthy(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer ts.Close()

	b := &Backend{URL: ts.URL}
	alive := b.Check()

	if alive {
		t.Error("expected backend to be unhealthy")
	}
	if b.IsAlive() {
		t.Error("expected IsAlive() == false")
	}
}

func TestBackend_Check_Unreachable(t *testing.T) {
	b := &Backend{URL: "http://127.0.0.1:1"} // nothing listening
	alive := b.Check()

	if alive {
		t.Error("expected unreachable backend to be unhealthy")
	}
	if b.IsAlive() {
		t.Error("expected IsAlive() == false")
	}
}

func TestBackend_ConcurrentCounters(t *testing.T) {
	b := &Backend{URL: "http://example.com"}
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.IncrRequests()
			b.IncrErrors()
			b.IncrActiveConn()
			b.DecrActiveConn()
		}()
	}
	wg.Wait()

	stats := b.Stats()
	if stats.Requests != 100 {
		t.Errorf("expected 100 requests, got %d", stats.Requests)
	}
	if stats.Errors != 100 {
		t.Errorf("expected 100 errors, got %d", stats.Errors)
	}
	if stats.ActiveConn != 0 {
		t.Errorf("expected ActiveConn=0, got %d", stats.ActiveConn)
	}
}

func TestBackend_Check_Timeout(t *testing.T) {
	// Override client timeout for this test is hard because it's package-level.
	// Instead we just verify the function doesn't hang forever.
	done := make(chan bool, 1)
	go func() {
		b := &Backend{URL: "http://192.0.2.1:9999"} // TEST-NET, should timeout
		b.Check()
		done <- true
	}()

	select {
	case <-done:
		// ok
	case <-time.After(5 * time.Second):
		t.Error("Check() took too long (possible hang)")
	}
}