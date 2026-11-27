package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"distributed-lb/internal/balancer"
	"distributed-lb/internal/config"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	httpRequests = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total HTTP requests handled by the load balancer.",
		},
		[]string{"method", "status"},
	)

	httpDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method"},
	)

	backendDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "backend_request_duration_seconds",
			Help:    "Duration of individual attempts against a backend.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"backend"},
	)
)

// backendCollector exposes per-backend state at scrape time.
type backendCollector struct {
	lb       *balancer.Balancer
	health   *prometheus.Desc
	requests *prometheus.Desc
	errors   *prometheus.Desc
	active   *prometheus.Desc
}

func newBackendCollector(lb *balancer.Balancer) *backendCollector {
	labels := []string{"backend"}

	return &backendCollector{
		lb: lb,
		health: prometheus.NewDesc("backend_health",
			"Backend health: 1 means healthy, 0 means unhealthy.",
			labels, nil),
		requests: prometheus.NewDesc("backend_requests",
			"Total requests forwarded to each backend.",
			labels, nil),
		errors: prometheus.NewDesc("backend_errors",
			"Total backend errors (transport failures and 502/503/504).",
			labels, nil),
		active: prometheus.NewDesc("backend_active_connections",
			"Current active connections per backend.",
			labels, nil),
	}
}

func (c *backendCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.health
	ch <- c.requests
	ch <- c.errors
	ch <- c.active
}

func (c *backendCollector) Collect(ch chan<- prometheus.Metric) {
	for _, s := range c.lb.Stats() {
		alive := 0.0
		if s.Alive {
			alive = 1.0
		}

		ch <- prometheus.MustNewConstMetric(
			c.health, prometheus.GaugeValue, alive, s.URL)
		ch <- prometheus.MustNewConstMetric(
			c.requests, prometheus.CounterValue, float64(s.Requests), s.URL)
		ch <- prometheus.MustNewConstMetric(
			c.errors, prometheus.CounterValue, float64(s.Errors), s.URL)
		ch <- prometheus.MustNewConstMetric(
			c.active, prometheus.GaugeValue, float64(s.ActiveConn), s.URL)
	}
}

type responseRecorder struct {
	http.ResponseWriter
	status int
}

func (r *responseRecorder) WriteHeader(status int) {
	if r.status != 0 {
		return
	}

	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *responseRecorder) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.WriteHeader(http.StatusOK)
	}

	return r.ResponseWriter.Write(data)
}

func (r *responseRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		recorder := &responseRecorder{ResponseWriter: w}

		next.ServeHTTP(recorder, r)

		status := recorder.status
		if status == 0 {
			status = http.StatusOK
		}

		httpRequests.WithLabelValues(
			r.Method,
			strconv.Itoa(status),
		).Inc()

		httpDuration.WithLabelValues(r.Method).
			Observe(time.Since(start).Seconds())
	})
}

func main() {
	prometheus.MustRegister(httpRequests, httpDuration, backendDuration)

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("failed to load configuration: %v", err)
	}

	opts := balancer.Options{
		MaxAttempts:         cfg.Balancer.MaxAttempts,
		HealthCheckInterval: cfg.Balancer.HealthCheckInterval.Value(),
		HealthCheckTimeout:  cfg.Balancer.HealthCheckTimeout.Value(),
		OnAttempt: func(backend string, d time.Duration, failed bool) {
			backendDuration.WithLabelValues(backend).Observe(d.Seconds())
		},
	}

	lb, err := balancer.NewWithOptions(cfg.Backends, opts)
	if err != nil {
		log.Fatal(err)
	}

	prometheus.MustRegister(newBackendCollector(lb))

	mux := http.NewServeMux()

	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(lb.Stats())
	})

	mux.Handle("/metrics", promhttp.Handler())
	mux.Handle("/", instrument(lb))

	addr := fmt.Sprintf(":%d", cfg.Server.Port)

	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: cfg.Timeouts.ReadHeader.Value(),
		ReadTimeout:       cfg.Timeouts.Read.Value(),
		WriteTimeout:      cfg.Timeouts.Write.Value(),
		IdleTimeout:       cfg.Timeouts.Idle.Value(),
	}

	signalCtx, stopSignals := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stopSignals()

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("Load balancer starting on %s", addr)
		log.Printf("Metrics available on %s/metrics", addr)
		log.Printf("Statistics available on %s/stats", addr)
		log.Printf("Loaded %d backends", len(cfg.Backends))

		serverErrors <- server.ListenAndServe()
	}()

	select {
	case <-signalCtx.Done():
		log.Println("Shutdown signal received.")

	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Printf("HTTP server error: %v", err)
		}
	}

	log.Println("Starting graceful shutdown...")

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		cfg.Server.ShutdownTimeout.Value(),
	)

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Graceful shutdown failed: %v", err)

		if closeErr := server.Close(); closeErr != nil {
			log.Printf("Forced server close error: %v", closeErr)
		}
	}

	cancel()

	lb.Close()

	log.Println("Load balancer shutdown complete.")
}
