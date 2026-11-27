package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"distributed-lb/internal/balancer"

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

	backendAlive = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "backend_health",
			Help: "Backend health: 1 means healthy, 0 means unhealthy.",
		},
		[]string{"backend"},
	)

	backendRequests = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "backend_requests",
			Help: "Cumulative requests forwarded to each backend.",
		},
		[]string{"backend"},
	)

	backendErrors = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "backend_errors",
			Help: "Cumulative backend errors.",
		},
		[]string{"backend"},
	)

	activeConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "backend_active_connections",
			Help: "Current active connections per backend.",
		},
		[]string{"backend"},
	)
)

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

		recorder := &responseRecorder{
			ResponseWriter: w,
		}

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
	prometheus.MustRegister(
		httpRequests,
		httpDuration,
		backendAlive,
		backendRequests,
		backendErrors,
		activeConnections,
	)

	backends := []string{
		"http://backend1:8081",
		"http://backend2:8082",
		"http://backend3:8083",
	}

	lb, err := balancer.New(backends)
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()

	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(lb.Stats())
	})

	mux.Handle("/metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, stats := range lb.Stats() {
			backend := stats.URL

			healthValue := 0.0
			if stats.Alive {
				healthValue = 1.0
			}

			backendAlive.WithLabelValues(backend).Set(healthValue)
			backendRequests.WithLabelValues(backend).Set(float64(stats.Requests))
			backendErrors.WithLabelValues(backend).Set(float64(stats.Errors))
			activeConnections.WithLabelValues(backend).Set(float64(stats.ActiveConn))
		}

		promhttp.Handler().ServeHTTP(w, r)
	}))

	mux.Handle("/", instrument(lb))

	server := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	signalCtx, stopSignals := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stopSignals()

	serverErrors := make(chan error, 1)

	go func() {
		log.Println("Load balancer starting on :8080")
		log.Println("Metrics available on :8080/metrics")
		log.Println("Statistics available on :8080/stats")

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
		15*time.Second,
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
