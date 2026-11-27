package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func envDuration(name string, fallback time.Duration) time.Duration {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}

	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		log.Fatalf("Invalid %s: %s", name, value)
	}

	return duration
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		log.Fatalf("Invalid backend port: %s", port)
	}

	readHeaderTimeout := envDuration("BACKEND_READ_HEADER_TIMEOUT", 5*time.Second)
	readTimeout := envDuration("BACKEND_READ_TIMEOUT", 15*time.Second)
	writeTimeout := envDuration("BACKEND_WRITE_TIMEOUT", 30*time.Second)
	idleTimeout := envDuration("BACKEND_IDLE_TIMEOUT", 60*time.Second)
	shutdownTimeout := envDuration("BACKEND_SHUTDOWN_TIMEOUT", 15*time.Second)

	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w,
			"Hello! Response from backend running on port %s\n", port)
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "OK")
	})

	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
			fmt.Fprintf(w,
				"Slow response from backend running on port %s\n", port)
		case <-r.Context().Done():
			return
		}
	})

	server := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	signalCtx, stopSignals := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stopSignals()

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("Backend server starting on port %s", port)
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case <-signalCtx.Done():
		log.Printf("Backend %s received shutdown signal.", port)

	case err := <-serverErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("Backend server error: %v", err)
		}
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		shutdownTimeout,
	)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Printf("Graceful shutdown failed: %v", err)
		if closeErr := server.Close(); closeErr != nil {
			log.Printf("Forced shutdown error: %v", closeErr)
		}
	}

	log.Printf("Backend %s shutdown complete.", port)
}
