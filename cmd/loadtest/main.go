
package main

import (
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	totalRequests = 1000
	workers       = 100
	targetURL     = "http://localhost:8080"
)

func main() {
	var successful int64
	var failed int64

	var wg sync.WaitGroup

	client := &http.Client{
		Timeout: 5 * time.Second,
	}

	start := time.Now()

	jobs := make(chan int, totalRequests)

	// Create workers
	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for range jobs {
				resp, err := client.Get(targetURL)

				if err != nil {
					atomic.AddInt64(&failed, 1)
					continue
				}

				resp.Body.Close()

				if resp.StatusCode == http.StatusOK {
					atomic.AddInt64(&successful, 1)
				} else {
					atomic.AddInt64(&failed, 1)
				}
			}
		}()
	}

	// Submit requests
	for i := 0; i < totalRequests; i++ {
		jobs <- i
	}

	close(jobs)

	wg.Wait()

	duration := time.Since(start)
	rps := float64(successful) / duration.Seconds()

	fmt.Println("\n========== LOAD TEST RESULTS ==========")
	fmt.Printf("Total Requests:     %d\n", totalRequests)
	fmt.Printf("Concurrent Workers: %d\n", workers)
	fmt.Printf("Successful:         %d\n", successful)
	fmt.Printf("Failed:             %d\n", failed)
	fmt.Printf("Duration:           %v\n", duration)
	fmt.Printf("Requests/Second:    %.2f\n", rps)
	fmt.Println("=======================================")
}
