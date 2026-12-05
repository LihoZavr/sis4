package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

type sample struct {
	latency time.Duration
	status  int
}
type report struct {
	Workload        string      `json:"workload"`
	Requests        int         `json:"requests"`
	Concurrency     int         `json:"concurrency"`
	TargetRPS       int         `json:"target_rps"`
	Keyspace        int         `json:"keyspace"`
	DurationSeconds float64     `json:"duration_seconds"`
	Successes       int         `json:"successes"`
	Errors          map[int]int `json:"errors_by_status"`
	SuccessRPS      float64     `json:"success_rps"`
	P50Ms           float64     `json:"p50_ms"`
	P95Ms           float64     `json:"p95_ms"`
	P99Ms           float64     `json:"p99_ms"`
	MaxMs           float64     `json:"max_ms"`
}

func main() {
	base := flag.String("url", "http://127.0.0.1:8088", "API base URL")
	workload := flag.String("workload", "get", "get, list, or search")
	n := flag.Int("n", 10000, "total requests")
	c := flag.Int("c", 64, "workers")
	rate := flag.Int("rate", 1000, "request starts per second; 0 means closed loop")
	keys := flag.Int("keys", 100, "unique product IDs in get workload")
	out := flag.String("out", "", "JSON output path")
	flag.Parse()
	if *n < 1 || *c < 1 || *rate < 0 || *keys < 1 || (*workload != "get" && *workload != "list" && *workload != "search") {
		fmt.Fprintln(os.Stderr, "invalid arguments")
		os.Exit(2)
	}
	client := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{MaxIdleConns: *c, MaxIdleConnsPerHost: *c, MaxConnsPerHost: *c}}
	defer client.CloseIdleConnections()
	jobs := make(chan int, *c)
	samples := make(chan sample, *n)
	var wg sync.WaitGroup
	for worker := 0; worker < *c; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				path := "/api/v1/products?limit=20"
				if *workload == "get" {
					path = fmt.Sprintf("/api/v1/products/%d", (i*7919)%*keys+1)
				}
				if *workload == "search" {
					path = "/api/v1/products?q=Product%2005"
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, *base+path, nil)
				start := time.Now()
				resp, err := client.Do(req)
				status := 0
				if err == nil {
					status = resp.StatusCode
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				samples <- sample{latency: time.Since(start), status: status}
				cancel()
			}
		}()
	}
	started := time.Now()
	for i := 0; i < *n; i++ {
		if *rate > 0 {
			deadline := started.Add(time.Duration(int64(i) * int64(time.Second) / int64(*rate)))
			if delay := time.Until(deadline); delay > 0 {
				time.Sleep(delay)
			}
		}
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	close(samples)
	r := report{Workload: *workload, Requests: *n, Concurrency: *c, TargetRPS: *rate, Keyspace: *keys, DurationSeconds: time.Since(started).Seconds(), Errors: map[int]int{}}
	latencies := make([]time.Duration, 0, *n)
	for s := range samples {
		if s.status == 200 {
			r.Successes++
			latencies = append(latencies, s.latency)
		} else {
			r.Errors[s.status]++
		}
	}
	r.SuccessRPS = float64(r.Successes) / r.DurationSeconds
	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		percentile := func(p float64) float64 {
			index := int(float64(len(latencies)-1)*p + 0.999999)
			return float64(latencies[index].Microseconds()) / 1000
		}
		r.P50Ms = percentile(.50)
		r.P95Ms = percentile(.95)
		r.P99Ms = percentile(.99)
		r.MaxMs = float64(latencies[len(latencies)-1].Microseconds()) / 1000
	}
	data, _ := json.MarshalIndent(r, "", "  ")
	data = append(data, '\n')
	if *out == "" {
		fmt.Print(string(data))
	} else if err := os.WriteFile(*out, data, 0644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
