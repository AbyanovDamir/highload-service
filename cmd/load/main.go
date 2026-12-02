// Fixed arrival rate generator. Run inside the cluster against the Service.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://go-service.highload.svc.cluster.local/ingest", "endpoint")
	rate := flag.Int("rate", 1000, "requests per second")
	duration := flag.Duration("duration", 5*time.Minute, "duration")
	workers := flag.Int("workers", 128, "concurrent clients")
	out := flag.String("out", "", "optional output JSON file")
	method := flag.String("method", "POST", "HTTP method POST or GET")
	hostHeader := flag.String("host-header", "", "optional HTTP Host for Ingress")
	flag.Parse()
	if *rate <= 0 || *workers <= 0 || *duration <= 0 {
		panic("positive rate, workers, duration required")
	}
	transport := &http.Transport{MaxIdleConns: *workers, MaxIdleConnsPerHost: *workers, MaxConnsPerHost: *workers, IdleConnTimeout: 30 * time.Second}
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second}
	jobs := make(chan int, *rate*2)
	var mu sync.Mutex
	var wg sync.WaitGroup
	latencies := make([]float64, 0, int(duration.Seconds())**rate)
	status := map[int]int{}
	success, failed, dropped := 0, 0, 0
	start := time.Now()
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				rps := 500.0
				// Mix event IDs so periodic outliers do not align with replica count.
				value := uint64(i) + 0x9e3779b97f4a7c15
				value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
				value = (value ^ (value >> 27)) * 0x94d049bb133111eb
				value ^= value >> 31
				if value%100 < 5 {
					rps = 900
				}
				payload := fmt.Sprintf(`{"timestamp":%d,"cpu":45,"rps":%.1f}`, time.Now().Unix(), rps)
				before := time.Now()
				var req *http.Request
				if *method == http.MethodGet {
					req, _ = http.NewRequest(http.MethodGet, *url, nil)
				} else {
					req, _ = http.NewRequest(http.MethodPost, *url, bytes.NewBufferString(payload))
					req.Header.Set("Content-Type", "application/json")
				}
				if *hostHeader != "" {
					req.Host = *hostHeader
				}
				resp, err := client.Do(req)
				code := 0
				if err == nil { // Read fully so keepalive connections are reused.
					var value any
					_ = json.NewDecoder(resp.Body).Decode(&value)
					code = resp.StatusCode
					resp.Body.Close()
				}
				ms := float64(time.Since(before).Nanoseconds()) / 1e6
				mu.Lock()
				status[code]++
				if code == 200 {
					success++
					latencies = append(latencies, ms)
				} else {
					failed++
				}
				mu.Unlock()
			}
		}()
	}
	total := int(duration.Seconds() * float64(*rate))
	for i := 0; i < total; i++ {
		due := start.Add(time.Duration(float64(i) / float64(*rate) * float64(time.Second)))
		if wait := time.Until(due); wait > 0 {
			time.Sleep(wait)
		}
		select {
		case jobs <- i:
		default:
			dropped++
		}
		if i > 0 && i%(*rate*30) == 0 {
			mu.Lock()
			fmt.Printf("elapsed=%.0fs success=%d errors=%d dropped=%d\n", time.Since(start).Seconds(), success, failed, dropped)
			mu.Unlock()
		}
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	sort.Float64s(latencies)
	pct := func(p float64) float64 {
		if len(latencies) == 0 {
			return 0
		}
		return latencies[int(float64(len(latencies)-1)*p)]
	}
	var sumLatency float64
	for _, value := range latencies {
		sumLatency += value
	}
	meanLatency := 0.0
	if len(latencies) > 0 {
		meanLatency = sumLatency / float64(len(latencies))
	}
	result := map[string]any{"target_rps": *rate, "duration_seconds": duration.Seconds(), "elapsed_seconds": elapsed, "offered": total, "success": success, "errors": failed, "dropped": dropped, "success_rps": float64(success) / elapsed, "success_ratio": float64(success) / float64(total), "p50_ms": pct(.5), "p95_ms": pct(.95), "p99_ms": pct(.99), "mean_ms": meanLatency, "status": status, "url": *url, "method": *method, "host_header": *hostHeader}
	b, _ := json.MarshalIndent(result, "", "  ")
	fmt.Println(string(b))
	if *out != "" {
		if err := os.WriteFile(*out, b, 0644); err != nil {
			panic(err)
		}
	}
	if failed > 0 || dropped > 0 || float64(success)/float64(total) < .99 {
		os.Exit(1)
	}
}
