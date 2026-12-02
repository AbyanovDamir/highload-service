package main

import (
	"context"
	"encoding/json"
	"github.com/redis/go-redis/v9"
	"math"
	"math/rand"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestWindowAndConstantAnomaly(t *testing.T) {
	a := &Analyzer{}
	for i := 0; i < 50; i++ {
		if a.Push(500).Anomaly {
			t.Fatal("warmup anomaly")
		}
	}
	s := a.Push(900)
	if !s.Ready || !s.Anomaly || s.Prediction != 500 || s.Samples != 50 {
		t.Fatalf("unexpected %+v", s)
	}
	for i := 0; i < 50; i++ {
		a.Push(100)
	}
	if a.Snapshot().Mean != 100 {
		t.Fatal("old samples retained")
	}
}

func TestSyntheticQuality(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	a := &Analyzer{}
	tp, tn, fp, fn, forecastOK, normalCount, forecastAll := 0, 0, 0, 0, 0, 0, 0
	var mapeAll float64
	sumAPE := 0.0
	// 5% isolated high outliers. Warmup and each scored prediction precede insertion.
	for i := 0; i < 10050; i++ {
		label := i >= 50 && i%20 == 0
		v := 500 + 30*rng.NormFloat64()
		if label {
			v = 900 + 20*rng.NormFloat64()
		}
		s := a.Push(v)
		if !s.Ready {
			continue
		}
		apeAll := math.Abs(v-s.Prediction) / v
		mapeAll += apeAll
		if apeAll <= .10 {
			forecastAll++
		}
		if label && s.Anomaly {
			tp++
		}
		if label && !s.Anomaly {
			fn++
		}
		if !label && s.Anomaly {
			fp++
		}
		if !label && !s.Anomaly {
			tn++
		}
		if !label {
			ape := math.Abs(v-s.Prediction) / v
			sumAPE += ape
			normalCount++
			if ape <= .10 {
				forecastOK++
			}
		}
	}
	result := map[string]any{"seed": 42, "events": 10050, "warmup": 50, "tp": tp, "tn": tn, "fp": fp, "fn": fn, "accuracy": float64(tp+tn) / 10000, "precision": float64(tp) / float64(tp+fp), "recall": float64(tp) / float64(tp+fn), "false_positive_rate": float64(fp) / float64(fp+tn), "forecast_within_10pct_normal": float64(forecastOK) / float64(normalCount), "mape_normal": sumAPE / float64(normalCount), "forecast_within_10pct_all": float64(forecastAll) / 10000, "mape_all": mapeAll / 10000}
	b, _ := json.Marshal(result)
	t.Log(string(b))
	if result["accuracy"].(float64) <= .7 || result["false_positive_rate"].(float64) >= .1 || result["forecast_within_10pct_all"].(float64) <= .7 {
		t.Fatal("quality target failed")
	}
}

func TestHTTPValidation(t *testing.T) {
	s := NewService(nil)
	for _, body := range []string{`{}`, `{"timestamp":1,"cpu":101,"rps":1}`, `{"timestamp":1,"cpu":1,"rps":-1}`, `{"timestamp":1,"cpu":1,"rps":1} {}`, `{"timestamp":1,"cpu":1,"rps":1,"extra":1}`} {
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequest("POST", "/ingest", strings.NewReader(body)))
		if w.Code != 400 {
			t.Fatalf("body %s code %d", body, w.Code)
		}
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/ingest", nil))
	if w.Code != 405 {
		t.Fatal(w.Code)
	}
}

func TestConcurrentSnapshots(t *testing.T) {
	a := &Analyzer{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 10000; i++ {
			a.Push(float64(i))
		}
	}()
	for i := 0; i < 10000; i++ {
		_ = a.Snapshot()
	}
	<-done
	if a.Snapshot().Count != 10000 {
		t.Fatal("count")
	}
}

func TestNormalFalsePositives(t *testing.T) {
	a := &Analyzer{}
	rng := rand.New(rand.NewSource(43))
	fp, scored := 0, 0
	for i := 0; i < 10050; i++ {
		s := a.Push(500 + 30*rng.NormFloat64())
		if s.Ready {
			scored++
			if s.Anomaly {
				fp++
			}
		}
	}
	rate := float64(fp) / float64(scored)
	t.Logf("normal_only events=%d false_positives=%d false_positive_rate=%.6f", scored, fp, rate)
	if rate >= .1 {
		t.Fatal("false positive rate")
	}
}

func TestSpeculativeBatchCommit(t *testing.T) {
	a := &Analyzer{}
	a.Push(500)
	candidate := a.Clone()
	candidate.Push(900)
	if a.Snapshot().Count != 1 {
		t.Fatal("speculative state leaked")
	}
	a.Commit(candidate)
	if a.Snapshot().Count != 2 || a.Snapshot().Mean != 700 {
		t.Fatal("incorrect commit")
	}
}

func TestCacheFreshnessAndHTTP(t *testing.T) {
	s := NewService(nil)
	now := time.Now()
	if _, ok := s.cached(now); ok {
		t.Fatal("unexpected cold cache hit")
	}
	s.remember([]byte(`{"count":50}`))
	if _, ok := s.cached(now.Add(2 * time.Second)); ok {
		t.Fatal("expired cache served")
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/analyze", nil))
	if w.Code != 200 || w.Header().Get("X-Cache") != "L1-HIT" || w.Body.String() != `{"count":50}` {
		t.Fatalf("unexpected cached response: %d %s", w.Code, w.Body.String())
	}
}

func TestActorProcessesEveryEventAndCopiesHistory(t *testing.T) {
	s := NewService(nil)
	var first *cachePayload
	for batch := 0; batch < 2; batch++ {
		jobs := make([]job, 50)
		for i := range jobs {
			jobs[i] = job{ctx: context.Background(), metric: Metric{Timestamp: int64(batch*50 + i + 1), CPU: 45, RPS: 500}, reply: make(chan outcome, 1)}
		}
		s.processBatch(jobs)
		for i, j := range jobs {
			out := <-j.reply
			if out.err != nil || out.state.Count != uint64(batch*50+i+1) {
				t.Fatal("event was not processed")
			}
		}
		if batch == 0 {
			first = s.pending.Load()
		}
	}
	last := s.pending.Load()
	if first.history[0].Timestamp != 1 || first.history[49].Timestamp != 50 {
		t.Fatal("published history mutated")
	}
	if len(last.history) != 50 || last.history[0].Timestamp != 51 || last.history[49].Timestamp != 100 || last.state.Count != 100 {
		t.Fatal("invalid rolling history")
	}
}

func TestRedisSnapshotIntegration(t *testing.T) {
	address := os.Getenv("REDIS_TEST_ADDR")
	if address == "" {
		t.Skip("set REDIS_TEST_ADDR for real Redis integration")
	}
	rdb := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1, DialTimeout: time.Second, ReadTimeout: 500 * time.Millisecond, WriteTimeout: 500 * time.Millisecond, ContextTimeoutEnabled: true})
	s := NewService(rdb)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{}, 2)
	go func() { s.Worker(ctx); done <- struct{}{} }()
	go func() { s.Publisher(ctx); done <- struct{}{} }()
	defer func() {
		cancel()
		<-done
		<-done
		rdb.Del(context.Background(), s.key, s.key+":history", s.key+":latest")
		rdb.Close()
	}()
	var wg sync.WaitGroup
	for worker := 0; worker < 10; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				w := httptest.NewRecorder()
				s.Handler().ServeHTTP(w, httptest.NewRequest("POST", "/ingest", strings.NewReader(`{"timestamp":1,"cpu":45,"rps":500}`)))
				if w.Code != 200 {
					t.Errorf("ingest: %d", w.Code)
				}
			}
		}()
	}
	wg.Wait()
	deadline := time.Now().Add(5 * time.Second)
	for s.published.Load() != 200 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if s.published.Load() != 200 {
		t.Fatal("cache did not converge to all processed events")
	}
	var state Analysis
	b, err := rdb.Get(ctx, s.key).Bytes()
	if err != nil || json.Unmarshal(b, &state) != nil || state.Count != 200 || state.Mean != 500 || state.Samples != 50 {
		t.Fatalf("invalid Redis snapshot: %s %v", b, err)
	}
	if n := rdb.LLen(ctx, s.key+":history").Val(); n != 50 {
		t.Fatalf("history length %d", n)
	}
}
