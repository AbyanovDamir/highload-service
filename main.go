package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

const windowSize = 50

type Metric struct {
	Timestamp int64   `json:"timestamp"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

type Analysis struct {
	Count      uint64  `json:"count"`
	Samples    int     `json:"samples"`
	Mean       float64 `json:"rolling_average"`
	Std        float64 `json:"std_dev"`
	Prediction float64 `json:"prediction_before_event"`
	Z          float64 `json:"z_score"`
	Anomaly    bool    `json:"anomaly"`
	Ready      bool    `json:"ready"`
	Pod        string  `json:"pod"`
}

// Each replica owns a bounded rolling window. Redis stores a per-pod snapshot.
type Analyzer struct {
	mu      sync.RWMutex
	values  [windowSize]float64
	n, next int
	state   Analysis
}

func stats(values []float64) (float64, float64) {
	if len(values) == 0 {
		return 0, 0
	}
	var mean, m2 float64
	for i, v := range values {
		d := v - mean
		mean += d / float64(i+1)
		m2 += d * (v - mean)
	}
	return mean, math.Sqrt(math.Max(0, m2/float64(len(values))))
}

func (a *Analyzer) Push(v float64) Analysis {
	a.mu.Lock()
	defer a.mu.Unlock()
	mean, std := stats(a.values[:a.n])
	ready := a.n == windowSize
	z := 0.0
	anomaly := false
	if ready {
		if std > 1e-9 {
			z = (v - mean) / std
			anomaly = math.Abs(z) > 2
		} else {
			anomaly = math.Abs(v-mean) > 1e-9
		}
	}
	a.values[a.next] = v
	a.next = (a.next + 1) % windowSize
	if a.n < windowSize {
		a.n++
	}
	newMean, newStd := stats(a.values[:a.n])
	a.state = Analysis{Count: a.state.Count + 1, Samples: a.n, Mean: newMean, Std: newStd, Prediction: mean, Z: z, Anomaly: anomaly, Ready: ready, Pod: env("POD_NAME", "local")}
	return a.state
}

func (a *Analyzer) Snapshot() Analysis {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.state
}

func (a *Analyzer) Clone() *Analyzer {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return &Analyzer{values: a.values, n: a.n, next: a.next, state: a.state}
}

func (a *Analyzer) Commit(candidate *Analyzer) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.values, a.n, a.next, a.state = candidate.values, candidate.n, candidate.next, candidate.state
}

type job struct {
	ctx    context.Context
	metric Metric
	reply  chan outcome
}
type outcome struct {
	state Analysis
	err   error
}

type cachedAnalysis struct {
	body    []byte
	expires time.Time
}

type cachePayload struct {
	state   Analysis
	history []Metric
	body    []byte
}

type Service struct {
	l1                    atomic.Pointer[cachedAnalysis]
	pending               atomic.Pointer[cachePayload]
	published             atomic.Uint64
	history               [windowSize]Metric
	historyN, historyNext int
	redis                 *redis.Client
	analyzer              *Analyzer
	jobs                  chan job
	registry              *prometheus.Registry
	requests              *prometheus.CounterVec
	latency               *prometheus.HistogramVec
	processed             prometheus.Counter
	anomalies             prometheus.Counter
	failures              prometheus.Counter
	cache                 *prometheus.CounterVec
	queue                 prometheus.Gauge
	mean                  prometheus.Gauge
	std                   prometheus.Gauge
	cacheLag              prometheus.Gauge
	flushes               prometheus.Counter
	key                   string
}

func NewService(rdb *redis.Client) *Service {
	s := &Service{redis: rdb, analyzer: &Analyzer{state: Analysis{Pod: env("POD_NAME", "local")}}, jobs: make(chan job, 1024), registry: prometheus.NewRegistry(), key: fmt.Sprintf("analysis:%s:%d", env("POD_NAME", "local"), time.Now().UnixNano())}
	s.requests = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "service_http_requests_total", Help: "HTTP requests by route and status"}, []string{"route", "code"})
	s.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "service_http_duration_seconds", Help: "Full handler latency", Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2}}, []string{"route"})
	s.processed = prometheus.NewCounter(prometheus.CounterOpts{Name: "service_processed_total", Help: "Successfully processed metrics"})
	s.anomalies = prometheus.NewCounter(prometheus.CounterOpts{Name: "service_anomalies_total", Help: "Detected outliers after warmup"})
	s.failures = prometheus.NewCounter(prometheus.CounterOpts{Name: "service_redis_errors_total", Help: "Redis failures"})
	s.cache = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "service_cache_total", Help: "Analysis cache reads"}, []string{"result"})
	s.queue = prometheus.NewGauge(prometheus.GaugeOpts{Name: "service_queue_depth", Help: "Pending jobs"})
	s.mean = prometheus.NewGauge(prometheus.GaugeOpts{Name: "service_rolling_average", Help: "Mean of last 50 RPS observations"})
	s.std = prometheus.NewGauge(prometheus.GaugeOpts{Name: "service_std_dev", Help: "Population standard deviation"})
	s.cacheLag = prometheus.NewGauge(prometheus.GaugeOpts{Name: "service_cache_lag_events", Help: "Events processed after last successful Redis snapshot"})
	s.flushes = prometheus.NewCounter(prometheus.CounterOpts{Name: "service_cache_flushes_total", Help: "Successfully published Redis snapshots"})
	s.registry.MustRegister(s.requests, s.latency, s.processed, s.anomalies, s.failures, s.cache, s.queue, s.mean, s.std, s.cacheLag, s.flushes, prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	return s
}

func (s *Service) Worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-s.jobs:
			batch := []job{j}
		gather:
			for len(batch) < 64 {
				select {
				case next := <-s.jobs:
					batch = append(batch, next)
				case <-ctx.Done():
					return
				default:
					break gather
				}
			}
			s.queue.Set(float64(len(s.jobs)))
			s.processBatch(batch)
		}
	}
}

func (s *Service) processBatch(batch []job) {
	validJobs := make([]job, 0, len(batch))
	for _, j := range batch {
		if err := j.ctx.Err(); err != nil {
			j.reply <- outcome{err: err}
		} else {
			validJobs = append(validJobs, j)
		}
	}
	if len(validJobs) == 0 {
		return
	}
	// The actor processes every event, then publishes an immutable cache snapshot.
	candidate := s.analyzer.Clone()
	states := make([]Analysis, 0, len(validJobs))
	for _, j := range validJobs {
		states = append(states, candidate.Push(j.metric.RPS))
		s.history[s.historyNext] = j.metric
		s.historyNext = (s.historyNext + 1) % windowSize
		if s.historyN < windowSize {
			s.historyN++
		}
	}
	last := states[len(states)-1]
	encoded, _ := json.Marshal(last)
	history := make([]Metric, s.historyN)
	for i := range history {
		index := (s.historyNext - s.historyN + i + windowSize) % windowSize
		history[i] = s.history[index]
	}
	s.analyzer.Commit(candidate)
	s.remember(encoded)
	s.pending.Store(&cachePayload{state: last, history: history, body: encoded})
	s.cacheLag.Set(float64(last.Count - s.published.Load()))
	s.mean.Set(last.Mean)
	s.std.Set(last.Std)
	for i, j := range validJobs {
		s.processed.Inc()
		if states[i].Anomaly {
			s.anomalies.Inc()
		}
		j.reply <- outcome{state: states[i]}
	}
}

// Redis is an eventual cache. Its writer coalesces snapshots, never input events.
func (s *Service) Publisher(ctx context.Context) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.publish(ctx)
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			s.publish(flushCtx)
			cancel()
			return
		}
	}
}

func (s *Service) publish(ctx context.Context) {
	payload := s.pending.Load()
	if payload == nil || payload.state.Count <= s.published.Load() {
		return
	}
	raw := make([]any, 0, len(payload.history))
	for _, metric := range payload.history {
		b, _ := json.Marshal(metric)
		raw = append(raw, b)
	}
	c, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	pipe := s.redis.TxPipeline()
	pipe.Del(c, s.key+":history")
	pipe.LPush(c, s.key+":history", raw...)
	pipe.Expire(c, s.key+":history", 5*time.Minute)
	pipe.Set(c, s.key+":latest", raw[len(raw)-1], 5*time.Minute)
	pipe.Set(c, s.key, payload.body, 30*time.Second)
	if _, err := pipe.Exec(c); err != nil {
		s.failures.Inc()
		return
	}
	s.published.Store(payload.state.Count)
	s.flushes.Inc()
	latest := s.pending.Load()
	s.cacheLag.Set(float64(latest.state.Count - payload.state.Count))
}

func (s *Service) remember(body []byte) {
	s.l1.Store(&cachedAnalysis{body: body, expires: time.Now().Add(time.Second)})
}

func (s *Service) cached(now time.Time) ([]byte, bool) {
	entry := s.l1.Load()
	if entry == nil || !now.Before(entry.expires) {
		return nil, false
	}
	return entry.body, true
}

func valid(m Metric) bool {
	return m.Timestamp > 0 && !math.IsNaN(m.CPU) && !math.IsInf(m.CPU, 0) && m.CPU >= 0 && m.CPU <= 100 && !math.IsNaN(m.RPS) && !math.IsInf(m.RPS, 0) && m.RPS >= 0
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Service) ingest(w http.ResponseWriter, r *http.Request) int {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", 405)
		return 405
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var m Metric
	if err := dec.Decode(&m); err != nil {
		http.Error(w, "invalid JSON", 400)
		return 400
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		http.Error(w, "one JSON object required", 400)
		return 400
	}
	if !valid(m) {
		http.Error(w, "invalid timestamp, cpu or rps", 400)
		return 400
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	j := job{ctx: ctx, metric: m, reply: make(chan outcome, 1)}
	select {
	case s.jobs <- j:
		s.queue.Set(float64(len(s.jobs)))
	default:
		http.Error(w, "queue full", 503)
		return 503
	}
	select {
	case out := <-j.reply:
		if out.err != nil {
			http.Error(w, "storage unavailable", 503)
			return 503
		}
		writeJSON(w, 200, out.state)
		return 200
	case <-ctx.Done():
		http.Error(w, "processing timeout", 504)
		return 504
	}
}

func (s *Service) analyze(w http.ResponseWriter, r *http.Request) int {
	if r.Method != http.MethodGet {
		http.Error(w, "GET required", 405)
		return 405
	}
	if r.URL.Query().Get("cache") != "off" {
		if body, ok := s.cached(time.Now()); ok {
			s.cache.WithLabelValues("hit").Inc()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Cache", "L1-HIT")
			_, _ = w.Write(body)
			return 200
		}
		ctx, cancel := context.WithTimeout(r.Context(), 100*time.Millisecond)
		b, err := s.redis.Get(ctx, s.key).Bytes()
		cancel()
		if err == nil {
			s.remember(b)
			s.cache.WithLabelValues("hit").Inc()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Cache", "HIT")
			_, _ = w.Write(b)
			return 200
		}
		s.cache.WithLabelValues("miss").Inc()
		if !errors.Is(err, redis.Nil) {
			s.failures.Inc()
		}
	}
	// Rebuild the same aggregate from persisted history on a cache miss or bypass.
	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	pipe := s.redis.TxPipeline()
	rowsCmd := pipe.LRange(ctx, s.key+":history", 0, windowSize-1)
	stateCmd := pipe.Get(ctx, s.key)
	_, err := pipe.Exec(ctx)
	cancel()
	if err != nil && !errors.Is(err, redis.Nil) {
		s.failures.Inc()
		http.Error(w, "storage unavailable", 503)
		return 503
	}
	rows := rowsCmd.Val()
	values := make([]float64, 0, len(rows))
	for _, row := range rows {
		var metric Metric
		if err := json.Unmarshal([]byte(row), &metric); err != nil {
			http.Error(w, "invalid stored metric", 500)
			return 500
		}
		values = append(values, metric.RPS)
	}
	state := s.analyzer.Snapshot()
	if body, err := stateCmd.Bytes(); err == nil {
		_ = json.Unmarshal(body, &state)
	}
	state.Mean, state.Std = stats(values)
	state.Samples = len(values)
	if r.URL.Query().Get("cache") != "off" {
		b, _ := json.Marshal(state)
		s.remember(b)
	}
	w.Header().Set("X-Cache", "MISS")
	writeJSON(w, 200, state)
	return 200
}

func (s *Service) observe(route string, handler func(http.ResponseWriter, *http.Request) int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		code := handler(w, r)
		s.requests.WithLabelValues(route, strconv.Itoa(code)).Inc()
		s.latency.WithLabelValues(route).Observe(time.Since(start).Seconds())
	}
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ingest", s.observe("ingest", s.ingest))
	mux.HandleFunc("/analyze", s.observe("analyze", s.analyze))
	mux.Handle("/metrics", promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 200*time.Millisecond)
		defer cancel()
		if s.redis.Ping(ctx).Err() != nil {
			http.Error(w, "redis unavailable", 503)
			return
		}
		w.WriteHeader(200)
	})
	return mux
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	rdb := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "127.0.0.1:6379"), Password: os.Getenv("REDIS_PASSWORD"), PoolSize: 32, DialTimeout: time.Second, ReadTimeout: 500 * time.Millisecond, WriteTimeout: 500 * time.Millisecond, MaxRetries: -1, ContextTimeoutEnabled: true})
	defer rdb.Close()
	service := NewService(rdb)
	workerCtx, cancelWorker := context.WithCancel(context.Background())
	defer cancelWorker()
	done := make(chan struct{})
	go func() { defer close(done); service.Worker(workerCtx) }()
	publisherDone := make(chan struct{})
	go func() { defer close(publisherDone); service.Publisher(workerCtx) }()
	srv := &http.Server{Addr: env("LISTEN_ADDR", ":8080"), Handler: service.Handler(), ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 4 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192}
	// Private diagnostics listener: access only through kubectl port-forward.
	debugMux := http.NewServeMux()
	debugMux.HandleFunc("/debug/pprof/", pprof.Index)
	debugMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	debugMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	debugMux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	debugSrv := &http.Server{Addr: ":6060", Handler: debugMux, ReadHeaderTimeout: 2 * time.Second}
	go func() {
		if err := debugSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("debug: %v", err)
		}
	}()
	go func() {
		log.Printf("listening %s redis=%s pod=%s", srv.Addr, env("REDIS_ADDR", "127.0.0.1:6379"), env("POD_NAME", "local"))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Print(err)
			stop()
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Print(fmt.Errorf("shutdown: %w", err))
	}
	_ = debugSrv.Shutdown(shutdownCtx)
	cancelWorker()
	<-done
	<-publisherDone
}
