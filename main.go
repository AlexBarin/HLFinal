package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	// Statistical analytics settings.
	defaultWindow     = 50
	anomalyThresholdZ = 2.0

	// In-memory limits.
	bufferMaxSize  = 1000
	anomaliesLimit = 500

	// Processing pipeline.
	defaultQueueSize = 8192

	// Redis cache.
	redisTTL = 10 * time.Minute
)

// Metric is an input event produced by a device (or request simulator).
// The service stores it in Redis (best-effort) and feeds it into the rolling analytics pipeline.
//
// Expected JSON example:
//
//	{"timestamp": 1700000000, "device_id": "device_001", "cpu": 42.1, "rps": 320, "memory": 61.2}
//
// Timestamp is Unix seconds.
type Metric struct {
	Timestamp int64   `json:"timestamp"`
	DeviceID  string  `json:"device_id"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
	Memory    float64 `json:"memory"`
}

// AnalyticsResult is the per-event analytics outcome used for anomaly reporting.
// Z-score is calculated over the sliding window (excluding the current value when possible).
type AnalyticsResult struct {
	DeviceID       string  `json:"device_id"`
	RollingAverage float64 `json:"rolling_average"`
	ZScore         float64 `json:"z_score"`
	IsAnomaly      bool    `json:"is_anomaly"`
	Timestamp      int64   `json:"timestamp"`
	Value          float64 `json:"value"`
	SampleCount    int     `json:"sample_count"`
}

// MetricsBuffer stores recent numeric values per device.
//
// NOTE: It is intentionally simple (slice + trimming) to keep the project readable.
// For production loads you would likely prefer a ring buffer to reduce allocations.
type MetricsBuffer struct {
	mu      sync.RWMutex
	data    map[string][]float64
	window  int
	maxSize int
}

func NewMetricsBuffer(window, maxSize int) *MetricsBuffer {
	if window <= 0 {
		window = defaultWindow
	}
	if maxSize <= 0 {
		maxSize = bufferMaxSize
	}

	return &MetricsBuffer{
		data:    make(map[string][]float64),
		window:  window,
		maxSize: maxSize,
	}
}

// Add appends a value for deviceID and enforces the maxSize trimming.
// Returns the current sample count for the device.
func (mb *MetricsBuffer) Add(deviceID string, value float64) int {
	mb.mu.Lock()
	defer mb.mu.Unlock()

	values := mb.data[deviceID]
	values = append(values, value)

	if len(values) > mb.maxSize {
		values = values[len(values)-mb.maxSize:]
	}

	mb.data[deviceID] = values
	return len(values)
}

// Snapshot returns a copy of current values for the device.
func (mb *MetricsBuffer) Snapshot(deviceID string) []float64 {
	mb.mu.RLock()
	defer mb.mu.RUnlock()

	values := mb.data[deviceID]
	if len(values) == 0 {
		return nil
	}

	out := make([]float64, len(values))
	copy(out, values)
	return out
}

// RollingAverage returns the rolling average over the last N values.
func (mb *MetricsBuffer) RollingAverage(deviceID string) (avg float64, n int) {
	values := mb.Snapshot(deviceID)
	if len(values) == 0 {
		return 0, 0
	}

	start := 0
	if len(values) > mb.window {
		start = len(values) - mb.window
	}

	sum := 0.0
	for i := start; i < len(values); i++ {
		sum += values[i]
	}

	n = len(values) - start
	return sum / float64(n), n
}

func meanStd(values []float64) (mean, std float64) {
	if len(values) == 0 {
		return 0, 0
	}

	sum := 0.0
	for _, v := range values {
		sum += v
	}
	mean = sum / float64(len(values))

	var variance float64
	for _, v := range values {
		d := v - mean
		variance += d * d
	}
	variance /= float64(len(values))
	std = math.Sqrt(variance)
	return mean, std
}

// ZScore computes Z-score for currentValue using the sliding window.
// If possible, it uses only historical values (excluding currentValue), which improves anomaly sensitivity.
func (mb *MetricsBuffer) ZScore(deviceID string, currentValue float64) (z float64, n int) {
	values := mb.Snapshot(deviceID)
	if len(values) < 2 {
		return 0, len(values)
	}

	// Use the last window values.
	start := 0
	if len(values) > mb.window {
		start = len(values) - mb.window
	}
	window := values[start:]

	// If the last value matches currentValue, prefer excluding it.
	// We accept minor floating-point differences.
	if len(window) >= 2 {
		last := window[len(window)-1]
		if math.Abs(last-currentValue) < 1e-9 {
			window = window[:len(window)-1]
		}
	}

	mean, std := meanStd(window)
	n = len(window)
	if n == 0 || std == 0 {
		return 0, n
	}

	return (currentValue - mean) / std, n
}

// Service represents the HTTP service + processing pipeline.
// Incoming metrics are queued and processed by a fixed worker pool to avoid goroutine explosions under load.
type Service struct {
	redis *redis.Client
	ctx   context.Context

	buf *MetricsBuffer

	ingestCh chan Metric

	lastMu sync.RWMutex
	last   map[string]AnalyticsResult

	anomaliesMu sync.RWMutex
	anomalies   []AnalyticsResult
}

// Prometheus metrics.
var (
	requestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "highload_requests_total",
			Help: "Total number of HTTP requests by endpoint",
		},
		[]string{"endpoint"},
	)

	requestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "highload_request_duration_seconds",
			Help:    "HTTP request duration in seconds by endpoint",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"endpoint"},
	)

	anomaliesDetected = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "highload_anomalies_detected_total",
			Help: "Total number of anomalies detected",
		},
	)

	metricsProcessed = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "highload_metrics_processed_total",
			Help: "Total number of metric events processed",
		},
	)

	currentRPS = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "highload_current_rps",
			Help: "Last observed RPS value (as reported in input events)",
		},
	)

	ingestQueueDepth = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "highload_ingest_queue_depth",
			Help: "Current number of queued metrics waiting for processing",
		},
	)
)

func NewService(redisAddr string, workers, queueSize int) *Service {
	if queueSize <= 0 {
		queueSize = defaultQueueSize
	}
	if workers <= 0 {
		workers = runtime.NumCPU()
		if workers < 2 {
			workers = 2
		}
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         redisAddr,
		DB:           0,
		DialTimeout:  1 * time.Second,
		ReadTimeout:  1 * time.Second,
		WriteTimeout: 1 * time.Second,
		PoolSize:     10,
	})

	ctx := context.Background()

	// Best-effort connectivity check.
	if _, err := rdb.Ping(ctx).Result(); err != nil {
		log.Printf("Warning: Redis ping failed (%s): %v", redisAddr, err)
	} else {
		log.Printf("Connected to Redis: %s", redisAddr)
	}

	s := &Service{
		redis:     rdb,
		ctx:       ctx,
		buf:       NewMetricsBuffer(defaultWindow, bufferMaxSize),
		ingestCh:  make(chan Metric, queueSize),
		last:      make(map[string]AnalyticsResult),
		anomalies: make([]AnalyticsResult, 0, 64),
	}

	for i := 0; i < workers; i++ {
		go s.worker(i)
	}

	log.Printf("Metric processing workers: %d (queue=%d)", workers, queueSize)
	return s
}

// metricsMiddleware measures duration and request counts by route name.
// It explicitly skips the Prometheus scrape endpoint to avoid self-scraping distortions.
func (s *Service) metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		routeName := "unknown"
		if route := mux.CurrentRoute(r); route != nil {
			if n := route.GetName(); n != "" {
				routeName = n
			}
		}

		if routeName == "prometheus_metrics" {
			next.ServeHTTP(w, r)
			return
		}

		rec := &statusRecorder{ResponseWriter: w}
		start := time.Now()
		next.ServeHTTP(rec, r)

		requestsTotal.WithLabelValues(routeName).Inc()
		requestDuration.WithLabelValues(routeName).Observe(time.Since(start).Seconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (s *Service) worker(id int) {
	_ = id // reserved for future structured logs
	for m := range s.ingestCh {
		ingestQueueDepth.Set(float64(len(s.ingestCh)))
		s.processMetric(m)
	}
}

func (s *Service) processMetric(metric Metric) {
	// Store value in memory.
	samples := s.buf.Add(metric.DeviceID, metric.CPU)

	// Update Prometheus counters/gauges.
	metricsProcessed.Inc()
	currentRPS.Set(metric.RPS)

	// Best-effort Redis cache (do not block the processing pipeline).
	s.cacheMetric(metric)

	// Analytics.
	result := s.analyze(metric, samples)

	// Keep latest result for /api/analyze.
	s.lastMu.Lock()
	s.last[metric.DeviceID] = result
	s.lastMu.Unlock()

	// Store anomalies in a bounded list.
	if result.IsAnomaly {
		anomaliesDetected.Inc()
		s.anomaliesMu.Lock()
		s.anomalies = append(s.anomalies, result)
		if len(s.anomalies) > anomaliesLimit {
			s.anomalies = s.anomalies[len(s.anomalies)-anomaliesLimit:]
		}
		s.anomaliesMu.Unlock()

		log.Printf(
			"Anomaly detected: device=%s cpu=%.2f z=%.2f rolling_avg=%.2f samples=%d",
			result.DeviceID,
			result.Value,
			result.ZScore,
			result.RollingAverage,
			result.SampleCount,
		)
	}
}

func (s *Service) cacheMetric(metric Metric) {
	if s.redis == nil {
		return
	}

	key := fmt.Sprintf("metric:%s:%d", metric.DeviceID, metric.Timestamp)
	data, err := json.Marshal(metric)
	if err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(s.ctx, 250*time.Millisecond)
	defer cancel()

	_ = s.redis.Set(ctx, key, data, redisTTL).Err()
}

func (s *Service) analyze(metric Metric, samples int) AnalyticsResult {
	rollingAvg, _ := s.buf.RollingAverage(metric.DeviceID)
	zScore, zSamples := s.buf.ZScore(metric.DeviceID, metric.CPU)
	isAnomaly := math.Abs(zScore) > anomalyThresholdZ

	// If Z-score used fewer samples than we have in memory, report the effective sample size.
	used := zSamples
	if used == 0 {
		used = samples
	}

	return AnalyticsResult{
		DeviceID:       metric.DeviceID,
		RollingAverage: rollingAvg,
		ZScore:         zScore,
		IsAnomaly:      isAnomaly,
		Timestamp:      metric.Timestamp,
		Value:          metric.CPU,
		SampleCount:    used,
	}
}

// MetricsHandler accepts incoming Metric events.
func (s *Service) MetricsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	// Limit request body size to avoid accidental memory abuse.
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20) // 1 MiB
	defer r.Body.Close()

	var metric Metric
	if err := json.NewDecoder(r.Body).Decode(&metric); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if metric.DeviceID == "" {
		http.Error(w, "device_id is required", http.StatusBadRequest)
		return
	}
	if metric.Timestamp == 0 {
		metric.Timestamp = time.Now().Unix()
	}

	select {
	case s.ingestCh <- metric:
		ingestQueueDepth.Set(float64(len(s.ingestCh)))
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"status":  "accepted",
			"message": "metric queued for processing",
		})
	default:
		http.Error(w, "ingest queue is full", http.StatusServiceUnavailable)
	}
}

// AnalyzeHandler returns the most recent analytics snapshot for a device.
func (s *Service) AnalyzeHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	deviceID := r.URL.Query().Get("device_id")
	if deviceID == "" {
		http.Error(w, "device_id parameter is required", http.StatusBadRequest)
		return
	}

	rollingAvg, rollingN := s.buf.RollingAverage(deviceID)

	s.lastMu.RLock()
	last, ok := s.last[deviceID]
	s.lastMu.RUnlock()

	resp := map[string]any{
		"device_id":       deviceID,
		"window_size":     defaultWindow,
		"rolling_average": rollingAvg,
		"rolling_samples": rollingN,
		"queue_depth":     len(s.ingestCh),
	}

	if ok {
		resp["last"] = last
	}

	_ = json.NewEncoder(w).Encode(resp)
}

// AnomaliesHandler returns a bounded list of most recent anomalies.
func (s *Service) AnomaliesHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			limit = v
		}
	}
	if limit > anomaliesLimit {
		limit = anomaliesLimit
	}

	s.anomaliesMu.RLock()
	defer s.anomaliesMu.RUnlock()

	start := 0
	if len(s.anomalies) > limit {
		start = len(s.anomalies) - limit
	}
	items := s.anomalies[start:]

	_ = json.NewEncoder(w).Encode(map[string]any{
		"count":     len(items),
		"anomalies": items,
	})
}

// HealthHandler is a lightweight liveness/readiness check.
func (s *Service) HealthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	health := map[string]any{
		"status":      "healthy",
		"time":        time.Now().Unix(),
		"queue_depth": len(s.ingestCh),
	}

	// Redis is optional for the service to function.
	if s.redis != nil {
		ctx, cancel := context.WithTimeout(s.ctx, 250*time.Millisecond)
		defer cancel()
		_, err := s.redis.Ping(ctx).Result()
		if err != nil {
			health["redis"] = "disconnected"
			health["status"] = "degraded"
		} else {
			health["redis"] = "connected"
		}
	}

	_ = json.NewEncoder(w).Encode(health)
}

func parseIntEnv(key string, def int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return v
}

func main() {
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	workers := parseIntEnv("WORKERS", 0)
	queueSize := parseIntEnv("QUEUE_SIZE", defaultQueueSize)

	service := NewService(redisAddr, workers, queueSize)

	r := mux.NewRouter()
	r.Use(service.metricsMiddleware)

	// API endpoints.
	api := r.PathPrefix("/api").Subrouter()
	api.HandleFunc("/metrics", service.MetricsHandler).Methods(http.MethodPost).Name("api_metrics")
	api.HandleFunc("/analyze", service.AnalyzeHandler).Methods(http.MethodGet).Name("api_analyze")
	api.HandleFunc("/anomalies", service.AnomaliesHandler).Methods(http.MethodGet).Name("api_anomalies")

	// Health checks.
	r.HandleFunc("/health", service.HealthHandler).Methods(http.MethodGet).Name("health")

	// Prometheus metrics endpoint.
	r.Handle("/metrics", promhttp.Handler()).Methods(http.MethodGet).Name("prometheus_metrics")

	// Simple index page.
	r.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("Highload Service with statistical analytics is running\n"))
	}).Methods(http.MethodGet).Name("root")

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           r,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	log.Printf("Starting server on :%s", port)
	log.Printf("Endpoints: POST /api/metrics, GET /api/analyze, GET /api/anomalies, GET /health, GET /metrics")

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(fmt.Errorf("http server failed: %w", err))
	}
}
