package main

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	httpDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "Latency of HTTP requests.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1},
	}, []string{"path", "method", "code"})

	eventsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "events_processed_total",
		Help: "Total number of metric events processed by the analyzer.",
	})
	anomaliesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "anomalies_total",
		Help: "Total number of detected anomalies (|z-score| > threshold).",
	})
	droppedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "events_dropped_total",
		Help: "Events dropped because the analyzer queue was full.",
	})
	redisErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "redis_errors_total",
		Help: "Number of Redis operation errors.",
	})
	cacheResult = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "analyze_cache_total",
		Help: "Cache lookups for /analyze by result.",
	}, []string{"result"})

	anomalyRate = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "anomaly_rate_percent",
		Help: "Share of anomalies among the last 200 events, percent.",
	})
	smoothedCPU = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "smoothed_cpu",
		Help: "Rolling average (window 50) of CPU over all devices.",
	})
	smoothedRPS = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "smoothed_rps",
		Help: "Rolling average (window 50) of device RPS.",
	})
	forecastAccuracy = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "forecast_accuracy_percent",
		Help: "Share of forecasts within 15% of the actual value, percent.",
	})
)

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func instrument(path string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next(rec, r)
		httpDuration.WithLabelValues(path, r.Method, strconv.Itoa(rec.status)).
			Observe(time.Since(start).Seconds())
	}
}
