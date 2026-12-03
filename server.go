package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Server struct {
	analyzer *Analyzer
	store    *Store
	cacheTTL time.Duration
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ingest", instrument("/ingest", s.handleIngest))
	mux.HandleFunc("/analyze", instrument("/analyze", s.handleAnalyze))
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.Handle("/metrics", promhttp.Handler())
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	var m Metric
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if m.DeviceID == "" || m.CPU < 0 || m.CPU > 100 || m.RPS < 0 {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "invalid metric values"})
		return
	}
	if m.Timestamp == 0 {
		m.Timestamp = time.Now().Unix()
	}

	if !s.analyzer.Submit(m) {
		droppedTotal.Inc()
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "overloaded"})
		return
	}
	if !s.store.Enqueue(m) {
		redisErrors.Inc()
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func (s *Server) handleAnalyze(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	ctx := r.Context()
	useCache := r.URL.Query().Get("nocache") != "1"

	if useCache {
		data, err := s.store.GetCached(ctx)
		if err != nil {
			redisErrors.Inc()
		} else if data != nil {
			cacheResult.WithLabelValues("hit").Inc()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Cache", "HIT")
			_, _ = w.Write(data)
			return
		}
		cacheResult.WithLabelValues("miss").Inc()
	}

	data, err := json.Marshal(s.analyzer.Report(5))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "marshal failed"})
		return
	}

	cacheHeader := "BYPASS"
	if useCache {
		cacheHeader = "MISS"
		if err := s.store.SetCached(ctx, data, s.cacheTTL); err != nil {
			redisErrors.Inc()
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Cache", cacheHeader)
	_, _ = w.Write(data)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 100*time.Millisecond)
	defer cancel()

	redisStatus := "up"
	if err := s.store.Ping(ctx); err != nil {
		redisStatus = "down"
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "redis": redisStatus})
}
