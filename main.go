package main

import (
	"context"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
)

type Config struct {
	Port      string
	PprofAddr string
	RedisAddr string
	Window    int
	QueueSize int
	Threshold float64
	CacheTTL  time.Duration
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getenvInt(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return v
	}
	return def
}

func getenvFloat(key string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(key), 64); err == nil {
		return v
	}
	return def
}

func loadConfig() Config {
	return Config{
		Port:      getenv("PORT", "8080"),
		PprofAddr: getenv("PPROF_ADDR", ":6060"),
		RedisAddr: getenv("REDIS_ADDR", "localhost:6379"),
		Window:    getenvInt("WINDOW_SIZE", 50),
		QueueSize: getenvInt("QUEUE_SIZE", 10000),
		Threshold: getenvFloat("Z_THRESHOLD", 2.0),
		CacheTTL:  time.Duration(getenvInt("CACHE_TTL_MS", 1000)) * time.Millisecond,
	}
}

func updateGauges(ctx context.Context, a *Analyzer) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t := a.Totals()
			anomalyRate.Set(t.RecentAnomalyRate)
			smoothedCPU.Set(t.ForecastCPU)
			smoothedRPS.Set(t.ForecastRPS)
			forecastAccuracy.Set(t.Accuracy)
		}
	}
}

func main() {
	cfg := loadConfig()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	analyzer := NewAnalyzer(cfg.Window, cfg.Threshold, cfg.QueueSize, func(r Result) {
		eventsTotal.Inc()
		if r.Anomaly {
			anomaliesTotal.Inc()
			slog.Warn("anomaly detected",
				"device", r.DeviceID,
				"cpu", r.CPU,
				"forecast", round2(r.Forecast),
				"z", round2(r.ZScore))
		}
	})

	store := NewStore(cfg.RedisAddr)
	pingCtx, cancel := context.WithTimeout(ctx, time.Second)
	if err := store.Ping(pingCtx); err != nil {
		slog.Warn("redis is not available, running degraded", "addr", cfg.RedisAddr, "err", err)
	} else {
		slog.Info("redis connected", "addr", cfg.RedisAddr)
	}
	cancel()

	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); analyzer.Run(ctx) }()
	go func() { defer wg.Done(); store.Run(ctx) }()
	go func() { defer wg.Done(); updateGauges(ctx, analyzer) }()

	go func() {
		if err := http.ListenAndServe(cfg.PprofAddr, nil); err != nil {
			slog.Error("pprof server stopped", "err", err)
		}
	}()

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           (&Server{analyzer: analyzer, store: store, cacheTTL: cfg.CacheTTL}).routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	slog.Info("service started", "port", cfg.Port, "window", cfg.Window, "threshold", cfg.Threshold)

	select {
	case <-ctx.Done():
		slog.Info("shutdown signal received")
	case err := <-errCh:
		slog.Error("http server failed", "err", err)
	}

	stop()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	_ = srv.Shutdown(shutdownCtx)
	wg.Wait()
	_ = store.Close()
	slog.Info("service stopped")
}
