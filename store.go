package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

const cacheKey = "analyze:report"

type Store struct {
	rdb       *redis.Client
	queue     chan Metric
	metricTTL time.Duration
}

func NewStore(addr string) *Store {
	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  200 * time.Millisecond,
		WriteTimeout: 200 * time.Millisecond,
		PoolSize:     20,
	})
	return &Store{
		rdb:       rdb,
		queue:     make(chan Metric, 10000),
		metricTTL: 5 * time.Minute,
	}
}

func (s *Store) Ping(ctx context.Context) error {
	return s.rdb.Ping(ctx).Err()
}

func (s *Store) Close() error { return s.rdb.Close() }

func (s *Store) Enqueue(m Metric) bool {
	select {
	case s.queue <- m:
		return true
	default:
		return false
	}
}

func (s *Store) Run(ctx context.Context) {
	const maxBatch = 200
	pending := make(map[string]Metric, maxBatch)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	flush := func() {
		if len(pending) == 0 {
			return
		}
		fctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		pipe := s.rdb.Pipeline()
		for id, m := range pending {
			data, err := json.Marshal(m)
			if err != nil {
				continue
			}
			pipe.Set(fctx, "device:"+id+":last", data, s.metricTTL)
		}
		if _, err := pipe.Exec(fctx); err != nil {
			redisErrors.Inc()
		}
		clear(pending)
	}

	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case m := <-s.queue:
			pending[m.DeviceID] = m
			if len(pending) >= maxBatch {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (s *Store) GetCached(ctx context.Context) ([]byte, error) {
	cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	data, err := s.rdb.Get(cctx, cacheKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	return data, err
}

func (s *Store) SetCached(ctx context.Context, data []byte, ttl time.Duration) error {
	cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	return s.rdb.Set(cctx, cacheKey, data, ttl).Err()
}
