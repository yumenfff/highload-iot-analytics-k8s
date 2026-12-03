package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestServer() *Server {
	return &Server{
		analyzer: NewAnalyzer(50, 2, 100, nil),
		store:    NewStore("localhost:6379"),
	}
}

func TestIngestStatuses(t *testing.T) {
	s := newTestServer()
	h := s.routes()

	cases := []struct {
		name   string
		body   string
		status int
	}{
		{"valid", `{"device_id":"d1","cpu":55.5,"rps":120}`, http.StatusAccepted},
		{"bad json", `{oops`, http.StatusBadRequest},
		{"cpu out of range", `{"device_id":"d1","cpu":150,"rps":10}`, http.StatusUnprocessableEntity},
		{"no device", `{"cpu":10,"rps":10}`, http.StatusUnprocessableEntity},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(c.body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != c.status {
				t.Fatalf("status = %d, want %d", rec.Code, c.status)
			}
		})
	}
}

func TestIngestRejectsGet(t *testing.T) {
	h := newTestServer().routes()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ingest", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}
