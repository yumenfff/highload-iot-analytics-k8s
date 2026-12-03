package main

import (
	"context"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	minSamples        = 10
	accuracyTolerance = 0.15
	recentSize        = 200
)

type Metric struct {
	DeviceID  string  `json:"device_id"`
	Timestamp int64   `json:"timestamp"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

type Result struct {
	DeviceID  string
	CPU       float64
	Forecast  float64
	ZScore    float64
	Anomaly   bool
	Evaluated bool
}

type Window struct {
	buf   []float64
	next  int
	count int
}

func NewWindow(size int) *Window {
	return &Window{buf: make([]float64, size)}
}

func (w *Window) Add(v float64) {
	w.buf[w.next] = v
	w.next = (w.next + 1) % len(w.buf)
	if w.count < len(w.buf) {
		w.count++
	}
}

func (w *Window) Len() int { return w.count }

func (w *Window) Mean() float64 {
	if w.count == 0 {
		return 0
	}
	var sum float64
	for i := 0; i < w.count; i++ {
		sum += w.buf[i]
	}
	return sum / float64(w.count)
}

func (w *Window) Std() float64 {
	if w.count < 2 {
		return 0
	}
	m := w.Mean()
	var sum float64
	for i := 0; i < w.count; i++ {
		d := w.buf[i] - m
		sum += d * d
	}
	return math.Sqrt(sum / float64(w.count-1))
}

func ZScore(value, mean, std float64) float64 {
	if std < 1e-9 {
		return 0
	}
	return (value - mean) / std
}

func relErr(forecast, actual float64) float64 {
	return math.Abs(forecast-actual) / math.Max(math.Abs(actual), 1)
}

func round2(v float64) float64 { return math.Round(v*100) / 100 }

type deviceState struct {
	cpu       *Window
	rps       *Window
	total     uint64
	anomalies uint64
}

type Analyzer struct {
	windowSize int
	threshold  float64
	in         chan Metric
	dropped    atomic.Uint64
	onResult   func(Result)

	mu      sync.RWMutex
	devices map[string]*deviceState
	cpuAll  *Window
	rpsAll  *Window

	total, anomalies, evaluated, hits uint64

	recent       [recentSize]bool
	recentPos    int
	recentFilled int
	recentAnom   int
}

func NewAnalyzer(windowSize int, threshold float64, queueSize int, onResult func(Result)) *Analyzer {
	return &Analyzer{
		windowSize: windowSize,
		threshold:  threshold,
		in:         make(chan Metric, queueSize),
		onResult:   onResult,
		devices:    make(map[string]*deviceState),
		cpuAll:     NewWindow(windowSize),
		rpsAll:     NewWindow(windowSize),
	}
}

func (a *Analyzer) Submit(m Metric) bool {
	select {
	case a.in <- m:
		return true
	default:
		a.dropped.Add(1)
		return false
	}
}

func (a *Analyzer) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-a.in:
			res := a.process(m)
			if a.onResult != nil {
				a.onResult(res)
			}
		}
	}
}

func (a *Analyzer) process(m Metric) Result {
	a.mu.Lock()
	defer a.mu.Unlock()

	st, ok := a.devices[m.DeviceID]
	if !ok {
		st = &deviceState{cpu: NewWindow(a.windowSize), rps: NewWindow(a.windowSize)}
		a.devices[m.DeviceID] = st
	}

	res := Result{DeviceID: m.DeviceID, CPU: m.CPU}

	if st.cpu.Len() >= minSamples {
		mean := st.cpu.Mean()
		std := st.cpu.Std()
		res.Forecast = mean
		res.ZScore = ZScore(m.CPU, mean, std)
		res.Anomaly = math.Abs(res.ZScore) > a.threshold
		res.Evaluated = true

		a.evaluated++
		if relErr(mean, m.CPU) <= accuracyTolerance {
			a.hits++
		}
	}

	st.cpu.Add(m.CPU)
	st.rps.Add(m.RPS)
	st.total++
	if res.Anomaly {
		st.anomalies++
	}

	a.cpuAll.Add(m.CPU)
	a.rpsAll.Add(m.RPS)
	a.total++
	if res.Anomaly {
		a.anomalies++
	}

	if a.recent[a.recentPos] {
		a.recentAnom--
	}
	a.recent[a.recentPos] = res.Anomaly
	if res.Anomaly {
		a.recentAnom++
	}
	a.recentPos = (a.recentPos + 1) % recentSize
	if a.recentFilled < recentSize {
		a.recentFilled++
	}

	return res
}

type Totals struct {
	Total             uint64  `json:"total_events"`
	Anomalies         uint64  `json:"anomalies"`
	Evaluated         uint64  `json:"evaluated"`
	Dropped           uint64  `json:"dropped"`
	RecentAnomalyRate float64 `json:"recent_anomaly_rate_percent"`
	Accuracy          float64 `json:"forecast_accuracy_percent"`
	ForecastCPU       float64 `json:"forecast_cpu"`
	ForecastRPS       float64 `json:"forecast_rps"`
	Devices           int     `json:"devices"`
}

type DeviceStat struct {
	DeviceID  string  `json:"device_id"`
	AvgCPU    float64 `json:"avg_cpu"`
	StdCPU    float64 `json:"std_cpu"`
	AvgRPS    float64 `json:"avg_rps"`
	Events    uint64  `json:"events"`
	Anomalies uint64  `json:"anomalies"`
}

type Report struct {
	Totals
	Window      int          `json:"window"`
	Threshold   float64      `json:"threshold_sigma"`
	TopDevices  []DeviceStat `json:"top_devices"`
	GeneratedAt time.Time    `json:"generated_at"`
}

func (a *Analyzer) totalsLocked() Totals {
	t := Totals{
		Total:       a.total,
		Anomalies:   a.anomalies,
		Evaluated:   a.evaluated,
		Dropped:     a.dropped.Load(),
		ForecastCPU: round2(a.cpuAll.Mean()),
		ForecastRPS: round2(a.rpsAll.Mean()),
		Devices:     len(a.devices),
	}
	if a.recentFilled > 0 {
		t.RecentAnomalyRate = round2(float64(a.recentAnom) / float64(a.recentFilled) * 100)
	}
	if a.evaluated > 0 {
		t.Accuracy = round2(float64(a.hits) / float64(a.evaluated) * 100)
	}
	return t
}

func (a *Analyzer) Totals() Totals {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.totalsLocked()
}

func (a *Analyzer) Report(topN int) Report {
	a.mu.RLock()
	defer a.mu.RUnlock()

	stats := make([]DeviceStat, 0, len(a.devices))
	for id, st := range a.devices {
		stats = append(stats, DeviceStat{
			DeviceID:  id,
			AvgCPU:    round2(st.cpu.Mean()),
			StdCPU:    round2(st.cpu.Std()),
			AvgRPS:    round2(st.rps.Mean()),
			Events:    st.total,
			Anomalies: st.anomalies,
		})
	}
	sort.Slice(stats, func(i, j int) bool {
		if stats[i].AvgCPU == stats[j].AvgCPU {
			return stats[i].DeviceID < stats[j].DeviceID
		}
		return stats[i].AvgCPU > stats[j].AvgCPU
	})
	if topN > 0 && len(stats) > topN {
		stats = stats[:topN]
	}

	return Report{
		Totals:      a.totalsLocked(),
		Window:      a.windowSize,
		Threshold:   a.threshold,
		TopDevices:  stats,
		GeneratedAt: time.Now().UTC(),
	}
}
