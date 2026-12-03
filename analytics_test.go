package main

import (
	"math"
	"math/rand"
	"strconv"
	"testing"
)

func TestWindowMeanAndStd(t *testing.T) {
	w := NewWindow(5)
	for _, v := range []float64{1, 2, 3, 4, 5} {
		w.Add(v)
	}
	if got := w.Mean(); math.Abs(got-3) > 1e-9 {
		t.Fatalf("mean = %v, want 3", got)
	}
	if got := w.Std(); math.Abs(got-math.Sqrt(2.5)) > 1e-9 {
		t.Fatalf("std = %v, want %v", got, math.Sqrt(2.5))
	}
}

func TestWindowOverwritesOldest(t *testing.T) {
	w := NewWindow(3)
	for _, v := range []float64{1, 2, 3, 4, 5} {
		w.Add(v)
	}
	if w.Len() != 3 {
		t.Fatalf("len = %d, want 3", w.Len())
	}
	if got := w.Mean(); math.Abs(got-4) > 1e-9 {
		t.Fatalf("mean = %v, want 4", got)
	}
}

func TestZScore(t *testing.T) {
	if z := ZScore(60, 50, 5); math.Abs(z-2) > 1e-9 {
		t.Fatalf("z = %v, want 2", z)
	}
	if z := ZScore(60, 50, 0); z != 0 {
		t.Fatalf("z with zero std = %v, want 0", z)
	}
}

func TestSyntheticAccuracyAndFalsePositives(t *testing.T) {
	a := NewAnalyzer(50, 2, 10, nil)
	rng := rand.New(rand.NewSource(42))

	var tp, fp, fn, tn int
	for i := 0; i < 10000; i++ {
		cpu := 50 + rng.NormFloat64()*3
		isSpike := rng.Float64() < 0.03
		if isSpike {
			sign := 1.0
			if rng.Intn(2) == 0 {
				sign = -1.0
			}
			cpu = 50 + sign*(25+rng.Float64()*15)
		}
		res := a.process(Metric{DeviceID: "dev-1", Timestamp: int64(i), CPU: cpu, RPS: 100 + rng.NormFloat64()*10})
		if !res.Evaluated {
			continue
		}
		switch {
		case isSpike && res.Anomaly:
			tp++
		case isSpike && !res.Anomaly:
			fn++
		case !isSpike && res.Anomaly:
			fp++
		default:
			tn++
		}
	}

	fpRate := float64(fp) / float64(fp+tn)
	recall := float64(tp) / float64(tp+fn)
	accuracy := a.Totals().Accuracy
	t.Logf("TP=%d FP=%d FN=%d TN=%d", tp, fp, fn, tn)
	t.Logf("false positive rate = %.2f%%", fpRate*100)
	t.Logf("anomaly recall      = %.2f%%", recall*100)
	t.Logf("forecast accuracy   = %.2f%%", accuracy)

	if fpRate >= 0.10 {
		t.Errorf("false positive rate %.2f%% >= 10%%", fpRate*100)
	}
	if recall <= 0.70 {
		t.Errorf("recall %.2f%% <= 70%%", recall*100)
	}
	if accuracy <= 70 {
		t.Errorf("forecast accuracy %.2f%% <= 70%%", accuracy)
	}
}

func TestAdaptsToLevelShift(t *testing.T) {
	a := NewAnalyzer(50, 2, 10, nil)
	rng := rand.New(rand.NewSource(7))

	for i := 0; i < 100; i++ {
		a.process(Metric{DeviceID: "d", CPU: 50 + rng.NormFloat64()*3})
	}
	anomaliesInTail := 0
	for i := 0; i < 80; i++ {
		res := a.process(Metric{DeviceID: "d", CPU: 80 + rng.NormFloat64()*3})
		if i >= 60 && res.Anomaly {
			anomaliesInTail++
		}
	}
	if anomaliesInTail > 3 {
		t.Fatalf("analyzer did not adapt to level shift: %d anomalies in the last 20 events", anomaliesInTail)
	}
}

func BenchmarkProcess(b *testing.B) {
	a := NewAnalyzer(50, 2, 10, nil)
	rng := rand.New(rand.NewSource(1))
	ids := make([]string, 500)
	for i := range ids {
		ids[i] = "dev-" + strconv.Itoa(i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a.process(Metric{DeviceID: ids[i%len(ids)], CPU: 50 + rng.NormFloat64()*3, RPS: 100})
	}
}
