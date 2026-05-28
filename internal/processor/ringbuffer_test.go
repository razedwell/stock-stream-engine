package processor

import (
	"math"
	"testing"
	"time"
)

func TestRingBufferVWAP(t *testing.T) {
	rb := NewRingBuffer(3)

	rb.Add(100, 1, time.Now())
	if vwap := rb.VWAP(); vwap != 100 {
		t.Fatalf("expected VWAP 100, got %f", vwap)
	}

	rb.Add(200, 1, time.Now())
	if vwap := rb.VWAP(); vwap != 150 {
		t.Fatalf("expected VWAP 150, got %f", vwap)
	}

	rb.Add(300, 2, time.Now())
	if vwap := rb.VWAP(); vwap != 225 {
		t.Fatalf("expected VWAP 225, got %f", vwap)
	}

	rb.Add(400, 1, time.Now())
	if vwap := rb.VWAP(); vwap != 300 {
		t.Fatalf("expected VWAP 300, got %f", vwap)
	}
}

func TestRingBufferWrappedStats(t *testing.T) {
	rb := NewRingBuffer(3)

	rb.Add(10, 1, time.Now())
	rb.Add(20, 1, time.Now())
	rb.Add(30, 1, time.Now())
	rb.Add(40, 1, time.Now()) // evicts 10

	if mean := rb.Mean(); mean != 30 {
		t.Fatalf("expected mean 30, got %f", mean)
	}

	wantVariance := ((20.0 - 30) * (20 - 30) + (30.0-30)*(30-30) + (40.0-30)*(40-30)) / 3
	if variance := rb.Variance(); math.Abs(variance-wantVariance) > 1e-9 {
		t.Fatalf("expected variance %f, got %f", wantVariance, variance)
	}

	if stddev := rb.StdDev(); math.Abs(stddev-math.Sqrt(wantVariance)) > 1e-9 {
		t.Fatalf("unexpected stddev %f", stddev)
	}
}

func TestRingBufferThreadSafety(t *testing.T) {
	rb := NewRingBuffer(100)
	done := make(chan bool)

	for i := 0; i < 10; i++ {
		go func() {
			for j := 0; j < 1000; j++ {
				rb.Add(float64(j), 1, time.Now())
			}
			done <- true
		}()
	}

	for i := 0; i < 10; i++ {
		go func() {
			for j := 0; j < 1000; j++ {
				_ = rb.VWAP()
				_ = rb.StdDev()
				_ = rb.Len()
			}
			done <- true
		}()
	}

	for i := 0; i < 20; i++ {
		<-done
	}
}

func BenchmarkRingBufferAdd(b *testing.B) {
	rb := NewRingBuffer(60)
	now := time.Now()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rb.Add(100, 1, now)
	}
}

func BenchmarkRingBufferVWAP(b *testing.B) {
	rb := NewRingBuffer(60)
	now := time.Now()
	for i := 0; i < 60; i++ {
		rb.Add(100, 1, now)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = rb.VWAP()
	}
}

func BenchmarkRingBufferStdDev(b *testing.B) {
	rb := NewRingBuffer(60)
	now := time.Now()
	for i := 0; i < 60; i++ {
		rb.Add(100+float64(i), 1, now)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = rb.StdDev()
	}
}
