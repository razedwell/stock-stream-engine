package processor

import (
	"math"
	"sync"
	"time"
)

// PricePoint represents a single data point in the ring buffer
type PricePoint struct {
	Price     float64
	Volume    float64
	Timestamp time.Time
}

// RingBuffer implements a fixed-size circular buffer for O(1) operations.
// Thread-safe for concurrent reads/writes.
type RingBuffer struct {
	mu     sync.RWMutex
	buffer []PricePoint
	size   int
	head   int  // Next write position
	full   bool // Whether we've wrapped around

	// Cached aggregates for O(1) access
	priceSum  float64
	volumeSum float64
	count     int
}

// NewRingBuffer creates a ring buffer with the given capacity
func NewRingBuffer(size int) *RingBuffer {
	if size < 1 {
		size = 1
	}
	return &RingBuffer{
		buffer: make([]PricePoint, size),
		size:   size,
	}
}

// Add inserts a new price point, evicting the oldest if full.
func (rb *RingBuffer) Add(price, volume float64, ts time.Time) (evicted *PricePoint) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.full {
		evicted = &PricePoint{
			Price:     rb.buffer[rb.head].Price,
			Volume:    rb.buffer[rb.head].Volume,
			Timestamp: rb.buffer[rb.head].Timestamp,
		}

		rb.priceSum -= evicted.Price * evicted.Volume
		rb.volumeSum -= evicted.Volume
	} else {
		rb.count++
	}

	rb.buffer[rb.head] = PricePoint{
		Price:     price,
		Volume:    volume,
		Timestamp: ts,
	}

	rb.priceSum += price * volume
	rb.volumeSum += volume

	rb.head = (rb.head + 1) % rb.size
	if rb.head == 0 {
		rb.full = true
	}

	return evicted
}

// VWAP calculates Volume-Weighted Average Price in O(1)
func (rb *RingBuffer) VWAP() float64 {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	if rb.volumeSum == 0 {
		return 0
	}
	return rb.priceSum / rb.volumeSum
}

// Mean calculates simple average price in O(n)
func (rb *RingBuffer) Mean() float64 {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.meanLocked()
}

// Variance returns population variance of prices in the buffer.
func (rb *RingBuffer) Variance() float64 {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	n := rb.activeCount()
	if n < 2 {
		return 0
	}

	mean := rb.meanLocked()
	variance := 0.0

	rb.forEachLocked(func(p PricePoint) {
		diff := p.Price - mean
		variance += diff * diff
	})

	return variance / float64(n)
}

// StdDev returns population standard deviation of prices in the buffer.
func (rb *RingBuffer) StdDev() float64 {
	return math.Sqrt(rb.Variance())
}

// Len returns the current number of elements
func (rb *RingBuffer) Len() int {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.count
}

// IsFull returns whether the buffer has reached capacity
func (rb *RingBuffer) IsFull() bool {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.full
}

// GetRecent returns the n most recent points (or all if n > count)
func (rb *RingBuffer) GetRecent(n int) []PricePoint {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	if n > rb.count {
		n = rb.count
	}

	result := make([]PricePoint, n)
	for i := 0; i < n; i++ {
		idx := (rb.head - 1 - i + rb.size) % rb.size
		result[i] = rb.buffer[idx]
	}

	return result
}

func (rb *RingBuffer) activeCount() int {
	if rb.full {
		return rb.size
	}
	return rb.count
}

func (rb *RingBuffer) meanLocked() float64 {
	n := rb.activeCount()
	if n == 0 {
		return 0
	}

	sum := 0.0
	rb.forEachLocked(func(p PricePoint) {
		sum += p.Price
	})
	return sum / float64(n)
}

func (rb *RingBuffer) forEachLocked(fn func(PricePoint)) {
	n := rb.activeCount()
	if n == 0 {
		return
	}

	if rb.full {
		for i := 0; i < n; i++ {
			idx := (rb.head + i) % rb.size
			fn(rb.buffer[idx])
		}
		return
	}

	for i := 0; i < n; i++ {
		fn(rb.buffer[i])
	}
}

