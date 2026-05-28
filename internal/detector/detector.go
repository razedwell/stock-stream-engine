package detector

import (
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
	"github.com/razedwell/crypto-stream-engine/internal/processor"
)

// SymbolContext holds per-symbol state shared across detectors.
type SymbolContext struct {
	Symbol             string
	LatestPrices       map[string]float64
	VWAPBuffer         *processor.RingBuffer
	VolatilityBuffer   *processor.RingBuffer
	BaselineVolatility float64
}

// NewSymbolContext creates initialized state for a symbol.
func NewSymbolContext(symbol string, cfg *config.Config) *SymbolContext {
	return &SymbolContext{
		Symbol:           symbol,
		LatestPrices:     make(map[string]float64),
		VWAPBuffer:       processor.NewRingBuffer(cfg.VWAPWindowSeconds),
		VolatilityBuffer: processor.NewRingBuffer(cfg.VolatilityWindowSeconds),
	}
}

// Update applies a tick to symbol state.
func (s *SymbolContext) Update(tick *domain.Tick) {
	s.LatestPrices[tick.Exchange] = tick.Price
	s.VWAPBuffer.Add(tick.Price, tick.Volume, tick.Timestamp)
	s.VolatilityBuffer.Add(tick.Price, tick.Volume, tick.Timestamp)
}

// SpreadPercent returns cross-exchange spread for the symbol.
func (s *SymbolContext) SpreadPercent() float64 {
	if len(s.LatestPrices) < 2 {
		return 0
	}

	var minPrice, maxPrice float64
	first := true
	for _, price := range s.LatestPrices {
		if first {
			minPrice = price
			maxPrice = price
			first = false
			continue
		}
		if price < minPrice {
			minPrice = price
		}
		if price > maxPrice {
			maxPrice = price
		}
	}

	if minPrice == 0 {
		return 0
	}
	return ((maxPrice - minPrice) / minPrice) * 100
}

// CopyPrices returns a snapshot of latest exchange prices.
func (s *SymbolContext) CopyPrices() map[string]float64 {
	prices := make(map[string]float64, len(s.LatestPrices))
	for exchange, price := range s.LatestPrices {
		prices[exchange] = price
	}
	return prices
}

// Detector evaluates symbol state and returns zero or more alerts.
type Detector interface {
	Name() string
	Evaluate(state *SymbolContext, now time.Time) []*domain.Alert
}

// Registry holds an ordered list of detectors.
type Registry struct {
	detectors []Detector
}

// NewRegistry creates a detector chain from config.
func NewRegistry(cfg *config.Config) *Registry {
	return &Registry{
		detectors: []Detector{
			NewSpreadDetector(cfg),
			NewVolatilityDetector(cfg),
		},
	}
}

// Evaluate runs all detectors against symbol state.
func (r *Registry) Evaluate(state *SymbolContext, now time.Time) []*domain.Alert {
	var alerts []*domain.Alert
	for _, d := range r.detectors {
		alerts = append(alerts, d.Evaluate(state, now)...)
	}
	return alerts
}
