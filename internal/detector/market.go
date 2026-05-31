package detector

import (
	"sync"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
	"github.com/razedwell/crypto-stream-engine/internal/processor"
)

// SymbolContext holds per-symbol state shared across detectors.
type SymbolContext struct {
	mu sync.RWMutex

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

// ApplyTick updates state and runs detectors under a single lock.
func (s *SymbolContext) ApplyTick(tick *domain.Tick, detectors *Registry, now time.Time) []*domain.Alert {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.LatestPrices[tick.Exchange] = tick.Price
	s.VWAPBuffer.Add(tick.Price, tick.Volume, tick.Timestamp)
	s.VolatilityBuffer.Add(tick.Price, tick.Volume, tick.Timestamp)

	return detectors.evaluateLocked(s, now)
}

func (s *SymbolContext) midPriceLocked() float64 {
	if len(s.LatestPrices) == 0 {
		return 0
	}
	sum := 0.0
	for _, price := range s.LatestPrices {
		sum += price
	}
	return sum / float64(len(s.LatestPrices))
}

// Update applies a tick to symbol state.
func (s *SymbolContext) Update(tick *domain.Tick) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.LatestPrices[tick.Exchange] = tick.Price
	s.VWAPBuffer.Add(tick.Price, tick.Volume, tick.Timestamp)
	s.VolatilityBuffer.Add(tick.Price, tick.Volume, tick.Timestamp)
}

// MidPrice returns the average of latest exchange prices.
func (s *SymbolContext) MidPrice() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.LatestPrices) == 0 {
		return 0
	}

	sum := 0.0
	for _, price := range s.LatestPrices {
		sum += price
	}
	return sum / float64(len(s.LatestPrices))
}

// SpreadPercent returns cross-exchange spread for the symbol.
func (s *SymbolContext) SpreadPercent() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return spreadPercentLocked(s.LatestPrices)
}

// CopyPrices returns a snapshot of latest exchange prices.
func (s *SymbolContext) CopyPrices() map[string]float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	prices := make(map[string]float64, len(s.LatestPrices))
	for exchange, price := range s.LatestPrices {
		prices[exchange] = price
	}
	return prices
}

// VWAP returns the current volume-weighted average price.
func (s *SymbolContext) VWAP() float64 {
	return s.VWAPBuffer.VWAP()
}

// Volatility returns the current price standard deviation.
func (s *SymbolContext) Volatility() float64 {
	return s.VolatilityBuffer.StdDev()
}

// WithWriteLock runs fn while holding the write lock.
func (s *SymbolContext) WithWriteLock(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
}

func spreadPercentLocked(prices map[string]float64) float64 {
	if len(prices) < 2 {
		return 0
	}

	var minPrice, maxPrice float64
	first := true
	for _, price := range prices {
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

// MarketRegistry stores shared symbol state for cross-symbol detectors.
type MarketRegistry struct {
	mu      sync.RWMutex
	cfg     *config.Config
	symbols map[string]*SymbolContext
}

// NewMarketRegistry creates an empty market registry.
func NewMarketRegistry(cfg *config.Config) *MarketRegistry {
	return &MarketRegistry{
		cfg:     cfg,
		symbols: make(map[string]*SymbolContext),
	}
}

// State returns symbol state, creating it when missing.
func (m *MarketRegistry) State(symbol string) *SymbolContext {
	m.mu.Lock()
	defer m.mu.Unlock()

	if state, ok := m.symbols[symbol]; ok {
		return state
	}

	state := NewSymbolContext(symbol, m.cfg)
	m.symbols[symbol] = state
	return state
}

// Each visits every symbol state under a read lock.
func (m *MarketRegistry) Each(fn func(*SymbolContext)) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, state := range m.symbols {
		fn(state)
	}
}

// MarketDetector evaluates relationships across multiple symbols.
type MarketDetector interface {
	Name() string
	Evaluate(market *MarketRegistry) []*domain.Alert
}

// MarketRegistryDetectors holds cross-symbol detectors.
type MarketRegistryDetectors struct {
	detectors []MarketDetector
}

// NewMarketRegistryDetectors creates market-level detectors from config.
func NewMarketRegistryDetectors(cfg *config.Config) *MarketRegistryDetectors {
	detectors := make([]MarketDetector, 0, 1)
	if len(cfg.Symbols) >= 2 {
		detectors = append(detectors, NewRatioCorrelationDetector(cfg))
	}

	return &MarketRegistryDetectors{detectors: detectors}
}

// Evaluate runs all market detectors.
func (r *MarketRegistryDetectors) Evaluate(market *MarketRegistry) []*domain.Alert {
	var alerts []*domain.Alert
	for _, d := range r.detectors {
		alerts = append(alerts, d.Evaluate(market)...)
	}
	return alerts
}
