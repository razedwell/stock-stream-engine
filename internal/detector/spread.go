package detector

import (
	"fmt"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

// SpreadDetector alerts when cross-exchange spread exceeds a threshold.
type SpreadDetector struct {
	threshold float64
}

// NewSpreadDetector creates a spread detector from config.
func NewSpreadDetector(cfg *config.Config) *SpreadDetector {
	return &SpreadDetector{threshold: cfg.SpreadThresholdPercent}
}

func (d *SpreadDetector) Name() string {
	return "spread"
}

func (d *SpreadDetector) Evaluate(state *SymbolContext, now time.Time) []*domain.Alert {
	state.mu.RLock()
	prices := make(map[string]float64, len(state.LatestPrices))
	for exchange, price := range state.LatestPrices {
		prices[exchange] = price
	}
	state.mu.RUnlock()

	if len(prices) < 2 {
		return nil
	}

	var minPrice, maxPrice float64
	var minExchange, maxExchange string
	first := true

	for exchange, price := range prices {
		if first {
			minPrice = price
			maxPrice = price
			minExchange = exchange
			maxExchange = exchange
			first = false
			continue
		}
		if price < minPrice {
			minPrice = price
			minExchange = exchange
		}
		if price > maxPrice {
			maxPrice = price
			maxExchange = exchange
		}
	}

	spreadPercent := spreadPercentLocked(prices)
	if spreadPercent <= d.threshold {
		return nil
	}

	return []*domain.Alert{{
		Type:   domain.AlertTypeSpread,
		Symbol: state.Symbol,
		Message: fmt.Sprintf("Large spread detected: %.2f%% between %s ($%.2f) and %s ($%.2f)",
			spreadPercent, minExchange, minPrice, maxExchange, maxPrice),
		Severity:  severityForRatio(spreadPercent, d.threshold),
		Timestamp: now,
		Data: map[string]any{
			"spread_percent": spreadPercent,
			"min_exchange":   minExchange,
			"max_exchange":   maxExchange,
			"min_price":      minPrice,
			"max_price":      maxPrice,
		},
	}}
}

func severityForRatio(value, threshold float64) string {
	ratio := value / threshold
	switch {
	case ratio > 3:
		return "CRITICAL"
	case ratio > 2:
		return "HIGH"
	default:
		return "MEDIUM"
	}
}
