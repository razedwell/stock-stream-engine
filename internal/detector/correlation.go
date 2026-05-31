package detector

import (
	"fmt"
	"math"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

const ratioEMAAlpha = 0.05

// RatioCorrelationDetector monitors divergence in the price ratio between two symbols.
type RatioCorrelationDetector struct {
	baseSymbol  string
	quoteSymbol string
	threshold   float64
	baseline    float64
}

// NewRatioCorrelationDetector creates a ratio correlation detector from config.
func NewRatioCorrelationDetector(cfg *config.Config) *RatioCorrelationDetector {
	return &RatioCorrelationDetector{
		baseSymbol:  cfg.Symbols[0],
		quoteSymbol: cfg.Symbols[1],
		threshold:   cfg.CorrelationThresholdPercent,
	}
}

func (d *RatioCorrelationDetector) Name() string {
	return "ratio_correlation"
}

func (d *RatioCorrelationDetector) Evaluate(market *MarketRegistry) []*domain.Alert {
	basePrice := market.State(d.baseSymbol).MidPrice()
	quotePrice := market.State(d.quoteSymbol).MidPrice()
	if basePrice == 0 || quotePrice == 0 {
		return nil
	}

	ratio := basePrice / quotePrice
	now := time.Now()

	if d.baseline == 0 {
		d.baseline = ratio
		return nil
	}

	changePercent := math.Abs(ratio-d.baseline) / d.baseline * 100
	if changePercent <= d.threshold {
		d.baseline = ratioEMAAlpha*ratio + (1-ratioEMAAlpha)*d.baseline
		return nil
	}

	d.baseline = ratioEMAAlpha*ratio + (1-ratioEMAAlpha)*d.baseline

	return []*domain.Alert{{
		Type:   domain.AlertTypeCorrelation,
		Symbol: d.baseSymbol + "/" + d.quoteSymbol,
		Message: fmt.Sprintf("Ratio divergence %.2f%% between %s and %s (ratio: %.4f, baseline: %.4f)",
			changePercent, d.baseSymbol, d.quoteSymbol, ratio, d.baseline),
		Severity:  severityForRatio(changePercent, d.threshold),
		Timestamp: now,
		Data: map[string]any{
			"base_symbol":      d.baseSymbol,
			"quote_symbol":     d.quoteSymbol,
			"ratio":            ratio,
			"baseline_ratio":   d.baseline,
			"change_percent":   changePercent,
			"base_mid_price":   basePrice,
			"quote_mid_price":  quotePrice,
		},
	}}
}
