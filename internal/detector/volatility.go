package detector

import (
	"fmt"
	"math"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

const volatilityEMAAlpha = 0.1

// VolatilityDetector alerts when short-term volatility spikes above baseline.
type VolatilityDetector struct {
	minSamples int
	multiplier float64
}

// NewVolatilityDetector creates a volatility detector from config.
func NewVolatilityDetector(cfg *config.Config) *VolatilityDetector {
	return &VolatilityDetector{
		minSamples: cfg.VolatilityWindowSeconds,
		multiplier: cfg.VolatilityMultiplier,
	}
}

func (d *VolatilityDetector) Name() string {
	return "volatility"
}

func (d *VolatilityDetector) Evaluate(state *SymbolContext, now time.Time) []*domain.Alert {
	buf := state.VolatilityBuffer
	if buf.Len() < d.minSamples {
		return nil
	}

	currentVolatility := buf.StdDev()

	state.mu.Lock()
	defer state.mu.Unlock()

	if state.BaselineVolatility == 0 {
		state.BaselineVolatility = currentVolatility
		return nil
	}

	baseline := state.BaselineVolatility

	if currentVolatility <= baseline*d.multiplier {
		state.BaselineVolatility = volatilityEMAAlpha*currentVolatility + (1-volatilityEMAAlpha)*baseline
		return nil
	}

	state.BaselineVolatility = volatilityEMAAlpha*currentVolatility + (1-volatilityEMAAlpha)*baseline

	return []*domain.Alert{{
		Type:   domain.AlertTypeVolatility,
		Symbol: state.Symbol,
		Message: fmt.Sprintf("Extreme volatility spike: %.2fx baseline (current: %.2f, baseline: %.2f)",
			currentVolatility/math.Max(baseline, 1e-9), currentVolatility, baseline),
		Severity:  "HIGH",
		Timestamp: now,
		Data: map[string]any{
			"current_volatility":  currentVolatility,
			"baseline_volatility": baseline,
			"multiplier":          currentVolatility / math.Max(baseline, 1e-9),
		},
	}}
}
