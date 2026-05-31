package detector

import (
	"fmt"
	"math"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

// VWAPDeviationDetector alerts when price deviates from rolling VWAP.
type VWAPDeviationDetector struct {
	thresholdPercent float64
	minSamples       int
}

// NewVWAPDeviationDetector creates a VWAP deviation detector from config.
func NewVWAPDeviationDetector(cfg *config.Config) *VWAPDeviationDetector {
	return &VWAPDeviationDetector{
		thresholdPercent: cfg.VWAPDeviationPercent,
		minSamples:       cfg.VWAPWindowSeconds / 2,
	}
}

func (d *VWAPDeviationDetector) Name() string {
	return "vwap_deviation"
}

func (d *VWAPDeviationDetector) Evaluate(state *SymbolContext, now time.Time) []*domain.Alert {
	if state.VWAPBuffer.Len() < d.minSamples {
		return nil
	}

	vwap := state.VWAP()
	price := state.midPriceLocked()
	if vwap == 0 || price == 0 {
		return nil
	}

	deviation := math.Abs(price-vwap) / vwap * 100
	if deviation <= d.thresholdPercent {
		return nil
	}

	return []*domain.Alert{{
		Type:   domain.AlertTypeVWAP,
		Symbol: state.Symbol,
		Message: fmt.Sprintf("Price deviated %.2f%% from VWAP (price: %.2f, vwap: %.2f)",
			deviation, price, vwap),
		Severity:  severityForRatio(deviation, d.thresholdPercent),
		Timestamp: now,
		Data: map[string]any{
			"deviation_percent": deviation,
			"price":             price,
			"vwap":              vwap,
		},
	}}
}
