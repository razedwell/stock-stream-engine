package detector_test

import (
	"testing"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/detector"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

func TestSpreadDetectorTriggers(t *testing.T) {
	cfg := &config.Config{SpreadThresholdPercent: 0.5}
	d := detector.NewSpreadDetector(cfg)
	state := detector.NewSymbolContext("BTCUSDT", cfg)

	state.LatestPrices["binance"] = 100
	state.LatestPrices["coinbase"] = 100.4

	alerts := d.Evaluate(state, time.Now())
	if len(alerts) != 0 {
		t.Fatalf("expected no alert below threshold, got %d", len(alerts))
	}

	state.LatestPrices["coinbase"] = 101.5
	alerts = d.Evaluate(state, time.Now())
	if len(alerts) != 1 {
		t.Fatalf("expected spread alert, got %d", len(alerts))
	}
	if alerts[0].Type != domain.AlertTypeSpread {
		t.Fatalf("unexpected alert type %s", alerts[0].Type)
	}
}

func TestVolatilityDetectorBaseline(t *testing.T) {
	cfg := &config.Config{
		VolatilityWindowSeconds: 3,
		VolatilityMultiplier:    3,
	}
	d := detector.NewVolatilityDetector(cfg)
	state := detector.NewSymbolContext("ETHUSDT", cfg)

	now := time.Now()
	for _, price := range []float64{100, 100.1, 100.2} {
		state.VolatilityBuffer.Add(price, 1, now)
	}

	if alerts := d.Evaluate(state, now); len(alerts) != 0 {
		t.Fatalf("expected baseline initialization, got %d alerts", len(alerts))
	}

	for _, price := range []float64{120, 130, 140} {
		state.VolatilityBuffer.Add(price, 1, now)
	}

	if alerts := d.Evaluate(state, now); len(alerts) != 1 {
		t.Fatalf("expected volatility alert, got %d", len(alerts))
	}
}
