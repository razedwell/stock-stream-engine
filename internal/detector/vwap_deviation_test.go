package detector_test

import (
	"testing"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/detector"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

func TestVWAPDeviationDetectorTriggers(t *testing.T) {
	cfg := &config.Config{
		VWAPWindowSeconds:       4,
		VolatilityWindowSeconds: 4,
		VWAPDeviationPercent:    1.0,
	}
	d := detector.NewVWAPDeviationDetector(cfg)
	state := detector.NewSymbolContext("BTCUSDT", cfg)

	now := time.Now()
	for _, sample := range []struct {
		price  float64
		volume float64
	}{
		{100, 1},
		{100, 1},
		{100, 1},
	} {
		state.Update(&domain.Tick{
			Exchange:  "binance",
			Symbol:    "BTCUSDT",
			Price:     sample.price,
			Volume:    sample.volume,
			Timestamp: now,
		})
	}

	state.Update(&domain.Tick{
		Exchange:  "coinbase",
		Symbol:    "BTCUSDT",
		Price:     106,
		Volume:    1,
		Timestamp: now,
	})

	alerts := d.Evaluate(state, now)
	if len(alerts) != 1 {
		t.Fatalf("expected VWAP deviation alert, got %d", len(alerts))
	}
	if alerts[0].Type != domain.AlertTypeVWAP {
		t.Fatalf("unexpected alert type %s", alerts[0].Type)
	}
}

func TestRatioCorrelationDetectorTriggers(t *testing.T) {
	cfg := &config.Config{
		VWAPWindowSeconds:           4,
		VolatilityWindowSeconds:     4,
		Symbols:                     []string{"BTCUSDT", "ETHUSDT"},
		CorrelationThresholdPercent: 1.0,
	}
	market := detector.NewMarketRegistry(cfg)
	d := detector.NewRatioCorrelationDetector(cfg)

	seed := func(symbol string, price float64) {
		state := market.State(symbol)
		state.Update(&domain.Tick{
			Exchange:  "binance",
			Symbol:    symbol,
			Price:     price,
			Volume:    1,
			Timestamp: time.Now(),
		})
	}

	seed("BTCUSDT", 100)
	seed("ETHUSDT", 10)
	if alerts := d.Evaluate(market); len(alerts) != 0 {
		t.Fatalf("expected baseline initialization, got %d alerts", len(alerts))
	}

	seed("BTCUSDT", 110)
	seed("ETHUSDT", 10)
	alerts := d.Evaluate(market)
	if len(alerts) != 1 {
		t.Fatalf("expected correlation alert, got %d", len(alerts))
	}
	if alerts[0].Type != domain.AlertTypeCorrelation {
		t.Fatalf("unexpected alert type %s", alerts[0].Type)
	}
}
