package pipeline

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/detector"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
	"github.com/razedwell/crypto-stream-engine/internal/provider"
)

func TestWorkerLabelsProcessedMessages(t *testing.T) {
	cfg := &config.Config{
		VWAPWindowSeconds:       60,
		VolatilityWindowSeconds: 10,
		SpreadThresholdPercent:  0.5,
		VolatilityMultiplier:    3,
		VWAPDeviationPercent:    1,
	}

	tick := provider.AcquireTick()
	tick.Exchange = "binance"
	tick.Symbol = "WORKERTESTUSDT"
	tick.Price = 100
	tick.Volume = 1
	tick.Timestamp = time.Now()

	tickCh := make(chan *domain.Tick, 1)
	tickCh <- tick
	close(tickCh)

	w := &Worker{
		tickCh:    tickCh,
		alertCh:   make(chan *domain.Alert, 10),
		registry:  detector.NewMarketRegistry(cfg),
		detectors: detector.NewRegistry(cfg),
	}

	var wg sync.WaitGroup
	wg.Add(1)
	w.run(context.Background(), &wg)

	if got := processedCount(t, "binance", "WORKERTESTUSDT"); got != 1 {
		t.Fatalf("expected 1 message counted for binance/WORKERTESTUSDT, got %v", got)
	}
	if got := processedCount(t, "", ""); got != 0 {
		t.Fatalf("expected no messages counted with empty labels, got %v", got)
	}
}

func processedCount(t *testing.T, exchange, symbol string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}

	for _, family := range families {
		if family.GetName() != "crypto_stream_messages_processed_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := make(map[string]string)
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["exchange"] == exchange && labels["symbol"] == symbol {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}
