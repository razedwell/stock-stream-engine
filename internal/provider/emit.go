package provider

import (
	"context"

	"github.com/razedwell/crypto-stream-engine/internal/domain"
	"github.com/razedwell/crypto-stream-engine/internal/metrics"
)

// EmitTick sends a tick to the output channel or records overflow.
func EmitTick(ctx context.Context, ch chan<- *domain.Tick, tick *domain.Tick) {
	select {
	case ch <- tick:
	case <-ctx.Done():
		ReleaseTick(tick)
	default:
		metrics.IncrementDroppedMessages("provider_overflow")
		ReleaseTick(tick)
	}
}
