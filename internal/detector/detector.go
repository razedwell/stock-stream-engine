package detector

import (
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

// Detector evaluates symbol state and returns zero or more alerts.
type Detector interface {
	Name() string
	Evaluate(state *SymbolContext, now time.Time) []*domain.Alert
}

// Registry holds an ordered list of per-symbol detectors.
type Registry struct {
	detectors []Detector
}

// NewRegistry creates a detector chain from config.
func NewRegistry(cfg *config.Config) *Registry {
	return &Registry{
		detectors: []Detector{
			NewSpreadDetector(cfg),
			NewVolatilityDetector(cfg),
			NewVWAPDeviationDetector(cfg),
		},
	}
}

// Evaluate runs all detectors against symbol state.
func (r *Registry) Evaluate(state *SymbolContext, now time.Time) []*domain.Alert {
	state.mu.Lock()
	defer state.mu.Unlock()
	return r.evaluateLocked(state, now)
}

func (r *Registry) evaluateLocked(state *SymbolContext, now time.Time) []*domain.Alert {
	var alerts []*domain.Alert
	for _, d := range r.detectors {
		alerts = append(alerts, d.Evaluate(state, now)...)
	}
	return alerts
}
