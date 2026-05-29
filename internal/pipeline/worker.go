package pipeline

import (
	"context"
	"hash/fnv"
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/config"
	"github.com/razedwell/crypto-stream-engine/internal/detector"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
	"github.com/razedwell/crypto-stream-engine/internal/metrics"
	"github.com/razedwell/crypto-stream-engine/internal/provider"
)

const aggregationInterval = 5 * time.Second

// Worker processes ticks for a partition of symbols.
type Worker struct {
	id           int
	cfg          *config.Config
	tickCh       <-chan *domain.Tick
	alertCh      chan<- *domain.Alert
	aggregatedCh chan<- *domain.AggregatedData
	detectors    *detector.Registry

	symbols map[string]*detector.SymbolContext
	mu      sync.RWMutex
}

// WorkerPool manages symbol-partitioned workers.
type WorkerPool struct {
	workers  []*Worker
	workerCh []chan *domain.Tick
	tickCh   chan *domain.Tick
	alertCh  chan *domain.Alert
	aggCh    chan *domain.AggregatedData
	wg       sync.WaitGroup
	cfg      *config.Config
}

func NewWorkerPool(cfg *config.Config) *WorkerPool {
	return &WorkerPool{
		tickCh:  make(chan *domain.Tick, cfg.ChannelBufferSize),
		alertCh: make(chan *domain.Alert, 1000),
		aggCh:   make(chan *domain.AggregatedData, 1000),
		cfg:     cfg,
	}
}

func (wp *WorkerPool) Start(ctx context.Context) {
	perWorkerBuffer := wp.cfg.ChannelBufferSize / wp.cfg.WorkerPoolSize
	if perWorkerBuffer < 1 {
		perWorkerBuffer = 1
	}

	for i := 0; i < wp.cfg.WorkerPoolSize; i++ {
		ch := make(chan *domain.Tick, perWorkerBuffer)
		worker := &Worker{
			id:           i,
			cfg:          wp.cfg,
			tickCh:       ch,
			alertCh:      wp.alertCh,
			aggregatedCh: wp.aggCh,
			detectors:    detector.NewRegistry(wp.cfg),
			symbols:      make(map[string]*detector.SymbolContext),
		}

		wp.workers = append(wp.workers, worker)
		wp.workerCh = append(wp.workerCh, ch)
		wp.wg.Add(1)

		go worker.run(ctx, &wp.wg)
	}

	wp.wg.Add(1)
	go wp.dispatch(ctx, &wp.wg)

	log.Printf("Started %d workers with symbol-partitioned routing", wp.cfg.WorkerPoolSize)
	metrics.SetActiveWorkers(wp.cfg.WorkerPoolSize)
}

func (wp *WorkerPool) dispatch(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			for _, ch := range wp.workerCh {
				close(ch)
			}
			return

		case tick := <-wp.tickCh:
			idx := symbolPartition(tick.Symbol, len(wp.workers))
			select {
			case wp.workerCh[idx] <- tick:
			default:
				metrics.IncrementDroppedMessages("worker_overflow")
				provider.ReleaseTick(tick)
			}

		case <-ticker.C:
			wp.recordChannelUtilization()
		}
	}
}

func (wp *WorkerPool) recordChannelUtilization() {
	if cap(wp.tickCh) == 0 {
		return
	}
	metrics.SetChannelUtilization("ingress", float64(len(wp.tickCh))/float64(cap(wp.tickCh))*100)

	for i, ch := range wp.workerCh {
		if cap(ch) == 0 {
			continue
		}
		metrics.SetChannelUtilization(
			"worker_"+strconv.Itoa(i),
			float64(len(ch))/float64(cap(ch))*100,
		)
	}
}

func symbolPartition(symbol string, workers int) int {
	if workers <= 1 {
		return 0
	}

	h := fnv.New32a()
	_, _ = h.Write([]byte(symbol))
	return int(h.Sum32() % uint32(workers))
}

func (wp *WorkerPool) GetTickChannel() chan<- *domain.Tick {
	return wp.tickCh
}

func (wp *WorkerPool) GetAlertChannel() <-chan *domain.Alert {
	return wp.alertCh
}

func (wp *WorkerPool) GetAggregatedChannel() <-chan *domain.AggregatedData {
	return wp.aggCh
}

func (wp *WorkerPool) Wait() {
	wp.wg.Wait()
}

func (w *Worker) run(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	ticker := time.NewTicker(aggregationInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("Worker %d shutting down", w.id)
			return

		case tick, ok := <-w.tickCh:
			if !ok {
				return
			}

			start := time.Now()
			w.processTick(tick)
			provider.ReleaseTick(tick)

			metrics.RecordProcessingLatency(time.Since(start).Seconds())
			metrics.IncrementMessagesProcessed(tick.Exchange, tick.Symbol)

		case <-ticker.C:
			w.publishAggregatedData()
		}
	}
}

func (w *Worker) processTick(tick *domain.Tick) {
	w.mu.Lock()
	defer w.mu.Unlock()

	state, ok := w.symbols[tick.Symbol]
	if !ok {
		state = detector.NewSymbolContext(tick.Symbol, w.cfg)
		w.symbols[tick.Symbol] = state
	}

	state.Update(tick)

	for _, alert := range w.detectors.Evaluate(state, time.Now()) {
		w.emitAlert(alert)
	}
}

func (w *Worker) emitAlert(alert *domain.Alert) {
	select {
	case w.alertCh <- alert:
	default:
		metrics.IncrementDroppedMessages("alert_overflow")
	}
}

func (w *Worker) publishAggregatedData() {
	w.mu.RLock()
	defer w.mu.RUnlock()

	for symbol, state := range w.symbols {
		if state.VWAPBuffer.Len() == 0 {
			continue
		}

		agg := &domain.AggregatedData{
			Symbol:         symbol,
			Prices:         state.CopyPrices(),
			VWAP:           state.VWAPBuffer.VWAP(),
			Spread:         state.SpreadPercent(),
			Volatility:     state.VolatilityBuffer.StdDev(),
			LastUpdateTime: time.Now(),
		}

		select {
		case w.aggregatedCh <- agg:
		default:
			metrics.IncrementDroppedMessages("aggregate_overflow")
		}
	}
}
