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
	id        int
	tickCh    <-chan *domain.Tick
	alertCh   chan<- *domain.Alert
	registry  *detector.MarketRegistry
	detectors *detector.Registry
}

// WorkerPool manages symbol-partitioned workers.
type WorkerPool struct {
	workers         []*Worker
	workerCh        []chan *domain.Tick
	tickCh          chan *domain.Tick
	alertCh         chan *domain.Alert
	aggCh           chan *domain.AggregatedData
	registry        *detector.MarketRegistry
	marketDetectors *detector.MarketRegistryDetectors
	wg              sync.WaitGroup
	cfg             *config.Config
}

func NewWorkerPool(cfg *config.Config) *WorkerPool {
	return &WorkerPool{
		tickCh:          make(chan *domain.Tick, cfg.ChannelBufferSize),
		alertCh:         make(chan *domain.Alert, 1000),
		aggCh:           make(chan *domain.AggregatedData, 1000),
		registry:        detector.NewMarketRegistry(cfg),
		marketDetectors: detector.NewMarketRegistryDetectors(cfg),
		cfg:             cfg,
	}
}

func (wp *WorkerPool) Start(ctx context.Context) {
	perWorkerBuffer := wp.cfg.ChannelBufferSize / wp.cfg.WorkerPoolSize
	if perWorkerBuffer < 1 {
		perWorkerBuffer = 1
	}

	detectors := detector.NewRegistry(wp.cfg)

	for i := 0; i < wp.cfg.WorkerPoolSize; i++ {
		ch := make(chan *domain.Tick, perWorkerBuffer)
		worker := &Worker{
			id:        i,
			tickCh:    ch,
			alertCh:   wp.alertCh,
			registry:  wp.registry,
			detectors: detectors,
		}

		wp.workers = append(wp.workers, worker)
		wp.workerCh = append(wp.workerCh, ch)
		wp.wg.Add(1)

		go worker.run(ctx, &wp.wg)
	}

	wp.wg.Add(1)
	go wp.dispatch(ctx, &wp.wg)

	wp.wg.Add(1)
	go wp.aggregate(ctx, &wp.wg)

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

func (wp *WorkerPool) aggregate(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	ticker := time.NewTicker(aggregationInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			wp.publishAggregatedData(now)
			wp.evaluateMarketDetectors(now)
		}
	}
}

func (wp *WorkerPool) publishAggregatedData(now time.Time) {
	wp.registry.Each(func(state *detector.SymbolContext) {
		if state.VWAPBuffer.Len() == 0 {
			return
		}

		agg := &domain.AggregatedData{
			Symbol:         state.Symbol,
			Prices:         state.CopyPrices(),
			VWAP:           state.VWAP(),
			Spread:         state.SpreadPercent(),
			Volatility:     state.Volatility(),
			LastUpdateTime: now,
		}

		select {
		case wp.aggCh <- agg:
		default:
			metrics.IncrementDroppedMessages("aggregate_overflow")
		}
	})
}

func (wp *WorkerPool) evaluateMarketDetectors(now time.Time) {
	for _, alert := range wp.marketDetectors.Evaluate(wp.registry) {
		alert.Timestamp = now
		wp.emitAlert(alert)
	}
}

func (wp *WorkerPool) emitAlert(alert *domain.Alert) {
	select {
	case wp.alertCh <- alert:
	default:
		metrics.IncrementDroppedMessages("alert_overflow")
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
		}
	}
}

func (w *Worker) processTick(tick *domain.Tick) {
	state := w.registry.State(tick.Symbol)
	state.Update(tick)

	now := time.Now()
	var alerts []*domain.Alert
	state.WithWriteLock(func() {
		alerts = w.detectors.Evaluate(state, now)
	})

	for _, alert := range alerts {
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
