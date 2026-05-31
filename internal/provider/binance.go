package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

const binanceWSURL = "wss://stream.binance.com:9443/ws"

// BinanceProvider implements the Provider interface for Binance.
type BinanceProvider struct {
	stream *Stream
}

// Binance aggregate trade message format.
type binanceAggTrade struct {
	Event     string `json:"e"`
	EventTime int64  `json:"E"`
	Symbol    string `json:"s"`
	Price     string `json:"p"`
	Quantity  string `json:"q"`
	TradeTime int64  `json:"T"`
}

func NewBinanceProvider() *BinanceProvider {
	return &BinanceProvider{
		stream: NewStream("binance", binanceWSURL),
	}
}

func (b *BinanceProvider) Name() string {
	return b.stream.Name()
}

func (b *BinanceProvider) Connect(ctx context.Context) error {
	return b.stream.Connect(ctx)
}

func (b *BinanceProvider) Subscribe(symbols []string) (<-chan *domain.Tick, <-chan error) {
	streams := make([]string, len(symbols))
	for i, symbol := range symbols {
		streams[i] = fmt.Sprintf("%s@aggTrade", strings.ToLower(symbol))
	}

	subMsg := map[string]any{
		"method": "SUBSCRIBE",
		"params": streams,
		"id":     1,
	}

	if err := b.stream.WriteJSON(subMsg); err != nil {
		b.stream.emitError(fmt.Errorf("binance subscribe failed: %w", err))
		return b.stream.Ticks(), b.stream.Errors()
	}

	log.Printf("[%s] Subscribed to %v", b.Name(), symbols)
	b.stream.StartReading(b.handleMessage)

	return b.stream.Ticks(), b.stream.Errors()
}

func (b *BinanceProvider) handleMessage(data []byte) {
	var trade binanceAggTrade
	if err := json.Unmarshal(data, &trade); err != nil {
		if len(data) < 200 {
			log.Printf("[%s] Non-trade message: %s", b.Name(), string(data))
		}
		return
	}

	if trade.Event != "aggTrade" {
		return
	}

	price, err := strconv.ParseFloat(trade.Price, 64)
	if err != nil {
		log.Printf("[%s] Invalid price: %s", b.Name(), trade.Price)
		return
	}

	volume, err := strconv.ParseFloat(trade.Quantity, 64)
	if err != nil {
		log.Printf("[%s] Invalid volume: %s", b.Name(), trade.Quantity)
		return
	}

	tick := AcquireTick()
	tick.Exchange = b.Name()
	tick.Symbol = strings.ToUpper(trade.Symbol)
	tick.Price = price
	tick.Volume = volume
	tick.Timestamp = time.UnixMilli(trade.TradeTime)

	EmitTick(b.stream.Context(), b.stream.TickChannel(), tick)
}

func (b *BinanceProvider) Close() error {
	return b.stream.Close()
}
