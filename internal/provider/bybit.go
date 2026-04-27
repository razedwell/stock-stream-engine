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

const bybitWSURL = "wss://stream.bybit.com/v5/public/spot"

// BybitProvider implements the Provider interface for Bybit.
type BybitProvider struct {
	stream *Stream
}

type bybitMessage struct {
	Topic string `json:"topic"`
	Data  []struct {
		Timestamp string `json:"T"`
		Symbol    string `json:"s"`
		Volume    string `json:"v"`
		Price     string `json:"p"`
	} `json:"data"`
}

func NewBybitProvider() *BybitProvider {
	return &BybitProvider{
		stream: NewStream("bybit", bybitWSURL),
	}
}

func (b *BybitProvider) Name() string {
	return b.stream.Name()
}

func (b *BybitProvider) Connect(ctx context.Context) error {
	return b.stream.Connect(ctx)
}

func (b *BybitProvider) Subscribe(symbols []string) (<-chan *domain.Tick, <-chan error) {
	args := make([]string, len(symbols))
	for i, symbol := range symbols {
		args[i] = fmt.Sprintf("publicTrade.%s", strings.ToUpper(symbol))
	}

	subscribe := func(stream *Stream) error {
		subMsg := map[string]any{
			"op":   "subscribe",
			"args": args,
		}
		if err := stream.WriteJSON(subMsg); err != nil {
			return err
		}
		log.Printf("[%s] Subscribed to %v", b.Name(), args)
		return nil
	}

	b.stream.StartResilient(subscribe, b.handleMessage)
	return b.stream.Ticks(), b.stream.Errors()
}

func (b *BybitProvider) handleMessage(data []byte) {
	var msg bybitMessage
	if err := json.Unmarshal(data, &msg); err != nil || !strings.HasPrefix(msg.Topic, "publicTrade.") {
		return
	}

	for _, trade := range msg.Data {
		price, err := strconv.ParseFloat(trade.Price, 64)
		if err != nil {
			continue
		}

		volume, err := strconv.ParseFloat(trade.Volume, 64)
		if err != nil {
			continue
		}

		timestamp, err := strconv.ParseInt(trade.Timestamp, 10, 64)
		if err != nil {
			timestamp = time.Now().UnixMilli()
		}

		tick := AcquireTick()
		tick.Exchange = b.Name()
		tick.Symbol = strings.ToUpper(trade.Symbol)
		tick.Price = price
		tick.Volume = volume
		tick.Timestamp = time.UnixMilli(timestamp)

		EmitTick(b.stream.Context(), b.stream.TickChannel(), tick)
	}
}

func (b *BybitProvider) Close() error {
	return b.stream.Close()
}
