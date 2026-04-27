package provider

import (
	"context"
	"encoding/json"
	"log"
	"strconv"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

const coinbaseWSURL = "wss://ws-feed.exchange.coinbase.com"

// CoinbaseProvider implements the Provider interface for Coinbase.
type CoinbaseProvider struct {
	stream *Stream
}

type coinbaseTicker struct {
	Type      string `json:"type"`
	ProductID string `json:"product_id"`
	Price     string `json:"price"`
}

func NewCoinbaseProvider() *CoinbaseProvider {
	return &CoinbaseProvider{
		stream: NewStream("coinbase", coinbaseWSURL),
	}
}

func (c *CoinbaseProvider) Name() string {
	return c.stream.Name()
}

func (c *CoinbaseProvider) Connect(ctx context.Context) error {
	return c.stream.Connect(ctx)
}

func (c *CoinbaseProvider) Subscribe(symbols []string) (<-chan *domain.Tick, <-chan error) {
	productIDs := make([]string, len(symbols))
	for i, symbol := range symbols {
		productIDs[i] = ToCoinbaseProduct(symbol)
	}

	subscribe := func(stream *Stream) error {
		subMsg := map[string]any{
			"type":        "subscribe",
			"product_ids": productIDs,
			"channels":    []string{"ticker"},
		}
		if err := stream.WriteJSON(subMsg); err != nil {
			return err
		}
		log.Printf("[%s] Subscribed to %v", c.Name(), productIDs)
		return nil
	}

	c.stream.StartResilient(subscribe, c.handleMessage)
	return c.stream.Ticks(), c.stream.Errors()
}

func (c *CoinbaseProvider) handleMessage(data []byte) {
	var ticker coinbaseTicker
	if err := json.Unmarshal(data, &ticker); err != nil || ticker.Type != "ticker" {
		return
	}

	price, err := strconv.ParseFloat(ticker.Price, 64)
	if err != nil {
		return
	}

	tick := AcquireTick()
	tick.Exchange = c.Name()
	tick.Symbol = FromCoinbaseProduct(ticker.ProductID)
	tick.Price = price
	tick.Volume = 1.0
	tick.Timestamp = time.Now()

	EmitTick(c.stream.Context(), c.stream.TickChannel(), tick)
}

func (c *CoinbaseProvider) Close() error {
	return c.stream.Close()
}
