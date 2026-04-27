package provider

import (
	"context"
	"encoding/json"
	"log"
	"strconv"
	"time"

	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

const okxWSURL = "wss://ws.okx.com:8443/ws/v5/public"

// OKXProvider implements the Provider interface for OKX.
type OKXProvider struct {
	stream *Stream
}

type okxMessage struct {
	Arg struct {
		Channel string `json:"channel"`
	} `json:"arg"`
	Data []struct {
		InstID    string `json:"instId"`
		Price     string `json:"px"`
		Size      string `json:"sz"`
		Timestamp string `json:"ts"`
	} `json:"data"`
}

func NewOKXProvider() *OKXProvider {
	return &OKXProvider{
		stream: NewStream("okx", okxWSURL),
	}
}

func (o *OKXProvider) Name() string {
	return o.stream.Name()
}

func (o *OKXProvider) Connect(ctx context.Context) error {
	return o.stream.Connect(ctx)
}

func (o *OKXProvider) Subscribe(symbols []string) (<-chan *domain.Tick, <-chan error) {
	args := make([]map[string]string, len(symbols))
	for i, symbol := range symbols {
		args[i] = map[string]string{
			"channel": "trades",
			"instId":  ToOKXInstrument(symbol),
		}
	}

	subscribe := func(stream *Stream) error {
		subMsg := map[string]any{
			"op":   "subscribe",
			"args": args,
		}
		if err := stream.WriteJSON(subMsg); err != nil {
			return err
		}
		log.Printf("[%s] Subscribed to %v", o.Name(), args)
		return nil
	}

	o.stream.StartResilient(subscribe, o.handleMessage)
	return o.stream.Ticks(), o.stream.Errors()
}

func (o *OKXProvider) handleMessage(data []byte) {
	var msg okxMessage
	if err := json.Unmarshal(data, &msg); err != nil || msg.Arg.Channel != "trades" {
		return
	}

	for _, trade := range msg.Data {
		price, err := strconv.ParseFloat(trade.Price, 64)
		if err != nil {
			continue
		}

		volume, err := strconv.ParseFloat(trade.Size, 64)
		if err != nil {
			continue
		}

		timestamp, err := strconv.ParseInt(trade.Timestamp, 10, 64)
		if err != nil {
			timestamp = time.Now().UnixMilli()
		}

		tick := AcquireTick()
		tick.Exchange = o.Name()
		tick.Symbol = FromOKXInstrument(trade.InstID)
		tick.Price = price
		tick.Volume = volume
		tick.Timestamp = time.UnixMilli(timestamp)

		EmitTick(o.stream.Context(), o.stream.TickChannel(), tick)
	}
}

func (o *OKXProvider) Close() error {
	return o.stream.Close()
}
