package provider

import (
	"testing"
	"time"
)

func TestSymbolConversions(t *testing.T) {
	tests := []struct {
		symbol string
		coin   string
		okx    string
	}{
		{symbol: "BTCUSDT", coin: "BTC-USD", okx: "BTC-USDT"},
		{symbol: "ETHUSDT", coin: "ETH-USD", okx: "ETH-USDT"},
	}

	for _, tt := range tests {
		if got := ToCoinbaseProduct(tt.symbol); got != tt.coin {
			t.Fatalf("coinbase product for %s: got %s want %s", tt.symbol, got, tt.coin)
		}
		if got := FromCoinbaseProduct(tt.coin); got != tt.symbol {
			t.Fatalf("coinbase symbol for %s: got %s want %s", tt.coin, got, tt.symbol)
		}
		if got := ToOKXInstrument(tt.symbol); got != tt.okx {
			t.Fatalf("okx instrument for %s: got %s want %s", tt.symbol, got, tt.okx)
		}
		if got := FromOKXInstrument(tt.okx); got != tt.symbol {
			t.Fatalf("okx symbol for %s: got %s want %s", tt.okx, got, tt.symbol)
		}
	}
}

func TestNextBackoff(t *testing.T) {
	if got := nextBackoff(time.Second); got != 2*time.Second {
		t.Fatalf("expected 2s, got %s", got)
	}
	if got := nextBackoff(20 * time.Second); got != maxReconnectDelay {
		t.Fatalf("expected capped backoff, got %s", got)
	}
}
