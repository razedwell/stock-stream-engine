package provider

import (
	"strings"
)

// ToCoinbaseProduct converts an internal symbol to Coinbase product ID format.
func ToCoinbaseProduct(symbol string) string {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if strings.HasSuffix(symbol, "USDT") {
		return strings.TrimSuffix(symbol, "USDT") + "-USD"
	}
	if strings.HasSuffix(symbol, "USD") {
		return strings.TrimSuffix(symbol, "USD") + "-USD"
	}
	return symbol
}

// FromCoinbaseProduct converts a Coinbase product ID to internal symbol format.
func FromCoinbaseProduct(productID string) string {
	productID = strings.ToUpper(strings.TrimSpace(productID))
	if strings.HasSuffix(productID, "-USD") {
		return strings.TrimSuffix(productID, "-USD") + "USDT"
	}
	return strings.ReplaceAll(productID, "-", "")
}

// ToOKXInstrument converts an internal symbol to OKX instrument ID format.
func ToOKXInstrument(symbol string) string {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if strings.HasSuffix(symbol, "USDT") {
		base := strings.TrimSuffix(symbol, "USDT")
		return base + "-USDT"
	}
	if len(symbol) > 3 {
		return symbol[:3] + "-" + symbol[3:]
	}
	return symbol
}

// FromOKXInstrument converts an OKX instrument ID to internal symbol format.
func FromOKXInstrument(instID string) string {
	return strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(instID), "-", ""))
}
