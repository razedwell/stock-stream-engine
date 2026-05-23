# Crypto Stream Engine

Real-time cryptocurrency market data engine in Go. Ingests trade streams from multiple exchanges, normalizes symbols, computes VWAP and volatility, detects cross-exchange anomalies, and broadcasts results to a live dashboard over WebSocket.

[![Go Report Card](https://goreportcard.com/badge/github.com/razedwell/crypto-stream-engine)](https://goreportcard.com/report/github.com/razedwell/crypto-stream-engine)

## Architecture

```
┌─────────────┐  ┌──────────────┐  ┌─────────┐  ┌─────────┐
│   Binance   │  │   Coinbase   │  │  Bybit  │  │   OKX   │
│     WS      │  │      WS      │  │   WS    │  │   WS    │
└──────┬──────┘  └──────┬───────┘  └────┬────┘  └────┬────┘
       │                │               │            │
       └────────────────┴───────────────┴────────────┘
                                    │
                            [Symbol Normalization]
                                    │
                            ┌───────▼────────┐
                            │  Worker Pool   │
                            └───────┬────────┘
                                    │
                        ┌───────────┴───────────┐
                        │                       │
                   [Calculate]            [Detect Anomalies]
                   • VWAP                 • Spread threshold
                   • Volatility           • Volatility spike
                        │                       │
                        └───────────┬───────────┘
                                    │
                            ┌───────▼────────┐
                            │ WebSocket Hub  │
                            └───────┬────────┘
                                    │
                            ┌───────▼────────┐
                            │  Dashboard UI  │
                            └────────────────┘
```

Each exchange connector runs in its own goroutine with automatic reconnection. Workers use ring buffers for O(1) sliding-window math and `sync.Pool` to reuse tick objects under load.

## Quick Start

**Prerequisites:** Go 1.25+, Make (optional)

```bash
git clone https://github.com/razedwell/crypto-stream-engine
cd crypto-stream-engine

go mod download
make build
./bin/crypto-stream-engine
```

Server starts at `http://localhost:8080`.

**Docker:**

```bash
make docker-build
make docker-run
```

## Configuration

All settings are environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `HTTP_ADDR` | `:8080` | HTTP listen address |
| `WORKER_POOL_SIZE` | `10` | Processing workers |
| `CHANNEL_BUFFER_SIZE` | `10000` | Central channel buffer |
| `VWAP_WINDOW_SECONDS` | `60` | VWAP window |
| `VOLATILITY_WINDOW_SECONDS` | `10` | Volatility window |
| `SPREAD_THRESHOLD_PERCENT` | `0.5` | Spread alert threshold (%) |
| `VOLATILITY_MULTIPLIER` | `3.0` | Volatility spike multiplier |
| `SHUTDOWN_TIMEOUT` | `30s` | Graceful shutdown timeout |

```bash
WORKER_POOL_SIZE=20 CHANNEL_BUFFER_SIZE=20000 ./bin/crypto-stream-engine
```

## Metrics

Prometheus endpoint: `GET /metrics`

| Metric | Description |
|--------|-------------|
| `crypto_stream_messages_processed_total` | Messages processed by exchange/symbol |
| `crypto_stream_processing_latency_seconds` | Processing latency histogram |
| `crypto_stream_active_workers` | Active worker goroutines |
| `crypto_stream_alerts_generated_total` | Alerts by type and severity |
| `crypto_stream_websocket_connections` | Connected dashboard clients |
| `crypto_stream_channel_utilization_percent` | Channel buffer utilization |

```bash
curl http://localhost:8080/metrics
# or
make metrics
```

## Testing

```bash
make test    # unit tests
make race    # race detector
make bench   # ring buffer benchmarks
```

Example benchmark output:

```
BenchmarkRingBufferAdd-8         50000000    25.4 ns/op    0 B/op    0 allocs/op
BenchmarkRingBufferVWAP-8       100000000    10.2 ns/op    0 B/op    0 allocs/op
BenchmarkRingBufferConcurrent-8  10000000   124   ns/op    0 B/op    0 allocs/op
```

## License

MIT
