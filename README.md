# Go Quant Tick

Go Quant Tick reads exchange WebSocket feeds and publishes raw, aggregated
and significant trades. Use the command to stream JSON Lines to stdout or
save trades to PostgreSQL.

## Try it locally

From the repository root, use the Go version in [go.mod](go.mod) to stream
Coinbase BTC-USD trades. Press Ctrl+C to stop.

```sh
COINBASE_SYMBOLS=BTC-USD WEBSOCKET_DATA_STREAMS=raw-trades \
  go run ./cmd/quanttick -publisher=stdout
```

Set at least one symbol in the environment. If you omit the symbols, the
command waits without subscribing to a feed.

The default publisher (`-publisher=db`) uses Cloud SQL for PostgreSQL with
IAM authentication. Set `PRODUCTION_DATABASE_HOST` to the instance connection
name and supply `DATABASE_USER` and `DATABASE_NAME`. See [.env.sample](.env.sample)
for the settings.

## Markets

Use comma-separated symbols in the exchange's own notation. You can set
several market variables in the same command.

| Market | Example setting | Standalone example |
| --- | --- | --- |
| Binance Spot | `BINANCE_SYMBOLS=BTCUSDT` | `go run ./examples/binance` |
| Binance Futures | `BINANCE_FUTURES_SYMBOLS=BTCUSDT` | `go run ./examples/binance-futures` |
| Bitfinex | `BITFINEX_SYMBOLS=tBTCF0:USTF0` | `go run ./examples/bitfinex` |
| Bybit Spot | `BYBIT_SPOT_SYMBOLS=BTCUSDT` | |
| Bybit Linear | `BYBIT_LINEAR_SYMBOLS=BTCUSDT` | `go run ./examples/bybit` |
| Bybit Inverse | `BYBIT_INVERSE_SYMBOLS=BTCUSD` | |
| Coinbase | `COINBASE_SYMBOLS=BTC-USD` | `go run ./examples/coinbase` |
| Deribit | `DERIBIT_SYMBOLS=BTC-PERPETUAL` | `go run ./examples/deribit` |
| Hyperliquid | `HYPERLIQUID_SYMBOLS=BTC` | `go run ./examples/hyperliquid` |
| Phoenix perpetuals | `PHOENIX_SYMBOLS=BTC` | `go run ./examples/phoenix` |

The standalone examples default to the symbols shown and print significant
trade payloads directly. The main command wraps each stdout payload with
its stream name.

## Streams and thresholds

Set `WEBSOCKET_DATA_STREAMS` to one or more comma-separated stream names.
The default is `significant-trades`.

| Stream | Output |
| --- | --- |
| `raw-trades` | One normalized event per source trade. An exchange can report multiple fills in one event. |
| `aggregated-trades` | For each market and symbol, consecutive events with the same direction and exact time form one group. |
| `significant-trades` | Each group that meets the volume threshold ends a segment. The output includes totals for the whole segment. |

`SIGNIFICANT_TRADE_FILTER` defaults to `1000` in the symbol's quote currency.
Database thresholds must be non-negative integers. Use `SYMBOL=THRESHOLD`
to override the default. This command sets the ETH threshold to USD 500
and keeps BTC at USD 1,000.

```sh
COINBASE_SYMBOLS=BTC-USD,ETH-USD=500 SIGNIFICANT_TRADE_FILTER=1000 \
  WEBSOCKET_DATA_STREAMS=aggregated-trades,significant-trades \
  go run ./cmd/quanttick -publisher=stdout
```

## Reading a significant trade

Suppose a BTC-USD sell worth USD 99.90 is followed by two buys worth USD 600
and USD 400 at the same instant. The buys form a single group that meets
the default threshold. Its `ticks` count is 2. The earlier sell brings
`totalTicks` to 3 and `totalVolume` to USD 1,099.90.

The command prints one JSON object per line, shown here with indentation.

```json
{
  "stream": "significant-trades",
  "payload": {
    "exchange": "coinbase",
    "uid": "101",
    "symbol": "BTC-USD",
    "timestamp": "2026-01-01T12:34:02.123456Z",
    "nanoseconds": 0,
    "price": "50000",
    "volume": "1000",
    "notional": "0.02",
    "tickRule": 1,
    "ticks": 2,
    "isSequential": false,
    "high": "50000",
    "low": "49950",
    "totalBuyVolume": "1000",
    "totalVolume": "1099.9",
    "totalBuyNotional": "0.02",
    "totalNotional": "0.022",
    "totalBuyTicks": 2,
    "totalTicks": 3
  }
}
```

- `notional` is the base quantity and `volume` is its quote value.
- `tickRule` is `1` for a buyer-initiated trade and `-1` for a seller-initiated trade.
- `timestamp` gives UTC time to microsecond precision. `nanoseconds` holds the remaining 0–999 ns.
- `isSequential` is false here because the first sell had no preceding trade to check.

When a later minute arrives or the stream is flushed, any remaining groups
below the threshold produce a context tick. It keeps the totals and sets
`volume`, `notional`, `tickRule` and `ticks` to JSON `null`.

## Tests

```sh
go test ./...
go test -race ./...
```
