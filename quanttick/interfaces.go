// Package quanttick normalizes exchange trades and publishes raw, aggregated
// and significant trades. [RunExchanges] feeds a [TradePipeline] from one or
// more adapters. Callers flush the pipeline and any database buffer on shutdown.
package quanttick

import "context"

// Exchange streams normalized trade events from one market data source.
type Exchange interface {
	Name() string
	// Trades starts one stateful stream. Adapter instances support one active call.
	// The error channel contains best-effort diagnostics and may drop errors.
	// Close both channels when the stream stops so [RunExchanges] can drain.
	Trades(ctx context.Context) (<-chan TradeEvent, <-chan error)
}

// Aggregator accepts one normalized trade and emits zero or more derived events.
type Aggregator[T any] interface {
	Add(trade TradeEvent) ([]T, error)
	// Flush emits pending output for one [ExchangeSymbolKey].
	Flush(key string) ([]T, error)
}

// Publisher writes one payload to an external sink.
type Publisher[T any] interface {
	Publish(ctx context.Context, payload T) error
}
