package quanttick

import (
	"database/sql"
	"sync"
	"time"
)

// WebSocketDataStore writes minute buckets to quant_tick_websocket_data.
// The caller owns the database connection and must serialize writes to the
// same bucket across buffers.
type WebSocketDataStore struct {
	db *sql.DB
}

// WebSocketDataBufferConfig selects the quote volume threshold for each
// [ExchangeSymbolKey]. The buffer checks that the selected value is a
// non-negative int64 when a trade is published.
type WebSocketDataBufferConfig struct {
	DefaultSignificantTradeFilter Decimal
	SignificantThresholds         map[string]Decimal
}

// WebSocketDataBuffer collects trades until an explicit flush. Publishing can
// continue during a flush. If the write fails, the buffer merges the pending
// batch back with any arrivals so a later flush can retry it.
type WebSocketDataBuffer struct {
	mu      sync.Mutex
	flushMu sync.Mutex
	buckets map[websocketDataBucketKey]WebSocketDataBucket
	store   *WebSocketDataStore
	config  WebSocketDataBufferConfig
}

// WebSocketDataBucket holds one UTC minute for an exchange, API symbol and
// filter threshold. The store derives FilteredTrades when writing the bucket.
type WebSocketDataBucket struct {
	Exchange               string
	APISymbol              string
	SignificantTradeFilter int64
	Timestamp              time.Time
	RawTrades              []TradeEvent
	AggregatedTrades       []TradeEvent
	FilteredTrades         []SignificantTrade
	rawTradeUIDs           map[string]struct{}
	aggregatedTradeUIDs    map[string]struct{}
}

type websocketDataBucketKey struct {
	exchange               string
	symbol                 string
	significantTradeFilter int64
	timestamp              time.Time
}

type websocketDataTradePublisher struct {
	stream Stream
	buffer *WebSocketDataBuffer
}

func NewWebSocketDataStore(db *sql.DB) *WebSocketDataStore {
	return &WebSocketDataStore{db: db}
}

func NewWebSocketDataBuffer(store *WebSocketDataStore, config WebSocketDataBufferConfig) *WebSocketDataBuffer {
	return &WebSocketDataBuffer{
		buckets: make(map[websocketDataBucketKey]WebSocketDataBucket),
		store:   store,
		config: WebSocketDataBufferConfig{
			DefaultSignificantTradeFilter: config.DefaultSignificantTradeFilter,
			SignificantThresholds:         cloneThresholds(config.SignificantThresholds),
		},
	}
}

func (b *WebSocketDataBuffer) RawPublisher() Publisher[TradeEvent] {
	return websocketDataTradePublisher{stream: RawTrades, buffer: b}
}

// AggregatedPublisher accepts individual source events for aggregation at
// flush time. Pass it directly to [NewTradePipeline] so the store can match
// every incoming event against IDs in an earlier write.
func (b *WebSocketDataBuffer) AggregatedPublisher() Publisher[TradeEvent] {
	return websocketDataTradePublisher{stream: AggregatedTrades, buffer: b}
}
