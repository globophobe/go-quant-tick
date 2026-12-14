package quanttick

import (
	"time"

	"github.com/shopspring/decimal"
)

// Decimal is the package-wide exact numeric type for prices and sizes.
type Decimal = decimal.Decimal

// TradeEvent represents one exchange event or a group of consecutive events.
// UID identifies the first event within its market and symbol. Ticks is the
// number of fills, which can exceed one even for a single source event.
//
// Timestamp is UTC event time at microsecond precision. Nanoseconds holds the
// remaining 0–999 ns. ReceivedAt is local receipt time and stays out of JSON.
// Notional is the base quantity and Volume is the quote value. TickRule is
// +1 for an initiating buyer and -1 for an initiating seller.
//
// IsSequential is true only when the adapter reports continuity for every
// event in the group. It can be false on the first trade or when the venue
// provides no usable sequence.
type TradeEvent struct {
	Exchange     string    `json:"exchange"`
	UID          string    `json:"uid"`
	Symbol       string    `json:"symbol"`
	Timestamp    time.Time `json:"timestamp"`
	Nanoseconds  int       `json:"nanoseconds"`
	Price        Decimal   `json:"price"`
	Volume       Decimal   `json:"volume"`
	Notional     Decimal   `json:"notional"`
	TickRule     int       `json:"tickRule"`
	Ticks        int       `json:"ticks"`
	IsSequential bool      `json:"isSequential"`
	ReceivedAt   time.Time `json:"-"`
	// AdditionalUIDs lists the remaining event IDs in a saved group so the
	// database can recognize partial replays even when raw storage is off.
	AdditionalUIDs []string `json:"additionalUids,omitempty"`
}

func (t TradeEvent) ExchangeSymbol() (string, string) {
	return t.Exchange, t.Symbol
}

// NewTradeEvent uses the supplied quote volume when present, including zero.
// Otherwise it multiplies price by notional. A zero tick count defaults to one.
func NewTradeEvent(input TradeEventInput) TradeEvent {
	ticks := input.Ticks
	if ticks == 0 {
		ticks = 1
	}
	volume := input.Price.Mul(input.Notional)
	if input.Volume != nil {
		volume = *input.Volume
	}

	return TradeEvent{
		Exchange:     input.Exchange,
		UID:          input.UID,
		Symbol:       input.Symbol,
		Timestamp:    input.Timestamp,
		ReceivedAt:   input.ReceivedAt,
		Price:        input.Price,
		Volume:       volume,
		Notional:     input.Notional,
		TickRule:     input.TickRule,
		Nanoseconds:  input.Nanoseconds,
		Ticks:        ticks,
		IsSequential: input.IsSequential,
	}
}

type TradeEventInput struct {
	Exchange     string
	UID          string
	Symbol       string
	Timestamp    time.Time
	ReceivedAt   time.Time
	Price        Decimal
	Volume       *Decimal
	Notional     Decimal
	TickRule     int
	Nanoseconds  int
	Ticks        int
	IsSequential bool
}

func MustDecimal(value string) Decimal {
	amount, err := ParseDecimal(value)
	if err != nil {
		panic(err)
	}
	return amount
}

func ParseDecimal(value string) (Decimal, error) {
	return decimal.NewFromString(value)
}
