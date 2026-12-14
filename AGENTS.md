# Working on this project

## Where to start

| Task | Start here |
| --- | --- |
| Configure markets and publishers | [Collector](cmd/quanttick/main.go) and [symbol thresholds](quanttick/symbol_thresholds.go) |
| Decode trades or recover a connection | [Exchange adapters](quanttick/exchanges/), the venue's protocol, recovery code and tests |
| Change a stream | [TradeEvent](quanttick/trade_event.go), [pipeline](quanttick/pipeline.go), [aggregation](quanttick/trade_aggregator.go) and [filtering](quanttick/significant_aggregator.go) |
| Save or extend a minute | [Flush worker](cmd/quanttick/bucket_flush_worker.go), [buffer](quanttick/websocket_data_buffer.go), [merge](quanttick/websocket_data_merge.go) and [store](quanttick/websocket_data_store.go) |

## Market data

- Preserve venue prices, quantities and timestamps through normalization.
  Use decimal arithmetic. `notional` is base quantity and `volume` is quote
  value. Keep UTC event time and residual nanoseconds separate from receipt time.
- Check message structure, required fields, venue rules and arithmetic
  preconditions. Unusual values alone, including zero or negative values,
  do not justify a new filter. Check the original payload before changing
  how the adapter interprets it.
- Preserve distinct fills at the same instant. Use venue evidence to establish
  identity and order. Keep feed order for ties when IDs are opaque.
- Keep incomplete recovery visible. Check where REST history meets the live
  stream, including overlap, gaps and the ordering of buffered messages.

## Collection and verification

- Assume one collector writes a given market and symbol. Keep pipeline calls
  serialized. Database flushes can overlap incoming trades. Preserve atomic
  writes, pending data after a failed flush and the final drain on shutdown.
- Test reconnects and process restarts separately. A fresh process has no
  in-memory trade history. For replay changes, restart inside a saved group
  with raw storage both enabled and disabled.
- For persistence changes, exercise the actual publisher and read the saved
  minute back. Cover idle minutes and late arrivals when changing flush timing.
  For stream changes, check the JSON seen by readers.
- Compare each output with the original events. Count venue ticks independently
  of event IDs. Aggregate `ticks` and filtered `totalTicks` can agree even when
  both include a duplicate or miss a fill.
- A constructed database row can test a reader. To establish a collector bug,
  show how the adapter, pipeline and publisher can produce it. Prefer a small
  deterministic replay in the existing tests.

## Local checks

Run `gofmt` on changed Go files. From the repository root, run the relevant
checks below. Use the local test servers and SQLite fixtures. Check
PostgreSQL-specific behavior on a disposable local database. Keep production
databases, credentials and deployment commands out of tests.

```sh
go test ./...
go test -race ./...
go vet ./...
go build -o /tmp/quanttick ./cmd/quanttick
git diff --check
```

## Documentation

Keep [README.md](README.md) focused on running the collector and interpreting
its output. Check examples against the publisher. Keep contributor guidance
here and caller-visible contracts in Go doc comments. Explain non-obvious
ordering beside the operation. Keep project documentation self-contained
and leave release history and downstream rollout instructions out.
