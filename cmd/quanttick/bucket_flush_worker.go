package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

type bucketFlushBeforeer interface {
	FlushBefore(context.Context, string, string, time.Time) (int, error)
}

const minuteFlushGrace = time.Second

type bucketFlushRequest struct {
	exchange  string
	symbol    string
	timestamp time.Time
	failures  int
	notBefore time.Time
}

type bucketFlushKey struct {
	exchange string
	symbol   string
}

type bucketFlushWorker struct {
	flusher   bucketFlushBeforeer
	timeout   time.Duration
	onError   func(error)
	wake      chan struct{}
	done      chan struct{}
	cancel    context.CancelFunc
	retryWait func(int) time.Duration
	mu        sync.Mutex
	pending   map[bucketFlushKey]bucketFlushRequest
	order     []bucketFlushKey
	latest    map[bucketFlushKey]time.Time
	accepting bool
}

func newBucketFlushWorker(
	ctx context.Context,
	flusher bucketFlushBeforeer,
	timeout time.Duration,
	onError func(error),
) *bucketFlushWorker {
	return newBucketFlushWorkerWithRetry(ctx, flusher, timeout, onError, bucketFlushRetryDelay)
}

func newBucketFlushWorkerWithRetry(
	ctx context.Context,
	flusher bucketFlushBeforeer,
	timeout time.Duration,
	onError func(error),
	retryWait func(int) time.Duration,
) *bucketFlushWorker {
	workerCtx, cancel := context.WithCancel(ctx)
	worker := &bucketFlushWorker{
		flusher:   flusher,
		timeout:   timeout,
		onError:   onError,
		wake:      make(chan struct{}, 1),
		done:      make(chan struct{}),
		cancel:    cancel,
		retryWait: retryWait,
		pending:   make(map[bucketFlushKey]bucketFlushRequest),
		latest:    make(map[bucketFlushKey]time.Time),
		accepting: true,
	}
	go worker.run(workerCtx)
	return worker
}

func (w *bucketFlushWorker) Request(exchange string, symbol string, timestamp time.Time) {
	request := bucketFlushRequest{
		exchange:  exchange,
		symbol:    symbol,
		timestamp: timestamp.UTC(),
	}
	key := bucketFlushKey{exchange: exchange, symbol: symbol}

	w.mu.Lock()
	if !w.accepting {
		w.mu.Unlock()
		return
	}
	if request.timestamp.After(w.latest[key]) {
		w.latest[key] = request.timestamp
	}
	shouldSignal := w.enqueue(request)
	w.mu.Unlock()
	if shouldSignal {
		w.signal()
	}
}

// Called with mu held. Advancing the boundary must respect any retry delay.
func (w *bucketFlushWorker) enqueue(request bucketFlushRequest) bool {
	key := bucketFlushKey{exchange: request.exchange, symbol: request.symbol}
	pending, exists := w.pending[key]
	if !exists {
		w.order = append(w.order, key)
	} else {
		if pending.timestamp.After(request.timestamp) {
			request.timestamp = pending.timestamp
		}
		if pending.notBefore.After(request.notBefore) {
			request.notBefore = pending.notBefore
		}
		request.failures = max(request.failures, pending.failures)
	}
	w.pending[key] = request
	return !exists
}

// The database buffer already holds each input, including the last trade of
// a quiet symbol. Queue it once when its minute closes and reuse normal retries.
func (w *bucketFlushWorker) closeMinutes(boundary time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for key, latest := range w.latest {
		if latest.Before(boundary) {
			w.enqueue(bucketFlushRequest{
				exchange: key.exchange, symbol: key.symbol, timestamp: boundary,
			})
			delete(w.latest, key)
		}
	}
}

func (w *bucketFlushWorker) Close() {
	w.mu.Lock()
	w.accepting = false
	w.mu.Unlock()
	w.cancel()
	<-w.done
}

func (w *bucketFlushWorker) run(ctx context.Context) {
	defer close(w.done)
	nextClose := time.Now().UTC().Truncate(time.Minute).Add(time.Minute + minuteFlushGrace)
	timer := time.NewTimer(time.Until(nextClose))
	defer timer.Stop()
	for {
		now := time.Now().UTC()
		if !now.Before(nextClose) {
			boundary := now.Truncate(time.Minute)
			w.closeMinutes(boundary)
			nextClose = boundary.Add(time.Minute + minuteFlushGrace)
		}
		request, delay, ok := w.take(now)
		if !ok {
			if remaining := nextClose.Sub(now); delay == 0 || remaining < delay {
				delay = remaining
			}
			timer.Reset(delay)
			select {
			case <-ctx.Done():
				return
			case <-w.wake:
			case <-timer.C:
			}
			continue
		}

		flushCtx, cancel := context.WithTimeout(ctx, w.timeout)
		_, err := w.flusher.FlushBefore(flushCtx, request.exchange, request.symbol, request.timestamp)
		cancel()
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		request.failures++
		request.notBefore = time.Now().Add(w.retryWait(request.failures))
		w.requeue(request)
		if w.onError != nil {
			w.onError(fmt.Errorf(
				"flush websocket data before %s %s %s: %w",
				request.exchange,
				request.symbol,
				request.timestamp.Format(time.RFC3339Nano),
				err,
			))
		}
	}
}

func (w *bucketFlushWorker) take(now time.Time) (bucketFlushRequest, time.Duration, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.pending) == 0 {
		return bucketFlushRequest{}, 0, false
	}

	readyIndex := -1
	var nextAttempt time.Time
	for index, key := range w.order {
		request := w.pending[key]
		if !request.notBefore.After(now) {
			readyIndex = index
			break
		}
		if nextAttempt.IsZero() || request.notBefore.Before(nextAttempt) {
			nextAttempt = request.notBefore
		}
	}
	if readyIndex == -1 {
		return bucketFlushRequest{}, nextAttempt.Sub(now), false
	}

	key := w.order[readyIndex]
	copy(w.order[readyIndex:], w.order[readyIndex+1:])
	w.order[len(w.order)-1] = bucketFlushKey{}
	w.order = w.order[:len(w.order)-1]
	request := w.pending[key]
	delete(w.pending, key)
	return request, 0, true
}

func (w *bucketFlushWorker) requeue(request bucketFlushRequest) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.accepting {
		w.enqueue(request)
	}
}

func (w *bucketFlushWorker) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func bucketFlushRetryDelay(failures int) time.Duration {
	if failures < 1 {
		failures = 1
	}
	delay := 250 * time.Millisecond
	for attempt := 1; attempt < failures && delay < 30*time.Second; attempt++ {
		delay *= 2
	}
	if delay > 30*time.Second {
		delay = 30 * time.Second
	}
	// Keep retries from synchronizing across collectors while retaining a firm
	// upper bound on outage traffic.
	jitter := delay / 4
	return delay - jitter + time.Duration(rand.Int64N(int64(jitter)+1))
}
