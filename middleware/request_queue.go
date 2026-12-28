package middleware

import (
	"container/list"
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/saramand9/kpro/core"
)

// RequestQueueConfig bounds handler admission for one queue instance.
type RequestQueueConfig struct {
	// MaxConcurrent is the maximum number of admitted handlers.
	MaxConcurrent int
	// MaxQueued is the maximum number of waiting requests. Zero rejects
	// immediately when a request cannot run.
	MaxQueued int
	// MaxWait bounds the wait for admission. It must be positive when MaxQueued > 0.
	MaxWait time.Duration
	// Key optionally serializes requests with the same key in admission order.
	// An empty string is a valid shared key.
	Key func(core.Invocation) string
}

// RequestQueueStats reports current slot usage and cumulative overloads.
type RequestQueueStats struct {
	Running  int
	Waiting  int
	Full     uint64 // Requests rejected for lack of queue space.
	TimedOut uint64 // Requests that exhausted MaxWait.
}

// RequestQueue limits work in the caller's request goroutine. Each instance
// has its own budget, including when its middleware wraps several handlers.
type RequestQueue struct {
	config RequestQueueConfig
	mu     sync.Mutex
	stats  RequestQueueStats

	// ready holds FIFO waiters eligible for the next execution slot. With key
	// ordering, the active or ready head of each key owns a FIFO of followers.
	ready     list.List
	followers map[string]*list.List
}

// NewRequestQueue creates an in-memory admission queue.
func NewRequestQueue(config RequestQueueConfig) (*RequestQueue, error) {
	if config.MaxConcurrent < 1 {
		return nil, errors.New("request queue MaxConcurrent must be positive")
	}
	if config.MaxQueued < 0 || config.MaxWait < 0 {
		return nil, errors.New("request queue MaxQueued and MaxWait must be non-negative")
	}
	if config.MaxQueued > 0 && config.MaxWait == 0 {
		return nil, errors.New("request queue MaxWait must be positive when queuing is enabled")
	}
	q := &RequestQueue{config: config}
	if config.Key != nil {
		q.followers = make(map[string]*list.List)
	}
	return q, nil
}

// Middleware admits a request before calling the rest of the chain. A full
// queue or expired queue wait returns core.ErrOverloaded (HTTP 503).
// Cancellation returns the request context's error.
func (q *RequestQueue) Middleware() core.Middleware {
	return func(next core.InvocationHandler) core.InvocationHandler {
		return func(inv core.Invocation) error {
			ctx := inv.Context()
			var key string
			if q.config.Key != nil {
				// The native handler can reuse the memory behind a path or header.
				key = strings.Clone(q.config.Key(inv))
			}
			if err := q.acquire(ctx, key); err != nil {
				return err
			}
			defer q.release(key)
			if err := ctx.Err(); err != nil {
				return err
			}
			return next(inv)
		}
	}
}

// Snapshot returns the counters for this instance across all its handlers.
func (q *RequestQueue) Snapshot() RequestQueueStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.stats
}

func (q *RequestQueue) acquire(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	followers := q.followers[key]
	canRun := followers == nil && q.stats.Running < q.config.MaxConcurrent
	if !canRun && q.stats.Waiting >= q.config.MaxQueued {
		q.stats.Full++
		q.mu.Unlock()
		return core.ErrOverloaded
	}
	if q.followers != nil && followers == nil {
		q.followers[key] = new(list.List)
	}
	if canRun {
		q.stats.Running++
		q.mu.Unlock()
		return nil
	}
	deadline := time.Now().Add(q.config.MaxWait)
	w := &requestWaiter{granted: make(chan struct{})}
	if followers == nil {
		w.enqueue(&q.ready)
	} else {
		w.enqueue(followers)
	}
	q.stats.Waiting++
	q.mu.Unlock()

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-w.granted:
	case <-ctx.Done():
	case <-timer.C:
	}
	err := ctx.Err()
	if err == nil && time.Now().Before(deadline) {
		return nil
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	if w.queue == nil {
		// A release handed us a slot while cancellation or expiry woke us.
		q.releaseLocked(key)
	} else {
		head := w.queue == &q.ready
		w.remove()
		q.stats.Waiting--
		if head {
			q.advanceKey(key)
		}
	}
	if err != nil {
		return err
	}
	q.stats.TimedOut++
	return core.ErrOverloaded
}

func (q *RequestQueue) release(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.releaseLocked(key)
}

func (q *RequestQueue) releaseLocked(key string) {
	q.advanceKey(key)
	first := q.ready.Front()
	if first == nil {
		q.stats.Running--
		return
	}
	w := first.Value.(*requestWaiter)
	w.remove()
	q.stats.Waiting--
	close(w.granted) // Transfer the existing slot to exactly one waiter.
}

func (q *RequestQueue) advanceKey(key string) {
	followers := q.followers[key]
	if followers == nil {
		return
	}
	first := followers.Front()
	if first == nil {
		delete(q.followers, key)
		return
	}
	next := first.Value.(*requestWaiter)
	next.remove()
	next.enqueue(&q.ready)
}

type requestWaiter struct {
	granted chan struct{}
	queue   *list.List // nil after handoff
	element *list.Element
}

func (w *requestWaiter) enqueue(queue *list.List) {
	w.queue = queue
	w.element = queue.PushBack(w)
}

func (w *requestWaiter) remove() {
	w.queue.Remove(w.element)
	w.queue = nil
	w.element = nil
}
