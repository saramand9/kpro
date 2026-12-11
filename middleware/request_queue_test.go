package middleware

import (
	"context"
	"errors"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/saramand9/kpro/core"
)

func mustRequestQueue(t *testing.T, config RequestQueueConfig) *RequestQueue {
	t.Helper()
	q, err := NewRequestQueue(config)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func TestRequestQueueConfig(t *testing.T) {
	for _, config := range []RequestQueueConfig{
		{}, {MaxConcurrent: -1}, {MaxConcurrent: 1, MaxQueued: -1},
		{MaxConcurrent: 1, MaxWait: -1}, {MaxConcurrent: 1, MaxQueued: 1},
	} {
		if _, err := NewRequestQueue(config); err == nil {
			t.Errorf("accepted invalid config %+v", config)
		}
	}
}

// Called inside a synctest bubble so admission order and queue time are deterministic.
func queueAdmission(q *RequestQueue, ctx context.Context, key string) <-chan error {
	result := make(chan error, 1)
	go func() { result <- q.acquire(ctx, key) }()
	synctest.Wait()
	return result
}

func expectAdmission(t *testing.T, result <-chan error, want error) {
	t.Helper()
	synctest.Wait()
	select {
	case got := <-result:
		if !errors.Is(got, want) {
			t.Fatalf("acquire = %v, want %v", got, want)
		}
	default:
		t.Fatal("request is still waiting")
	}
}

func TestRequestQueueFIFOAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := mustRequestQueue(t, RequestQueueConfig{MaxConcurrent: 1, MaxQueued: 2, MaxWait: time.Second})
		ctx := context.Background()
		expectAdmission(t, queueAdmission(q, ctx, ""), nil)
		first := queueAdmission(q, ctx, "")
		second := queueAdmission(q, ctx, "")
		expectAdmission(t, queueAdmission(q, ctx, ""), core.ErrOverloaded)
		q.release("")
		expectAdmission(t, first, nil)
		time.Sleep(time.Second)
		expectAdmission(t, second, core.ErrOverloaded)
		q.release("")
		if got := q.Snapshot(); got != (RequestQueueStats{Full: 1, TimedOut: 1}) {
			t.Fatalf("after drain: %+v", got)
		}
	})
}

func TestRequestQueueUnkeyedConcurrentSlots(t *testing.T) {
	q := mustRequestQueue(t, RequestQueueConfig{MaxConcurrent: 2})
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := q.acquire(ctx, ""); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.acquire(ctx, ""); !errors.Is(err, core.ErrOverloaded) {
		t.Fatalf("excess request = %v", err)
	}
	q.release("")
	q.release("")
	if got := q.Snapshot(); got != (RequestQueueStats{Full: 1}) {
		t.Fatalf("after drain: %+v", got)
	}
}

func TestRequestQueueCanceledKeyHeadAndFollower(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := mustRequestQueue(t, RequestQueueConfig{
			MaxConcurrent: 2, MaxQueued: 4, MaxWait: time.Minute,
			Key: func(inv core.Invocation) string { return inv.Operation() },
		})
		ctx := context.Background()
		expectAdmission(t, queueAdmission(q, ctx, "A"), nil)
		nextA := queueAdmission(q, ctx, "A")
		// A waiting for A must leave the second execution slot available to B.
		expectAdmission(t, queueAdmission(q, ctx, "B"), nil)
		headCtx, cancelHead := context.WithCancel(ctx)
		firstC := queueAdmission(q, headCtx, "C")
		middleCtx, cancelMiddle := context.WithCancel(ctx)
		middleC := queueAdmission(q, middleCtx, "C")
		lastC := queueAdmission(q, ctx, "C")
		expectAdmission(t, queueAdmission(q, ctx, "D"), core.ErrOverloaded)
		cancelMiddle()
		expectAdmission(t, middleC, context.Canceled)
		cancelHead()
		expectAdmission(t, firstC, context.Canceled)

		q.release("B")
		expectAdmission(t, lastC, nil)
		q.release("A")
		expectAdmission(t, nextA, nil)
		q.release("C")
		q.release("A")
		if got := q.Snapshot(); got != (RequestQueueStats{Full: 1}) || len(q.followers) != 0 {
			t.Fatalf("after drain: %+v, keys %d", got, len(q.followers))
		}
	})
}

func TestRequestQueueKeyedFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := mustRequestQueue(t, RequestQueueConfig{
			MaxConcurrent: 1, MaxQueued: 3, MaxWait: time.Second,
			Key: func(inv core.Invocation) string { return inv.Operation() },
		})
		ctx := context.Background()
		expectAdmission(t, queueAdmission(q, ctx, "A"), nil)
		first := queueAdmission(q, ctx, "A")
		second := queueAdmission(q, ctx, "A")
		other := queueAdmission(q, ctx, "B")
		q.release("A")
		expectAdmission(t, other, nil)
		q.release("B")
		expectAdmission(t, first, nil)
		q.release("A")
		expectAdmission(t, second, nil)
		q.release("A")
	})
}

func TestRequestQueueWaitBoundEndsAtAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := mustRequestQueue(t, RequestQueueConfig{MaxConcurrent: 1, MaxQueued: 1, MaxWait: time.Second})
		ctx := context.Background()
		expectAdmission(t, queueAdmission(q, ctx, ""), nil)
		waitCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancel()
		short := queueAdmission(q, waitCtx, "")
		time.Sleep(10 * time.Millisecond)
		expectAdmission(t, short, context.DeadlineExceeded)

		handle := q.Middleware()(func(inv core.Invocation) error {
			time.Sleep(2 * time.Second)
			return inv.Context().Err()
		})
		result := make(chan error, 1)
		go func() { result <- handle(core.NewInvocation(core.InvocationOptions{})) }()
		synctest.Wait()
		q.release("")
		if err := <-result; err != nil {
			t.Fatalf("admitted handler = %v", err)
		}
		if got := q.Snapshot(); got != (RequestQueueStats{}) {
			t.Fatalf("after handler completion: %+v", got)
		}
	})
}

func TestRequestQueueCancellationDuringHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := mustRequestQueue(t, RequestQueueConfig{
			MaxConcurrent: 1, MaxQueued: 2, MaxWait: time.Minute,
			Key: func(inv core.Invocation) string { return inv.Operation() },
		})
		ctx := context.Background()
		expectAdmission(t, queueAdmission(q, ctx, "A"), nil)
		waitCtx, cancel := context.WithCancel(ctx)
		canceled := queueAdmission(q, waitCtx, "B")
		successor := queueAdmission(q, ctx, "B")

		// Handoff wins the lock while the canceled request is withdrawing.
		q.mu.Lock()
		cancel()
		q.releaseLocked("A")
		q.mu.Unlock()
		expectAdmission(t, canceled, context.Canceled)
		expectAdmission(t, successor, nil)
		q.release("B")
		if got := q.Snapshot(); got != (RequestQueueStats{}) || len(q.followers) != 0 {
			t.Fatalf("after handoff: %+v, keys %d", got, len(q.followers))
		}
	})
}

func TestRequestQueueReleasesOnHandlerExit(t *testing.T) {
	q := mustRequestQueue(t, RequestQueueConfig{MaxConcurrent: 1})
	inv := core.NewInvocation(core.InvocationOptions{})
	handlerErr := errors.New("handler failed")
	fail := q.Middleware()(func(core.Invocation) error { return handlerErr })
	if err := fail(inv); err != handlerErr {
		t.Fatalf("handler error = %v", err)
	}
	func() {
		defer func() {
			if p := recover(); p != "boom" {
				t.Fatalf("panic = %v", p)
			}
		}()
		_ = q.Middleware()(func(core.Invocation) error { panic("boom") })(inv)
	}()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := fail(core.WithInvocationContext(inv, canceled)); !errors.Is(err, context.Canceled) {
		t.Fatalf("already canceled request = %v", err)
	}
	if got := q.Snapshot(); got != (RequestQueueStats{}) {
		t.Fatalf("after handler exit: %+v", got)
	}
}

func TestRequestQueueConcurrentAccounting(t *testing.T) {
	const senders, callsPerSender, devices, slots = 32, 125, 8, 4
	q := mustRequestQueue(t, RequestQueueConfig{
		MaxConcurrent: slots, MaxQueued: senders, MaxWait: time.Minute,
		Key: func(inv core.Invocation) string { return strconv.Itoa(inv.Native().(int) % devices) },
	})
	var active, completed atomic.Int32
	var deviceActive [devices]atomic.Int32
	handle := q.Middleware()(func(inv core.Invocation) error {
		device := &deviceActive[inv.Native().(int)%devices]
		if device.Add(1) != 1 {
			t.Error("concurrent handlers for the same device")
		}
		if active.Add(1) > slots {
			t.Error("route concurrency exceeded")
		}
		runtime.Gosched()
		active.Add(-1)
		device.Add(-1)
		completed.Add(1)
		return nil
	})
	var callers sync.WaitGroup
	start := make(chan struct{})
	for sender := range senders {
		callers.Go(func() {
			<-start
			for seq := range callsPerSender {
				inv := core.NewInvocation(core.InvocationOptions{Native: sender*callsPerSender + seq})
				if err := handle(inv); err != nil {
					t.Errorf("sender %d request %d: %v", sender, seq, err)
					return
				}
			}
		})
	}
	close(start)
	callers.Wait()
	if got := completed.Load(); got != senders*callsPerSender {
		t.Fatalf("completed %d requests, want %d", got, senders*callsPerSender)
	}
	if got := q.Snapshot(); got != (RequestQueueStats{}) || len(q.followers) != 0 {
		t.Fatalf("after burst: %+v, keys %d", got, len(q.followers))
	}
}
