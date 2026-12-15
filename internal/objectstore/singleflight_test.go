package objectstore

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSingleflightDedup(t *testing.T) {
	var g flightGroup[string, int]
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	const n = 8
	var wg sync.WaitGroup
	results := make([]int, n)
	errs := make([]error, n)

	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			v, err := g.Do(context.Background(), "k1", func(flightCtx context.Context) (int, error) {
				if calls.Add(1) == 1 {
					close(started)
				}
				<-release
				return 42, nil
			})
			results[idx] = v
			errs[idx] = err
		}(i)
	}

	<-started
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("fn calls = %d, want 1", got)
	}
	for i := range n {
		if errs[i] != nil || results[i] != 42 {
			t.Fatalf("caller %d got (%d, %v), want (42, nil)", i, results[i], errs[i])
		}
	}
}

func TestSingleflightPartialCancelPreservesFlight(t *testing.T) {
	var g flightGroup[string, string]
	started := make(chan struct{})
	release := make(chan struct{})
	var flightCanceled atomic.Bool

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	ctx2 := context.Background()

	type res struct {
		val string
		err error
	}
	ch1 := make(chan res, 1)
	ch2 := make(chan res, 1)

	fn := func(flightCtx context.Context) (string, error) {
		close(started)
		select {
		case <-release:
			return "ok", nil
		case <-flightCtx.Done():
			flightCanceled.Store(true)
			return "", flightCtx.Err()
		}
	}

	go func() {
		v, err := g.Do(ctx1, "k", fn)
		ch1 <- res{val: v, err: err}
	}()
	<-started

	go func() {
		v, err := g.Do(ctx2, "k", fn)
		ch2 <- res{val: v, err: err}
	}()
	time.Sleep(20 * time.Millisecond)

	cancel1()
	r1 := <-ch1
	if !errors.Is(r1.err, context.Canceled) {
		t.Fatalf("cancelled waiter err = %v, want context.Canceled", r1.err)
	}

	time.Sleep(20 * time.Millisecond)
	if flightCanceled.Load() {
		t.Fatal("flightCtx was cancelled while another waiter was still active")
	}

	close(release)
	r2 := <-ch2
	if r2.err != nil || r2.val != "ok" {
		t.Fatalf("remaining waiter got (%q, %v), want (\"ok\", nil)", r2.val, r2.err)
	}
}

func TestSingleflightAllCancelAbortsFlightAndAllowsFreshFlight(t *testing.T) {
	var g flightGroup[string, string]
	started := make(chan struct{})
	aborted := make(chan struct{})

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())

	errCh1 := make(chan error, 1)
	errCh2 := make(chan error, 1)

	fn1 := func(flightCtx context.Context) (string, error) {
		close(started)
		<-flightCtx.Done()
		close(aborted)
		return "", flightCtx.Err()
	}

	go func() {
		_, err := g.Do(ctx1, "k", fn1)
		errCh1 <- err
	}()
	<-started

	go func() {
		_, err := g.Do(ctx2, "k", fn1)
		errCh2 <- err
	}()
	time.Sleep(20 * time.Millisecond)

	cancel1()
	if err := <-errCh1; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter1 err = %v, want context.Canceled", err)
	}
	select {
	case <-aborted:
		t.Fatal("flight aborted before last waiter cancelled")
	default:
	}

	cancel2()
	if err := <-errCh2; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter2 err = %v, want context.Canceled", err)
	}

	select {
	case <-aborted:
	case <-time.After(2 * time.Second):
		t.Fatal("flightCtx did not cancel after all waiters cancelled")
	}

	v, err := g.Do(context.Background(), "k", func(flightCtx context.Context) (string, error) {
		if flightCtx.Err() != nil {
			return "", flightCtx.Err()
		}
		return "fresh", nil
	})
	if err != nil || v != "fresh" {
		t.Fatalf("fresh flight got (%q, %v), want (\"fresh\", nil)", v, err)
	}
}
