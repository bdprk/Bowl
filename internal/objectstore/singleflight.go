package objectstore

import (
	"context"
	"fmt"
	"sync"
)

type flightCall[V any] struct {
	done    chan struct{}
	cancel  context.CancelFunc
	val     V
	err     error
	waiters int
}

type flightGroup[K comparable, V any] struct {
	mu    sync.Mutex
	calls map[K]*flightCall[V]
}

func (g *flightGroup[K, V]) Do(
	ctx context.Context,
	key K,
	fn func(flightCtx context.Context) (V, error),
) (V, error) {
	return g.doWithHook(ctx, key, nil, fn)
}

func (g *flightGroup[K, V]) doWithHook(
	ctx context.Context,
	key K,
	onStart func() func(),
	fn func(flightCtx context.Context) (V, error),
) (V, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		var zero V
		return zero, err
	}

	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[K]*flightCall[V])
	}
	c, exists := g.calls[key]
	if exists {
		c.waiters++
		g.mu.Unlock()
	} else {
		flightCtx, cancel := context.WithCancel(context.Background())
		c = &flightCall[V]{
			done:    make(chan struct{}),
			cancel:  cancel,
			waiters: 1,
		}
		g.calls[key] = c
		g.mu.Unlock()

		var cleanup func()
		if onStart != nil {
			cleanup = onStart()
		}
		go g.run(key, c, flightCtx, fn, cleanup)
	}

	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		g.mu.Lock()
		c.waiters--
		shouldCancel := c.waiters == 0
		if shouldCancel && g.calls[key] == c {
			delete(g.calls, key)
		}
		g.mu.Unlock()
		if shouldCancel {
			c.cancel()
		}
		var zero V
		return zero, ctx.Err()
	}
}

func (g *flightGroup[K, V]) run(
	key K,
	c *flightCall[V],
	flightCtx context.Context,
	fn func(context.Context) (V, error),
	cleanup func(),
) {
	defer func() {
		if r := recover(); r != nil {
			c.err = fmt.Errorf("objectstore: singleflight panic: %v", r)
		}
		g.mu.Lock()
		if g.calls[key] == c {
			delete(g.calls, key)
		}
		g.mu.Unlock()
		c.cancel()
		if cleanup != nil {
			cleanup()
		}
		close(c.done)
	}()

	c.val, c.err = fn(flightCtx)
}
