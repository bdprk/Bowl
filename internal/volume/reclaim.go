package volume

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/layer"
)

const reclaimDeleteTimeout = 30 * time.Second

type layerReclaimer struct {
	layers layer.Store

	mu     sync.Mutex
	cond   *sync.Cond
	queue  []layer.LayerID
	active bool
	closed bool
	wg     sync.WaitGroup
}

func newLayerReclaimer(layers layer.Store) *layerReclaimer {
	r := &layerReclaimer{layers: layers}
	r.cond = sync.NewCond(&r.mu)
	r.wg.Add(1)
	go r.run()
	return r
}

func (r *layerReclaimer) Enqueue(ids ...layer.LayerID) {
	if len(ids) == 0 {
		return
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	added := false
	for _, id := range ids {
		if id == "" {
			continue
		}
		r.queue = append(r.queue, id)
		added = true
	}
	if added {
		r.cond.Signal()
	}
	r.mu.Unlock()
}

func (r *layerReclaimer) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	r.cond.Broadcast()
	r.mu.Unlock()

	r.wg.Wait()
}

func (r *layerReclaimer) waitIdle() {
	r.mu.Lock()
	for len(r.queue) > 0 || r.active {
		r.cond.Wait()
	}
	r.mu.Unlock()
}

func (r *layerReclaimer) run() {
	defer r.wg.Done()
	for {
		r.mu.Lock()
		for len(r.queue) == 0 && !r.closed {
			r.cond.Wait()
		}
		if len(r.queue) == 0 && r.closed {
			r.active = false
			r.cond.Broadcast()
			r.mu.Unlock()
			return
		}
		id := r.queue[0]
		r.queue[0] = ""
		r.queue = r.queue[1:]
		if len(r.queue) == 0 {
			r.queue = nil
		}
		r.active = true
		r.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), reclaimDeleteTimeout)
		err := r.layers.Delete(ctx, id)
		cancel()
		if err != nil && !errors.Is(err, layer.ErrNotFound) {

			_ = err
		}

		r.mu.Lock()
		r.active = false
		if len(r.queue) == 0 {
			r.cond.Broadcast()
		}
		r.mu.Unlock()
	}
}
