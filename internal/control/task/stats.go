package task

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var durationBucketBoundsNs = [14]int64{
	100_000,
	500_000,
	1_000_000,
	5_000_000,
	10_000_000,
	25_000_000,
	50_000_000,
	100_000_000,
	250_000_000,
	500_000_000,
	1_000_000_000,
	2_500_000_000,
	5_000_000_000,
	10_000_000_000,
}

type DurationSnapshot struct {
	Buckets    [15]uint64
	Count      uint64
	SumSeconds float64
}

type durationHist struct {
	buckets [15]atomic.Uint64
	count   atomic.Uint64
	sumNs   atomic.Uint64
}

func (h *durationHist) observe(d time.Duration) {
	ns := d.Nanoseconds()
	if ns < 0 {
		ns = 0
	}
	idx := len(durationBucketBoundsNs)
	for i, b := range durationBucketBoundsNs {
		if ns <= b {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
	h.count.Add(1)
	h.sumNs.Add(uint64(ns))
}

func (h *durationHist) snapshot() DurationSnapshot {
	var out DurationSnapshot
	for i := range h.buckets {
		out.Buckets[i] = h.buckets[i].Load()
	}
	out.Count = h.count.Load()
	out.SumSeconds = float64(h.sumNs.Load()) / float64(time.Second)
	return out
}

type KindStatsSnapshot struct {
	Kind     string
	Success  int64
	Retry    int64
	Failed   int64
	Duration DurationSnapshot
}

type RunnerStatsSnapshot struct {
	RunsSuccess int64
	RunsRetry   int64
	RunsFailed  int64
	ByKind      []KindStatsSnapshot
}

type kindStats struct {
	success  atomic.Int64
	retry    atomic.Int64
	failed   atomic.Int64
	duration durationHist
}

type runnerStats struct {
	runsSuccess atomic.Int64
	runsRetry   atomic.Int64
	runsFailed  atomic.Int64

	mu     sync.RWMutex
	byKind map[string]*kindStats
}

func newRunnerStats() *runnerStats {
	return &runnerStats{
		byKind: make(map[string]*kindStats),
	}
}

func (s *runnerStats) getOrCreate(kind string) *kindStats {
	s.mu.RLock()
	ks := s.byKind[kind]
	s.mu.RUnlock()
	if ks != nil {
		return ks
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if ks = s.byKind[kind]; ks != nil {
		return ks
	}
	ks = &kindStats{}
	s.byKind[kind] = ks
	return ks
}

func (s *runnerStats) recordSuccess(kind string, d time.Duration) {
	if s == nil {
		return
	}
	s.runsSuccess.Add(1)
	ks := s.getOrCreate(kind)
	ks.success.Add(1)
	ks.duration.observe(d)
}

func (s *runnerStats) recordRetry(kind string, d time.Duration) {
	if s == nil {
		return
	}
	s.runsRetry.Add(1)
	ks := s.getOrCreate(kind)
	ks.retry.Add(1)
	ks.duration.observe(d)
}

func (s *runnerStats) recordFailed(kind string, d time.Duration) {
	if s == nil {
		return
	}
	s.runsFailed.Add(1)
	ks := s.getOrCreate(kind)
	ks.failed.Add(1)
	ks.duration.observe(d)
}

func (s *runnerStats) snapshot() RunnerStatsSnapshot {
	if s == nil {
		return RunnerStatsSnapshot{}
	}
	s.mu.RLock()
	kinds := make([]string, 0, len(s.byKind))
	entries := make([]*kindStats, 0, len(s.byKind))
	for k := range s.byKind {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	for _, k := range kinds {
		entries = append(entries, s.byKind[k])
	}
	s.mu.RUnlock()

	byKind := make([]KindStatsSnapshot, len(kinds))
	for i, k := range kinds {
		ks := entries[i]
		byKind[i] = KindStatsSnapshot{
			Kind:     k,
			Success:  ks.success.Load(),
			Retry:    ks.retry.Load(),
			Failed:   ks.failed.Load(),
			Duration: ks.duration.snapshot(),
		}
	}
	return RunnerStatsSnapshot{
		RunsSuccess: s.runsSuccess.Load(),
		RunsRetry:   s.runsRetry.Load(),
		RunsFailed:  s.runsFailed.Load(),
		ByKind:      byKind,
	}
}
