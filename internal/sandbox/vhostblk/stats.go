package vhostblk

import (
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

type Stats struct {
	ReadOps       int64
	ReadErrors    int64
	ReadBytes     int64
	ReadDur       DurationSnapshot
	WriteOps      int64
	WriteErrors   int64
	WriteBytes    int64
	WriteDur      DurationSnapshot
	FlushOps      int64
	FlushErrors   int64
	FlushDur      DurationSnapshot
	DiscardOps    int64
	DiscardErrors int64
	Inflight      int64
}

type StatsProvider interface {
	Stats() Stats
}

type driverStats struct {
	readOps       atomic.Int64
	readErrors    atomic.Int64
	readBytes     atomic.Int64
	readDur       durationHist
	writeOps      atomic.Int64
	writeErrors   atomic.Int64
	writeBytes    atomic.Int64
	writeDur      durationHist
	flushOps      atomic.Int64
	flushErrors   atomic.Int64
	flushDur      durationHist
	discardOps    atomic.Int64
	discardErrors atomic.Int64
	inflight      atomic.Int64
}

func (s *driverStats) snapshot() Stats {
	if s == nil {
		return Stats{}
	}
	return Stats{
		ReadOps:       s.readOps.Load(),
		ReadErrors:    s.readErrors.Load(),
		ReadBytes:     s.readBytes.Load(),
		ReadDur:       s.readDur.snapshot(),
		WriteOps:      s.writeOps.Load(),
		WriteErrors:   s.writeErrors.Load(),
		WriteBytes:    s.writeBytes.Load(),
		WriteDur:      s.writeDur.snapshot(),
		FlushOps:      s.flushOps.Load(),
		FlushErrors:   s.flushErrors.Load(),
		FlushDur:      s.flushDur.snapshot(),
		DiscardOps:    s.discardOps.Load(),
		DiscardErrors: s.discardErrors.Load(),
		Inflight:      s.inflight.Load(),
	}
}
