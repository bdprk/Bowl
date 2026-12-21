package ext4blk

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

type IOStatsSnapshot struct {
	ReadDeltaHitOps        int64
	ReadMetaCacheHitOps    int64
	ReadObjectStoreMissOps int64
	ReadBytes              int64
	ReadErrors             int64
	ReadDuration           DurationSnapshot
	WriteOps               int64
	WriteBytes             int64
	WriteErrors            int64
	CoWFaults              int64
	WriteDuration          DurationSnapshot
}

type IOStats struct {
	readDeltaHitOps        atomic.Int64
	readMetaCacheHitOps    atomic.Int64
	readObjectStoreMissOps atomic.Int64
	readBytes              atomic.Int64
	readErrors             atomic.Int64
	readDur                durationHist
	writeOps               atomic.Int64
	writeBytes             atomic.Int64
	writeErrors            atomic.Int64
	cowFaults              atomic.Int64
	writeDur               durationHist
}

func (s *IOStats) Snapshot() IOStatsSnapshot {
	if s == nil {
		return IOStatsSnapshot{}
	}
	return IOStatsSnapshot{
		ReadDeltaHitOps:        s.readDeltaHitOps.Load(),
		ReadMetaCacheHitOps:    s.readMetaCacheHitOps.Load(),
		ReadObjectStoreMissOps: s.readObjectStoreMissOps.Load(),
		ReadBytes:              s.readBytes.Load(),
		ReadErrors:             s.readErrors.Load(),
		ReadDuration:           s.readDur.snapshot(),
		WriteOps:               s.writeOps.Load(),
		WriteBytes:             s.writeBytes.Load(),
		WriteErrors:            s.writeErrors.Load(),
		CoWFaults:              s.cowFaults.Load(),
		WriteDuration:          s.writeDur.snapshot(),
	}
}
