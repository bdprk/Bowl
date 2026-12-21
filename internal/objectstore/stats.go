package objectstore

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
	PutOps        int64
	PutErrors     int64
	PutBytes      int64
	PutDuration   DurationSnapshot
	ReadAtOps     int64
	ReadAtErrors  int64
	ReadAtBytes   int64
	ReadAtDur     DurationSnapshot
	ReadBatchOps  int64
	ReadBatchErrs int64
	ReadBatchByte int64
	ReadBatchDur  DurationSnapshot
	DeleteOps     int64
	DeleteErrors  int64
}

type StatsProvider interface {
	Stats() Stats
}

type storeStats struct {
	putOps        atomic.Int64
	putErrors     atomic.Int64
	putBytes      atomic.Int64
	putDur        durationHist
	readAtOps     atomic.Int64
	readAtErrors  atomic.Int64
	readAtBytes   atomic.Int64
	readAtDur     durationHist
	readBatchOps  atomic.Int64
	readBatchErrs atomic.Int64
	readBatchByte atomic.Int64
	readBatchDur  durationHist
	deleteOps     atomic.Int64
	deleteErrors  atomic.Int64
}

func (st *storeStats) snapshot() Stats {
	return Stats{
		PutOps:        st.putOps.Load(),
		PutErrors:     st.putErrors.Load(),
		PutBytes:      st.putBytes.Load(),
		PutDuration:   st.putDur.snapshot(),
		ReadAtOps:     st.readAtOps.Load(),
		ReadAtErrors:  st.readAtErrors.Load(),
		ReadAtBytes:   st.readAtBytes.Load(),
		ReadAtDur:     st.readAtDur.snapshot(),
		ReadBatchOps:  st.readBatchOps.Load(),
		ReadBatchErrs: st.readBatchErrs.Load(),
		ReadBatchByte: st.readBatchByte.Load(),
		ReadBatchDur:  st.readBatchDur.snapshot(),
		DeleteOps:     st.deleteOps.Load(),
		DeleteErrors:  st.deleteErrors.Load(),
	}
}
