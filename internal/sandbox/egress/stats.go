package egress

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
	RequestsAllow int64
	RequestsDeny  int64
	BytesSent     int64
	BytesReceived int64
	AuditErrors   int64
	AuditDuration DurationSnapshot
}

type StatsProvider interface {
	Stats() Stats
}

type managerStats struct {
	requestsAllow atomic.Int64
	requestsDeny  atomic.Int64
	bytesSent     atomic.Int64
	bytesReceived atomic.Int64
	auditErrors   atomic.Int64
	auditDur      durationHist
}

func (s *managerStats) snapshot() Stats {
	if s == nil {
		return Stats{}
	}
	return Stats{
		RequestsAllow: s.requestsAllow.Load(),
		RequestsDeny:  s.requestsDeny.Load(),
		BytesSent:     s.bytesSent.Load(),
		BytesReceived: s.bytesReceived.Load(),
		AuditErrors:   s.auditErrors.Load(),
		AuditDuration: s.auditDur.snapshot(),
	}
}
