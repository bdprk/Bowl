package ingress

import "sync/atomic"

type Stats struct {
	Requests2xx    int64
	Requests3xx    int64
	Requests4xx    int64
	Requests5xx    int64
	BytesOut       int64
	UpstreamErrors int64
}

type StatsProvider interface {
	Stats() Stats
}

type proxyStats struct {
	requests2xx    atomic.Int64
	requests3xx    atomic.Int64
	requests4xx    atomic.Int64
	requests5xx    atomic.Int64
	bytesOut       atomic.Int64
	upstreamErrors atomic.Int64
}

func (s *proxyStats) snapshot() Stats {
	if s == nil {
		return Stats{}
	}
	return Stats{
		Requests2xx:    s.requests2xx.Load(),
		Requests3xx:    s.requests3xx.Load(),
		Requests4xx:    s.requests4xx.Load(),
		Requests5xx:    s.requests5xx.Load(),
		BytesOut:       s.bytesOut.Load(),
		UpstreamErrors: s.upstreamErrors.Load(),
	}
}
