package obs

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultFlightRecorderMinAge   = 10 * time.Second
	DefaultFlightRecorderMaxBytes = 10 << 20
	DefaultFlightRecorderCooldown = 30 * time.Second
)

var (
	ErrFlightRecorderDisabled = errors.New("obs: flight recorder is disabled")
	ErrFlightRecorderCooldown = errors.New("obs: flight recorder snapshot cooldown active")
)

type FlightRecorderOptions struct {
	MinAge   time.Duration
	MaxBytes uint64
	Cooldown time.Duration
	Now      func() time.Time
}

type FlightRecorder struct {
	fr          *trace.FlightRecorder
	cooldown    time.Duration
	now         func() time.Time
	mu          sync.Mutex
	lastDumpNs  atomic.Int64
	activeState atomic.Bool
}

func NewFlightRecorder(opts FlightRecorderOptions) *FlightRecorder {
	minAge := opts.MinAge
	if minAge <= 0 {
		minAge = DefaultFlightRecorderMinAge
	}
	maxBytes := opts.MaxBytes
	if maxBytes == 0 {
		maxBytes = DefaultFlightRecorderMaxBytes
	}
	cooldown := opts.Cooldown
	if cooldown < 0 {
		cooldown = 0
	} else if cooldown == 0 {
		cooldown = DefaultFlightRecorderCooldown
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &FlightRecorder{
		fr: trace.NewFlightRecorder(trace.FlightRecorderConfig{
			MinAge:   minAge,
			MaxBytes: maxBytes,
		}),
		cooldown: cooldown,
		now:      nowFn,
	}
}

func (f *FlightRecorder) Start() error {
	if f == nil || f.fr == nil {
		return ErrFlightRecorderDisabled
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.activeState.Load() {
		return nil
	}
	if err := f.fr.Start(); err != nil {
		return fmt.Errorf("obs: start flight recorder: %w", err)
	}
	f.activeState.Store(true)
	return nil
}

func (f *FlightRecorder) Stop() {
	if f == nil || f.fr == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.activeState.Load() {
		return
	}
	f.fr.Stop()
	f.activeState.Store(false)
}

func (f *FlightRecorder) Enabled() bool {
	return f != nil && f.activeState.Load() && f.fr != nil && f.fr.Enabled()
}

func (f *FlightRecorder) Snapshot(w io.Writer) (int64, error) {
	if !f.Enabled() {
		return 0, ErrFlightRecorderDisabled
	}
	nowNs := f.now().UnixNano()
	if f.cooldown > 0 {
		prev := f.lastDumpNs.Load()
		if prev > 0 && time.Duration(nowNs-prev) < f.cooldown {
			return 0, ErrFlightRecorderCooldown
		}
		if !f.lastDumpNs.CompareAndSwap(prev, nowNs) {
			return 0, ErrFlightRecorderCooldown
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.activeState.Load() {
		return 0, ErrFlightRecorderDisabled
	}
	n, err := f.fr.WriteTo(w)
	if err != nil {
		return n, fmt.Errorf("obs: write flight recorder snapshot: %w", err)
	}
	return n, nil
}

func (f *FlightRecorder) HTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !f.Enabled() {
			http.Error(w, ErrFlightRecorderDisabled.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="bowl-flight-trace.out"`)
		if _, err := f.Snapshot(w); err != nil {
			if errors.Is(err, ErrFlightRecorderCooldown) {
				http.Error(w, err.Error(), http.StatusTooManyRequests)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	})
}
