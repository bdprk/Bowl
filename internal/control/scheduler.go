package control

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control/task"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/volume"
)

type SchedulerOptions struct {
	DB              *pgxpool.Pool
	SkipMigrate     bool
	WorkerID        string
	Concurrency     int
	PollInterval    time.Duration
	LeaseTTL        time.Duration
	ReclaimInterval time.Duration
	BaseBackoff     time.Duration
	MaxBackoff      time.Duration
	Logger          *slog.Logger
}

type SchedulerTargets struct {
	Volumes volume.Store
}

type Scheduler struct {
	tasks  task.Store
	runner *task.Runner
	logger *slog.Logger

	mu      sync.Mutex
	volumes volume.Store
	started bool
	closed  bool
}

func NewScheduler(ctx context.Context, opts SchedulerOptions) (*Scheduler, error) {
	if ctx == nil {
		return nil, task.ErrNilContext
	}
	taskStore, err := task.New(ctx, task.Options{
		DB:          opts.DB,
		SkipMigrate: opts.SkipMigrate,
	})
	if err != nil {
		return nil, err
	}
	logger := opts.Logger
	if logger == nil {
		logger = obs.DiscardLogger()
	}
	runner, err := task.NewRunner(task.RunnerOptions{
		DB:              opts.DB,
		WorkerID:        opts.WorkerID,
		Concurrency:     opts.Concurrency,
		PollInterval:    opts.PollInterval,
		LeaseTTL:        opts.LeaseTTL,
		ReclaimInterval: opts.ReclaimInterval,
		BaseBackoff:     opts.BaseBackoff,
		MaxBackoff:      opts.MaxBackoff,
		Logger:          logger,
	})
	if err != nil {
		return nil, err
	}
	return &Scheduler{
		tasks:  taskStore,
		runner: runner,
		logger: logger,
	}, nil
}

func (s *Scheduler) RunnerStats() task.RunnerStatsSnapshot {
	if s == nil || s.runner == nil {
		return task.RunnerStatsSnapshot{}
	}
	return s.runner.Stats()
}

func (s *Scheduler) Store() task.Store {
	if s == nil {
		return nil
	}
	return s.tasks
}

func (s *Scheduler) VolumeOutbox() volume.Outbox {
	if s == nil {
		return nil
	}
	return &volumeOutbox{
		tasks:  s.tasks,
		sched:  s,
		logger: s.logger,
	}
}

func (s *Scheduler) getVolumes() volume.Store {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.volumes
}

func (s *Scheduler) Start(ctx context.Context, targets SchedulerTargets) error {
	if s == nil {
		return fmt.Errorf("%w: scheduler must not be nil", errInvalidInput)
	}
	if ctx == nil {
		return task.ErrNilContext
	}
	if targets.Volumes == nil {
		return fmt.Errorf("%w: volumes store must not be nil", errInvalidInput)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("%w: scheduler already closed", task.ErrConflict)
	}
	if s.started {
		s.mu.Unlock()
		return fmt.Errorf("%w: scheduler already started", task.ErrConflict)
	}
	if err := registerVolumeTaskHandlersWithLogger(s.runner, targets.Volumes, s.logger); err != nil {
		s.mu.Unlock()
		return err
	}
	if err := s.runner.Start(ctx); err != nil {
		s.mu.Unlock()
		return err
	}
	s.volumes = targets.Volumes
	s.started = true
	s.mu.Unlock()
	return nil
}

func (s *Scheduler) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	runner := s.runner
	s.mu.Unlock()

	if runner == nil {
		return nil
	}
	return runner.Stop(ctx)
}
