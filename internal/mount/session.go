package mount

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

const releaseTimeout = 5 * time.Second

type Session struct {
	client     *client.Client
	volID      string
	mountID    string
	readOnly   bool
	ttlSeconds int64

	mu   sync.RWMutex
	info api.MountInfo

	hbCancel  context.CancelFunc
	hbDone    chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func OpenSession(ctx context.Context, c *client.Client, opts Options) (*Session, error) {
	if ctx == nil {
		return nil, errors.New("mount: nil context")
	}
	if c == nil {
		return nil, errors.New("mount: nil client")
	}
	volID := strings.TrimSpace(opts.VolumeID)
	if volID == "" {
		return nil, errors.New("mount: volume id must not be empty")
	}

	branch := strings.TrimSpace(opts.Branch)
	if branch == "" {
		branch = "main"
	}
	subpath := strings.TrimSpace(opts.Subpath)
	if subpath == "" {
		subpath = "/"
	}
	ttl := opts.LeaseTTL
	if ttl <= 0 {
		ttl = DefaultLeaseTTL
	}
	ttlSeconds := int64(ttl / time.Second)
	if ttlSeconds <= 0 {
		ttlSeconds = 1
	}
	mode := "rw"
	if opts.ReadOnly {
		mode = "ro"
	}
	holderID := strings.TrimSpace(opts.HolderID)
	if holderID == "" {
		holderID = defaultHolderID()
	}

	req := api.AcquireMountRequest{
		Branch:     branch,
		Subpath:    subpath,
		Mode:       mode,
		HolderKind: "fuse",
		HolderID:   holderID,
		TTLSeconds: ttlSeconds,
	}

	info, err := acquireWithWait(ctx, c, volID, req, opts.WaitReady)
	if err != nil {
		return nil, err
	}

	interval := ttl / 3
	if interval <= 0 {
		interval = 10 * time.Millisecond
	}

	hbCtx, hbCancel := context.WithCancel(context.Background())
	s := &Session{
		client:     c,
		volID:      volID,
		mountID:    info.ID,
		readOnly:   opts.ReadOnly,
		ttlSeconds: ttlSeconds,
		info:       info,
		hbCancel:   hbCancel,
		hbDone:     make(chan struct{}),
	}

	go s.heartbeatLoop(hbCtx, interval)
	return s, nil
}

func acquireWithWait(ctx context.Context, c *client.Client, volID string, req api.AcquireMountRequest, waitReady bool) (api.MountInfo, error) {
	info, err := c.AcquireMount(ctx, volID, req)
	if err == nil || !waitReady {
		return info, err
	}
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != api.CodeCommitNotReady {
		return api.MountInfo{}, err
	}
	commit, err := c.ResolveRef(ctx, volID, req.Branch)
	if err != nil {
		return api.MountInfo{}, err
	}
	if _, err := c.WaitCommitReady(ctx, volID, commit.ID); err != nil {
		return api.MountInfo{}, err
	}
	return c.AcquireMount(ctx, volID, req)
}

func defaultHolderID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s:%d", host, os.Getpid())
}

func (s *Session) heartbeatLoop(ctx context.Context, interval time.Duration) {
	defer close(s.hbDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			updated, err := s.client.HeartbeatMount(ctx, s.volID, s.mountID, api.HeartbeatMountRequest{
				TTLSeconds: s.ttlSeconds,
			})
			if err == nil {
				s.mu.Lock()
				s.info = updated
				s.mu.Unlock()
			}
		}
	}
}

func (s *Session) Info() api.MountInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.info
}

func (s *Session) RootIno() uint64 {
	s.mu.RLock()
	ino := s.info.RootIno
	s.mu.RUnlock()
	if ino == 0 {
		return 1
	}
	return ino
}

func (s *Session) VolumeID() string {
	return s.volID
}

func (s *Session) MountID() string {
	return s.mountID
}

func (s *Session) ReadOnly() bool {
	return s.readOnly
}

func (s *Session) Close() error {
	s.closeOnce.Do(func() {
		s.hbCancel()
		<-s.hbDone
		releaseCtx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		defer cancel()
		s.closeErr = s.client.ReleaseMount(releaseCtx, s.volID, s.mountID)
	})
	return s.closeErr
}
