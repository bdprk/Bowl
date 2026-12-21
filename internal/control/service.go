package control

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/task"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/oci"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/volume"
)

const healthPingTimeout = 3 * time.Second

type Options struct {
	DB                *pgxpool.Pool
	Images            oci.Store
	Volumes           volume.Store
	Sandboxes         *sandbox.Manager
	Egress            egress.Manager
	Scheduler         *Scheduler
	Tasks             task.Store
	SandboxDomain     string
	IngressScheme     string
	DriverName        string
	Logger            *slog.Logger
	SlowFUSEThreshold time.Duration
}

type Service struct {
	db                *pgxpool.Pool
	images            oci.Store
	volumes           volume.Store
	sandboxes         *sandbox.Manager
	egress            egress.Manager
	scheduler         *Scheduler
	tasks             task.Store
	sandboxDomain     string
	ingressScheme     string
	driverName        string
	logger            *slog.Logger
	slowFUSEThreshold time.Duration
	httpMetrics       *httpMetrics
	now               func() time.Time
}

func New(opts Options) (*Service, error) {
	scheme := strings.ToLower(strings.TrimSpace(opts.IngressScheme))
	if scheme == "" {
		scheme = "https"
	}
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("%w: invalid ingress scheme %q", errInvalidInput, opts.IngressScheme)
	}
	domain := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(opts.SandboxDomain)), ".")
	tasks := opts.Tasks
	if tasks == nil && opts.Scheduler != nil {
		tasks = opts.Scheduler.Store()
	}
	logger := opts.Logger
	if logger == nil {
		logger = obs.DiscardLogger()
	}
	return &Service{
		db:                opts.DB,
		images:            opts.Images,
		volumes:           opts.Volumes,
		sandboxes:         opts.Sandboxes,
		egress:            opts.Egress,
		scheduler:         opts.Scheduler,
		tasks:             tasks,
		sandboxDomain:     domain,
		ingressScheme:     scheme,
		driverName:        strings.TrimSpace(opts.DriverName),
		logger:            logger,
		slowFUSEThreshold: opts.SlowFUSEThreshold,
		httpMetrics:       newHTTPMetrics(),
		now:               time.Now,
	}, nil
}

func (s *Service) log() *slog.Logger {
	if s == nil || s.logger == nil {
		return obs.DiscardLogger()
	}
	return s.logger
}

func (s *Service) fuseSlowThreshold() time.Duration {
	if s == nil {
		return 0
	}
	return s.slowFUSEThreshold
}

func (s *Service) WriteMetrics(tw *obs.TextWriter) {
	if s == nil || s.httpMetrics == nil || tw == nil {
		return
	}
	s.httpMetrics.writePrometheus(tw)
}

type activeSandboxCounter interface {
	ActiveCount() int
}

func (s *Service) Health(ctx context.Context) (api.HealthResponse, error) {
	resp := api.HealthResponse{
		Status:         "ok",
		Driver:         s.driverName,
		EgressEnabled:  s.egress != nil,
		IngressEnabled: s.sandboxDomain != "",
		SandboxDomain:  s.sandboxDomain,
	}
	if s.db != nil {
		pingCtx, cancel := context.WithTimeout(ctx, healthPingTimeout)
		defer cancel()
		if err := s.db.Ping(pingCtx); err != nil {
			resp.Status = "degraded"
			resp.Database = "error"
			return resp, fmt.Errorf("database ping failed: %w", err)
		}
		resp.Database = "ok"
		if stat := s.db.Stat(); stat != nil {
			resp.DBPool = &api.HealthDBPoolInfo{
				AcquiredConns: stat.AcquiredConns(),
				IdleConns:     stat.IdleConns(),
				TotalConns:    stat.TotalConns(),
				MaxConns:      stat.MaxConns(),
				EmptyAcquire:  stat.EmptyAcquireCount(),
			}
		}
	}
	if s.tasks != nil {
		taskCtx, taskCancel := context.WithTimeout(ctx, healthPingTimeout)
		counts, err := s.tasks.CountByStatus(taskCtx)
		taskCancel()
		if err != nil {
			s.log().WarnContext(ctx, "health.tasks_count_failed", "error", err)
		} else if len(counts) > 0 {
			byStatus := make(map[string]int64, len(counts))
			for st, n := range counts {
				byStatus[string(st)] = n
			}
			resp.TasksByStatus = byStatus
		}
	}
	if s.volumes != nil {
		if sp, ok := s.volumes.(volume.StatsProvider); ok {
			total, idle := sp.ImageCacheStats()
			resp.ImageCacheTotal = total
			resp.ImageCacheIdle = idle
			resp.ActiveMounts = sp.ActiveFuseMountCount()
		}
	}
	if s.sandboxes != nil {
		if ac, ok := any(s.sandboxes).(activeSandboxCounter); ok {
			resp.ActiveSandboxes = ac.ActiveCount()
		}
	}
	return resp, nil
}

func (s *Service) GC(ctx context.Context) (api.GCResponse, error) {
	if s.images == nil {
		return api.GCResponse{}, fmt.Errorf("%w: image store is not configured", errUnsupported)
	}
	res, err := s.images.Prune(ctx)
	if err != nil {
		return api.GCResponse{}, err
	}
	return api.GCResponse{
		DeletedImages:   res.DeletedImages,
		DeletedLayerIDs: layerIDsToStrings(res.DeletedLayerIDs),
	}, nil
}

func (s *Service) ensureNoActiveRWMount(ctx context.Context, volID volume.VolumeID, branch string) error {
	if s.volumes == nil {
		return fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if branch == "" {
		return fmt.Errorf("%w: branch must not be empty", volume.ErrInvalidInput)
	}
	mounts, err := s.volumes.ListMounts(ctx, volID)
	if err != nil {
		return err
	}
	now := s.now()
	for _, m := range mounts {
		if m.Branch == branch && m.Mode == volume.MountModeRW && m.ExpiresAt.After(now) {
			hint := "use sandbox commit or destroy holder first"
			if m.HolderKind == volume.MountHolderFUSE {
				hint = "unmount fuse holder first"
			}
			return fmt.Errorf(
				"%w: branch %q on volume %s is mounted rw by %s %s (mount %s); %s",
				volume.ErrMountActive,
				branch,
				volID,
				m.HolderKind,
				m.HolderID,
				m.ID,
				hint,
			)
		}
	}
	return nil
}

func (s *Service) CreateVolume(ctx context.Context, req api.CreateVolumeRequest, wait bool) (api.CreateVolumeResponse, error) {
	if s.volumes == nil {
		return api.CreateVolumeResponse{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}

	opts := volume.CreateVolumeOptions{
		ID:            volume.VolumeID(req.ID),
		Name:          req.Name,
		Kind:          volume.VolumeKind(req.Kind),
		DefaultBranch: req.DefaultBranch,
		Quota: volume.Quota{
			MaxBytes: req.Quota.MaxBytes,
			MaxFiles: req.Quota.MaxFiles,
		},
		Message: req.Message,
		Author:  req.Author,
	}

	if req.ImageRef != "" {
		if opts.Kind != volume.VolumeKindRootfs {
			return api.CreateVolumeResponse{}, fmt.Errorf("%w: image_ref requires kind=rootfs", volume.ErrInvalidInput)
		}
		if s.images == nil {
			return api.CreateVolumeResponse{}, fmt.Errorf("%w: image store is not configured", errUnsupported)
		}
		plat, err := parsePlatform(req.Platform)
		if err != nil {
			return api.CreateVolumeResponse{}, err
		}
		var img oci.Image
		switch strings.ToLower(strings.TrimSpace(req.PullPolicy)) {
		case "", string(oci.PullIfNotPresent), "if-not-present":
			img, err = s.images.Pull(ctx, req.ImageRef, oci.PullOptions{
				Platform: plat,
				Policy:   oci.PullIfNotPresent,
			})
		case string(oci.PullAlways):
			img, err = s.images.Pull(ctx, req.ImageRef, oci.PullOptions{
				Platform: plat,
				Policy:   oci.PullAlways,
			})
		case "never":
			img, err = s.images.Resolve(ctx, req.ImageRef, plat)
		default:
			return api.CreateVolumeResponse{}, fmt.Errorf("%w: invalid pull_policy %q", volume.ErrInvalidInput, req.PullPolicy)
		}
		if err != nil {
			return api.CreateVolumeResponse{}, err
		}
		opts.Rootfs = &volume.RootfsSource{
			ImageRef:    req.ImageRef,
			BaseLayerID: img.LayerID,
			BaseUsage: volume.Usage{
				Bytes: img.Usage.Bytes,
				Files: img.Usage.Files,
			},
		}
	}

	vol, commit, err := s.volumes.CreateVolume(ctx, opts)
	if err != nil {
		return api.CreateVolumeResponse{}, err
	}
	if wait {
		commit, err = s.volumes.WaitCommitReady(ctx, vol.ID, commit.ID)
		if err != nil {
			return api.CreateVolumeResponse{}, err
		}
	}
	return api.CreateVolumeResponse{
		Volume: volumeToAPI(vol),
		Commit: commitToAPI(commit),
	}, nil
}

func (s *Service) CommitVolume(ctx context.Context, volID volume.VolumeID, req api.CommitRequest, wait bool) (api.CommitInfo, error) {
	if s.volumes == nil {
		return api.CommitInfo{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if err := s.ensureNoActiveRWMount(ctx, volID, req.Branch); err != nil {
		return api.CommitInfo{}, err
	}
	commit, err := s.volumes.Commit(ctx, volID, req.Branch, volume.CommitOptions{
		ExpectedParent: volume.CommitID(req.ExpectedParent),
		Message:        req.Message,
		Author:         req.Author,
	})
	if err != nil {
		return api.CommitInfo{}, err
	}
	if wait {
		commit, err = s.volumes.WaitCommitReady(ctx, volID, commit.ID)
		if err != nil {
			return api.CommitInfo{}, err
		}
	}
	return commitToAPI(commit), nil
}

func (s *Service) RetryCommitCache(
	ctx context.Context,
	volID volume.VolumeID,
	commitID volume.CommitID,
	req api.RetryCommitCacheRequest,
) (api.CommitInfo, error) {
	if s.volumes == nil {
		return api.CommitInfo{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if s.tasks == nil {
		return api.CommitInfo{}, fmt.Errorf("%w: task store is not configured", errUnsupported)
	}
	retryOpts := task.RetryOptions{
		BypassDependency: req.BypassDependency,
		ResetAttempts:    req.ResetAttempts,
	}
	c, err := s.volumes.ResetCommitForRetry(ctx, volID, commitID, req.BypassDependency, func(txCtx context.Context, tx pgx.Tx, commit volume.Commit) error {
		if commit.CacheTaskID == "" {
			return fmt.Errorf("%w: commit %s has no cache task", volume.ErrConflict, commit.ID)
		}
		if tx != nil {
			if _, err := s.tasks.RetryTx(txCtx, tx, task.TaskID(commit.CacheTaskID), retryOpts); err != nil {
				return mapTaskErrForVolume(err)
			}
			return nil
		}
		if _, err := s.tasks.Retry(txCtx, task.TaskID(commit.CacheTaskID), retryOpts); err != nil {
			return mapTaskErrForVolume(err)
		}
		return nil
	})
	if err != nil {
		return api.CommitInfo{}, err
	}
	return commitToAPI(c), nil
}

func (s *Service) MergeVolume(ctx context.Context, volID volume.VolumeID, req api.MergeRequest, wait bool) (api.MergeResponse, error) {
	if s.volumes == nil {
		return api.MergeResponse{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if err := s.ensureNoActiveRWMount(ctx, volID, req.TargetBranch); err != nil {
		return api.MergeResponse{}, err
	}
	opts := volume.MergeOptions{
		Strategy:      volume.ConflictStrategy(req.Strategy),
		NoFastForward: req.NoFastForward,
		Message:       req.Message,
		Author:        req.Author,
	}
	var (
		res volume.MergeResult
		err error
	)
	if req.Subpath != "" {
		res, err = s.volumes.MergeSubpath(ctx, volID, req.TargetBranch, req.SourceRef, req.Subpath, opts)
	} else {
		res, err = s.volumes.Merge(ctx, volID, req.TargetBranch, req.SourceRef, opts)
	}
	if err != nil {
		return api.MergeResponse{}, err
	}
	if wait && res.Commit.ID != "" {
		res.Commit, err = s.volumes.WaitCommitReady(ctx, volID, res.Commit.ID)
		if err != nil {
			return api.MergeResponse{}, err
		}
	}
	return api.MergeResponse{
		Commit:          commitToAPI(res.Commit),
		FastForward:     res.FastForward,
		AlreadyUpToDate: res.AlreadyUpToDate,
	}, nil
}

func (s *Service) WriteFile(ctx context.Context, volID volume.VolumeID, branch, path string, data []byte, mode uint32) error {
	if s.volumes == nil {
		return fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if err := s.ensureNoActiveRWMount(ctx, volID, branch); err != nil {
		return err
	}
	return s.volumes.WriteFile(ctx, volID, branch, path, data, volume.WritePathOptions{Mode: mode})
}

func (s *Service) DeletePath(ctx context.Context, volID volume.VolumeID, branch, path string) error {
	if s.volumes == nil {
		return fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if err := s.ensureNoActiveRWMount(ctx, volID, branch); err != nil {
		return err
	}
	return s.volumes.DeletePath(ctx, volID, branch, path)
}

func (s *Service) CommitSandbox(ctx context.Context, id sandbox.SandboxID, req api.SandboxCommitRequest, wait bool) (api.CommitInfo, error) {
	if s.sandboxes == nil {
		return api.CommitInfo{}, fmt.Errorf("%w: sandbox manager is not configured", errUnsupported)
	}
	commit, err := s.sandboxes.Commit(ctx, id, sandbox.CommitOptions{
		Message: req.Message,
		Author:  req.Author,
	})
	if err != nil {
		return api.CommitInfo{}, err
	}
	if wait {
		if s.volumes == nil {
			return api.CommitInfo{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
		}
		commit, err = s.volumes.WaitCommitReady(ctx, commit.VolumeID, commit.ID)
		if err != nil {
			return api.CommitInfo{}, err
		}
	}
	return commitToAPI(commit), nil
}

func (s *Service) MintIngressToken(ctx context.Context, id sandbox.SandboxID, req api.IngressTokenRequest) (api.IngressTokenResponse, error) {
	if s.sandboxes == nil {
		return api.IngressTokenResponse{}, fmt.Errorf("%w: sandbox manager is not configured", errUnsupported)
	}
	if req.TTLSeconds < 0 {
		return api.IngressTokenResponse{}, fmt.Errorf("%w: ttl_seconds must not be negative", sandbox.ErrInvalidInput)
	}
	tok, err := s.sandboxes.MintIngressToken(ctx, id, time.Duration(req.TTLSeconds)*time.Second)
	if err != nil {
		return api.IngressTokenResponse{}, err
	}
	resp := api.IngressTokenResponse{
		SandboxID:    string(tok.SandboxID),
		Token:        tok.Token,
		ExpiresAt:    tok.ExpiresAt,
		ExposedPorts: slices.Clone(tok.ExposedPorts),
	}
	if s.sandboxDomain != "" && len(tok.ExposedPorts) > 0 {
		resp.URLs = make(map[uint16]string, len(tok.ExposedPorts))
		escaped := url.QueryEscape(tok.Token)
		for _, port := range tok.ExposedPorts {
			resp.URLs[port] = fmt.Sprintf("%s://%d-%s.%s/_bowl/auth?token=%s", s.ingressScheme, port, tok.SandboxID, s.sandboxDomain, escaped)
		}
	}
	return resp, nil
}

func parsePlatform(raw string) (oci.Platform, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return oci.Platform{}, nil
	}
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 && len(parts) != 3 {
		return oci.Platform{}, fmt.Errorf("%w: invalid platform %q", oci.ErrInvalidInput, raw)
	}
	if parts[0] == "" || parts[1] == "" {
		return oci.Platform{}, fmt.Errorf("%w: invalid platform %q", oci.ErrInvalidInput, raw)
	}
	if len(parts) == 3 && parts[2] == "" {
		return oci.Platform{}, fmt.Errorf("%w: invalid platform %q", oci.ErrInvalidInput, raw)
	}
	p := oci.Platform{
		OS:           parts[0],
		Architecture: parts[1],
	}
	if len(parts) == 3 {
		p.Variant = parts[2]
	}
	return p, nil
}

func layerIDsToStrings(ids []layer.LayerID) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = string(id)
	}
	return out
}

func imageToAPI(img oci.Image) api.ImageInfo {
	var labels map[string]string
	if len(img.Config.Labels) > 0 {
		labels = make(map[string]string, len(img.Config.Labels))
		for k, v := range img.Config.Labels {
			labels[k] = v
		}
	}
	return api.ImageInfo{
		Digest:       img.Digest,
		ConfigDigest: img.ConfigDigest,
		MediaType:    img.MediaType,
		Platform:     img.Platform.String(),
		LayerID:      string(img.LayerID),
		DiffIDs:      slices.Clone(img.DiffIDs),
		ChainIDs:     slices.Clone(img.ChainIDs),
		Config: api.ImageConfigInfo{
			User:         img.Config.User,
			ExposedPorts: slices.Clone(img.Config.ExposedPorts),
			Env:          slices.Clone(img.Config.Env),
			Entrypoint:   slices.Clone(img.Config.Entrypoint),
			Cmd:          slices.Clone(img.Config.Cmd),
			Volumes:      slices.Clone(img.Config.Volumes),
			WorkingDir:   img.Config.WorkingDir,
			Labels:       labels,
			StopSignal:   img.Config.StopSignal,
		},
		ManifestSize: img.ManifestSize,
		Usage: api.UsageInfo{
			Bytes: img.Usage.Bytes,
			Files: img.Usage.Files,
		},
		CreatedAt: img.CreatedAt,
		PulledAt:  img.PulledAt,
	}
}

func imageTagToAPI(t oci.Tag) api.ImageTagInfo {
	return api.ImageTagInfo{
		Ref:         t.Ref,
		Platform:    t.Platform.String(),
		ImageDigest: t.ImageDigest,
		UpdatedAt:   t.UpdatedAt,
	}
}

func volumeToAPI(v volume.Volume) api.VolumeInfo {
	return api.VolumeInfo{
		ID:            string(v.ID),
		Name:          v.Name,
		Kind:          string(v.Kind),
		ImageRef:      v.ImageRef,
		DefaultBranch: v.DefaultBranch,
		Quota: api.QuotaInfo{
			MaxBytes: v.Quota.MaxBytes,
			MaxFiles: v.Quota.MaxFiles,
		},
		CreatedAt: v.CreatedAt,
		UpdatedAt: v.UpdatedAt,
	}
}

func branchToAPI(b volume.Branch) api.BranchInfo {
	return api.BranchInfo{
		VolumeID:     string(b.VolumeID),
		Name:         b.Name,
		CommitID:     string(b.CommitID),
		UpperLayerID: string(b.UpperLayerID),
		UpperUsage: api.UsageInfo{
			Bytes: b.UpperUsage.Bytes,
			Files: b.UpperUsage.Files,
		},
		UpperDirty: b.UpperDirty,
		CreatedAt:  b.CreatedAt,
		UpdatedAt:  b.UpdatedAt,
	}
}

func commitToAPI(c volume.Commit) api.CommitInfo {
	parents := make([]string, len(c.ParentIDs))
	for i, p := range c.ParentIDs {
		parents[i] = string(p)
	}
	return api.CommitInfo{
		ID:            string(c.ID),
		VolumeID:      string(c.VolumeID),
		LayerID:       string(c.LayerID),
		ParentIDs:     parents,
		MergedSubpath: c.MergedSubpath,
		Message:       c.Message,
		Author:        c.Author,
		Usage: api.UsageInfo{
			Bytes: c.Usage.Bytes,
			Files: c.Usage.Files,
		},
		Status:      string(c.Status),
		CacheTaskID: string(c.CacheTaskID),
		StatusError: c.StatusError,
		CreatedAt:   c.CreatedAt,
	}
}

func tagToAPI(t volume.Tag) api.TagInfo {
	return api.TagInfo{
		VolumeID:  string(t.VolumeID),
		Name:      t.Name,
		CommitID:  string(t.CommitID),
		Message:   t.Message,
		CreatedAt: t.CreatedAt,
	}
}

func mountToAPI(m volume.Mount) api.MountInfo {
	return api.MountInfo{
		ID:           string(m.ID),
		VolumeID:     string(m.VolumeID),
		Branch:       m.Branch,
		Subpath:      m.Subpath,
		RootIno:      uint64(m.RootIno),
		CommitID:     string(m.CommitID),
		LayerID:      string(m.LayerID),
		UpperLayerID: string(m.UpperLayerID),
		UpperDirty:   m.UpperDirty,
		Mode:         string(m.Mode),
		HolderKind:   string(m.HolderKind),
		HolderID:     m.HolderID,
		CreatedAt:    m.CreatedAt,
		HeartbeatAt:  m.HeartbeatAt,
		ExpiresAt:    m.ExpiresAt,
	}
}

func kindString(k layer.Kind) string {
	if k == 0 {
		return ""
	}
	return k.String()
}

func diffEntryToAPI(d layer.DiffEntry) api.DiffEntryInfo {
	return api.DiffEntryInfo{
		Path:    d.Path,
		Kind:    string(d.Kind),
		OldKind: kindString(d.OldKind),
		NewKind: kindString(d.NewKind),
	}
}

func fileAttrToAPI(a layer.Attr) api.FileAttrInfo {
	return api.FileAttrInfo{
		Ino:   uint64(a.Ino),
		Kind:  kindString(a.Kind),
		Mode:  a.Mode,
		UID:   a.UID,
		GID:   a.GID,
		Nlink: a.Nlink,
		Size:  a.Size,
		Rdev:  a.Rdev,
		Atime: a.Atime,
		Mtime: a.Mtime,
		Ctime: a.Ctime,
	}
}

func dirEntryToAPI(e layer.DirEntry) api.DirEntryInfo {
	return api.DirEntryInfo{
		Name: e.Name,
		Ino:  uint64(e.Ino),
		Kind: kindString(e.Kind),
	}
}

func sandboxToAPI(sb sandbox.Sandbox) api.SandboxInfo {
	out := api.SandboxInfo{
		ID:             string(sb.ID),
		Status:         string(sb.Status),
		VolumeID:       string(sb.VolumeID),
		Branch:         sb.Branch,
		BaseCommitID:   string(sb.BaseCommitID),
		BaseLayerID:    string(sb.BaseLayerID),
		MountID:        string(sb.MountID),
		ReadOnly:       sb.ReadOnly,
		VCPUCount:      sb.VCPUCount,
		MemSizeMiB:     sb.MemSizeMiB,
		EgressPolicyID: string(sb.EgressPolicyID),
		ExposedPorts:   slices.Clone(sb.ExposedPorts),
		WorkDir:        sb.WorkDir,
		VhostSocket:    sb.VhostSocket,
		CreatedAt:      sb.CreatedAt,
		StoppedAt:      sb.StoppedAt,
	}
	if sb.Ingress != nil {
		out.Ingress = &api.IngressSummary{
			Public:         sb.Ingress.Public,
			MaxConns:       sb.Ingress.MaxConns,
			MaxBytesPerSec: sb.Ingress.MaxBytesPerSec,
		}
	}
	if sb.Egress != nil {
		out.Egress = &api.EgressAttachmentInfo{
			PolicyID:      string(sb.Egress.PolicyID),
			ProxyAddr:     sb.Egress.ProxyAddr,
			ProxyURL:      sb.Egress.ProxyURL,
			TapDeviceName: sb.Egress.TapDeviceName,
			HostIP:        sb.Egress.HostIP,
			GuestIP:       sb.Egress.GuestIP,
			SubnetCIDR:    sb.Egress.SubnetCIDR,
			GuestMAC:      sb.Egress.GuestMAC,
		}
	}
	return out
}

func egressPolicyToAPI(p egress.Policy) api.EgressPolicyInfo {
	var secretIDs []string
	if len(p.SecretIDs) > 0 {
		secretIDs = make([]string, len(p.SecretIDs))
		for i, id := range p.SecretIDs {
			secretIDs[i] = string(id)
		}
	}
	return api.EgressPolicyInfo{
		ID:              string(p.ID),
		Name:            p.Name,
		DefaultAction:   string(p.DefaultAction),
		AllowDomains:    slices.Clone(p.AllowDomains),
		DenyDomains:     slices.Clone(p.DenyDomains),
		AllowCIDRs:      slices.Clone(p.AllowCIDRs),
		DenyCIDRs:       slices.Clone(p.DenyCIDRs),
		AllowedPorts:    slices.Clone(p.AllowedPorts),
		AllowPrivateIPs: p.AllowPrivateIPs,
		SecretIDs:       secretIDs,
		CreatedAt:       p.CreatedAt,
		UpdatedAt:       p.UpdatedAt,
	}
}

func egressSecretToAPI(sec egress.Secret) api.EgressSecretInfo {
	return api.EgressSecretInfo{
		ID:           string(sec.ID),
		Name:         sec.Name,
		Placeholder:  sec.Placeholder,
		AllowedHosts: slices.Clone(sec.AllowedHosts),
		HeaderNames:  slices.Clone(sec.HeaderNames),
		CreatedAt:    sec.CreatedAt,
		UpdatedAt:    sec.UpdatedAt,
	}
}

func egressAuditToAPI(ev egress.AuditEvent) api.EgressAuditEventInfo {
	var secretIDs []string
	if len(ev.SecretIDs) > 0 {
		secretIDs = make([]string, len(ev.SecretIDs))
		for i, id := range ev.SecretIDs {
			secretIDs[i] = string(id)
		}
	}
	return api.EgressAuditEventInfo{
		ID:             ev.ID,
		SandboxID:      ev.SandboxID,
		PolicyID:       string(ev.PolicyID),
		Protocol:       ev.Protocol,
		Method:         ev.Method,
		Host:           ev.Host,
		Port:           ev.Port,
		ResolvedIP:     ev.ResolvedIP,
		Path:           ev.Path,
		Decision:       string(ev.Decision),
		Reason:         ev.Reason,
		StatusCode:     ev.StatusCode,
		SecretInjected: ev.SecretInjected,
		SecretIDs:      secretIDs,
		BytesSent:      ev.BytesSent,
		BytesReceived:  ev.BytesReceived,
		DurationMs:     ev.DurationMs,
		CreatedAt:      ev.CreatedAt,
	}
}

func taskToAPI(t task.Task) api.TaskInfo {
	return api.TaskInfo{
		ID:              string(t.ID),
		Module:          t.Module,
		Kind:            t.Kind,
		DedupeKey:       t.DedupeKey,
		DependsOnTaskID: string(t.DependsOnTaskID),
		DependsOnMode:   string(t.DependsOnMode),
		Status:          string(t.Status),
		Payload:         slices.Clone(t.Payload),
		Result:          slices.Clone(t.Result),
		LastError:       t.LastError,
		Attempt:         t.Attempt,
		MaxAttempts:     t.MaxAttempts,
		WorkerID:        t.WorkerID,
		LeaseExpiresAt:  t.LeaseExpiresAt,
		NextRunAt:       t.NextRunAt,
		CreatedAt:       t.CreatedAt,
		UpdatedAt:       t.UpdatedAt,
		StartedAt:       t.StartedAt,
		FinishedAt:      t.FinishedAt,
	}
}

func taskLogToAPI(l task.TaskLog) api.TaskLogInfo {
	return api.TaskLogInfo{
		ID:         l.ID,
		TaskID:     string(l.TaskID),
		Attempt:    l.Attempt,
		Status:     string(l.Status),
		WorkerID:   l.WorkerID,
		Message:    l.Message,
		Detail:     slices.Clone(l.Detail),
		DurationMs: l.DurationMS,
		CreatedAt:  l.CreatedAt,
	}
}
