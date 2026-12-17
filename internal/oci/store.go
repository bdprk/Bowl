package oci

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/oci/metadata"
	"github.com/starsrc/bowl/internal/oci/metadata/sqlcgen"
)

type PullPolicy string

const (
	PullIfNotPresent PullPolicy = "if_not_present"
	PullAlways       PullPolicy = "always"

	defaultInflightTTL = time.Hour
)

type ImageConfig struct {
	User         string
	ExposedPorts []string
	Env          []string
	Entrypoint   []string
	Cmd          []string
	Volumes      []string
	WorkingDir   string
	Labels       map[string]string
	StopSignal   string
}

type Image struct {
	Digest       string
	ConfigDigest string
	MediaType    string
	Platform     Platform
	LayerID      layer.LayerID
	DiffIDs      []string
	ChainIDs     []string
	Config       ImageConfig
	RawConfig    []byte
	ManifestSize int64
	Usage        Usage
	CreatedAt    time.Time
	PulledAt     time.Time
}

type Tag struct {
	Ref         string
	Platform    Platform
	ImageDigest string
	UpdatedAt   time.Time
}

type PullOptions struct {
	Platform Platform
	Policy   PullPolicy
}

type DeleteImageOptions struct {
	Force bool
}

type GCResult struct {
	DeletedImages         int64
	DeletedChainLayers    int64
	DeletedInflightLayers int64
	DeletedLayerIDs       []layer.LayerID
}

type Options struct {
	DB              *pgxpool.Pool
	Layers          layer.Store
	DefaultPlatform Platform
	Transport       http.RoundTripper
	Insecure        bool
	InflightTTL     time.Duration
	SkipMigrate     bool
}

type Store interface {
	Pull(ctx context.Context, ref string, opts PullOptions) (Image, error)
	Resolve(ctx context.Context, ref string, platform Platform) (Image, error)
	GetImage(ctx context.Context, digest string) (Image, error)
	ListImages(ctx context.Context) ([]Image, error)
	Tag(ctx context.Context, digest string, ref string, platform Platform) (Tag, error)
	GetTag(ctx context.Context, ref string, platform Platform) (Tag, error)
	ListTags(ctx context.Context) ([]Tag, error)
	Untag(ctx context.Context, ref string, platform Platform) error
	DeleteImage(ctx context.Context, digest string, opts DeleteImageOptions) error
	GC(ctx context.Context) (GCResult, error)
}

var _ Store = (*pgStore)(nil)

type pgStore struct {
	db              *pgxpool.Pool
	layers          layer.Store
	queries         *sqlcgen.Queries
	instanceID      string
	defaultPlatform Platform
	transport       http.RoundTripper
	insecure        bool
	inflightTTL     time.Duration
	now             func() time.Time

	pullGroup  flightGroup[Image]
	chainGroup flightGroup[sqlcgen.OciChainLayer]

	gcMu   sync.Mutex
	gcOpMu sync.RWMutex

	pinMu        sync.Mutex
	pinnedImages map[string]int
	pinnedChains map[string]int
	activeLayers map[layer.LayerID]struct{}
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := metadata.Migrate(ctx, db); err != nil {
		if errors.Is(err, metadata.ErrNilContext) {
			return fmt.Errorf("%w: %w", ErrNilContext, err)
		}
		if errors.Is(err, metadata.ErrInvalidInput) {
			return fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return err
	}
	return nil
}

func New(ctx context.Context, opts Options) (Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Layers == nil {
		return nil, fmt.Errorf("%w: Layers must not be nil", ErrInvalidInput)
	}
	if opts.InflightTTL < 0 {
		return nil, fmt.Errorf("%w: InflightTTL must not be negative", ErrInvalidInput)
	}
	defaultPlatform, err := NormalizePlatform(opts.DefaultPlatform, DefaultPlatform())
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !opts.SkipMigrate {
		if err := Migrate(ctx, opts.DB); err != nil {
			return nil, err
		}
	}

	ttl := opts.InflightTTL
	if ttl == 0 {
		ttl = defaultInflightTTL
	}

	id, err := uuid.NewV7()
	if err != nil {
		id = uuid.New()
	}

	return &pgStore{
		db:              opts.DB,
		layers:          opts.Layers,
		queries:         sqlcgen.New(opts.DB),
		instanceID:      id.String(),
		defaultPlatform: defaultPlatform,
		transport:       opts.Transport,
		insecure:        opts.Insecure,
		inflightTTL:     ttl,
		now:             time.Now,
		pinnedImages:    make(map[string]int),
		pinnedChains:    make(map[string]int),
		activeLayers:    make(map[layer.LayerID]struct{}),
	}, nil
}

func (s *pgStore) nowNS() int64 {
	return s.now().UTC().UnixNano()
}

func (s *pgStore) withReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	return fn(sqlcgen.New(tx))
}

func (s *pgStore) withWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	if err := fn(sqlcgen.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *pgStore) pinImage(digest string) func() {
	if digest == "" {
		return func() {}
	}
	s.pinMu.Lock()
	s.pinnedImages[digest]++
	s.pinMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			s.pinMu.Lock()
			if n := s.pinnedImages[digest]; n <= 1 {
				delete(s.pinnedImages, digest)
			} else {
				s.pinnedImages[digest] = n - 1
			}
			s.pinMu.Unlock()
		})
	}
}

func (s *pgStore) pinChains(chainIDs []string) func() {
	if len(chainIDs) == 0 {
		return func() {}
	}
	pinned := slices.Clone(chainIDs)
	s.pinMu.Lock()
	for _, cid := range pinned {
		if cid != "" {
			s.pinnedChains[cid]++
		}
	}
	s.pinMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			s.pinMu.Lock()
			for _, cid := range pinned {
				if cid == "" {
					continue
				}
				if n := s.pinnedChains[cid]; n <= 1 {
					delete(s.pinnedChains, cid)
				} else {
					s.pinnedChains[cid] = n - 1
				}
			}
			s.pinMu.Unlock()
		})
	}
}

func (s *pgStore) trackActiveLayer(id layer.LayerID) func() {
	if id == "" {
		return func() {}
	}
	s.pinMu.Lock()
	s.activeLayers[id] = struct{}{}
	s.pinMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			s.pinMu.Lock()
			delete(s.activeLayers, id)
			s.pinMu.Unlock()
		})
	}
}

func (s *pgStore) snapshotPins() ([]string, []string, []string) {
	s.pinMu.Lock()
	defer s.pinMu.Unlock()

	images := make([]string, 0, len(s.pinnedImages))
	for d := range s.pinnedImages {
		images = append(images, d)
	}
	chains := make([]string, 0, len(s.pinnedChains))
	for c := range s.pinnedChains {
		chains = append(chains, c)
	}
	active := make([]string, 0, len(s.activeLayers))
	for lid := range s.activeLayers {
		active = append(active, string(lid))
	}
	return images, chains, active
}

type rawImageConfigEnvelope struct {
	Config struct {
		User         string              `json:"User"`
		ExposedPorts map[string]struct{} `json:"ExposedPorts"`
		Env          []string            `json:"Env"`
		Entrypoint   []string            `json:"Entrypoint"`
		Cmd          []string            `json:"Cmd"`
		Volumes      map[string]struct{} `json:"Volumes"`
		WorkingDir   string              `json:"WorkingDir"`
		Labels       map[string]string   `json:"Labels"`
		StopSignal   string              `json:"StopSignal"`
	} `json:"config"`
}

func parseImageConfigJSON(raw []byte) (ImageConfig, error) {
	if len(raw) == 0 {
		return ImageConfig{}, nil
	}
	var env rawImageConfigEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return ImageConfig{}, fmt.Errorf("%w: parse image config json: %w", ErrInvalidImage, err)
	}

	cfg := ImageConfig{
		User:       env.Config.User,
		Env:        slices.Clone(env.Config.Env),
		Entrypoint: slices.Clone(env.Config.Entrypoint),
		Cmd:        slices.Clone(env.Config.Cmd),
		WorkingDir: env.Config.WorkingDir,
		StopSignal: env.Config.StopSignal,
	}
	if len(env.Config.ExposedPorts) > 0 {
		cfg.ExposedPorts = make([]string, 0, len(env.Config.ExposedPorts))
		for p := range env.Config.ExposedPorts {
			cfg.ExposedPorts = append(cfg.ExposedPorts, p)
		}
		slices.Sort(cfg.ExposedPorts)
	}
	if len(env.Config.Volumes) > 0 {
		cfg.Volumes = make([]string, 0, len(env.Config.Volumes))
		for v := range env.Config.Volumes {
			cfg.Volumes = append(cfg.Volumes, v)
		}
		slices.Sort(cfg.Volumes)
	}
	if len(env.Config.Labels) > 0 {
		cfg.Labels = make(map[string]string, len(env.Config.Labels))
		for k, v := range env.Config.Labels {
			cfg.Labels[k] = v
		}
	}
	return cfg, nil
}

func imageRowToImage(row sqlcgen.GetImageRow) (Image, error) {
	cfg, err := parseImageConfigJSON(row.ConfigJson)
	if err != nil {
		return Image{}, err
	}
	var createdAt time.Time
	if row.CreatedAtNs > 0 {
		createdAt = time.Unix(0, row.CreatedAtNs).UTC()
	}
	diffIDs := slices.Clone(row.DiffIds)
	if diffIDs == nil {
		diffIDs = []string{}
	}
	chainIDs := slices.Clone(row.ChainIds)
	if chainIDs == nil {
		chainIDs = []string{}
	}
	return Image{
		Digest:       row.Digest,
		ConfigDigest: row.ConfigDigest,
		MediaType:    row.MediaType,
		Platform: Platform{
			OS:           row.Os,
			Architecture: row.Arch,
			Variant:      row.Variant,
		},
		LayerID:      layer.LayerID(row.LayerID),
		DiffIDs:      diffIDs,
		ChainIDs:     chainIDs,
		Config:       cfg,
		RawConfig:    slices.Clone(row.ConfigJson),
		ManifestSize: row.ManifestSize,
		Usage: Usage{
			Bytes: row.UsageBytes,
			Files: row.UsageFiles,
		},
		CreatedAt: createdAt,
		PulledAt:  time.Unix(0, row.PulledAtNs).UTC(),
	}, nil
}

func listImageRowToImage(row sqlcgen.ListImagesRow) (Image, error) {
	return imageRowToImage(sqlcgen.GetImageRow(row))
}

func tagRowToTag(row sqlcgen.OciTag) Tag {
	return Tag{
		Ref: row.Ref,
		Platform: Platform{
			OS:           row.Os,
			Architecture: row.Arch,
			Variant:      row.Variant,
		},
		ImageDigest: row.ImageDigest,
		UpdatedAt:   time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}
