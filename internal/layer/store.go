package layer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer/metadata"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

var (
	ErrNotFound      = errors.New("layer: not found")
	ErrAlreadyExists = errors.New("layer: already exists")
	ErrReadOnly      = errors.New("layer: layer is read-only")
	ErrNotSealed     = errors.New("layer: layer is not sealed")
	ErrNotDir        = errors.New("layer: not a directory")
	ErrIsDir         = errors.New("layer: is a directory")
	ErrNotRegular    = errors.New("layer: not a regular file")
	ErrNotSymlink    = errors.New("layer: not a symlink")
	ErrNotEmpty      = errors.New("layer: directory not empty")
	ErrLoop          = errors.New("layer: too many levels of symbolic links")
	ErrXattrNotFound = errors.New("layer: xattr not found")
	ErrNameTooLong   = errors.New("layer: entry name too long")
)

const (
	XattrCreate  = 1
	XattrReplace = 2
)

type LayerState string

const (
	StateWritable LayerState = "writable"
	StateSealing  LayerState = "sealing"
	StateSealed   LayerState = "sealed"
)

type LayerMeta struct {
	ID        LayerID
	State     LayerState
	CreatedAt time.Time
	SealedAt  *time.Time
}

type Kind uint8

const (
	KindDir     Kind = 1
	KindRegular Kind = 2
	KindSymlink Kind = 3
	KindFIFO    Kind = 4
	KindChar    Kind = 5
	KindBlock   Kind = 6
	KindSocket  Kind = 7
)

func (k Kind) String() string {
	switch k {
	case KindDir:
		return "dir"
	case KindRegular:
		return "regular"
	case KindSymlink:
		return "symlink"
	case KindFIFO:
		return "fifo"
	case KindChar:
		return "char"
	case KindBlock:
		return "block"
	case KindSocket:
		return "socket"
	default:
		return fmt.Sprintf("unknown(%d)", k)
	}
}

func (k Kind) IsSpecial() bool {
	return k == KindFIFO || k == KindChar || k == KindBlock || k == KindSocket
}

type Attr struct {
	Ino   Ino
	Kind  Kind
	Mode  uint32
	UID   uint32
	GID   uint32
	Nlink uint32
	Size  int64
	Rdev  uint64
	Atime time.Time
	Mtime time.Time
	Ctime time.Time
}

type CreateMeta struct {
	Mode  uint32
	UID   uint32
	GID   uint32
	Rdev  uint64
	Atime *time.Time
	Mtime *time.Time
	Ctime *time.Time
}

type SetAttrInput struct {
	Mode  *uint32
	UID   *uint32
	GID   *uint32
	Rdev  *uint64
	Atime *time.Time
	Mtime *time.Time
	Ctime *time.Time
}

type DirEntry struct {
	Name string
	Ino  Ino
	Kind Kind
}

type DiffKind string

const (
	DiffAdded    DiffKind = "added"
	DiffModified DiffKind = "modified"
	DiffDeleted  DiffKind = "deleted"
)

type DiffEntry struct {
	Path    string
	Kind    DiffKind
	OldKind Kind
	NewKind Kind
}

type ExportedInode struct {
	Attr          Attr
	ParentIno     Ino
	SymlinkTarget string
	Xattrs        map[string][]byte
	Extents       []FileExtent
	Entries       []DirEntry
}

type TreeDelta struct {
	SameTree    bool
	DeletedInos []Ino
	Upserted    []ExportedInode
}

type FileDataWrite struct {
	Ino       Ino
	Offset    int64
	Size      int64
	Reader    io.Reader
	Replace   bool
	PunchHole bool
	Truncate  bool
}

type Options struct {
	DB            *pgxpool.Pool
	Objects       objectstore.Store
	PackThreshold int64
	SkipMigrate   bool
}

func (o Options) Normalize() (Options, error) {
	if o.PackThreshold < 0 {
		return Options{}, fmt.Errorf("%w: PackThreshold must not be negative", ErrInvalidInput)
	}
	if o.PackThreshold == 0 {
		o.PackThreshold = objectstore.DefaultMaxObjectSize
	}
	return o, nil
}

type Store interface {
	Create(ctx context.Context) (LayerMeta, error)
	StatLayer(ctx context.Context, id LayerID) (LayerMeta, error)
	Seal(ctx context.Context, id LayerID) (LayerMeta, error)
	Clone(ctx context.Context, baseID LayerID) (LayerMeta, error)
	Delete(ctx context.Context, id LayerID) error

	ResolvePath(ctx context.Context, id LayerID, path string, followLastSymlink bool) (Attr, error)

	Lookup(ctx context.Context, id LayerID, dirIno Ino, name string) (Attr, error)
	GetAttr(ctx context.Context, id LayerID, ino Ino) (Attr, error)
	SetAttr(ctx context.Context, id LayerID, ino Ino, in SetAttrInput) (Attr, error)
	ReadDir(ctx context.Context, id LayerID, dirIno Ino) ([]DirEntry, error)
	ReadLink(ctx context.Context, id LayerID, ino Ino) (string, error)

	CreateFile(ctx context.Context, id LayerID, dirIno Ino, name string, meta CreateMeta) (Attr, error)
	Mkdir(ctx context.Context, id LayerID, dirIno Ino, name string, meta CreateMeta) (Attr, error)
	Symlink(ctx context.Context, id LayerID, dirIno Ino, name, target string, meta CreateMeta) (Attr, error)
	Mknod(ctx context.Context, id LayerID, dirIno Ino, name string, kind Kind, meta CreateMeta) (Attr, error)
	Link(ctx context.Context, id LayerID, dirIno Ino, name string, targetIno Ino) (Attr, error)
	Unlink(ctx context.Context, id LayerID, dirIno Ino, name string) error
	Rmdir(ctx context.Context, id LayerID, dirIno Ino, name string) error
	Rename(ctx context.Context, id LayerID, oldDirIno Ino, oldName string, newDirIno Ino, newName string) error

	GetXattr(ctx context.Context, id LayerID, ino Ino, name string) ([]byte, error)
	SetXattr(ctx context.Context, id LayerID, ino Ino, name string, value []byte) error
	SetXattrWithFlags(ctx context.Context, id LayerID, ino Ino, name string, value []byte, flags int) error
	RemoveXattr(ctx context.Context, id LayerID, ino Ino, name string) error
	ListXattr(ctx context.Context, id LayerID, ino Ino) ([]string, error)

	ReadAt(ctx context.Context, id LayerID, ino Ino, dst []byte, off int64) (int, error)
	WriteAt(ctx context.Context, id LayerID, ino Ino, src []byte, off int64) (int, error)
	Truncate(ctx context.Context, id LayerID, ino Ino, size int64) error
	WriteFile(ctx context.Context, id LayerID, ino Ino, r io.Reader) (int64, error)
	WriteFilesBatch(ctx context.Context, id LayerID, writes []FileDataWrite) error

	Diff(ctx context.Context, baseID, targetID LayerID, subpath string) ([]DiffEntry, error)
	ExportTree(ctx context.Context, id LayerID) ([]ExportedInode, error)
	ExportTreeDelta(ctx context.Context, baseID, targetID LayerID) (TreeDelta, error)
	ReadExtent(ctx context.Context, ext FileExtent, dst []byte, relOff int64) (int, error)
	ReadExtentBatch(ctx context.Context, reqs []ExtentReadRequest) ([]ExtentReadResult, error)
}

type ExtentReadRequest struct {
	Extent FileExtent
	RelOff int64
	Dst    []byte
}

type ExtentReadResult struct {
	N   int
	Err error
}

var _ Store = (*pgStore)(nil)

type sealLockEntry struct {
	mu   sync.Mutex
	refs int
}

type pgStore struct {
	db            *pgxpool.Pool
	objects       objectstore.Store
	queries       *sqlcgen.Queries
	packThreshold int64
	now           func() time.Time

	sealMu    sync.Mutex
	sealLocks map[LayerID]*sealLockEntry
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
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	norm, err := opts.Normalize()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !norm.SkipMigrate {
		if err := Migrate(ctx, norm.DB); err != nil {
			return nil, err
		}
	}
	return &pgStore{
		db:            norm.DB,
		objects:       norm.Objects,
		queries:       sqlcgen.New(norm.DB),
		packThreshold: norm.PackThreshold,
		now:           time.Now,
		sealLocks:     make(map[LayerID]*sealLockEntry),
	}, nil
}

func (s *pgStore) acquireSealLock(id LayerID) func() {
	s.sealMu.Lock()
	entry, ok := s.sealLocks[id]
	if !ok {
		entry = &sealLockEntry{}
		s.sealLocks[id] = entry
	}
	entry.refs++
	s.sealMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.sealMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(s.sealLocks, id)
		}
		s.sealMu.Unlock()
	}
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

func validateIno(ino Ino) error {
	if ino == 0 || ino > math.MaxInt64 {
		return fmt.Errorf("%w: invalid inode number %d", ErrInvalidInput, ino)
	}
	return nil
}

func validateMode(mode uint32) error {
	if mode > 0o7777 {
		return fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, mode)
	}
	return nil
}

func timeOrNow(t *time.Time, nowNS int64) int64 {
	if t != nil {
		return t.UTC().UnixNano()
	}
	return nowNS
}

func layerToMeta(row sqlcgen.LayerLayer) LayerMeta {
	meta := LayerMeta{
		ID:        LayerID(row.ID),
		State:     LayerState(row.State),
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
	}
	if row.SealedAtNs.Valid {
		t := time.Unix(0, row.SealedAtNs.Int64).UTC()
		meta.SealedAt = &t
	}
	return meta
}

func inodeToAttr(row sqlcgen.LayerInode) Attr {
	return Attr{
		Ino:   Ino(row.Ino),
		Kind:  Kind(row.Kind),
		Mode:  uint32(row.Mode),
		UID:   uint32(row.Uid),
		GID:   uint32(row.Gid),
		Nlink: uint32(row.Nlink),
		Size:  row.Size,
		Rdev:  uint64(row.Rdev),
		Atime: time.Unix(0, row.AtimeNs).UTC(),
		Mtime: time.Unix(0, row.MtimeNs).UTC(),
		Ctime: time.Unix(0, row.CtimeNs).UTC(),
	}
}

func marshalExtents(extents []FileExtent) ([]byte, error) {
	if len(extents) == 0 {
		return []byte("[]"), nil
	}
	raw, err := json.Marshal(extents)
	if err != nil {
		return nil, fmt.Errorf("layer: marshal extents: %w", err)
	}
	return raw, nil
}

func unmarshalExtents(raw []byte) ([]FileExtent, error) {
	if len(raw) == 0 {
		return []FileExtent{}, nil
	}
	var extents []FileExtent
	if err := json.Unmarshal(raw, &extents); err != nil {
		return nil, fmt.Errorf("%w: unmarshal extents: %w", ErrIntegrityMismatch, err)
	}
	if extents == nil {
		return []FileExtent{}, nil
	}
	return extents, nil
}

func loadLayerWritableForUpdate(ctx context.Context, q *sqlcgen.Queries, id LayerID) (sqlcgen.LayerLayer, error) {
	row, err := q.GetLayerForUpdate(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlcgen.LayerLayer{}, ErrNotFound
		}
		return sqlcgen.LayerLayer{}, err
	}
	if row.State != string(StateWritable) {
		return sqlcgen.LayerLayer{}, ErrReadOnly
	}
	return row, nil
}

func lookupInodeRead(ctx context.Context, q *sqlcgen.Queries, rootID int64, ino Ino) (sqlcgen.LayerInode, error) {
	inodeID, err := q.LookupInodeID(ctx, sqlcgen.LookupInodeIDParams{
		Ino:    int64(ino),
		RootID: rootID,
	})
	if err != nil {
		return sqlcgen.LayerInode{}, err
	}
	if inodeID == 0 {
		return sqlcgen.LayerInode{}, ErrNotFound
	}
	row, err := q.GetInode(ctx, inodeID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlcgen.LayerInode{}, fmt.Errorf("%w: inode row %d missing for ino %d", ErrIntegrityMismatch, inodeID, ino)
		}
		return sqlcgen.LayerInode{}, err
	}
	return row, nil
}

func checkRegular(kind Kind) error {
	if kind == KindDir {
		return ErrIsDir
	}
	if kind != KindRegular {
		return ErrNotRegular
	}
	return nil
}

func nullableInt64(v pgtype.Int8) int64 {
	if !v.Valid {
		return 0
	}
	return v.Int64
}

func toNullableInt64(v int64) pgtype.Int8 {
	if v <= 0 {
		return pgtype.Int8{Valid: false}
	}
	return pgtype.Int8{Int64: v, Valid: true}
}
