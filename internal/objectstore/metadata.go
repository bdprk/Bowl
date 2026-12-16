package objectstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

const createObjectsTableSQL = `
CREATE TABLE IF NOT EXISTS objects (
	key          TEXT PRIMARY KEY,
	size         INTEGER NOT NULL,
	chunk_size   INTEGER NOT NULL,
	sha256       TEXT NOT NULL DEFAULT '',
	etag         TEXT NOT NULL DEFAULT '',
	has_remote   INTEGER NOT NULL DEFAULT 0,
	active       INTEGER NOT NULL DEFAULT 0,
	bitmap       BLOB NOT NULL,
	cached_bytes INTEGER NOT NULL DEFAULT 0,
	created_at   INTEGER NOT NULL
);`

type objectRecord struct {
	Key         ObjectKey
	Size        int64
	ChunkSize   int64
	SHA256      string
	ETag        string
	HasRemote   bool
	Active      bool
	Bitmap      *chunkBitmap
	CachedBytes int64
	CreatedAt   int64
}

func (r objectRecord) clone() objectRecord {
	c := r
	if r.Bitmap != nil {
		c.Bitmap = r.Bitmap.Clone()
		c.CachedBytes = c.Bitmap.CachedBytes()
	}
	return c
}

func (r objectRecord) toObjectMeta() ObjectMeta {
	return ObjectMeta{
		Key:              r.Key,
		Size:             r.Size,
		SHA256:           r.SHA256,
		CacheState:       r.Bitmap.CacheState(),
		LocalCachedBytes: r.Bitmap.CachedBytes(),
	}
}

type metadataStore struct {
	writeDB *sql.DB
	readDB  *sql.DB

	closeOnce sync.Once
	closeErr  error
}

func sqliteFileURI(absPath string, params url.Values) string {
	slashPath := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	u := url.URL{
		Scheme:   "file",
		Path:     slashPath,
		RawQuery: params.Encode(),
	}
	return u.String()
}

func openMetadataStore(dbPath string) (*metadataStore, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, fmt.Errorf("objectstore: resolve metadata path: %w", err)
	}

	writeParams := url.Values{
		"_busy_timeout": {"5000"},
		"_journal_mode": {"WAL"},
		"_synchronous":  {"NORMAL"},
		"_txlock":       {"immediate"},
	}
	writeDB, err := sql.Open("sqlite", sqliteFileURI(absPath, writeParams))
	if err != nil {
		return nil, fmt.Errorf("objectstore: open write metadata db: %w", err)
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)
	writeDB.SetConnMaxLifetime(0)

	if err := initWriteDB(writeDB); err != nil {
		_ = writeDB.Close()
		return nil, err
	}

	readParams := url.Values{
		"mode":          {"ro"},
		"_busy_timeout": {"5000"},
		"_query_only":   {"on"},
	}
	readDB, err := sql.Open("sqlite", sqliteFileURI(absPath, readParams))
	if err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("objectstore: open read metadata db: %w", err)
	}
	maxReadConns := max(4, runtime.NumCPU())
	readDB.SetMaxOpenConns(maxReadConns)
	readDB.SetMaxIdleConns(maxReadConns)
	readDB.SetConnMaxLifetime(0)

	if err := readDB.PingContext(context.Background()); err != nil {
		_ = readDB.Close()
		_ = writeDB.Close()
		return nil, fmt.Errorf("objectstore: ping read metadata db: %w", err)
	}

	return &metadataStore{
		writeDB: writeDB,
		readDB:  readDB,
	}, nil
}

func initWriteDB(db *sql.DB) error {
	ctx := context.Background()
	var journalMode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL;").Scan(&journalMode); err != nil {
		return fmt.Errorf("objectstore: enable wal mode: %w", err)
	}
	if !strings.EqualFold(journalMode, "wal") {
		return fmt.Errorf("objectstore: unexpected sqlite journal_mode %q", journalMode)
	}
	if _, err := db.ExecContext(ctx, "PRAGMA synchronous=NORMAL;"); err != nil {
		return fmt.Errorf("objectstore: set synchronous=NORMAL: %w", err)
	}
	if _, err := db.ExecContext(ctx, "PRAGMA busy_timeout=5000;"); err != nil {
		return fmt.Errorf("objectstore: set busy_timeout=5000: %w", err)
	}
	if _, err := db.ExecContext(ctx, createObjectsTableSQL); err != nil {
		return fmt.Errorf("objectstore: create objects table: %w", err)
	}
	if err := ensureActiveColumn(ctx, db); err != nil {
		return err
	}
	return nil
}

func ensureActiveColumn(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, "PRAGMA table_info(objects);")
	if err != nil {
		return fmt.Errorf("objectstore: inspect objects schema: %w", err)
	}
	hasActive := false
	hasSealed := false
	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); err != nil {
			_ = rows.Close()
			return fmt.Errorf("objectstore: scan objects schema: %w", err)
		}
		if strings.EqualFold(name, "active") {
			hasActive = true
		}
		if strings.EqualFold(name, "sealed") {
			hasSealed = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("objectstore: iterate objects schema: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("objectstore: close objects schema rows: %w", err)
	}
	if !hasActive {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("objectstore: begin active column migration: %w", err)
		}
		if _, err := tx.ExecContext(ctx, "ALTER TABLE objects ADD COLUMN active INTEGER NOT NULL DEFAULT 0;"); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("objectstore: add active column: %w", err)
		}
		if hasSealed {
			if _, err := tx.ExecContext(ctx, "UPDATE objects SET active = 1 WHERE sealed = 0;"); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("objectstore: migrate sealed column to active: %w", err)
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("objectstore: commit active column migration: %w", err)
		}
	}
	return nil
}

func (m *metadataStore) Close() error {
	m.closeOnce.Do(func() {
		var rErr, wErr error
		if m.readDB != nil {
			rErr = m.readDB.Close()
		}
		if m.writeDB != nil {
			wErr = m.writeDB.Close()
		}
		m.closeErr = errors.Join(rErr, wErr)
	})
	return m.closeErr
}

func (m *metadataStore) withWriteTx(ctx context.Context, fn func(ctx context.Context, conn *sql.Conn) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := m.writeDB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}

	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()

	if err := fn(ctx, conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return err
	}
	committed = true
	return nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanObjectRecord(row rowScanner) (objectRecord, error) {
	var (
		keyStr      string
		size        int64
		chunkSize   int64
		sha256Hex   string
		etag        string
		hasRemote   int
		active      int
		rawBitmap   []byte
		cachedBytes int64
		createdAt   int64
	)
	if err := row.Scan(
		&keyStr,
		&size,
		&chunkSize,
		&sha256Hex,
		&etag,
		&hasRemote,
		&active,
		&rawBitmap,
		&cachedBytes,
		&createdAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return objectRecord{}, ErrNotFound
		}
		return objectRecord{}, err
	}

	bm, err := chunkBitmapFromBytes(size, chunkSize, rawBitmap)
	if err != nil {
		return objectRecord{}, err
	}

	return objectRecord{
		Key:         ObjectKey(keyStr),
		Size:        size,
		ChunkSize:   chunkSize,
		SHA256:      sha256Hex,
		ETag:        etag,
		HasRemote:   hasRemote != 0,
		Active:      active != 0,
		Bitmap:      bm,
		CachedBytes: bm.CachedBytes(),
		CreatedAt:   createdAt,
	}, nil
}

const selectObjectSQL = `
SELECT key, size, chunk_size, sha256, etag, has_remote, active, bitmap, cached_bytes, created_at
FROM objects
WHERE key = ?`

const selectActiveObjectsSQL = `
SELECT key, size, chunk_size, sha256, etag, has_remote, active, bitmap, cached_bytes, created_at
FROM objects
WHERE active = 1
ORDER BY created_at ASC, key ASC`

func (m *metadataStore) Get(ctx context.Context, key ObjectKey) (objectRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	row := m.readDB.QueryRowContext(ctx, selectObjectSQL, string(key))
	return scanObjectRecord(row)
}

func (m *metadataStore) ListActive(ctx context.Context) ([]objectRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rows, err := m.readDB.QueryContext(ctx, selectActiveObjectsSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var records []objectRecord
	for rows.Next() {
		rec, err := scanObjectRecord(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return records, nil
}

func (m *metadataStore) PutNew(ctx context.Context, rec objectRecord) error {
	if rec.Bitmap == nil {
		return fmt.Errorf("%w: record bitmap must not be nil", ErrInvalidInput)
	}
	createdAt := rec.CreatedAt
	if createdAt == 0 {
		createdAt = time.Now().UnixNano()
	}
	hasRemote := 0
	if rec.HasRemote {
		hasRemote = 1
	}
	active := 0
	if rec.Active {
		active = 1
	}

	return m.withWriteTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(
			ctx,
			`INSERT INTO objects (key, size, chunk_size, sha256, etag, has_remote, active, bitmap, cached_bytes, created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			string(rec.Key),
			rec.Size,
			rec.ChunkSize,
			rec.SHA256,
			rec.ETag,
			hasRemote,
			active,
			rec.Bitmap.Bytes(),
			rec.Bitmap.CachedBytes(),
			createdAt,
		)
		return err
	})
}

func (m *metadataStore) InsertIfAbsent(ctx context.Context, rec objectRecord) (objectRecord, error) {
	if rec.Bitmap == nil {
		return objectRecord{}, fmt.Errorf("%w: record bitmap must not be nil", ErrInvalidInput)
	}
	createdAt := rec.CreatedAt
	if createdAt == 0 {
		createdAt = time.Now().UnixNano()
	}
	hasRemote := 0
	if rec.HasRemote {
		hasRemote = 1
	}
	active := 0
	if rec.Active {
		active = 1
	}

	var stored objectRecord
	err := m.withWriteTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		if _, err := conn.ExecContext(
			ctx,
			`INSERT OR IGNORE INTO objects (key, size, chunk_size, sha256, etag, has_remote, active, bitmap, cached_bytes, created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			string(rec.Key),
			rec.Size,
			rec.ChunkSize,
			rec.SHA256,
			rec.ETag,
			hasRemote,
			active,
			rec.Bitmap.Bytes(),
			rec.Bitmap.CachedBytes(),
			createdAt,
		); err != nil {
			return err
		}

		row := conn.QueryRowContext(ctx, selectObjectSQL, string(rec.Key))
		var scanErr error
		stored, scanErr = scanObjectRecord(row)
		return scanErr
	})
	if err != nil {
		return objectRecord{}, err
	}
	return stored, nil
}

func (m *metadataStore) FinalizeActive(ctx context.Context, rec objectRecord) error {
	if rec.Bitmap == nil {
		return fmt.Errorf("%w: record bitmap must not be nil", ErrInvalidInput)
	}
	hasRemote := 0
	if rec.HasRemote {
		hasRemote = 1
	}
	return m.withWriteTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		res, err := conn.ExecContext(
			ctx,
			`UPDATE objects
			 SET size = ?, chunk_size = ?, sha256 = ?, etag = ?, has_remote = ?, active = 0, bitmap = ?, cached_bytes = ?
			 WHERE key = ?`,
			rec.Size,
			rec.ChunkSize,
			rec.SHA256,
			rec.ETag,
			hasRemote,
			rec.Bitmap.Bytes(),
			rec.Bitmap.CachedBytes(),
			string(rec.Key),
		)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (m *metadataStore) MarkChunkCached(ctx context.Context, key ObjectKey, chunkIdx int) (objectRecord, error) {
	var updated objectRecord
	err := m.withWriteTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		row := conn.QueryRowContext(ctx, selectObjectSQL, string(key))
		rec, err := scanObjectRecord(row)
		if err != nil {
			return err
		}
		if chunkIdx < 0 || chunkIdx >= rec.Bitmap.NumChunks() {
			return fmt.Errorf("%w: chunk index %d out of range [0, %d)", ErrOutOfRange, chunkIdx, rec.Bitmap.NumChunks())
		}
		if rec.Bitmap.Set(chunkIdx) {
			if _, err := conn.ExecContext(
				ctx,
				`UPDATE objects SET bitmap = ?, cached_bytes = ? WHERE key = ?`,
				rec.Bitmap.Bytes(),
				rec.Bitmap.CachedBytes(),
				string(key),
			); err != nil {
				return err
			}
			rec.CachedBytes = rec.Bitmap.CachedBytes()
		}
		updated = rec
		return nil
	})
	if err != nil {
		return objectRecord{}, err
	}
	return updated, nil
}

func (m *metadataStore) Delete(ctx context.Context, key ObjectKey) error {
	return m.withWriteTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `DELETE FROM objects WHERE key = ?`, string(key))
		return err
	})
}
