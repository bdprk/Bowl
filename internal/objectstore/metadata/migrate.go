package metadata

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNilContext   = errors.New("metadata: nil context")
	ErrInvalidInput = errors.New("metadata: invalid input")
)

const (
	migrationLockName       = "bowl:objectstore:migrate"
	migrationsDir           = "sql/migrations"
	createSchemaSQL         = `CREATE SCHEMA IF NOT EXISTS objectstore`
	createMigrationsTable   = `CREATE TABLE IF NOT EXISTS objectstore.schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`
	selectAppliedMigrations = `SELECT version FROM objectstore.schema_migrations`
	insertAppliedMigration  = `INSERT INTO objectstore.schema_migrations (version) VALUES ($1)`
	advisoryLockSQL         = `SELECT pg_advisory_xact_lock($1)`
)

func migrationLockID() int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(migrationLockName))
	return int64(h.Sum64())
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	if db == nil {
		return fmt.Errorf("%w: database pool must not be nil", ErrInvalidInput)
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("metadata: begin migration tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	if _, err := tx.Exec(ctx, advisoryLockSQL, migrationLockID()); err != nil {
		return fmt.Errorf("metadata: acquire migration advisory lock: %w", err)
	}
	if _, err := tx.Exec(ctx, createSchemaSQL); err != nil {
		return fmt.Errorf("metadata: create objectstore schema: %w", err)
	}
	if _, err := tx.Exec(ctx, createMigrationsTable); err != nil {
		return fmt.Errorf("metadata: create schema_migrations table: %w", err)
	}

	applied := make(map[string]struct{})
	rows, err := tx.Query(ctx, selectAppliedMigrations)
	if err != nil {
		return fmt.Errorf("metadata: query applied migrations: %w", err)
	}
	for rows.Next() {
		var version string
		if err := rows.Scan(&version); err != nil {
			rows.Close()
			return fmt.Errorf("metadata: scan applied migration: %w", err)
		}
		applied[version] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("metadata: iterate applied migrations: %w", err)
	}
	rows.Close()

	entries, err := fs.ReadDir(migrationsFS, migrationsDir)
	if err != nil {
		return fmt.Errorf("metadata: read embedded migrations: %w", err)
	}

	versions := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		versions = append(versions, entry.Name())
	}
	slices.Sort(versions)

	for _, version := range versions {
		if _, ok := applied[version]; ok {
			continue
		}
		raw, err := fs.ReadFile(migrationsFS, path.Join(migrationsDir, version))
		if err != nil {
			return fmt.Errorf("metadata: read migration %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, string(raw)); err != nil {
			return fmt.Errorf("metadata: apply migration %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, insertAppliedMigration, version); err != nil {
			return fmt.Errorf("metadata: record migration %s: %w", version, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("metadata: commit migrations: %w", err)
	}
	return nil
}
