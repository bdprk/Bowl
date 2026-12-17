package oci

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/starsrc/bowl/internal/oci/metadata/sqlcgen"
)

func (s *pgStore) Resolve(ctx context.Context, ref string, platform Platform) (Image, error) {
	if ctx == nil {
		return Image{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Image{}, err
	}

	if ValidateDigest(ref) == nil {
		return s.getImageLocal(ctx, ref)
	}

	parsed, err := ParseReference(ref, s.insecure)
	if err != nil {
		return Image{}, err
	}
	if parsed.IsDigest {
		return s.getImageLocal(ctx, parsed.Digest)
	}

	normPlatform, err := NormalizePlatform(platform, s.defaultPlatform)
	if err != nil {
		return Image{}, err
	}

	var img Image
	err = s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		tagRow, err := q.GetTag(ctx, sqlcgen.GetTagParams{
			Ref:     parsed.Canonical,
			Os:      normPlatform.OS,
			Arch:    normPlatform.Architecture,
			Variant: normPlatform.Variant,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		imgRow, err := q.GetImage(ctx, tagRow.ImageDigest)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		img, err = imageRowToImage(imgRow)
		return err
	})
	if err != nil {
		return Image{}, err
	}
	return img, nil
}

func (s *pgStore) GetImage(ctx context.Context, digest string) (Image, error) {
	if ctx == nil {
		return Image{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Image{}, err
	}
	if err := ValidateDigest(digest); err != nil {
		return Image{}, err
	}
	return s.getImageLocal(ctx, digest)
}

func (s *pgStore) getImageLocal(ctx context.Context, digest string) (Image, error) {
	row, err := s.queries.GetImage(ctx, digest)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Image{}, ErrNotFound
		}
		return Image{}, err
	}
	return imageRowToImage(row)
}

func (s *pgStore) ListImages(ctx context.Context) ([]Image, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := s.queries.ListImages(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Image, 0, len(rows))
	for _, row := range rows {
		img, err := listImageRowToImage(row)
		if err != nil {
			return nil, err
		}
		out = append(out, img)
	}
	return out, nil
}

func (s *pgStore) Tag(ctx context.Context, digest string, ref string, platform Platform) (Tag, error) {
	if ctx == nil {
		return Tag{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Tag{}, err
	}
	if err := ValidateDigest(digest); err != nil {
		return Tag{}, err
	}
	parsed, err := ParseReference(ref, s.insecure)
	if err != nil {
		return Tag{}, err
	}
	if parsed.IsDigest {
		return Tag{}, fmt.Errorf("%w: tag reference must not be a digest reference", ErrInvalidReference)
	}
	normPlatform, err := NormalizePlatform(platform, s.defaultPlatform)
	if err != nil {
		return Tag{}, err
	}

	unpin := s.pinImage(digest)
	defer unpin()

	var row sqlcgen.OciTag
	s.gcOpMu.RLock()
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetImage(ctx, digest); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		var err error
		row, err = q.UpsertTag(ctx, sqlcgen.UpsertTagParams{
			Ref:         parsed.Canonical,
			Os:          normPlatform.OS,
			Arch:        normPlatform.Architecture,
			Variant:     normPlatform.Variant,
			ImageDigest: digest,
			UpdatedAtNs: s.nowNS(),
		})
		return err
	})
	s.gcOpMu.RUnlock()
	if err != nil {
		return Tag{}, err
	}
	return tagRowToTag(row), nil
}

func (s *pgStore) GetTag(ctx context.Context, ref string, platform Platform) (Tag, error) {
	if ctx == nil {
		return Tag{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Tag{}, err
	}
	parsed, err := ParseReference(ref, s.insecure)
	if err != nil {
		return Tag{}, err
	}
	if parsed.IsDigest {
		return Tag{}, fmt.Errorf("%w: tag reference must not be a digest reference", ErrInvalidReference)
	}
	normPlatform, err := NormalizePlatform(platform, s.defaultPlatform)
	if err != nil {
		return Tag{}, err
	}
	row, err := s.queries.GetTag(ctx, sqlcgen.GetTagParams{
		Ref:     parsed.Canonical,
		Os:      normPlatform.OS,
		Arch:    normPlatform.Architecture,
		Variant: normPlatform.Variant,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Tag{}, ErrNotFound
		}
		return Tag{}, err
	}
	return tagRowToTag(row), nil
}

func (s *pgStore) ListTags(ctx context.Context) ([]Tag, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := s.queries.ListTags(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Tag, 0, len(rows))
	for _, row := range rows {
		out = append(out, tagRowToTag(row))
	}
	return out, nil
}

func (s *pgStore) Untag(ctx context.Context, ref string, platform Platform) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	parsed, err := ParseReference(ref, s.insecure)
	if err != nil {
		return err
	}
	if parsed.IsDigest {
		return fmt.Errorf("%w: tag reference must not be a digest reference", ErrInvalidReference)
	}
	normPlatform, err := NormalizePlatform(platform, s.defaultPlatform)
	if err != nil {
		return err
	}
	n, err := s.queries.DeleteTag(ctx, sqlcgen.DeleteTagParams{
		Ref:     parsed.Canonical,
		Os:      normPlatform.OS,
		Arch:    normPlatform.Architecture,
		Variant: normPlatform.Variant,
	})
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *pgStore) DeleteImage(ctx context.Context, digest string, opts DeleteImageOptions) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateDigest(digest); err != nil {
		return err
	}

	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetImage(ctx, digest); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if !opts.Force {
			count, err := q.CountTagsByImage(ctx, digest)
			if err != nil {
				return err
			}
			if count > 0 {
				return ErrImageInUse
			}
		} else {
			if _, err := q.DeleteTagsByImage(ctx, digest); err != nil {
				return err
			}
		}
		n, err := q.DeleteImage(ctx, digest)
		if err != nil {
			var pgErr *pgconn.PgError
			if !opts.Force && errors.As(err, &pgErr) && pgErr.Code == "23503" {
				return ErrImageInUse
			}
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
	return err
}
