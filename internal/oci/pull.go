package oci

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/klauspost/compress/zstd"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/oci/metadata/sqlcgen"
)

const maxIndexDepth = 4

type layerCompression uint8

const (
	compressionRaw layerCompression = iota
	compressionGzip
	compressionZstd
)

type flightCall[T any] struct {
	done    chan struct{}
	val     T
	err     error
	waiters int
	cancel  context.CancelFunc
}

type flightGroup[T any] struct {
	mu    sync.Mutex
	calls map[string]*flightCall[T]
}

func (g *flightGroup[T]) Do(ctx context.Context, key string, fn func(workCtx context.Context) (T, error)) (T, error) {
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}

	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*flightCall[T])
	}
	c, ok := g.calls[key]
	if ok {
		c.waiters++
		g.mu.Unlock()
	} else {
		workCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		c = &flightCall[T]{
			done:    make(chan struct{}),
			waiters: 1,
			cancel:  cancel,
		}
		g.calls[key] = c
		g.mu.Unlock()

		go func() {
			defer cancel()
			val, err := fn(workCtx)
			c.val = val
			c.err = err
			g.mu.Lock()
			if g.calls[key] == c {
				delete(g.calls, key)
			}
			g.mu.Unlock()
			close(c.done)
		}()
	}

	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		g.mu.Lock()
		c.waiters--
		shouldCancel := c.waiters == 0
		if shouldCancel && g.calls[key] == c {
			delete(g.calls, key)
		}
		g.mu.Unlock()
		if shouldCancel {
			c.cancel()
		}
		var zero T
		return zero, ctx.Err()
	}
}

func (s *pgStore) Pull(ctx context.Context, ref string, opts PullOptions) (Image, error) {
	if ctx == nil {
		return Image{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Image{}, err
	}

	policy := opts.Policy
	if policy == "" {
		policy = PullIfNotPresent
	}
	if policy != PullIfNotPresent && policy != PullAlways {
		return Image{}, fmt.Errorf("%w: unsupported pull policy %q", ErrInvalidInput, policy)
	}

	parsed, err := ParseReference(ref, s.insecure)
	if err != nil {
		return Image{}, err
	}
	platform, err := NormalizePlatform(opts.Platform, s.defaultPlatform)
	if err != nil {
		return Image{}, err
	}

	if policy == PullIfNotPresent {
		if img, ok, err := s.tryLocalPullHit(ctx, parsed, platform); err != nil {
			return Image{}, err
		} else if ok {
			return img, nil
		}
	}

	sfKey := parsed.Canonical + "|" + platform.String() + "|" + string(policy)
	return s.pullGroup.Do(ctx, sfKey, func(workCtx context.Context) (Image, error) {
		if policy == PullIfNotPresent {
			if img, ok, err := s.tryLocalPullHit(workCtx, parsed, platform); err != nil {
				return Image{}, err
			} else if ok {
				return img, nil
			}
		}
		return s.pullRemote(workCtx, parsed, platform)
	})
}

func (s *pgStore) tryLocalPullHit(ctx context.Context, parsed ParsedRef, platform Platform) (Image, bool, error) {
	if img, ok, err := s.lookupTagImage(ctx, parsed.Canonical, platform); err != nil {
		return Image{}, false, err
	} else if ok {
		return img, true, nil
	}
	if !parsed.IsDigest {
		return Image{}, false, nil
	}

	var img Image
	found := false
	s.refMu.Lock()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		imgRow, err := q.GetImage(ctx, parsed.Digest)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return err
		}
		if _, err := q.UpsertTag(ctx, sqlcgen.UpsertTagParams{
			Ref:         parsed.Canonical,
			Os:          platform.OS,
			Arch:        platform.Architecture,
			Variant:     platform.Variant,
			ImageDigest: imgRow.Digest,
			UpdatedAtNs: s.nowNS(),
		}); err != nil {
			return err
		}
		found = true
		img, err = imageRowToImage(imgRow)
		return err
	})
	s.refMu.Unlock()
	if err != nil {
		return Image{}, false, err
	}
	return img, found, nil
}

func (s *pgStore) remoteBlobOptions(ctx context.Context) []remote.Option {
	opts := []remote.Option{
		remote.WithAuth(authn.Anonymous),
		remote.WithContext(ctx),
	}
	if s.transport != nil {
		opts = append(opts, remote.WithTransport(s.transport))
	}
	return opts
}

func (s *pgStore) pullRemote(ctx context.Context, parsed ParsedRef, platform Platform) (Image, error) {
	remoteOpts := append(s.remoteBlobOptions(ctx), remote.WithPlatform(v1.Platform{
		OS:           platform.OS,
		Architecture: platform.Architecture,
		Variant:      platform.Variant,
	}))

	desc, err := remote.Get(parsed.ref, remoteOpts...)
	if err != nil {
		return Image{}, mapRemoteError(err)
	}

	v1Img, err := resolveDescriptorImage(desc, platform)
	if err != nil {
		return Image{}, mapRemoteError(err)
	}

	rawManifest, err := v1Img.RawManifest()
	if err != nil {
		return Image{}, mapRemoteError(err)
	}
	manifestDigestHash, err := v1Img.Digest()
	if err != nil {
		return Image{}, mapRemoteError(err)
	}
	manifestDigest := manifestDigestHash.String()
	if err := ValidateDigest(manifestDigest); err != nil {
		return Image{}, fmt.Errorf("%w: invalid manifest digest %q", ErrInvalidImage, manifestDigest)
	}

	manifest, err := v1Img.Manifest()
	if err != nil {
		return Image{}, fmt.Errorf("%w: parse image manifest: %w", ErrInvalidImage, err)
	}
	configDigest := manifest.Config.Digest.String()
	if err := ValidateDigest(configDigest); err != nil {
		return Image{}, fmt.Errorf("%w: invalid config digest %q", ErrInvalidImage, configDigest)
	}

	mediaType, err := v1Img.MediaType()
	if err != nil {
		return Image{}, mapRemoteError(err)
	}

	rawConfig, err := v1Img.RawConfigFile()
	if err != nil {
		return Image{}, mapRemoteError(err)
	}
	actualConfigSum := sha256.Sum256(rawConfig)
	actualConfigDigest := digestPrefix + hex.EncodeToString(actualConfigSum[:])
	if actualConfigDigest != configDigest {
		return Image{}, fmt.Errorf("%w: config digest got %s, want %s", ErrDigestMismatch, actualConfigDigest, configDigest)
	}

	cfgFile, err := v1.ParseConfigFile(bytes.NewReader(rawConfig))
	if err != nil {
		return Image{}, fmt.Errorf("%w: parse image config: %w", ErrInvalidImage, err)
	}

	v1Layers, err := v1Img.Layers()
	if err != nil {
		return Image{}, mapRemoteError(err)
	}
	if len(cfgFile.RootFS.DiffIDs) != len(v1Layers) {
		return Image{}, fmt.Errorf("%w: diff_ids count (%d) does not match layers count (%d)", ErrInvalidImage, len(cfgFile.RootFS.DiffIDs), len(v1Layers))
	}

	diffIDs := make([]string, len(cfgFile.RootFS.DiffIDs))
	chainIDs := make([]string, len(cfgFile.RootFS.DiffIDs))
	parentChainID := ""
	for i, h := range cfgFile.RootFS.DiffIDs {
		diffID := h.String()
		if err := ValidateDigest(diffID); err != nil {
			return Image{}, fmt.Errorf("%w: invalid diff_id at index %d: %q", ErrInvalidImage, i, diffID)
		}
		diffIDs[i] = diffID
		cid := ComputeChainID(parentChainID, diffID)
		chainIDs[i] = cid
		parentChainID = cid
	}

	topChainID := EmptyChainID
	chainsToPin := []string{EmptyChainID}
	if len(chainIDs) > 0 {
		topChainID = chainIDs[len(chainIDs)-1]
		chainsToPin = chainIDs
	}

	unpinImage := s.pinImage(manifestDigest)
	defer unpinImage()
	pullSucceeded := false
	unpinChains := s.pinChains(chainsToPin)
	defer func() {
		unpinChains(pullSucceeded)
	}()

	imgPlatform := platform
	if cfgFile.OS != "" || cfgFile.Architecture != "" {
		if norm, normErr := NormalizePlatform(Platform{
			OS:           cfgFile.OS,
			Architecture: cfgFile.Architecture,
			Variant:      cfgFile.Variant,
		}, platform); normErr == nil {
			imgPlatform = norm
		}
	}

	var createdAtNS int64
	if !cfgFile.Created.IsZero() {
		createdAtNS = cfgFile.Created.UTC().UnixNano()
	}

	if existingImg, ok, err := s.tryCommitExistingImagePull(ctx, manifestDigest, parsed, platform); err != nil {
		return Image{}, err
	} else if ok {
		pullSucceeded = true
		return existingImg, nil
	}

	if len(chainIDs) == 0 {
		if _, err := s.ensureEmptyChainLayer(ctx); err != nil {
			return Image{}, err
		}
	} else {
		repo := parsed.ref.Context()
		var parentChain *sqlcgen.OciChainLayer
		for i := range chainIDs {
			compHash, err := v1Layers[i].Digest()
			if err != nil {
				return Image{}, mapRemoteError(err)
			}
			compDigest := compHash.String()
			if err := ValidateDigest(compDigest); err != nil {
				return Image{}, fmt.Errorf("%w: invalid layer digest %q", ErrInvalidImage, compDigest)
			}
			layerMT, _ := v1Layers[i].MediaType()
			row, err := s.ensureChainLayer(ctx, repo, chainIDs[i], parentChain, compDigest, layerMT, diffIDs[i])
			if err != nil {
				return Image{}, err
			}
			rowCopy := row
			parentChain = &rowCopy
		}
	}

	var result Image
	nowNS := s.nowNS()
	s.refMu.Lock()
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		_, insertErr := q.InsertImage(ctx, sqlcgen.InsertImageParams{
			Digest:       manifestDigest,
			ConfigDigest: configDigest,
			MediaType:    string(mediaType),
			Os:           imgPlatform.OS,
			Arch:         imgPlatform.Architecture,
			Variant:      imgPlatform.Variant,
			TopChainID:   topChainID,
			DiffIds:      diffIDs,
			ChainIds:     chainIDs,
			ConfigJson:   rawConfig,
			ManifestSize: int64(len(rawManifest)),
			CreatedAtNs:  createdAtNS,
			PulledAtNs:   nowNS,
		})
		if insertErr != nil {
			if !errors.Is(insertErr, pgx.ErrNoRows) {
				return insertErr
			}
			if _, touchErr := q.TouchImagePulledAt(ctx, sqlcgen.TouchImagePulledAtParams{
				Digest:     manifestDigest,
				PulledAtNs: nowNS,
			}); touchErr != nil {
				return touchErr
			}
		} else {
			if err := q.IncChainLayerRef(ctx, topChainID); err != nil {
				return err
			}
		}
		if _, err := q.UpsertTag(ctx, sqlcgen.UpsertTagParams{
			Ref:         parsed.Canonical,
			Os:          platform.OS,
			Arch:        platform.Architecture,
			Variant:     platform.Variant,
			ImageDigest: manifestDigest,
			UpdatedAtNs: nowNS,
		}); err != nil {
			return err
		}
		row, err := q.GetImage(ctx, manifestDigest)
		if err != nil {
			return err
		}
		result, err = imageRowToImage(row)
		return err
	})
	s.refMu.Unlock()
	if err != nil {
		return Image{}, err
	}

	pullSucceeded = true
	return result, nil
}

func (s *pgStore) tryCommitExistingImagePull(
	ctx context.Context,
	manifestDigest string,
	parsed ParsedRef,
	platform Platform,
) (Image, bool, error) {
	nowNS := s.nowNS()
	var result Image
	found := false
	s.refMu.Lock()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.TouchImagePulledAt(ctx, sqlcgen.TouchImagePulledAtParams{
			Digest:     manifestDigest,
			PulledAtNs: nowNS,
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return err
		}
		found = true
		if _, err := q.UpsertTag(ctx, sqlcgen.UpsertTagParams{
			Ref:         parsed.Canonical,
			Os:          platform.OS,
			Arch:        platform.Architecture,
			Variant:     platform.Variant,
			ImageDigest: manifestDigest,
			UpdatedAtNs: nowNS,
		}); err != nil {
			return err
		}
		row, err := q.GetImage(ctx, manifestDigest)
		if err != nil {
			return err
		}
		result, err = imageRowToImage(row)
		return err
	})
	s.refMu.Unlock()
	if err != nil {
		return Image{}, false, err
	}
	return result, found, nil
}

func (s *pgStore) lookupChainLayer(ctx context.Context, chainID string) (sqlcgen.OciChainLayer, bool, error) {
	row, err := s.queries.GetChainLayer(ctx, chainID)
	if err == nil {
		return row, true, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return sqlcgen.OciChainLayer{}, false, nil
	}
	return sqlcgen.OciChainLayer{}, false, err
}

func (s *pgStore) insertInflightLayer(ctx context.Context, layerID layer.LayerID) error {
	return s.queries.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{
		LayerID:     string(layerID),
		CreatedAtNs: s.nowNS(),
	})
}

func (s *pgStore) ensureEmptyChainLayer(ctx context.Context) (sqlcgen.OciChainLayer, error) {
	if row, ok, err := s.lookupChainLayer(ctx, EmptyChainID); err != nil {
		return sqlcgen.OciChainLayer{}, err
	} else if ok {
		return row, nil
	}

	return s.chainGroup.Do(ctx, EmptyChainID, func(workCtx context.Context) (sqlcgen.OciChainLayer, error) {
		chainSucceeded := false
		unpin := s.pinChains([]string{EmptyChainID})
		defer func() {
			unpin(chainSucceeded)
		}()

		if row, ok, err := s.lookupChainLayer(workCtx, EmptyChainID); err != nil {
			return sqlcgen.OciChainLayer{}, err
		} else if ok {
			chainSucceeded = true
			return row, nil
		}

		meta, err := s.layers.Create(workCtx)
		if err != nil {
			return sqlcgen.OciChainLayer{}, err
		}

		committed := false
		defer func() {
			if !committed {
				if delErr := s.layers.Delete(context.Background(), meta.ID); delErr == nil || errors.Is(delErr, layer.ErrNotFound) {
					_ = s.queries.DeleteInflightLayer(context.Background(), string(meta.ID))
				}
			}
		}()

		if err := s.insertInflightLayer(workCtx, meta.ID); err != nil {
			return sqlcgen.OciChainLayer{}, err
		}

		if _, err := s.layers.Seal(workCtx, meta.ID); err != nil {
			return sqlcgen.OciChainLayer{}, err
		}

		row, duplicate, err := s.commitChainLayer(workCtx, EmptyChainID, pgtype.Text{}, EmptyChainID, meta.ID, Usage{})
		if err != nil {
			return sqlcgen.OciChainLayer{}, err
		}
		committed = true
		chainSucceeded = true
		if duplicate {
			_, _ = s.deleteDetachedLayers(context.Background(), []layer.LayerID{meta.ID})
		}
		return row, nil
	})
}

func (s *pgStore) ensureChainLayer(
	ctx context.Context,
	repo name.Repository,
	chainID string,
	parentChain *sqlcgen.OciChainLayer,
	expectedCompressedDigest string,
	mediaType types.MediaType,
	expectedDiffID string,
) (sqlcgen.OciChainLayer, error) {
	if row, ok, err := s.lookupChainLayer(ctx, chainID); err != nil {
		return sqlcgen.OciChainLayer{}, err
	} else if ok {
		return row, nil
	}

	return s.chainGroup.Do(ctx, chainID, func(workCtx context.Context) (sqlcgen.OciChainLayer, error) {
		var pinIDs []string
		if parentChain != nil {
			pinIDs = []string{parentChain.ChainID, chainID}
		} else {
			pinIDs = []string{chainID}
		}
		chainSucceeded := false
		unpin := s.pinChains(pinIDs)
		defer func() {
			unpin(chainSucceeded)
		}()

		if row, ok, err := s.lookupChainLayer(workCtx, chainID); err != nil {
			return sqlcgen.OciChainLayer{}, err
		} else if ok {
			chainSucceeded = true
			return row, nil
		}

		blobLayer, err := remote.Layer(repo.Digest(expectedCompressedDigest), s.remoteBlobOptions(workCtx)...)
		if err != nil {
			return sqlcgen.OciChainLayer{}, mapRemoteError(err)
		}

		var meta layer.LayerMeta
		var baseUsage Usage
		var parentText pgtype.Text
		if parentChain == nil {
			meta, err = s.layers.Create(workCtx)
		} else {
			meta, err = s.layers.Clone(workCtx, layer.LayerID(parentChain.LayerID))
			baseUsage = Usage{
				Bytes: parentChain.UsageBytes,
				Files: parentChain.UsageFiles,
			}
			parentText = pgtype.Text{String: parentChain.ChainID, Valid: true}
		}
		if err != nil {
			return sqlcgen.OciChainLayer{}, err
		}

		committed := false
		defer func() {
			if !committed {
				if delErr := s.layers.Delete(context.Background(), meta.ID); delErr == nil || errors.Is(delErr, layer.ErrNotFound) {
					_ = s.queries.DeleteInflightLayer(context.Background(), string(meta.ID))
				}
			}
		}()

		if err := s.insertInflightLayer(workCtx, meta.ID); err != nil {
			return sqlcgen.OciChainLayer{}, err
		}

		usage, err := s.streamAndUnpackLayer(workCtx, meta.ID, blobLayer, mediaType, expectedCompressedDigest, expectedDiffID, baseUsage)
		if err != nil {
			return sqlcgen.OciChainLayer{}, err
		}

		if _, err := s.layers.Seal(workCtx, meta.ID); err != nil {
			return sqlcgen.OciChainLayer{}, err
		}

		row, duplicate, err := s.commitChainLayer(workCtx, chainID, parentText, expectedDiffID, meta.ID, usage)
		if err != nil {
			return sqlcgen.OciChainLayer{}, err
		}
		committed = true
		chainSucceeded = true
		if duplicate {
			_, _ = s.deleteDetachedLayers(context.Background(), []layer.LayerID{meta.ID})
		}
		return row, nil
	})
}

func (s *pgStore) commitChainLayer(
	ctx context.Context,
	chainID string,
	parentChainID pgtype.Text,
	diffID string,
	layerID layer.LayerID,
	usage Usage,
) (sqlcgen.OciChainLayer, bool, error) {
	var row sqlcgen.OciChainLayer
	duplicate := false
	s.refMu.Lock()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		inserted, err := q.InsertChainLayer(ctx, sqlcgen.InsertChainLayerParams{
			ChainID:       chainID,
			ParentChainID: parentChainID,
			DiffID:        diffID,
			LayerID:       string(layerID),
			UsageBytes:    usage.Bytes,
			UsageFiles:    usage.Files,
			CreatedAtNs:   s.nowNS(),
		})
		if err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			existing, getErr := q.GetChainLayer(ctx, chainID)
			if getErr != nil {
				return getErr
			}
			row = existing
			duplicate = true
			return nil
		}
		row = inserted
		if parentChainID.Valid && parentChainID.String != "" {
			if err := q.IncChainLayerRef(ctx, parentChainID.String); err != nil {
				return err
			}
		}
		return q.DeleteInflightLayer(ctx, string(layerID))
	})
	s.refMu.Unlock()
	return row, duplicate, err
}

func (s *pgStore) streamAndUnpackLayer(
	ctx context.Context,
	layerID layer.LayerID,
	v1Layer v1.Layer,
	mediaType types.MediaType,
	expectedCompressedDigest string,
	expectedDiffID string,
	baseUsage Usage,
) (Usage, error) {
	compressedRC, err := v1Layer.Compressed()
	if err != nil {
		return Usage{}, mapRemoteError(err)
	}
	defer func() {
		_ = compressedRC.Close()
	}()

	compHasher := sha256.New()
	compReader := io.TeeReader(compressedRC, compHasher)
	br := bufio.NewReaderSize(compReader, 32*1024)

	closeDecomp := func() error { return nil }
	decompClosed := false
	closeOnce := func() error {
		if decompClosed {
			return nil
		}
		decompClosed = true
		return closeDecomp()
	}
	defer func() {
		_ = closeOnce()
	}()

	checkCompressedOnErr := func(origErr error) error {
		_ = closeOnce()
		if errors.Is(origErr, context.Canceled) || errors.Is(origErr, context.DeadlineExceeded) {
			return origErr
		}
		if isVerifyError(origErr) {
			return fmt.Errorf("%w: %w", ErrDigestMismatch, origErr)
		}
		_, drainErr := io.Copy(io.Discard, br)
		if isVerifyError(drainErr) {
			return fmt.Errorf("%w: %w", ErrDigestMismatch, drainErr)
		}
		gotComp := digestPrefix + hex.EncodeToString(compHasher.Sum(nil))
		if drainErr == nil && gotComp != expectedCompressedDigest {
			return fmt.Errorf("%w: compressed digest got %s, want %s", ErrDigestMismatch, gotComp, expectedCompressedDigest)
		}
		return origErr
	}

	compKind, err := detectLayerCompression(mediaType, br)
	if err != nil {
		return Usage{}, checkCompressedOnErr(err)
	}

	var decompReader io.Reader
	switch compKind {
	case compressionGzip:
		gr, err := gzip.NewReader(br)
		if err != nil {
			return Usage{}, checkCompressedOnErr(fmt.Errorf("%w: open gzip layer: %w", ErrInvalidImage, err))
		}
		decompReader = gr
		closeDecomp = gr.Close
	case compressionZstd:
		zr, err := zstd.NewReader(br, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return Usage{}, checkCompressedOnErr(fmt.Errorf("%w: open zstd layer: %w", ErrInvalidImage, err))
		}
		decompReader = zr
		closeDecomp = func() error {
			zr.Close()
			return nil
		}
	default:
		decompReader = br
	}

	diffHasher := sha256.New()
	uncompressedReader := io.TeeReader(decompReader, diffHasher)

	usage, unpackErr := unpackTarLayer(ctx, s.layers, layerID, uncompressedReader, baseUsage)
	if unpackErr != nil {
		return Usage{}, checkCompressedOnErr(unpackErr)
	}

	if _, err := io.Copy(io.Discard, uncompressedReader); err != nil {
		return Usage{}, checkCompressedOnErr(fmt.Errorf("%w: drain uncompressed layer: %w", ErrInvalidImage, err))
	}

	if err := closeOnce(); err != nil {
		return Usage{}, checkCompressedOnErr(fmt.Errorf("%w: close decompressor: %w", ErrInvalidImage, err))
	}

	if _, err := io.Copy(io.Discard, br); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return Usage{}, err
		}
		if isVerifyError(err) {
			return Usage{}, fmt.Errorf("%w: %w", ErrDigestMismatch, err)
		}
		return Usage{}, mapRemoteError(err)
	}

	gotComp := digestPrefix + hex.EncodeToString(compHasher.Sum(nil))
	if gotComp != expectedCompressedDigest {
		return Usage{}, fmt.Errorf("%w: compressed digest got %s, want %s", ErrDigestMismatch, gotComp, expectedCompressedDigest)
	}

	gotDiff := digestPrefix + hex.EncodeToString(diffHasher.Sum(nil))
	if gotDiff != expectedDiffID {
		return Usage{}, fmt.Errorf("%w: diff_id got %s, want %s", ErrDigestMismatch, gotDiff, expectedDiffID)
	}

	return usage, nil
}

func detectLayerCompression(mediaType types.MediaType, br *bufio.Reader) (layerCompression, error) {
	switch mediaType {
	case types.OCILayer, types.DockerLayer, types.OCIRestrictedLayer, types.DockerForeignLayer:
		return compressionGzip, nil
	case types.OCILayerZStd:
		return compressionZstd, nil
	case types.OCIUncompressedLayer, types.DockerUncompressedLayer, types.OCIUncompressedRestrictedLayer:
		return compressionRaw, nil
	}

	mt := strings.ToLower(string(mediaType))
	switch {
	case strings.HasSuffix(mt, "+gzip") || strings.HasSuffix(mt, ".gzip"):
		return compressionGzip, nil
	case strings.HasSuffix(mt, "+zstd") || strings.HasSuffix(mt, ".zstd"):
		return compressionZstd, nil
	}

	header, err := br.Peek(4)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
		return compressionRaw, err
	}
	if len(header) >= 2 && header[0] == 0x1f && header[1] == 0x8b {
		return compressionGzip, nil
	}
	if len(header) >= 4 && header[0] == 0x28 && header[1] == 0xb5 && header[2] == 0x2f && header[3] == 0xfd {
		return compressionZstd, nil
	}
	return compressionRaw, nil
}

func resolveDescriptorImage(desc *remote.Descriptor, target Platform) (v1.Image, error) {
	if desc.MediaType.IsSchema1() {
		return nil, fmt.Errorf("%w: unsupported schema 1 media type %q", ErrInvalidImage, desc.MediaType)
	}
	if desc.MediaType.IsIndex() {
		idx, err := desc.ImageIndex()
		if err != nil {
			return nil, err
		}
		return resolveIndexImage(idx, target, 0)
	}
	return desc.Image()
}

func resolveIndexImage(idx v1.ImageIndex, target Platform, depth int) (v1.Image, error) {
	if depth > maxIndexDepth {
		return nil, fmt.Errorf("%w: image index nesting exceeds %d", ErrInvalidImage, maxIndexDepth)
	}
	im, err := idx.IndexManifest()
	if err != nil {
		return nil, fmt.Errorf("%w: parse image index manifest: %w", ErrInvalidImage, err)
	}
	for _, m := range im.Manifests {
		if m.Annotations != nil && m.Annotations["vnd.docker.reference.type"] == "attestation-manifest" {
			continue
		}
		var candidate Platform
		if m.Platform == nil {
			candidate = Platform{OS: "linux", Architecture: "amd64"}
		} else {
			if m.Platform.OS == "unknown" && m.Platform.Architecture == "unknown" {
				continue
			}
			norm, normErr := NormalizePlatform(Platform{
				OS:           m.Platform.OS,
				Architecture: m.Platform.Architecture,
				Variant:      m.Platform.Variant,
			}, Platform{OS: "linux", Architecture: "amd64"})
			if normErr != nil {
				continue
			}
			candidate = norm
		}
		if candidate != target {
			continue
		}
		if m.MediaType.IsIndex() {
			childIdx, err := idx.ImageIndex(m.Digest)
			if err != nil {
				return nil, err
			}
			return resolveIndexImage(childIdx, target, depth+1)
		}
		return idx.Image(m.Digest)
	}
	return nil, fmt.Errorf("%w: no manifest for platform %s", ErrPlatformNotFound, target.String())
}

func mapRemoteError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, ErrPlatformNotFound) ||
		errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrDigestMismatch) ||
		errors.Is(err, ErrInvalidImage) ||
		errors.Is(err, ErrRegistry) {
		return err
	}
	if isVerifyError(err) {
		return fmt.Errorf("%w: %w", ErrDigestMismatch, err)
	}
	if errors.Is(err, remote.ErrSchema1) {
		return fmt.Errorf("%w: %w", ErrInvalidImage, err)
	}

	var tErr *transport.Error
	if errors.As(err, &tErr) {
		if tErr.StatusCode == http.StatusNotFound {
			return fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		for _, d := range tErr.Errors {
			switch d.Code {
			case transport.ManifestUnknownErrorCode,
				transport.NameUnknownErrorCode,
				transport.BlobUnknownErrorCode,
				transport.ManifestBlobUnknownErrorCode:
				return fmt.Errorf("%w: %w", ErrNotFound, err)
			}
		}
		return fmt.Errorf("%w: %w", ErrRegistry, err)
	}

	if strings.Contains(err.Error(), "no child with platform") {
		return fmt.Errorf("%w: %w", ErrPlatformNotFound, err)
	}
	return fmt.Errorf("%w: %w", ErrRegistry, err)
}

func isVerifyError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "error verifying ")
}
