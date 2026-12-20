package volume

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

var _ Store = (*pgStore)(nil)

func (s *pgStore) Diff(ctx context.Context, volID VolumeID, baseRef, targetRef, subpath string) ([]layer.DiffEntry, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := validateRefInput(baseRef); err != nil {
		return nil, err
	}
	if err := validateRefInput(targetRef); err != nil {
		return nil, err
	}
	normSubpath, err := NormalizePath(subpath)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var (
		baseLayerID   layer.LayerID
		targetLayerID layer.LayerID
	)
	err = s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		baseLayerID, err = resolveReadableLayerTx(ctx, q, volID, baseRef)
		if err != nil {
			return err
		}
		targetLayerID, err = resolveReadableLayerTx(ctx, q, volID, targetRef)
		return err
	})
	if err != nil {
		return nil, err
	}

	entries, err := s.layers.Diff(ctx, baseLayerID, targetLayerID, normSubpath)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	return entries, nil
}

func (s *pgStore) Merge(ctx context.Context, volID VolumeID, targetBranch, sourceRef string, opts MergeOptions) (MergeResult, error) {
	strategy, err := normalizeConflictStrategy(opts.Strategy)
	if err != nil {
		return MergeResult{}, err
	}
	opts.Strategy = strategy

	vol, ours, theirs, commits, err := s.loadMergeState(ctx, volID, targetBranch, sourceRef)
	if err != nil {
		return MergeResult{}, err
	}

	if ours.ID == theirs.ID || isAncestorForScope(commits, theirs.ID, ours.ID, "/") {
		return MergeResult{Commit: ours, AlreadyUpToDate: true}, nil
	}

	if isAncestorForScope(commits, ours.ID, theirs.ID, "/") && !opts.NoFastForward {
		newUpper, err := s.layers.Clone(ctx, theirs.LayerID)
		if err != nil {
			return MergeResult{}, mapLayerErr(err)
		}
		err = s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
			if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return ErrNotFound
				}
				return err
			}
			branchRow, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
				VolumeID: string(volID),
				Name:     targetBranch,
			})
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return ErrNotFound
				}
				return err
			}
			if branchRow.UpperDirty {
				return ErrUpperDirty
			}
			if branchRow.CommitID != string(ours.ID) {
				return fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, targetBranch, branchRow.CommitID, ours.ID)
			}
			oldCleanUpperID := layer.LayerID(branchRow.UpperLayerID)
			if _, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
				VolumeID:     string(volID),
				Name:         targetBranch,
				CommitID:     string(theirs.ID),
				UpperLayerID: string(newUpper.ID),
				UpperBytes:   theirs.Usage.Bytes,
				UpperFiles:   theirs.Usage.Files,
				UpperDirty:   false,
				UpdatedAtNs:  s.nowNS(),
			}); err != nil {
				return err
			}
			if oldCleanUpperID != "" {
				return s.scheduleReclaimTx(ctx, tx, []ReclaimTarget{{LayerID: oldCleanUpperID}})
			}
			return nil
		})
		if err != nil {
			s.cleanupLayerNowOrReclaim(newUpper.ID)
			return MergeResult{}, err
		}
		return MergeResult{Commit: theirs, FastForward: true}, nil
	}

	return s.threeWayMerge(ctx, vol, targetBranch, ours, theirs, commits, "/", "", opts)
}

func (s *pgStore) MergeSubpath(ctx context.Context, volID VolumeID, targetBranch, sourceRef, subpath string, opts MergeOptions) (MergeResult, error) {
	if ctx == nil {
		return MergeResult{}, ErrNilContext
	}
	strategy, err := normalizeConflictStrategy(opts.Strategy)
	if err != nil {
		return MergeResult{}, err
	}
	opts.Strategy = strategy

	normSubpath, err := NormalizePath(subpath)
	if err != nil {
		return MergeResult{}, err
	}
	if subpath == "" || normSubpath == "/" {
		return MergeResult{}, fmt.Errorf("%w: MergeSubpath requires a non-root subpath", ErrInvalidInput)
	}

	vol, ours, theirs, commits, err := s.loadMergeState(ctx, volID, targetBranch, sourceRef)
	if err != nil {
		return MergeResult{}, err
	}

	if ours.ID == theirs.ID || isAncestorForScope(commits, theirs.ID, ours.ID, normSubpath) {
		return MergeResult{Commit: ours, AlreadyUpToDate: true}, nil
	}

	return s.threeWayMerge(ctx, vol, targetBranch, ours, theirs, commits, normSubpath, normSubpath, opts)
}

func normalizeConflictStrategy(s ConflictStrategy) (ConflictStrategy, error) {
	if s == "" {
		return ConflictFail, nil
	}
	switch s {
	case ConflictFail, ConflictOurs, ConflictTheirs:
		return s, nil
	default:
		return "", fmt.Errorf("%w: unknown conflict strategy %q", ErrInvalidInput, s)
	}
}

func (s *pgStore) loadMergeState(
	ctx context.Context,
	volID VolumeID,
	targetBranch string,
	sourceRef string,
) (Volume, Commit, Commit, map[CommitID]Commit, error) {
	if ctx == nil {
		return Volume{}, Commit{}, Commit{}, nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Volume{}, Commit{}, Commit{}, nil, err
	}
	if err := ValidateRefName(targetBranch); err != nil {
		return Volume{}, Commit{}, Commit{}, nil, err
	}
	if err := validateRefInput(sourceRef); err != nil {
		return Volume{}, Commit{}, Commit{}, nil, err
	}
	if err := ctx.Err(); err != nil {
		return Volume{}, Commit{}, Commit{}, nil, err
	}

	var (
		volRow    sqlcgen.VolumeVolume
		oursRow   sqlcgen.VolumeCommit
		theirsRow sqlcgen.VolumeCommit
		allRows   []sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		volRow, err = q.GetVolume(ctx, string(volID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		branchRow, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(volID),
			Name:     targetBranch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if branchRow.UpperDirty {
			return ErrUpperDirty
		}
		oursRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       branchRow.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		theirsRow, err = resolveRefTx(ctx, q, volID, sourceRef)
		if err != nil {
			return err
		}
		allRows, err = q.ListVolumeCommits(ctx, string(volID))
		return err
	})
	if err != nil {
		return Volume{}, Commit{}, Commit{}, nil, err
	}

	commits := make(map[CommitID]Commit, len(allRows))
	for _, row := range allRows {
		c := commitRowToCommit(row)
		commits[c.ID] = c
	}
	return volumeRowToVolume(volRow), commitRowToCommit(oursRow), commitRowToCommit(theirsRow), commits, nil
}

type scopeDiffPair struct {
	scope  string
	baseID CommitID
	ours   map[string]layer.DiffEntry
	theirs map[string]layer.DiffEntry
}

type pathChange struct {
	hasOurs   bool
	ours      layer.DiffEntry
	hasTheirs bool
	theirs    layer.DiffEntry
}

func (s *pgStore) threeWayMerge(
	ctx context.Context,
	vol Volume,
	targetBranch string,
	ours Commit,
	theirs Commit,
	commits map[CommitID]Commit,
	scope string,
	mergedSubpath string,
	opts MergeOptions,
) (MergeResult, error) {
	extraScopes := collectSubpathMergeScopes(commits, ours.ID, theirs.ID, scope)
	scopes := make([]string, 0, 1+len(extraScopes))
	scopes = append(scopes, scope)
	scopes = append(scopes, extraScopes...)

	type diffCacheKey struct {
		baseID CommitID
		scope  string
	}
	cache := make(map[diffCacheKey]*scopeDiffPair, len(scopes))
	byBase := make(map[CommitID][]*scopeDiffPair)
	candidatePaths := make(map[string]struct{})

	loadScopeDiff := func(baseID CommitID, sc string) (*scopeDiffPair, error) {
		key := diffCacheKey{baseID: baseID, scope: sc}
		if pair, ok := cache[key]; ok {
			return pair, nil
		}
		baseCommit, ok := commits[baseID]
		if !ok {
			return nil, fmt.Errorf("%w: base commit %s missing", ErrNotFound, baseID)
		}
		oursEntries, err := s.layers.Diff(ctx, baseCommit.LayerID, ours.LayerID, sc)
		if err != nil {
			return nil, mapLayerErr(err)
		}
		theirsEntries, err := s.layers.Diff(ctx, baseCommit.LayerID, theirs.LayerID, sc)
		if err != nil {
			return nil, mapLayerErr(err)
		}
		pair := &scopeDiffPair{
			scope:  sc,
			baseID: baseID,
			ours:   indexDiffEntries(oursEntries),
			theirs: indexDiffEntries(theirsEntries),
		}
		cache[key] = pair
		byBase[baseID] = append(byBase[baseID], pair)
		return pair, nil
	}

	for _, sc := range scopes {
		baseID, err := findLCAForPath(commits, ours.ID, theirs.ID, sc)
		if err != nil {
			return MergeResult{}, err
		}
		pair, err := loadScopeDiff(baseID, sc)
		if err != nil {
			return MergeResult{}, err
		}
		for p := range pair.ours {
			if pathCoveredByScope(p, scope) {
				candidatePaths[p] = struct{}{}
			}
		}
		for p := range pair.theirs {
			if pathCoveredByScope(p, scope) {
				candidatePaths[p] = struct{}{}
			}
		}
	}

	changes := make(map[string]pathChange, len(candidatePaths))
	sortedCandidates := make([]string, 0, len(candidatePaths))
	for p := range candidatePaths {
		sortedCandidates = append(sortedCandidates, p)
	}
	slices.Sort(sortedCandidates)

	for _, p := range sortedCandidates {
		baseID, err := findLCAForPath(commits, ours.ID, theirs.ID, p)
		if err != nil {
			return MergeResult{}, err
		}
		var pair *scopeDiffPair
		for _, candidate := range byBase[baseID] {
			if pathCoveredByScope(p, candidate.scope) {
				pair = candidate
				break
			}
		}
		if pair == nil {
			pair, err = loadScopeDiff(baseID, p)
			if err != nil {
				return MergeResult{}, err
			}
		}
		oursEntry, hasOurs := pair.ours[p]
		theirsEntry, hasTheirs := pair.theirs[p]
		if !hasOurs && !hasTheirs {
			continue
		}
		changes[p] = pathChange{
			hasOurs:   hasOurs,
			ours:      oursEntry,
			hasTheirs: hasTheirs,
			theirs:    theirsEntry,
		}
	}

	conflictMap := make(map[string]ConflictReason)
	typeMismatchAncestors := make(map[string]struct{})
	theirsNeedsAncestorUpsert := make(map[string]struct{})

	changedPaths := make([]string, 0, len(changes))
	for p := range changes {
		changedPaths = append(changedPaths, p)
	}
	slices.Sort(changedPaths)

	for _, p := range changedPaths {
		ch := changes[p]
		if ch.hasOurs && ch.hasTheirs {
			reason, isConflict, err := s.classifyDualChange(ctx, ours.LayerID, theirs.LayerID, p, ch.ours, ch.theirs)
			if err != nil {
				return MergeResult{}, err
			}
			if isConflict {
				conflictMap[p] = reason
				if reason == ConflictTypeMismatch {
					typeMismatchAncestors[p] = struct{}{}
				}
			}
		}
	}

	oursNonDirCache := make(map[string]bool)
	theirsNonDirCache := make(map[string]bool)
	isNonDirInLayer := func(layerID layer.LayerID, cache map[string]bool, p string) (bool, error) {
		if v, ok := cache[p]; ok {
			return v, nil
		}
		attr, err := s.layers.ResolvePath(ctx, layerID, p, false)
		if err != nil {
			if errors.Is(err, layer.ErrNotFound) || errors.Is(err, layer.ErrNotDir) {
				cache[p] = false
				return false, nil
			}
			return false, mapLayerErr(err)
		}
		v := attr.Kind != layer.KindDir
		cache[p] = v
		return v, nil
	}

	for _, q := range changedPaths {
		ch := changes[q]
		if ch.hasTheirs && ch.theirs.Kind != layer.DiffDeleted {
			for _, anc := range strictAncestors(q) {
				nonDir, err := isNonDirInLayer(ours.LayerID, oursNonDirCache, anc)
				if err != nil {
					return MergeResult{}, err
				}
				if nonDir {
					conflictMap[anc] = ConflictTypeMismatch
					typeMismatchAncestors[anc] = struct{}{}
					theirsNeedsAncestorUpsert[anc] = struct{}{}
				}
			}
		}
		if ch.hasOurs && ch.ours.Kind != layer.DiffDeleted {
			for _, anc := range strictAncestors(q) {
				if !pathCoveredByScope(anc, scope) {
					continue
				}
				nonDir, err := isNonDirInLayer(theirs.LayerID, theirsNonDirCache, anc)
				if err != nil {
					return MergeResult{}, err
				}
				if nonDir {
					conflictMap[anc] = ConflictTypeMismatch
					typeMismatchAncestors[anc] = struct{}{}
					theirsNeedsAncestorUpsert[anc] = struct{}{}
				}
			}
		}
	}

	if len(conflictMap) > 0 && opts.Strategy == ConflictFail {
		conflicts := make([]Conflict, 0, len(conflictMap))
		for p, reason := range conflictMap {
			conflicts = append(conflicts, Conflict{Path: p, Reason: reason})
		}
		slices.SortFunc(conflicts, func(a, b Conflict) int {
			return cmp.Compare(a.Path, b.Path)
		})
		return MergeResult{}, &ConflictError{Conflicts: conflicts}
	}

	upsertSet := make(map[string]struct{})
	deleteSet := make(map[string]struct{})

	underMismatchAncestor := func(p string) bool {
		for _, anc := range strictAncestors(p) {
			if _, ok := typeMismatchAncestors[anc]; ok {
				return true
			}
		}
		return false
	}

	for _, p := range changedPaths {
		ch := changes[p]
		_, isConflicted := conflictMap[p]
		underMismatch := underMismatchAncestor(p)

		if isConflicted || underMismatch {
			if opts.Strategy == ConflictOurs {
				continue
			}

			if ch.hasTheirs {
				if ch.theirs.Kind == layer.DiffDeleted {
					deleteSet[p] = struct{}{}
				} else {
					upsertSet[p] = struct{}{}
				}
			}
			continue
		}

		if ch.hasTheirs && !ch.hasOurs {
			if ch.theirs.Kind == layer.DiffDeleted {
				deleteSet[p] = struct{}{}
			} else {
				upsertSet[p] = struct{}{}
			}
		}
	}

	if opts.Strategy == ConflictTheirs {
		for anc := range theirsNeedsAncestorUpsert {
			if _, err := s.layers.ResolvePath(ctx, theirs.LayerID, anc, false); err == nil {
				upsertSet[anc] = struct{}{}
				delete(deleteSet, anc)
			}
		}
	}

	if mergedSubpath != "" && len(conflictMap) == 0 && len(upsertSet) == 0 && len(deleteSet) == 0 {
		return MergeResult{Commit: ours, AlreadyUpToDate: true}, nil
	}

	upper, err := s.openTempUpperFromCommit(ctx, vol, ours)
	if err != nil {
		return MergeResult{}, err
	}
	defer func() {
		_ = upper.Close(context.Background())
	}()

	deletes := make([]string, 0, len(deleteSet))
	for p := range deleteSet {
		deletes = append(deletes, p)
	}
	slices.SortFunc(deletes, func(a, b string) int {
		if da, db := pathDepth(a), pathDepth(b); da != db {
			return cmp.Compare(db, da)
		}
		return cmp.Compare(b, a)
	})
	for _, p := range deletes {
		if err := deletePathInUpper(ctx, upper, p); err != nil {
			return MergeResult{}, err
		}
	}

	upserts := make([]string, 0, len(upsertSet))
	for p := range upsertSet {
		upserts = append(upserts, p)
	}
	slices.SortFunc(upserts, func(a, b string) int {
		if da, db := pathDepth(a), pathDepth(b); da != db {
			return cmp.Compare(da, db)
		}
		return cmp.Compare(a, b)
	})
	for _, p := range upserts {
		if err := s.copyEntryFromLayerToUpper(ctx, theirs.LayerID, upper, p); err != nil {
			return MergeResult{}, err
		}
	}

	commit, err := s.commitMergedLayer(ctx, vol.ID, targetBranch, upper, ours.ID, theirs.ID, mergedSubpath, opts.Message, opts.Author)
	if err != nil {
		return MergeResult{}, err
	}
	return MergeResult{Commit: commit}, nil
}

func (s *pgStore) classifyDualChange(
	ctx context.Context,
	oursLayer layer.LayerID,
	theirsLayer layer.LayerID,
	p string,
	oursEntry layer.DiffEntry,
	theirsEntry layer.DiffEntry,
) (ConflictReason, bool, error) {
	if oursEntry.Kind == layer.DiffDeleted && theirsEntry.Kind == layer.DiffDeleted {
		return "", false, nil
	}
	if oursEntry.Kind == layer.DiffDeleted || theirsEntry.Kind == layer.DiffDeleted {
		return ConflictModifyDelete, true, nil
	}
	if oursEntry.NewKind != theirsEntry.NewKind {
		return ConflictTypeMismatch, true, nil
	}

	same, err := s.entriesIdenticalAtPath(ctx, oursLayer, theirsLayer, p, oursEntry.NewKind)
	if err != nil {
		return "", false, err
	}
	if same {
		return "", false, nil
	}
	if oursEntry.Kind == layer.DiffAdded && theirsEntry.Kind == layer.DiffAdded {
		return ConflictBothAdded, true, nil
	}
	return ConflictBothModified, true, nil
}

func (s *pgStore) entriesIdenticalAtPath(
	ctx context.Context,
	oursLayer layer.LayerID,
	theirsLayer layer.LayerID,
	p string,
	kind layer.Kind,
) (bool, error) {
	if kind == layer.KindDir {
		a, err := s.layers.ResolvePath(ctx, oursLayer, p, false)
		if err != nil {
			return false, mapLayerErr(err)
		}
		b, err := s.layers.ResolvePath(ctx, theirsLayer, p, false)
		if err != nil {
			return false, mapLayerErr(err)
		}
		if a.Mode != b.Mode || a.UID != b.UID || a.GID != b.GID {
			return false, nil
		}
		return s.xattrsEqual(ctx, oursLayer, a.Ino, theirsLayer, b.Ino)
	}

	entries, err := s.layers.Diff(ctx, oursLayer, theirsLayer, p)
	if err != nil {
		return false, mapLayerErr(err)
	}
	for _, e := range entries {
		if e.Path == p {
			return false, nil
		}
	}
	return true, nil
}

func (s *pgStore) xattrsEqual(ctx context.Context, layerA layer.LayerID, inoA layer.Ino, layerB layer.LayerID, inoB layer.Ino) (bool, error) {
	namesA, err := s.layers.ListXattr(ctx, layerA, inoA)
	if err != nil {
		return false, mapLayerErr(err)
	}
	namesB, err := s.layers.ListXattr(ctx, layerB, inoB)
	if err != nil {
		return false, mapLayerErr(err)
	}
	if len(namesA) != len(namesB) {
		return false, nil
	}
	slices.Sort(namesA)
	slices.Sort(namesB)
	if !slices.Equal(namesA, namesB) {
		return false, nil
	}
	for _, name := range namesA {
		valA, err := s.layers.GetXattr(ctx, layerA, inoA, name)
		if err != nil {
			return false, mapLayerErr(err)
		}
		valB, err := s.layers.GetXattr(ctx, layerB, inoB, name)
		if err != nil {
			return false, mapLayerErr(err)
		}
		if !bytes.Equal(valA, valB) {
			return false, nil
		}
	}
	return true, nil
}

func deletePathInUpper(ctx context.Context, upper *Upper, cleanPath string) error {
	if cleanPath == "/" {
		return nil
	}
	parts := strings.Split(cleanPath[1:], "/")
	parentIno := layer.RootIno
	for _, dirName := range parts[:len(parts)-1] {
		attr, err := upper.Lookup(ctx, parentIno, dirName)
		if err != nil {
			if errors.Is(err, layer.ErrNotFound) || errors.Is(err, layer.ErrNotDir) {
				return nil
			}
			return mapLayerErr(err)
		}
		if attr.Kind != layer.KindDir {
			return nil
		}
		parentIno = attr.Ino
	}
	name := parts[len(parts)-1]
	attr, err := upper.Lookup(ctx, parentIno, name)
	if err != nil {
		if errors.Is(err, layer.ErrNotFound) {
			return nil
		}
		return mapLayerErr(err)
	}
	if attr.Kind == layer.KindDir {
		if err := upper.Rmdir(ctx, parentIno, name); err != nil {
			if errors.Is(err, layer.ErrNotEmpty) || errors.Is(err, layer.ErrNotFound) {
				return nil
			}
			return mapLayerErr(err)
		}
		return nil
	}
	if err := upper.Unlink(ctx, parentIno, name); err != nil && !errors.Is(err, layer.ErrNotFound) {
		return mapLayerErr(err)
	}
	return nil
}

func (s *pgStore) copyEntryFromLayerToUpper(ctx context.Context, srcLayer layer.LayerID, upper *Upper, cleanPath string) error {
	if cleanPath == "/" {
		return nil
	}
	srcAttr, err := s.layers.ResolvePath(ctx, srcLayer, cleanPath, false)
	if err != nil {
		return mapLayerErr(err)
	}
	srcXattrs, err := s.readAllXattrs(ctx, srcLayer, srcAttr.Ino)
	if err != nil {
		return err
	}

	parentIno, name, err := ensureParentDirs(ctx, upper, cleanPath)
	if err != nil {
		return err
	}

	dstAttr, err := upper.Lookup(ctx, parentIno, name)
	dstExists := true
	if errors.Is(err, layer.ErrNotFound) {
		dstExists = false
	} else if err != nil {
		return mapLayerErr(err)
	}

	if dstExists && dstAttr.Kind != srcAttr.Kind {
		if err := removeEntryRecursive(ctx, upper, parentIno, name, dstAttr); err != nil {
			return err
		}
		dstExists = false
	}

	createMeta := createMetaFromAttr(srcAttr)
	setAttr := setAttrFromAttr(srcAttr)

	switch srcAttr.Kind {
	case layer.KindDir:
		if !dstExists {
			dstAttr, err = upper.Mkdir(ctx, parentIno, name, createMeta)
			if err != nil {
				return mapLayerErr(err)
			}
		} else {
			dstAttr, err = upper.SetAttr(ctx, dstAttr.Ino, setAttr)
			if err != nil {
				return mapLayerErr(err)
			}
		}

	case layer.KindRegular:
		if !dstExists {
			dstAttr, err = upper.CreateFile(ctx, parentIno, name, createMeta)
			if err != nil {
				return mapLayerErr(err)
			}
		}
		reader := &layerFileReader{
			ctx:     ctx,
			layers:  s.layers,
			layerID: srcLayer,
			ino:     srcAttr.Ino,
			size:    srcAttr.Size,
		}
		if _, err := upper.WriteFile(ctx, dstAttr.Ino, reader); err != nil {
			return mapLayerErr(err)
		}
		if dstAttr, err = upper.SetAttr(ctx, dstAttr.Ino, setAttr); err != nil {
			return mapLayerErr(err)
		}

	case layer.KindSymlink:
		target, err := s.layers.ReadLink(ctx, srcLayer, srcAttr.Ino)
		if err != nil {
			return mapLayerErr(err)
		}
		if dstExists {
			if err := upper.Unlink(ctx, parentIno, name); err != nil {
				return mapLayerErr(err)
			}
		}
		dstAttr, err = upper.Symlink(ctx, parentIno, name, target, createMeta)
		if err != nil {
			return mapLayerErr(err)
		}

	default:
		if dstExists {
			if err := upper.Unlink(ctx, parentIno, name); err != nil {
				return mapLayerErr(err)
			}
		}
		dstAttr, err = upper.Mknod(ctx, parentIno, name, srcAttr.Kind, createMeta)
		if err != nil {
			return mapLayerErr(err)
		}
	}

	return syncUpperXattrs(ctx, upper, dstAttr.Ino, srcXattrs)
}

func (s *pgStore) readAllXattrs(ctx context.Context, layerID layer.LayerID, ino layer.Ino) (map[string][]byte, error) {
	names, err := s.layers.ListXattr(ctx, layerID, ino)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	if len(names) == 0 {
		return nil, nil
	}
	out := make(map[string][]byte, len(names))
	for _, name := range names {
		val, err := s.layers.GetXattr(ctx, layerID, ino, name)
		if err != nil {
			return nil, mapLayerErr(err)
		}
		out[name] = val
	}
	return out, nil
}

func syncUpperXattrs(ctx context.Context, upper *Upper, ino layer.Ino, want map[string][]byte) error {
	existing, err := upper.ListXattr(ctx, ino)
	if err != nil {
		return mapLayerErr(err)
	}
	for _, name := range existing {
		if _, ok := want[name]; !ok {
			if err := upper.RemoveXattr(ctx, ino, name); err != nil {
				return mapLayerErr(err)
			}
		}
	}
	for name, val := range want {
		if err := upper.SetXattr(ctx, ino, name, val); err != nil {
			return mapLayerErr(err)
		}
	}
	return nil
}

func createMetaFromAttr(a layer.Attr) layer.CreateMeta {
	atime, mtime, ctime := a.Atime, a.Mtime, a.Ctime
	return layer.CreateMeta{
		Mode:  a.Mode,
		UID:   a.UID,
		GID:   a.GID,
		Rdev:  a.Rdev,
		Atime: &atime,
		Mtime: &mtime,
		Ctime: &ctime,
	}
}

func setAttrFromAttr(a layer.Attr) layer.SetAttrInput {
	mode, uid, gid, rdev := a.Mode, a.UID, a.GID, a.Rdev
	atime, mtime := a.Atime, a.Mtime
	return layer.SetAttrInput{
		Mode:  &mode,
		UID:   &uid,
		GID:   &gid,
		Rdev:  &rdev,
		Atime: &atime,
		Mtime: &mtime,
	}
}

type layerFileReader struct {
	ctx     context.Context
	layers  layer.Store
	layerID layer.LayerID
	ino     layer.Ino
	size    int64
	off     int64
}

func (r *layerFileReader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	rem := r.size - r.off
	if int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := r.layers.ReadAt(r.ctx, r.layerID, r.ino, p, r.off)
	r.off += int64(n)
	if err != nil {
		return n, err
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

func indexDiffEntries(entries []layer.DiffEntry) map[string]layer.DiffEntry {
	out := make(map[string]layer.DiffEntry, len(entries))
	for _, e := range entries {
		out[e.Path] = e
	}
	return out
}

func strictAncestors(p string) []string {
	if p == "" || p == "/" {
		return nil
	}
	parts := strings.Split(p[1:], "/")
	if len(parts) <= 1 {
		return nil
	}
	out := make([]string, 0, len(parts)-1)
	cur := ""
	for _, part := range parts[:len(parts)-1] {
		cur += "/" + part
		out = append(out, cur)
	}
	return out
}

func pathDepth(p string) int {
	if p == "" || p == "/" {
		return 0
	}
	return strings.Count(p, "/")
}
