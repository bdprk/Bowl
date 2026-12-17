package volume

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

func (s *pgStore) Log(ctx context.Context, volID VolumeID, ref string, opts LogOptions) ([]Commit, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := validateRefInput(ref); err != nil {
		return nil, err
	}
	if opts.Limit < 0 {
		return nil, fmt.Errorf("%w: log limit must not be negative", ErrInvalidInput)
	}
	if opts.Offset < 0 {
		return nil, fmt.Errorf("%w: log offset must not be negative", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var (
		headRow sqlcgen.VolumeCommit
		allRows []sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		headRow, err = resolveRefTx(ctx, q, volID, ref)
		if err != nil {
			return err
		}
		allRows, err = q.ListVolumeCommits(ctx, string(volID))
		return err
	})
	if err != nil {
		return nil, err
	}

	commits := make(map[CommitID]Commit, len(allRows))
	for _, row := range allRows {
		c := commitRowToCommit(row)
		commits[c.ID] = c
	}

	headID := CommitID(headRow.ID)
	reachable := allAncestors(commits, headID)
	out := make([]Commit, 0, len(reachable))
	for id := range reachable {
		out = append(out, commits[id])
	}
	slices.SortFunc(out, compareCommitsDesc)

	if opts.Offset >= len(out) {
		return []Commit{}, nil
	}
	out = out[opts.Offset:]
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

func compareCommitsDesc(a, b Commit) int {
	if a.CreatedAt.After(b.CreatedAt) {
		return -1
	}
	if b.CreatedAt.After(a.CreatedAt) {
		return 1
	}
	return cmp.Compare(string(b.ID), string(a.ID))
}

func allAncestors(commits map[CommitID]Commit, start CommitID) map[CommitID]struct{} {
	visited := make(map[CommitID]struct{})
	if _, ok := commits[start]; !ok {
		return visited
	}
	queue := []CommitID{start}
	visited[start] = struct{}{}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		c := commits[id]
		for _, pid := range c.ParentIDs {
			if _, ok := visited[pid]; ok {
				continue
			}
			if _, exists := commits[pid]; !exists {
				continue
			}
			visited[pid] = struct{}{}
			queue = append(queue, pid)
		}
	}
	return visited
}

func pathCoveredByScope(p, scope string) bool {
	if scope == "" || scope == "/" {
		return true
	}
	return p == scope || strings.HasPrefix(p, scope+"/")
}

func ancestorsForPath(commits map[CommitID]Commit, start CommitID, p string) map[CommitID]struct{} {
	visited := make(map[CommitID]struct{})
	if _, ok := commits[start]; !ok {
		return visited
	}
	queue := []CommitID{start}
	visited[start] = struct{}{}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		c := commits[id]
		if len(c.ParentIDs) == 0 {
			continue
		}
		if pid := c.ParentIDs[0]; pid != "" {
			if _, seen := visited[pid]; !seen {
				if _, exists := commits[pid]; exists {
					visited[pid] = struct{}{}
					queue = append(queue, pid)
				}
			}
		}
		if len(c.ParentIDs) > 1 && (c.MergedSubpath == "" || pathCoveredByScope(p, c.MergedSubpath)) {
			for _, pid := range c.ParentIDs[1:] {
				if _, seen := visited[pid]; seen {
					continue
				}
				if _, exists := commits[pid]; !exists {
					continue
				}
				visited[pid] = struct{}{}
				queue = append(queue, pid)
			}
		}
	}
	return visited
}

func isAncestorForScope(commits map[CommitID]Commit, ancestorID, descendantID CommitID, scope string) bool {
	anc := ancestorsForPath(commits, descendantID, scope)
	_, ok := anc[ancestorID]
	return ok
}

func findLCAForPath(commits map[CommitID]Commit, aID, bID CommitID, p string) (CommitID, error) {
	ancA := ancestorsForPath(commits, aID, p)
	ancB := ancestorsForPath(commits, bID, p)

	common := make(map[CommitID]struct{})
	for id := range ancA {
		if _, ok := ancB[id]; ok {
			common[id] = struct{}{}
		}
	}
	if len(common) == 0 {
		return "", fmt.Errorf("%w: no common ancestor between %s and %s", ErrNotFound, aID, bID)
	}

	dominated := make(map[CommitID]struct{})
	for y := range common {
		ancY := ancestorsForPath(commits, y, p)
		for x := range ancY {
			if x != y {
				if _, inCommon := common[x]; inCommon {
					dominated[x] = struct{}{}
				}
			}
		}
	}

	maximal := make([]Commit, 0, len(common))
	for id := range common {
		if _, isDom := dominated[id]; !isDom {
			maximal = append(maximal, commits[id])
		}
	}
	slices.SortFunc(maximal, compareCommitsDesc)
	return maximal[0].ID, nil
}

func collectSubpathMergeScopes(commits map[CommitID]Commit, oursID, theirsID CommitID, scope string) []string {
	seenScopes := make(map[string]struct{})
	for _, start := range []CommitID{oursID, theirsID} {
		for id := range allAncestors(commits, start) {
			mp := commits[id].MergedSubpath
			if mp == "" || mp == scope {
				continue
			}
			if pathCoveredByScope(mp, scope) {
				seenScopes[mp] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(seenScopes))
	for sc := range seenScopes {
		out = append(out, sc)
	}
	slices.Sort(out)
	return out
}
