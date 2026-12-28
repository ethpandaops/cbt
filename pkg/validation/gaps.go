package validation

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/ethpandaops/cbt/pkg/models/transformation"
)

// checkIncrementalDependencyGaps checks for gaps in incremental transformation dependencies.
// Returns the furthest gap end position and whether any gaps were found.
// For OR groups, a gap only blocks where ALL members have one.
func (v *dependencyValidator) checkIncrementalDependencyGaps(
	ctx context.Context,
	modelID string,
	position, interval uint64,
) (nextValidPos uint64, hasGaps bool, err error) {
	node, err := v.dag.GetNode(modelID)
	if err != nil {
		return 0, false, err
	}

	model, ok := node.Model.(models.Transformation)
	if !ok {
		return 0, false, nil
	}

	handler := model.GetHandler()
	if handler == nil {
		return 0, false, nil
	}

	endPos := position + interval

	// Get structured dependencies (with OR group support)
	depProvider, ok := handler.(transformation.DependencyHandler)
	if !ok {
		return 0, false, nil
	}

	return v.checkDependencyGaps(ctx, depProvider.GetDependencies(), position, endPos)
}

// checkDependencyGaps checks structured dependencies for gaps
func (v *dependencyValidator) checkDependencyGaps(
	ctx context.Context,
	deps []transformation.Dependency,
	position, endPos uint64,
) (nextValidPos uint64, hasGaps bool, err error) {
	var maxGapEnd uint64
	for _, dep := range deps {
		var nextValid uint64
		var depHasGaps bool
		if dep.IsGroup {
			nextValid, depHasGaps, err = v.checkORGroupGaps(ctx, dep.GroupDeps, position, endPos)
		} else {
			nextValid, depHasGaps, err = v.checkSingleDependencyGaps(ctx, dep.SingleDep, position, endPos)
		}
		if err != nil {
			return 0, false, err
		}
		if depHasGaps && nextValid > maxGapEnd {
			maxGapEnd = nextValid
			hasGaps = true
		}
	}
	return maxGapEnd, hasGaps, nil
}

// checkORGroupGaps checks if part of the range is covered by no member of an OR group.
func (v *dependencyValidator) checkORGroupGaps(
	ctx context.Context,
	groupDeps []string,
	position, endPos uint64,
) (nextValidPos uint64, hasGaps bool, err error) {
	gaps, err := v.orGroupGaps(ctx, groupDeps)
	if err != nil {
		return 0, false, err
	}

	nextValidPos, hasGaps = v.processGapsForRange(gaps, position, endPos)

	return nextValidPos, hasGaps, nil
}

// orGroupGaps returns the parts that every member of an OR group lacks, up to the last
// position that any member reaches.
func (v *dependencyValidator) orGroupGaps(ctx context.Context, groupDeps []string) ([]admin.GapInfo, error) {
	gaps := []admin.GapInfo{{StartPos: 0, EndPos: math.MaxUint64}}

	for _, depID := range groupDeps {
		uncovered, err := v.uncoveredByORMember(ctx, depID)
		if err != nil {
			return nil, err
		}

		gaps = intersectGaps(gaps, uncovered)
	}

	return slices.DeleteFunc(gaps, func(gap admin.GapInfo) bool { return gap.EndPos == math.MaxUint64 }), nil
}

// uncoveredByORMember returns the parts that a member of an OR group has no data for,
// including everything before its first position and after its last one. A scheduled
// transformation is always available. An external model without known bounds counts as
// available too, since skipping positions it may cover would lose them.
func (v *dependencyValidator) uncoveredByORMember(ctx context.Context, depID string) ([]admin.GapInfo, error) {
	depNode, err := v.dag.GetNode(depID)
	if err != nil {
		return nil, fmt.Errorf("gap check: %w: %s", ErrDependencyNotFound, depID)
	}

	isTransformation := depNode.NodeType == models.NodeTypeTransformation
	if isTransformation && !v.isIncrementalTransformation(depID) {
		return nil, nil
	}

	first, end, _, err := v.getBoundsForDependency(ctx, depID)
	if err != nil {
		if isTransformation {
			return nil, fmt.Errorf("gap check: %w", err)
		}

		return nil, nil
	}

	uncovered := []admin.GapInfo{{StartPos: 0, EndPos: first}, {StartPos: end, EndPos: math.MaxUint64}}

	if isTransformation {
		gaps, err := v.admin.FindGaps(ctx, depID, first, end, maxGapQueryLimit)
		if err != nil {
			return nil, fmt.Errorf("gap check: failed to find gaps for %s: %w", depID, err)
		}

		uncovered = append(uncovered, gaps...)
	}

	return uncovered, nil
}

// intersectGaps returns the parts that are in a gap of both a and b, oldest first.
// The gaps within a and within b must not overlap each other.
func intersectGaps(a, b []admin.GapInfo) []admin.GapInfo {
	byStart := func(x, y admin.GapInfo) int { return cmp.Compare(x.StartPos, y.StartPos) }
	a, b = slices.SortedFunc(slices.Values(a), byStart), slices.SortedFunc(slices.Values(b), byStart)

	var both []admin.GapInfo

	for len(a) > 0 && len(b) > 0 {
		start, end := max(a[0].StartPos, b[0].StartPos), min(a[0].EndPos, b[0].EndPos)
		if start < end {
			both = append(both, admin.GapInfo{StartPos: start, EndPos: end})
		}

		if a[0].EndPos < b[0].EndPos {
			a = a[1:]
		} else {
			b = b[1:]
		}
	}

	return both
}

// checkSingleDependencyGaps checks a single dependency for gaps
func (v *dependencyValidator) checkSingleDependencyGaps(
	ctx context.Context,
	depID string,
	position, endPos uint64,
) (nextValidPos uint64, hasGaps bool, err error) {
	if !v.isIncrementalTransformation(depID) {
		return 0, false, nil
	}

	firstPos, err := v.admin.GetFirstPosition(ctx, depID)
	if err != nil {
		return 0, false, fmt.Errorf("gap check: failed to get first position for %s: %w", depID, err)
	}

	lastEndPos, err := v.admin.GetNextUnprocessedPosition(ctx, depID)
	if err != nil {
		return 0, false, fmt.Errorf("gap check: failed to get last position for %s: %w", depID, err)
	}

	gaps, err := v.admin.FindGaps(ctx, depID, firstPos, lastEndPos, maxGapQueryLimit)
	if err != nil {
		return 0, false, fmt.Errorf("gap check: failed to find gaps for %s: %w", depID, err)
	}

	nextValidPos, hasGaps = v.processGapsForRange(gaps, position, endPos)

	return nextValidPos, hasGaps, nil
}

// isIncrementalTransformation checks if a dependency is an incremental transformation.
//
// Incremental vs Scheduled Transformations:
//   - Incremental: Process sequential positions (0, 1, 2, ...), can have gaps
//     Example: Processing blockchain blocks sequentially
//   - Scheduled: Run on time schedules (hourly, daily), don't have position gaps
func (v *dependencyValidator) isIncrementalTransformation(depID string) bool {
	depNode, err := v.dag.GetNode(depID)
	if err != nil {
		return false
	}

	if depNode.NodeType != models.NodeTypeTransformation {
		return false
	}

	depModel, ok := depNode.Model.(models.Transformation)
	if !ok {
		return false
	}

	depHandler := depModel.GetHandler()
	if depHandler == nil {
		return false
	}

	return depHandler.ShouldTrackPosition()
}

// processGapsForRange finds the furthest gap end that affects our processing range.
//
// Gap Processing Logic:
// - A gap affects our range if it overlaps with [position, endPos]
// - We need the furthest (maximum) gap end to know where to skip to
// - Overlapping gaps are handled by taking the maximum end position
//
// Example:
//
//	Processing range [100-150]
//	Gap1: [105-115] -> affects range, end=115
//	Gap2: [110-125] -> affects range, end=125
//	Gap3: [160-170] -> doesn't affect range (outside)
//	Result: Returns 125 (maximum of affecting gaps)
func (v *dependencyValidator) processGapsForRange(
	gaps []admin.GapInfo,
	position, endPos uint64,
) (uint64, bool) {
	var (
		maxGapEnd = uint64(0)
		hasGaps   = false
	)

	for _, gap := range gaps {
		// Check if this gap overlaps with our processing range
		// A gap overlaps if:
		// - It starts before our range ends (gap.StartPos < endPos) AND
		// - It ends after our range starts (gap.EndPos > position)
		if gap.StartPos < endPos && gap.EndPos > position {
			hasGaps = true
			// Track the furthest gap end - this is where we can safely resume
			if gap.EndPos > maxGapEnd {
				maxGapEnd = gap.EndPos
			}
		}
	}

	return maxGapEnd, hasGaps
}
