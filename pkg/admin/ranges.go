package admin

import (
	"cmp"
	"context"
	"slices"

	"github.com/ethpandaops/cbt/pkg/models/modelid"
)

type processedRangesKey struct{}

// WithProcessedRanges reads the processed ranges of modelIDs in one query and returns
// a context from which the position and gap lookups for those models are answered.
//
// Every lookup made with the returned context sees the same moment, so use it for a
// single decision and discard it: it never sees ranges completed after the read.
// Lookups for any other model still query the admin table. IDs that cannot name a row of
// it, such as an external table with a dot in its name, are left out.
func WithProcessedRanges(ctx context.Context, tracker PositionTracker, modelIDs []string) (context.Context, error) {
	tracked := make([]string, 0, len(modelIDs))
	for _, modelID := range modelIDs {
		if _, _, err := modelid.Parse(modelID); err == nil {
			tracked = append(tracked, modelID)
		}
	}

	ranges, err := tracker.GetAllProcessedRanges(ctx, tracked)
	if err != nil {
		return nil, err
	}

	// Models without any rows are missing from ranges. Store them as empty so they are
	// not mistaken for models that were never read.
	snapshot := make(map[string][]ProcessedRange, len(tracked))
	for _, modelID := range tracked {
		snapshot[modelID] = ranges[modelID]
	}

	return context.WithValue(ctx, processedRangesKey{}, snapshot), nil
}

// processedRanges returns the ranges carried by ctx for modelID, or queries them.
func (a *service) processedRanges(ctx context.Context, modelID string) ([]ProcessedRange, error) {
	if snapshot, ok := ctx.Value(processedRangesKey{}).(map[string][]ProcessedRange); ok {
		if ranges, ok := snapshot[modelID]; ok {
			return ranges, nil
		}
	}

	return a.GetProcessedRanges(ctx, modelID)
}

func firstPosition(ranges []ProcessedRange) uint64 {
	if len(ranges) == 0 {
		return 0
	}

	first := ranges[0].Position
	for _, r := range ranges[1:] {
		first = min(first, r.Position)
	}

	return first
}

func lastProcessedPosition(ranges []ProcessedRange) uint64 {
	var last uint64
	for _, r := range ranges {
		last = max(last, r.Position)
	}

	return last
}

func nextUnprocessedPosition(ranges []ProcessedRange) uint64 {
	var next uint64
	for _, r := range ranges {
		next = max(next, r.Position+r.Interval)
	}

	return next
}

// findGaps returns the parts of [minPos, maxPos) that no range covers, newest first.
// A range that starts before minPos still covers the part of the window it reaches.
// The gap before the first range runs up to that range, even when it starts at or
// after maxPos. A model without ranges has no gaps.
func findGaps(ranges []ProcessedRange, minPos, maxPos uint64) []GapInfo {
	ascending := slices.SortedFunc(slices.Values(ranges), func(a, b ProcessedRange) int {
		return cmp.Compare(a.Position, b.Position)
	})

	gaps := make([]GapInfo, 0)
	coveredTo := minPos
	foundRange := false

	for _, r := range ascending {
		end := r.Position + r.Interval
		if end <= minPos {
			continue
		}

		if foundRange && r.Position >= maxPos {
			break
		}

		if r.Position > coveredTo {
			gaps = append(gaps, GapInfo{StartPos: coveredTo, EndPos: r.Position})
		}

		coveredTo = max(coveredTo, end)
		foundRange = true
	}

	slices.Reverse(gaps)

	return gaps
}
