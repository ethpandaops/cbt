package coordinator

import (
	"cmp"
	"context"
	"slices"

	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/ethpandaops/cbt/pkg/models/transformation"
	"github.com/ethpandaops/cbt/pkg/observability"
	"github.com/ethpandaops/cbt/pkg/validation"
	"github.com/sirupsen/logrus"
)

// backfillScanRange holds the range for backfill gap scanning
type backfillScanRange struct {
	initialPos uint64
	maxPos     uint64
}

// processBack handles backfill processing for transformations
func (s *service) processBack(trans models.Transformation) {
	handler := trans.GetHandler()
	if handler == nil {
		return
	}

	if provider, ok := handler.(transformation.ScheduleHandler); !ok || !provider.IsBackfillEnabled() {
		return
	}

	ctx, ok := s.beginCheck(context.Background(), trans, DirectionBack)
	if !ok {
		return
	}

	s.checkBackfillOpportunities(ctx, trans)
}

// checkBackfillOpportunities scans for and processes gaps in transformation data
func (s *service) checkBackfillOpportunities(ctx context.Context, trans models.Transformation) {
	handler := trans.GetHandler()
	if handler == nil {
		return
	}

	// Get max interval from handler
	maxInterval := s.getMaxInterval(handler)

	// Get last processed positions
	lastPos, lastEndPos, hasData := s.getBackfillBounds(ctx, trans.GetID())
	if !hasData {
		return
	}

	// Handle no data case
	if !s.handleNoDataCase(trans, handler, lastEndPos) {
		return
	}

	// Log existing data if present
	s.logExistingData(trans.GetID(), lastPos, lastEndPos, maxInterval)

	// Check if we have enough data to scan
	if lastEndPos < maxInterval {
		s.log.WithField("model_id", trans.GetID()).Debug("Not enough data to scan for gaps yet")
		return
	}

	// Find and process gaps
	gaps := s.findGaps(ctx, trans, lastEndPos, maxInterval)
	if gaps == nil {
		return
	}

	if len(gaps) == 0 {
		return
	}

	// Process the found gaps
	s.processGaps(ctx, trans, gaps)
}

func (s *service) getMaxInterval(handler transformation.Handler) uint64 {
	if provider, ok := handler.(transformation.IntervalHandler); ok {
		return provider.GetMaxInterval()
	}
	return 0
}

func (s *service) handleNoDataCase(trans models.Transformation, handler transformation.Handler, lastEndPos uint64) bool {
	if lastEndPos != 0 {
		return true
	}

	if provider, ok := handler.(transformation.ScheduleHandler); ok && provider.IsForwardFillEnabled() {
		s.log.WithFields(logrus.Fields{
			"model_id": trans.GetID(),
			"reason":   "forward fill enabled, waiting for initial forward fill to populate data",
		}).Debug("Skipping backfill - no data yet and forward fill is enabled")
		return false
	}

	// If forward fill is not enabled, backfill can take the lead
	s.log.WithFields(logrus.Fields{
		"model_id": trans.GetID(),
		"reason":   "forward fill not enabled, backfill will handle initial population",
	}).Debug("No data yet but forward fill disabled - backfill will populate from earliest position")
	return true
}

func (s *service) logExistingData(modelID string, lastPos, lastEndPos, maxInterval uint64) {
	if lastEndPos > 0 {
		s.log.WithFields(logrus.Fields{
			"model_id":             modelID,
			"last_processed_start": lastPos,
			"last_processed_end":   lastEndPos,
			"backfill_interval":    maxInterval,
		}).Debug("Starting gap scan - found existing processed data")
	}
}

func (s *service) findGaps(ctx context.Context, trans models.Transformation, lastEndPos, maxInterval uint64) []admin.GapInfo {
	// Calculate scan range
	scanRange, err := s.calculateBackfillScanRange(ctx, trans, lastEndPos)
	if err != nil {
		s.log.WithError(err).WithField("model_id", trans.GetID()).Debug("Failed to calculate scan range")
		return nil
	}

	// Find all gaps in the processed data
	s.log.WithFields(logrus.Fields{
		"model_id":          trans.GetID(),
		"scan_min_pos":      scanRange.initialPos,
		"scan_max_pos":      scanRange.maxPos,
		"backfill_interval": maxInterval,
	}).Debug("Scanning for gaps in processed data")

	gaps, err := s.admin.FindGaps(ctx, trans.GetID(), scanRange.initialPos, scanRange.maxPos, maxInterval)
	if err != nil {
		s.log.WithError(err).WithField("model_id", trans.GetID()).Warn("Failed to find gaps, will retry on next backfill cycle")
		return nil
	}

	// Check if we found any gaps
	if len(gaps) == 0 {
		s.log.WithFields(logrus.Fields{
			"model_id": trans.GetID(),
			"min_pos":  scanRange.initialPos,
			"max_pos":  scanRange.maxPos,
		}).Debug("No gaps found in processed data")
		return gaps
	}

	// Log gap summary
	s.logGapSummary(trans, gaps, scanRange)

	if !s.shouldAllowGapSkipping(trans.GetHandler()) {
		return gaps
	}

	dependencyGaps, err := s.validator.GetDependencyGaps(ctx, trans.GetID())
	if err != nil {
		s.log.WithError(err).WithField("model_id", trans.GetID()).Warn("Failed to find dependency gaps, will retry on next backfill cycle")
		return nil
	}

	return s.fillableGaps(trans, gaps, dependencyGaps)
}

// fillableGaps returns the parts of gaps that backfill can start on now, newest first.
// blocked holds the ranges a dependency has no data for. What is left of a gap next to one
// and is shorter than the minimum interval waits for the rest of its gap, because padding
// it to the minimum would process a neighbouring range twice.
func (s *service) fillableGaps(trans models.Transformation, gaps, blocked []admin.GapInfo) []admin.GapInfo {
	var minInterval uint64
	if provider, ok := trans.GetHandler().(transformation.IntervalHandler); ok {
		minInterval = provider.GetMinInterval()
	}

	maxInterval := s.getMaxInterval(trans.GetHandler())
	starts, ends := make(map[uint64]struct{}, len(gaps)), make(map[uint64]struct{}, len(gaps))

	for _, gap := range gaps {
		starts[gap.StartPos], ends[gap.EndPos] = struct{}{}, struct{}{}
	}

	fillable := make([]admin.GapInfo, 0, len(gaps))

	for _, part := range subtractGaps(gaps, blocked) {
		size := part.EndPos - part.StartPos
		_, startsWithGap := starts[part.StartPos]
		_, endsWithGap := ends[part.EndPos]

		if size < minInterval && startsWithGap && endsWithGap {
			paddedStart := part.EndPos - min(part.EndPos, minInterval)
			if !slices.ContainsFunc(blocked, func(b admin.GapInfo) bool {
				return b.StartPos < part.EndPos && b.EndPos > paddedStart
			}) {
				fillable = append(fillable, part)
			}

			continue
		}

		// Backfill runs from the newest end down, so a short rest would end up at the
		// oldest end, next to processed data. Leave it at the blocked end instead.
		if rest := size % max(maxInterval, 1); !endsWithGap && rest < minInterval {
			part.EndPos -= rest
		}

		if size = part.EndPos - part.StartPos; size > 0 && size >= minInterval {
			fillable = append(fillable, part)
		}
	}

	return fillable
}

// subtractGaps returns the parts of gaps that are outside every blocked range, newest first.
func subtractGaps(gaps, blocked []admin.GapInfo) []admin.GapInfo {
	newestFirst := func(a, b admin.GapInfo) int { return cmp.Compare(b.EndPos, a.EndPos) }
	blocked = slices.SortedFunc(slices.Values(blocked), newestFirst)

	var parts []admin.GapInfo

	for _, gap := range slices.SortedFunc(slices.Values(gaps), newestFirst) {
		// Later gaps are older, so ranges newer than this gap are done with.
		for len(blocked) > 0 && blocked[0].StartPos >= gap.EndPos {
			blocked = blocked[1:]
		}

		end := gap.EndPos

		for _, b := range blocked {
			if b.EndPos <= gap.StartPos {
				break
			}

			if b.EndPos < end {
				parts = append(parts, admin.GapInfo{StartPos: b.EndPos, EndPos: end})
			}

			end = min(end, b.StartPos)
		}

		if gap.StartPos < end {
			parts = append(parts, admin.GapInfo{StartPos: gap.StartPos, EndPos: end})
		}
	}

	return parts
}

func (s *service) logGapSummary(trans models.Transformation, gaps []admin.GapInfo, scanRange *backfillScanRange) {
	interval := s.getMaxInterval(trans.GetHandler())
	s.log.WithFields(logrus.Fields{
		"model_id":  trans.GetID(),
		"gap_count": len(gaps),
		"min_pos":   scanRange.initialPos,
		"max_pos":   scanRange.maxPos,
		"interval":  interval,
	}).Info("Found gaps in processed data")
}

func (s *service) processGaps(ctx context.Context, trans models.Transformation, gaps []admin.GapInfo) {
	const maxGapsToCheck = 10
	stats := &gapProcessingStats{}

	for i, gap := range gaps {
		if !s.shouldContinueProcessing(trans.GetID(), stats, i, len(gaps), maxGapsToCheck) {
			break
		}

		stats.checked++

		if !s.isGapFillable(ctx, trans, gap, i) {
			s.handleUnfillableGap(trans.GetID(), gap, i, stats)
			continue
		}

		if s.handleFillableGap(ctx, trans, gap, i, stats, len(gaps)) {
			break
		}
	}

	s.logProcessingSummary(trans.GetID(), stats, len(gaps))
}

type gapProcessingStats struct {
	checked  int
	skipped  int
	enqueued int
}

func (s *service) shouldContinueProcessing(modelID string, stats *gapProcessingStats, index, totalGaps, maxCheck int) bool {
	if stats.checked >= maxCheck {
		observability.RecordBackfillGapCheckLimitReached(modelID)
		s.log.WithFields(logrus.Fields{
			"model_id":       modelID,
			"gaps_checked":   stats.checked,
			"gaps_skipped":   stats.skipped,
			"gaps_enqueued":  stats.enqueued,
			"remaining_gaps": totalGaps - index,
		}).Debug("Reached max gap check limit, will re-scan for more gaps after completion")
		return false
	}
	return true
}

func (s *service) handleUnfillableGap(modelID string, gap admin.GapInfo, index int, stats *gapProcessingStats) {
	stats.skipped++
	observability.RecordBackfillGapAnalysis(modelID, "blocked")
	s.log.WithFields(logrus.Fields{
		"model_id":  modelID,
		"gap_index": index,
		"gap_start": gap.StartPos,
		"gap_end":   gap.EndPos,
		"gap_size":  gap.EndPos - gap.StartPos,
	}).Debug("Gap not fillable due to dependency constraints, checking next gap")
}

func (s *service) handleFillableGap(ctx context.Context, trans models.Transformation, gap admin.GapInfo, index int, stats *gapProcessingStats, totalGaps int) bool {
	observability.RecordBackfillGapAnalysis(trans.GetID(), "fillable")
	if s.processSingleGap(ctx, trans, gap, index) {
		stats.enqueued++
		s.log.WithFields(logrus.Fields{
			"model_id":       trans.GetID(),
			"gap_index":      index,
			"gaps_checked":   stats.checked,
			"gaps_skipped":   stats.skipped,
			"gaps_enqueued":  stats.enqueued,
			"remaining_gaps": totalGaps - index - 1,
		}).Info("Enqueued fillable backfill task")
		return true
	}
	return false
}

func (s *service) logProcessingSummary(modelID string, stats *gapProcessingStats, totalGaps int) {
	if stats.enqueued == 0 && stats.checked > 0 {
		s.log.WithFields(logrus.Fields{
			"model_id":     modelID,
			"total_gaps":   totalGaps,
			"gaps_checked": stats.checked,
			"gaps_skipped": stats.skipped,
		}).Info("No fillable gaps found - all checked gaps blocked by dependencies")
	}
}

// getBackfillBounds retrieves the last processed positions for backfill scanning
func (s *service) getBackfillBounds(ctx context.Context, modelID string) (lastPos, lastEndPos uint64, hasData bool) {
	lastEndPos, err := s.admin.GetNextUnprocessedPosition(ctx, modelID)
	if err != nil {
		s.log.WithError(err).WithField("model_id", modelID).Debug("Failed to get last processed end position for gap scan")
		return 0, 0, false
	}

	// Also get the actual last position for clearer logging
	lastPos, _ = s.admin.GetLastProcessedPosition(ctx, modelID)

	return lastPos, lastEndPos, true
}

// calculateBackfillScanRange determines the range to scan for gaps.
// The range is constrained by both the last processed position and dependency coverage
// to ensure we don't scan for gaps in regions where dependencies have no data.
// Uses GetValidRangeForBackfill which calculates the intersection of all dependencies
// (where ALL dependencies have data), not the union used by forward fill.
func (s *service) calculateBackfillScanRange(ctx context.Context, trans models.Transformation, lastEndPos uint64) (*backfillScanRange, error) {
	modelID := trans.GetID()

	// Get valid range for backfill using intersection semantics.
	// This ensures we only scan where ALL dependencies have data.
	minValid, maxValid, err := s.validator.GetValidRange(ctx, modelID, validation.Intersection)
	if err != nil {
		s.log.WithError(err).WithFields(logrus.Fields{
			"model_id": modelID,
		}).Debug("Failed to get valid range for backfill")

		return nil, err
	}

	initialPos := minValid

	s.log.WithFields(logrus.Fields{
		"model_id":               modelID,
		"calculated_initial_pos": initialPos,
		"dependency_max_valid":   maxValid,
		"last_end_pos":           lastEndPos,
		"based_on":               "backfill intersection semantics",
	}).Debug("Calculated valid range from dependencies for backfill")

	// Constrain maxPos to the minimum of lastEndPos and maxValid from dependencies.
	// This ensures we don't scan for gaps beyond where dependencies have data.
	maxPos := lastEndPos
	if maxValid > 0 && maxValid < maxPos {
		s.log.WithFields(logrus.Fields{
			"model_id":             modelID,
			"last_end_pos":         lastEndPos,
			"dependency_max_valid": maxValid,
			"constrained_max_pos":  maxValid,
		}).Debug("Constraining max position to dependency coverage")

		maxPos = maxValid
	}

	// Apply configured limits
	if handler := trans.GetHandler(); handler != nil {
		initialPos = s.applyMinimumLimit(modelID, handler, initialPos)
		maxPos = s.applyMaximumLimit(modelID, handler, maxPos)
	}

	return &backfillScanRange{
		initialPos: initialPos,
		maxPos:     maxPos,
	}, nil
}

// applyMinimumLimit applies the configured minimum limit to the initial position
func (s *service) applyMinimumLimit(modelID string, handler transformation.Handler, initialPos uint64) uint64 {
	var minLimit uint64
	if provider, ok := handler.(transformation.ScheduleHandler); ok {
		if limits := provider.GetLimits(); limits != nil && limits.Min > 0 {
			minLimit = limits.Min
		}
	}

	if minLimit > initialPos {
		s.log.WithFields(logrus.Fields{
			"model_id":           modelID,
			"initial_pos_before": initialPos,
			"initial_pos_after":  minLimit,
			"limits_min":         minLimit,
			"reason":             "using configured minimum",
		}).Debug("Adjusted initial position based on configured limits")
		return minLimit
	}

	// Build log fields based on whether limits are configured
	logFields := logrus.Fields{
		"model_id":    modelID,
		"initial_pos": initialPos,
	}

	if minLimit > 0 {
		logFields["limits_min"] = minLimit
		logFields["reason"] = "calculated position is higher than limit"
	} else {
		logFields["limits_min"] = "not configured"
		logFields["reason"] = "no limits configured"
	}

	s.log.WithFields(logFields).Debug("Using calculated initial position for gap scanning")
	return initialPos
}

// applyMaximumLimit applies the configured maximum limit to the scan range
func (s *service) applyMaximumLimit(modelID string, handler transformation.Handler, lastEndPos uint64) uint64 {
	var maxLimit uint64
	if provider, ok := handler.(transformation.ScheduleHandler); ok {
		if limits := provider.GetLimits(); limits != nil && limits.Max > 0 {
			maxLimit = limits.Max
		}
	}

	if maxLimit > 0 && maxLimit < lastEndPos {
		s.log.WithFields(logrus.Fields{
			"model_id":               modelID,
			"last_processed_end_pos": lastEndPos,
			"limits_max":             maxLimit,
		}).Debug("Applying maximum position limit for gap scanning")
		return maxLimit
	}
	return lastEndPos
}

// isGapFillable checks if a gap can be filled based on dependency validation.
// This method performs the same interval calculation as processSingleGap to determine
// the actual position and interval that would be used, then validates dependencies
// for that specific position. This respects the model's interval.max constraint,
// ensuring we validate the position that will actually be processed.
func (s *service) isGapFillable(ctx context.Context, trans models.Transformation, gap admin.GapInfo, gapIndex int) bool {
	handler := trans.GetHandler()
	if handler == nil {
		return false
	}

	// Get max and min intervals from handler (same logic as processSingleGap)
	var maxInterval, minInterval uint64
	if provider, ok := handler.(transformation.IntervalHandler); ok {
		maxInterval = provider.GetMaxInterval()
		minInterval = provider.GetMinInterval()
	}

	gapSize := gap.EndPos - gap.StartPos

	// Determine interval to use (same logic as processSingleGap)
	// This ensures we validate for the ACTUAL interval that will be processed
	intervalToUse := determineIntervalForGap(gapSize, minInterval, maxInterval)

	// Calculate position (same logic as processSingleGap)
	pos := gap.EndPos - intervalToUse

	// Validate dependencies for this exact position and interval
	validationResult, err := s.validator.ValidateDependencies(ctx, trans.GetID(), pos, intervalToUse)
	if err != nil {
		s.log.WithError(err).WithFields(logrus.Fields{
			"model_id":  trans.GetID(),
			"gap_index": gapIndex,
			"position":  pos,
			"interval":  intervalToUse,
		}).Debug("Validation error checking gap fillability")
		return false
	}

	if !validationResult.CanProcess {
		// Log why this gap can't be filled
		logFields := logrus.Fields{
			"model_id":  trans.GetID(),
			"gap_index": gapIndex,
			"gap_start": gap.StartPos,
			"gap_end":   gap.EndPos,
			"position":  pos,
			"interval":  intervalToUse,
		}
		if validationResult.NextValidPos > 0 {
			logFields["next_valid_pos"] = validationResult.NextValidPos
		}
		if len(validationResult.Errors) > 0 {
			logFields["validation_errors"] = validationResult.Errors
		}
		s.log.WithFields(logFields).Debug("Gap validation failed - dependencies not satisfied")
		return false
	}

	return true
}

// processSingleGap processes a single gap for backfill
func (s *service) processSingleGap(ctx context.Context, trans models.Transformation, gap admin.GapInfo, gapIndex int) bool {
	gapSize := gap.EndPos - gap.StartPos

	// Get max and min intervals from handler
	var maxInterval, minInterval uint64
	if provider, ok := trans.GetHandler().(transformation.IntervalHandler); ok {
		maxInterval = provider.GetMaxInterval()
		minInterval = provider.GetMinInterval()
	}

	// Determine interval to use
	intervalToUse := determineIntervalForGap(gapSize, minInterval, maxInterval)

	// Log interval adjustment details for debugging
	s.logIntervalAdjustment(trans.GetID(), gapIndex, gapSize, minInterval, maxInterval, intervalToUse)

	// Calculate position - work backwards from gap end to meet forward fill
	// This fills recent data first (closer to current time) rather than oldest data first
	pos := gap.EndPos - intervalToUse

	s.log.WithFields(logrus.Fields{
		"model_id":                 trans.GetID(),
		"gap_index":                gapIndex,
		"gap_start":                gap.StartPos,
		"gap_end":                  gap.EndPos,
		"gap_size":                 gapSize,
		"backfill_position":        pos,
		"backfill_interval":        intervalToUse,
		"will_process_range_start": pos,
		"will_process_range_end":   pos + intervalToUse,
	}).Info("Enqueueing backfill task for gap")

	// checkAndEnqueuePositionWithTrigger handles deduplication via IsTaskPendingOrRunning
	// and reports whether a task was actually enqueued for this gap.
	return s.checkAndEnqueuePositionWithTrigger(ctx, trans, pos, intervalToUse, string(DirectionBack))
}

// logIntervalAdjustment logs debug info about interval adjustments for gap processing.
func (s *service) logIntervalAdjustment(modelID string, gapIndex int, gapSize, minInterval, maxInterval, intervalToUse uint64) {
	switch {
	case minInterval == 0 && gapSize > maxInterval:
		s.log.WithFields(logrus.Fields{
			"model_id":          modelID,
			"gap_index":         gapIndex,
			"gap_size":          gapSize,
			"max_interval":      maxInterval,
			"adjusted_interval": intervalToUse,
		}).Debug("Capped interval at max for large gap (min interval is 0)")
	case gapSize < minInterval:
		s.log.WithFields(logrus.Fields{
			"model_id":          modelID,
			"gap_index":         gapIndex,
			"gap_size":          gapSize,
			"min_interval":      minInterval,
			"adjusted_interval": intervalToUse,
		}).Debug("Using min interval for small gap (may overlap with existing data)")
	case gapSize < maxInterval && gapSize != intervalToUse:
		s.log.WithFields(logrus.Fields{
			"model_id":          modelID,
			"gap_index":         gapIndex,
			"gap_size":          gapSize,
			"model_interval":    maxInterval,
			"adjusted_interval": intervalToUse,
		}).Debug("Adjusted interval for small gap")
	}
}
