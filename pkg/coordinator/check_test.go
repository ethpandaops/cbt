package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/ethpandaops/cbt/internal/testutil"
	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/ethpandaops/cbt/pkg/models/transformation"
	"github.com/ethpandaops/cbt/pkg/tasks"
	"github.com/ethpandaops/cbt/pkg/validation"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	checkModel    = "db.model"
	checkInterval = 10
)

// checkHandler is an incremental handler that fills forward and back in fixed intervals.
type checkHandler struct {
	testutil.FakeDependentHandler
}

func newCheckHandler(deps []string) *checkHandler {
	h := &checkHandler{}
	h.Dependencies = deps
	h.ForwardFillEnabled = true
	h.BackfillEnabled = true

	return h
}

func (h *checkHandler) GetMaxInterval() uint64            { return checkInterval }
func (h *checkHandler) GetMinInterval() uint64            { return checkInterval }
func (h *checkHandler) AllowsPartialIntervals() bool      { return false }
func (h *checkHandler) AllowGapSkipping() bool            { return true }
func (h *checkHandler) GetLimits() *transformation.Limits { return nil }

// checkWorld runs the coordinator with the real queue, validator and admin service. Only
// the rows of the admin table are held in memory. checkModel depends on every other model.
type checkWorld struct {
	*coordHarness

	client *testutil.FakeRangesClient
	trans  *testutil.FakeTransformation
	deps   []string
}

func newCheckWorld(t *testing.T, ranges map[string][]testutil.Range) *checkWorld {
	t.Helper()

	h := newCoordHarness(t)
	h.svc.log = discardLogger()

	w := &checkWorld{coordHarness: h, client: &testutil.FakeRangesClient{Ranges: ranges}}

	for id := range ranges {
		if id != checkModel {
			w.deps = append(w.deps, id)
		}
	}

	slices.Sort(w.deps)

	w.trans = &testutil.FakeTransformation{ID: checkModel, Handler: newCheckHandler(w.deps)}
	h.dag.NodeByID[checkModel] = models.Node{NodeType: models.NodeTypeTransformation, Model: w.trans}

	for _, dep := range w.deps {
		h.dag.NodeByID[dep] = models.Node{
			NodeType: models.NodeTypeTransformation,
			Model:    &testutil.FakeTransformation{ID: dep, Handler: &testutil.FakeHandler{}},
		}
	}

	h.svc.admin = admin.NewService(discardLogger(), w.client, "", "", admin.TableConfig{
		IncrementalDatabase: "admin",
		IncrementalTable:    "incremental",
	}, nil)
	h.svc.validator = validation.NewDependencyValidator(discardLogger(), h.svc.admin, nil, h.dag)

	return w
}

func discardLogger() logrus.FieldLogger {
	log := logrus.New()
	log.SetLevel(logrus.PanicLevel)

	return log
}

// queued returns the task waiting in the queue for direction, or nil.
func (w *checkWorld) queued(t *testing.T, direction Direction) *tasks.IncrementalPayload {
	t.Helper()

	pending, err := w.svc.inspector.ListPendingTasks(checkModel)
	if err != nil {
		return nil
	}

	for _, info := range pending {
		var payload tasks.IncrementalPayload
		require.NoError(t, json.Unmarshal(info.Payload, &payload))

		if payload.Direction == string(direction) {
			return &payload
		}
	}

	return nil
}

func TestCheckReadsAdminTableOnce(t *testing.T) {
	ranges := func() map[string][]testutil.Range {
		return map[string][]testutil.Range{
			checkModel: {{Position: 130, Interval: 20}, {Position: 100, Interval: 20}},
			"db.dep_a": {{Position: 170, Interval: 50}, {Position: 100, Interval: 60}},
			"db.dep_b": {{Position: 100, Interval: 120}},
			"db.dep_c": {{Position: 100, Interval: 120}},
		}
	}

	t.Run("forward", func(t *testing.T) {
		w := newCheckWorld(t, ranges())
		w.svc.Process(w.trans, DirectionForward)

		task := w.queued(t, DirectionForward)
		require.NotNil(t, task)
		assert.Equal(t, uint64(150), task.Position)
		assert.Equal(t, 1, w.client.Queries)
	})

	t.Run("forward skipping a dependency gap", func(t *testing.T) {
		start := ranges()
		start[checkModel] = []testutil.Range{{Position: 100, Interval: 60}}

		w := newCheckWorld(t, start)
		w.svc.Process(w.trans, DirectionForward)

		task := w.queued(t, DirectionForward)
		require.NotNil(t, task)
		assert.Equal(t, uint64(170), task.Position)
		assert.Equal(t, 1, w.client.Queries)
	})

	t.Run("back", func(t *testing.T) {
		w := newCheckWorld(t, ranges())
		w.svc.Process(w.trans, DirectionBack)

		task := w.queued(t, DirectionBack)
		require.NotNil(t, task)
		assert.Equal(t, uint64(120), task.Position)
		assert.Equal(t, 1, w.client.Queries)
	})
}

func TestCompletedTaskChecksDependentOnce(t *testing.T) {
	w := newCheckWorld(t, map[string][]testutil.Range{
		checkModel: {{Position: 100, Interval: 20}},
		"db.dep_a": {{Position: 100, Interval: 100}},
		"db.dep_b": {{Position: 100, Interval: 100}},
	})
	w.dag.Dependents = map[string][]string{"db.dep_a": {checkModel}}

	completed := tasks.IncrementalPayload{ModelID: "db.dep_a", Position: 190, Interval: checkInterval}
	w.svc.onTaskComplete(context.Background(), completed)

	task := w.queued(t, DirectionForward)
	require.NotNil(t, task)
	assert.Equal(t, uint64(120), task.Position)
	assert.Equal(t, 1, w.client.Queries)

	w.svc.onTaskComplete(context.Background(), completed)
	assert.Equal(t, 1, w.client.Queries, "a model with a queued task needs no lookups")
}

func TestCheckWithDottedExternalDependency(t *testing.T) {
	const externalID = "lake.ns.blocks"

	w := newCheckWorld(t, map[string][]testutil.Range{
		checkModel: {{Position: 100, Interval: 20}},
		"db.dep":   {{Position: 100, Interval: 100}},
	})
	w.trans.Handler = newCheckHandler([]string{"db.dep", externalID})
	w.dag.NodeByID[externalID] = models.Node{NodeType: models.NodeTypeExternal, Model: &testutil.FakeExternal{ID: externalID}}
	w.svc.validator = validation.NewDependencyValidator(discardLogger(), w.svc.admin, fixedBounds{minPos: 0, maxPos: 500}, w.dag)

	w.svc.Process(w.trans, DirectionForward)

	task := w.queued(t, DirectionForward)
	require.NotNil(t, task)
	assert.Equal(t, uint64(120), task.Position)
}

// fixedBounds reports the same bounds for every external model.
type fixedBounds struct{ minPos, maxPos uint64 }

func (b fixedBounds) GetMinMax(context.Context, models.External) (minPos, maxPos uint64, err error) {
	return b.minPos, b.maxPos, nil
}

func TestCheckStopsBeforeReading(t *testing.T) {
	for _, direction := range []Direction{DirectionForward, DirectionBack} {
		t.Run(string(direction), func(t *testing.T) {
			w := newCheckWorld(t, map[string][]testutil.Range{
				checkModel: {{Position: 130, Interval: 20}, {Position: 100, Interval: 20}},
				"db.dep":   {{Position: 100, Interval: 100}},
			})

			w.svc.Process(w.trans, direction)
			require.NotNil(t, w.queued(t, direction))

			w.client.Queries = 0
			w.svc.Process(w.trans, direction)
			assert.Zero(t, w.client.Queries, "a model with a queued task needs no lookups")
		})
	}
}

func TestCheckQueuesNothingWhenReadFails(t *testing.T) {
	for _, direction := range []Direction{DirectionForward, DirectionBack} {
		t.Run(string(direction), func(t *testing.T) {
			w := newCheckWorld(t, map[string][]testutil.Range{
				checkModel: {{Position: 130, Interval: 20}, {Position: 100, Interval: 20}},
				"db.dep":   {{Position: 100, Interval: 100}},
			})
			w.client.QueryManyErr = errBoom

			w.svc.Process(w.trans, direction)
			assert.Nil(t, w.queued(t, direction))
			assert.Equal(t, 1, w.client.Queries, "the check must stop instead of reading piece by piece")
		})
	}
}

func TestBackfillDoesNotRequeueCoveredWindowStart(t *testing.T) {
	w := newCheckWorld(t, map[string][]testutil.Range{
		checkModel: {{Position: 200, Interval: 50}, {Position: 0, Interval: 200}},
		"db.dep":   {{Position: 50, Interval: 200}},
	})

	w.svc.Process(w.trans, DirectionBack)
	assert.Nil(t, w.queued(t, DirectionBack), "50-200 is already processed by the range starting at 0")
}

// intervalHandler is a checkHandler with its own interval limits.
type intervalHandler struct {
	*checkHandler

	minInterval, maxInterval uint64
	sequential               bool
}

func (h *intervalHandler) GetMinInterval() uint64 { return h.minInterval }
func (h *intervalHandler) GetMaxInterval() uint64 { return h.maxInterval }
func (h *intervalHandler) AllowGapSkipping() bool { return !h.sequential }

func TestBackfillAroundDependencyGaps(t *testing.T) {
	manyBlocked := map[string][]testutil.Range{
		checkModel: {{Position: 100, Interval: 10}},
		"db.dep":   {{Position: 100, Interval: 30}},
	}
	for position := uint64(130); position < 530; position += 20 {
		processed := testutil.Range{Position: position, Interval: 10}
		manyBlocked[checkModel] = append(manyBlocked[checkModel], processed)
		manyBlocked["db.dep"] = append(manyBlocked["db.dep"], processed)
	}

	manyBlockedByPadding := map[string][]testutil.Range{
		checkModel: {{Position: 100, Interval: 10}},
		"db.dep":   {{Position: 100, Interval: 30}},
	}
	for position := uint64(130); position < 530; position += 20 {
		manyBlockedByPadding[checkModel] = append(manyBlockedByPadding[checkModel], testutil.Range{Position: position, Interval: 17})
		manyBlockedByPadding["db.dep"] = append(manyBlockedByPadding["db.dep"], testutil.Range{Position: position, Interval: 12}, testutil.Range{Position: position + 14, Interval: 6})
	}

	hole := map[string][]testutil.Range{
		checkModel: {{Position: 100, Interval: 10}, {Position: 200, Interval: 10}},
		"db.dep":   {{Position: 100, Interval: 50}, {Position: 165, Interval: 20}, {Position: 200, Interval: 10}},
	}

	tests := []struct {
		name    string
		ranges  map[string][]testutil.Range
		handler intervalHandler
		want    *testutil.Range
	}{
		{
			name:    "older gap behind many blocked ones",
			ranges:  manyBlocked,
			handler: intervalHandler{minInterval: 10, maxInterval: 10},
			want:    &testutil.Range{Position: 120, Interval: 10},
		},
		{
			name:    "older gap behind many that are only blocked when padded to the minimum",
			ranges:  manyBlockedByPadding,
			handler: intervalHandler{minInterval: 10, maxInterval: 10},
			want:    &testutil.Range{Position: 120, Interval: 10},
		},
		{
			name:    "older part of the same gap",
			ranges:  hole,
			handler: intervalHandler{minInterval: 10, maxInterval: 100},
			want:    &testutil.Range{Position: 165, Interval: 20},
		},
		{
			name:    "a part shorter than the minimum is left for later",
			ranges:  hole,
			handler: intervalHandler{minInterval: 30, maxInterval: 100},
			want:    &testutil.Range{Position: 110, Interval: 40},
		},
		{
			name: "a part shorter than the minimum is not padded into processed data",
			ranges: map[string][]testutil.Range{
				checkModel: {{Position: 180, Interval: 10}, {Position: 201, Interval: 10}},
				"db.dep":   {{Position: 180, Interval: 13}, {Position: 201, Interval: 10}},
			},
			handler: intervalHandler{minInterval: 10, maxInterval: 10},
		},
		{
			name: "a gap that ends before the minimum interval",
			ranges: map[string][]testutil.Range{
				checkModel: {{Position: 300, Interval: 1000}},
				"db.dep":   {{Position: 0, Interval: 2000}},
			},
			handler: intervalHandler{minInterval: 500, maxInterval: 1000},
		},
		{
			name: "holes of two dependencies that overlap",
			ranges: map[string][]testutil.Range{
				checkModel: {{Position: 100, Interval: 10}, {Position: 200, Interval: 10}},
				"db.dep_a": {{Position: 100, Interval: 30}, {Position: 180, Interval: 30}},
				"db.dep_b": {{Position: 100, Interval: 50}, {Position: 190, Interval: 20}},
			},
			handler: intervalHandler{minInterval: 20, maxInterval: 20},
			want:    &testutil.Range{Position: 110, Interval: 20},
		},
		{
			name: "the short rest of a part stays next to the hole",
			ranges: map[string][]testutil.Range{
				checkModel: {{Position: 100, Interval: 10}, {Position: 130, Interval: 30}},
				"db.dep":   {{Position: 100, Interval: 25}, {Position: 130, Interval: 30}},
			},
			handler: intervalHandler{minInterval: 10, maxInterval: 10},
			want:    &testutil.Range{Position: 110, Interval: 10},
		},
		{
			name:    "a model that must not skip waits for the newest part",
			ranges:  hole,
			handler: intervalHandler{minInterval: 10, maxInterval: 100, sequential: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newCheckWorld(t, tt.ranges)
			tt.handler.checkHandler = newCheckHandler(w.deps)
			w.trans.Handler = &tt.handler

			w.svc.Process(w.trans, DirectionBack)

			task := w.queued(t, DirectionBack)
			if tt.want == nil {
				assert.Nil(t, task)

				return
			}

			require.NotNil(t, task)
			assert.Equal(t, *tt.want, testutil.Range{Position: task.Position, Interval: task.Interval})
		})
	}
}

// checkSimulation changes the admin table and the queue while checks run, the way workers
// and other models do, and fails the test as soon as a check queues a range it should not.
type checkSimulation struct {
	*checkWorld

	t        *testing.T
	rng      *rand.Rand
	recorded map[Direction]bool
}

func covers(ranges []testutil.Range, position uint64) bool {
	return slices.ContainsFunc(ranges, func(r testutil.Range) bool {
		return r.Position <= position && position < r.Position+r.Interval
	})
}

func end(ranges []testutil.Range) uint64 {
	var last uint64
	for _, r := range ranges {
		last = max(last, r.Position+r.Interval)
	}

	return last
}

func (s *checkSimulation) add(modelID string, position uint64) {
	s.client.Ranges[modelID] = append(slices.Clone(s.client.Ranges[modelID]), testutil.Range{Position: position, Interval: checkInterval})
}

// ready reports whether every dependency has data at position.
func (s *checkSimulation) ready(ranges map[string][]testutil.Range, position uint64) bool {
	return !slices.ContainsFunc(s.deps, func(dep string) bool { return !covers(ranges[dep], position) })
}

// work moves the queued task one step: first its range is recorded, later it leaves the queue.
func (s *checkSimulation) work(direction Direction) {
	task := s.queued(s.t, direction)
	if task == nil {
		return
	}

	if !s.recorded[direction] {
		require.False(s.t, covers(s.client.Ranges[checkModel], task.Position), "%s task repeats %d", direction, task.Position)
		s.add(checkModel, task.Position)
		s.recorded[direction] = true

		return
	}

	require.NoError(s.t, s.svc.inspector.DeleteTask(checkModel, task.UniqueID()))
	s.recorded[direction] = false
}

// fillOldestHole processes the first position dep has skipped, if any.
func (s *checkSimulation) fillOldestHole(dep string) bool {
	for position := uint64(100); position < end(s.client.Ranges[dep]); position += checkInterval {
		if !covers(s.client.Ranges[dep], position) {
			s.add(dep, position)

			return true
		}
	}

	return false
}

// firstMissing returns the first position before target that the model never processed.
func (s *checkSimulation) firstMissing(target uint64) uint64 {
	position := uint64(100)
	for position < target && covers(s.client.Ranges[checkModel], position) {
		position += checkInterval
	}

	return position
}

func (s *checkSimulation) somethingHappens() {
	dep := s.deps[s.rng.IntN(len(s.deps))]

	switch s.rng.IntN(8) {
	case 0, 1:
		s.work(DirectionForward)
	case 2, 3:
		s.work(DirectionBack)
	case 4, 5:
		s.add(dep, end(s.client.Ranges[dep]))
	case 6:
		s.add(dep, end(s.client.Ranges[dep])+checkInterval)
	case 7:
		s.fillOldestHole(dep)
	}
}

func (s *checkSimulation) check(direction Direction) {
	before := make(map[string][]testutil.Range, len(s.client.Ranges))
	for id, ranges := range s.client.Ranges {
		before[id] = ranges
	}

	wasQueued := s.queued(s.t, direction) != nil
	s.client.Queries = 0

	s.svc.Process(s.trans, direction)

	if wasQueued {
		require.Zero(s.t, s.client.Queries)

		return
	}

	require.Equal(s.t, 1, s.client.Queries)

	task := s.queued(s.t, direction)
	if task == nil {
		return
	}

	require.True(s.t, s.ready(s.client.Ranges, task.Position), "%s task queued at %d before its input exists", direction, task.Position)
	require.False(s.t, covers(s.client.Ranges[checkModel], task.Position), "%s task repeats %d", direction, task.Position)

	if next := end(before[checkModel]); direction == DirectionForward && task.Position > next {
		require.False(s.t, s.ready(before, next), "forward task at %d jumped over %d, which was ready", task.Position, next)
	}
}

// TestChecksWhileEverythingMoves interleaves checks with finishing tasks and dependencies
// that advance, skip ahead and backfill. No range may be queued twice or before its input
// exists, no ready range may be skipped, and once the dependencies settle the model must
// end up complete.
func TestChecksWhileEverythingMoves(t *testing.T) {
	for seed := range uint64(8) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			s := &checkSimulation{
				checkWorld: newCheckWorld(t, map[string][]testutil.Range{
					checkModel: {{Position: 100, Interval: 50}},
					"db.dep_a": {{Position: 100, Interval: 60}},
					"db.dep_b": {{Position: 100, Interval: 60}},
				}),
				t:        t,
				rng:      rand.New(rand.NewPCG(seed, 1)), //nolint:gosec // reproducible test sequence
				recorded: make(map[Direction]bool, 2),
			}

			happen := func(most int) {
				for range s.rng.IntN(most) {
					s.somethingHappens()
				}
			}
			s.client.BeforeQuery = func() { happen(4) }
			s.client.AfterQuery = func() { happen(4) }

			for range 60 {
				s.check([]Direction{DirectionForward, DirectionBack}[s.rng.IntN(2)])
				happen(5)
			}

			s.client.BeforeQuery, s.client.AfterQuery = nil, nil

			target := max(end(s.client.Ranges["db.dep_a"]), end(s.client.Ranges["db.dep_b"]))

			for _, dep := range s.deps {
				for end(s.client.Ranges[dep]) < target {
					s.add(dep, end(s.client.Ranges[dep]))
				}

				for s.fillOldestHole(dep) {
				}
			}

			for range target / checkInterval {
				if s.firstMissing(target) == target {
					break
				}

				for _, direction := range []Direction{DirectionForward, DirectionBack} {
					s.check(direction)
					s.work(direction)
					s.work(direction)
				}
			}

			require.Equal(t, target, s.firstMissing(target), "position was never processed")
		})
	}
}
