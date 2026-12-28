package validation_test

import (
	"context"
	"testing"

	"github.com/ethpandaops/cbt/internal/testutil"
	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/ethpandaops/cbt/pkg/models/transformation"
	"github.com/ethpandaops/cbt/pkg/validation"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// groupHandler is an incremental handler that depends on one OR group.
type groupHandler struct {
	testutil.FakeHandler

	group []string
}

func (h *groupHandler) GetDependencies() []transformation.Dependency {
	return []transformation.Dependency{{IsGroup: true, GroupDeps: h.group}}
}

func (h *groupHandler) GetFlattenedDependencies() []string { return h.group }

// externalBounds holds [min, max] of external models. A missing model has no known bounds.
type externalBounds map[string][2]uint64

func (b externalBounds) GetMinMax(_ context.Context, model models.External) (minPos, maxPos uint64, err error) {
	bounds, ok := b[model.GetID()]
	if !ok {
		return 0, 0, validation.ErrExternalNotInitialized
	}

	return bounds[0], bounds[1], nil
}

func TestORGroupCoverage(t *testing.T) {
	const (
		position = 100
		interval = 100
	)

	tests := []struct {
		name            string
		transformations map[string][]testutil.Range
		externals       externalBounds
		unknownExternal bool
		canProcess      bool
		nextValidPos    uint64
	}{
		{
			name: "hole between the end of one member and the start of the next",
			transformations: map[string][]testutil.Range{
				"db.old": {{Position: 0, Interval: 130}},
				"db.new": {{Position: 260, Interval: 200}},
			},
			nextValidPos: 260,
		},
		{
			name: "one member continues where the other ends",
			transformations: map[string][]testutil.Range{
				"db.old": {{Position: 0, Interval: 130}},
				"db.new": {{Position: 130, Interval: 200}},
			},
			canProcess: true,
		},
		{
			name: "a gap in one member that the other has not reached",
			transformations: map[string][]testutil.Range{
				"db.old": {{Position: 0, Interval: 110}, {Position: 170, Interval: 200}},
				"db.new": {{Position: 260, Interval: 300}},
			},
			nextValidPos: 170,
		},
		{
			name: "gaps in different places cover for each other",
			transformations: map[string][]testutil.Range{
				"db.a": {{Position: 0, Interval: 110}, {Position: 120, Interval: 200}},
				"db.b": {{Position: 0, Interval: 150}, {Position: 160, Interval: 200}},
			},
			canProcess: true,
		},
		{
			name: "a member without any data covers nothing",
			transformations: map[string][]testutil.Range{
				"db.a":     {{Position: 0, Interval: 110}, {Position: 120, Interval: 200}},
				"db.empty": {},
			},
			nextValidPos: 120,
		},
		{
			name:         "hole between two external models",
			externals:    externalBounds{"ext.old": {0, 130}, "ext.new": {260, 500}},
			nextValidPos: 260,
		},
		{
			name:            "an external model covers a transformation gap",
			transformations: map[string][]testutil.Range{"db.a": {{Position: 0, Interval: 110}, {Position: 120, Interval: 200}}},
			externals:       externalBounds{"ext.a": {105, 125}},
			canProcess:      true,
		},
		{
			name:            "a hole is not skipped while an external member's bounds are unknown",
			transformations: map[string][]testutil.Range{"db.a": {{Position: 0, Interval: 110}, {Position: 120, Interval: 200}}},
			unknownExternal: true,
			canProcess:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := &testutil.FakeDAGReader{NodeByID: map[string]models.Node{}}
			handler := &groupHandler{}

			for id := range tt.transformations {
				handler.group = append(handler.group, id)
				dag.NodeByID[id] = models.Node{
					NodeType: models.NodeTypeTransformation,
					Model:    &testutil.FakeTransformation{ID: id, Handler: &testutil.FakeHandler{}},
				}
			}

			externals := []string{}
			for id := range tt.externals {
				externals = append(externals, id)
			}

			if tt.unknownExternal {
				externals = append(externals, "ext.unknown")
			}

			for _, id := range externals {
				handler.group = append(handler.group, id)
				dag.NodeByID[id] = models.Node{NodeType: models.NodeTypeExternal, Model: &testutil.FakeExternal{ID: id}}
			}

			dag.NodeByID["db.model"] = models.Node{
				NodeType: models.NodeTypeTransformation,
				Model:    &testutil.FakeTransformation{ID: "db.model", Handler: handler},
			}

			log := logrus.New()
			log.SetLevel(logrus.PanicLevel)

			adminService := admin.NewService(log, &testutil.FakeRangesClient{Ranges: tt.transformations}, "", "", admin.TableConfig{
				IncrementalDatabase: "admin",
				IncrementalTable:    "incremental",
			}, nil)
			validator := validation.NewDependencyValidator(log, adminService, tt.externals, dag)

			result, err := validator.ValidateDependencies(context.Background(), "db.model", position, interval)
			require.NoError(t, err)
			assert.Equal(t, tt.canProcess, result.CanProcess)
			assert.Equal(t, tt.nextValidPos, result.NextValidPos)
		})
	}
}
