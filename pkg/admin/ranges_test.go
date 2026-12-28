package admin

import (
	"context"
	"testing"

	"github.com/ethpandaops/cbt/internal/testutil"
	"github.com/ethpandaops/cbt/pkg/models/modelid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPositionLookups(t *testing.T) {
	tests := []struct {
		name              string
		ranges            []testutil.Range
		first, last, next uint64
	}{
		{name: "no ranges"},
		{
			name:   "range that starts last does not end last",
			ranges: []testutil.Range{{Position: 300, Interval: 50}, {Position: 50, Interval: 10}, {Position: 100, Interval: 500}},
			first:  50,
			last:   300,
			next:   600,
		},
		{
			name:   "range starting at zero",
			ranges: []testutil.Range{{Position: 100, Interval: 100}, {Position: 0, Interval: 100}},
			first:  0,
			last:   100,
			next:   200,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := newScriptedService(&testutil.FakeRangesClient{Ranges: map[string][]testutil.Range{"db.a": tt.ranges}})
			ctx := context.Background()

			first, err := svc.GetFirstPosition(ctx, "db.a")
			require.NoError(t, err)
			assert.Equal(t, tt.first, first)

			last, err := svc.GetLastProcessedPosition(ctx, "db.a")
			require.NoError(t, err)
			assert.Equal(t, tt.last, last)

			next, err := svc.GetNextUnprocessedPosition(ctx, "db.a")
			require.NoError(t, err)
			assert.Equal(t, tt.next, next)
		})
	}

	t.Run("invalid model ID", func(t *testing.T) {
		svc := newScriptedService(&testutil.FakeRangesClient{})

		_, err := svc.GetFirstPosition(context.Background(), "invalid")
		require.ErrorIs(t, err, modelid.ErrInvalid)

		_, err = svc.FindGaps(context.Background(), "invalid", 0, 100, 10)
		require.ErrorIs(t, err, modelid.ErrInvalid)
	})
}

func TestFindGaps(t *testing.T) {
	tests := []struct {
		name           string
		ranges         []testutil.Range
		minPos, maxPos uint64
		want           []GapInfo
	}{
		{
			name:   "no ranges",
			maxPos: 1000,
			want:   []GapInfo{},
		},
		{
			name:   "contiguous ranges",
			ranges: []testutil.Range{{Position: 200, Interval: 50}, {Position: 100, Interval: 100}},
			minPos: 100,
			maxPos: 250,
			want:   []GapInfo{},
		},
		{
			name:   "newest gap first, gap before the first range last",
			ranges: []testutil.Range{{Position: 700, Interval: 100}, {Position: 500, Interval: 100}, {Position: 300, Interval: 188}},
			minPos: 100,
			maxPos: 800,
			want:   []GapInfo{{StartPos: 600, EndPos: 700}, {StartPos: 488, EndPos: 500}, {StartPos: 100, EndPos: 300}},
		},
		{
			name:   "short range inside a long one does not open a gap",
			ranges: []testutil.Range{{Position: 500, Interval: 100}, {Position: 150, Interval: 10}, {Position: 100, Interval: 300}},
			minPos: 100,
			maxPos: 600,
			want:   []GapInfo{{StartPos: 400, EndPos: 500}},
		},
		{
			name:   "range starting before the window covers its start",
			ranges: []testutil.Range{{Position: 200, Interval: 50}, {Position: 0, Interval: 200}},
			minPos: 50,
			maxPos: 250,
			want:   []GapInfo{},
		},
		{
			name:   "range starting before the window covers part of its start",
			ranges: []testutil.Range{{Position: 200, Interval: 50}, {Position: 0, Interval: 120}},
			minPos: 50,
			maxPos: 250,
			want:   []GapInfo{{StartPos: 120, EndPos: 200}},
		},
		{
			name:   "range ending where the window starts covers none of it",
			ranges: []testutil.Range{{Position: 200, Interval: 50}, {Position: 0, Interval: 50}},
			minPos: 50,
			maxPos: 250,
			want:   []GapInfo{{StartPos: 50, EndPos: 200}},
		},
		{
			name:   "gap after the window is left out",
			ranges: []testutil.Range{{Position: 400, Interval: 50}, {Position: 300, Interval: 50}, {Position: 100, Interval: 100}},
			minPos: 100,
			maxPos: 400,
			want:   []GapInfo{{StartPos: 200, EndPos: 300}},
		},
		{
			name:   "first range starts after the window",
			ranges: []testutil.Range{{Position: 500, Interval: 50}, {Position: 400, Interval: 50}},
			minPos: 100,
			maxPos: 300,
			want:   []GapInfo{{StartPos: 100, EndPos: 400}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := newScriptedService(&testutil.FakeRangesClient{Ranges: map[string][]testutil.Range{"db.a": tt.ranges}})

			gaps, err := svc.FindGaps(context.Background(), "db.a", tt.minPos, tt.maxPos, 50)
			require.NoError(t, err)
			assert.Equal(t, tt.want, gaps)
		})
	}
}

func TestWithProcessedRanges(t *testing.T) {
	t.Run("answers every lookup from one query", func(t *testing.T) {
		client := &testutil.FakeRangesClient{Ranges: map[string][]testutil.Range{
			"db.a": {{Position: 300, Interval: 100}, {Position: 100, Interval: 100}},
			"db.b": {{Position: 40, Interval: 20}},
		}}
		svc := newScriptedService(client)

		ctx, err := WithProcessedRanges(context.Background(), svc, []string{"db.a", "db.b", "db.empty"})
		require.NoError(t, err)

		client.Ranges = map[string][]testutil.Range{"db.a": {{Position: 0, Interval: 9000}}}

		next, err := svc.GetNextUnprocessedPosition(ctx, "db.a")
		require.NoError(t, err)
		assert.Equal(t, uint64(400), next)

		gaps, err := svc.FindGaps(ctx, "db.a", 100, 400, 100)
		require.NoError(t, err)
		assert.Equal(t, []GapInfo{{StartPos: 200, EndPos: 300}}, gaps)

		first, err := svc.GetFirstPosition(ctx, "db.b")
		require.NoError(t, err)
		assert.Equal(t, uint64(40), first)

		next, err = svc.GetNextUnprocessedPosition(ctx, "db.empty")
		require.NoError(t, err)
		assert.Zero(t, next)

		assert.Equal(t, 1, client.Queries)
	})

	t.Run("queries a model that was not read", func(t *testing.T) {
		client := &testutil.FakeRangesClient{Ranges: map[string][]testutil.Range{"db.a": {{Position: 100, Interval: 100}}}}
		svc := newScriptedService(client)

		ctx, err := WithProcessedRanges(context.Background(), svc, []string{"db.b"})
		require.NoError(t, err)

		next, err := svc.GetNextUnprocessedPosition(ctx, "db.a")
		require.NoError(t, err)
		assert.Equal(t, uint64(200), next)
	})

	t.Run("leaves out IDs the admin table cannot hold", func(t *testing.T) {
		client := &testutil.FakeRangesClient{Ranges: map[string][]testutil.Range{"db.a": {{Position: 100, Interval: 100}}}}
		svc := newScriptedService(client)

		ctx, err := WithProcessedRanges(context.Background(), svc, []string{"db.a", "lake.ns.blocks"})
		require.NoError(t, err)

		next, err := svc.GetNextUnprocessedPosition(ctx, "db.a")
		require.NoError(t, err)
		assert.Equal(t, uint64(200), next)

		_, err = svc.GetNextUnprocessedPosition(ctx, "lake.ns.blocks")
		require.ErrorIs(t, err, modelid.ErrInvalid)
	})

	t.Run("returns the read error", func(t *testing.T) {
		svc := newScriptedService(&scriptedClient{
			queryManyFns: []func(dest any) error{func(_ any) error { return errInjected }},
		})

		_, err := WithProcessedRanges(context.Background(), svc, []string{"db.a"})
		require.ErrorIs(t, err, errInjected)
	})
}
