package validation

import (
	"context"

	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/ethpandaops/cbt/pkg/models/transformation"
)

// WithProcessedRanges reads the processed ranges of model and all its dependencies at
// once and returns a context that answers the lookups of one validation from them.
// See admin.WithProcessedRanges for how long the context may be used.
func WithProcessedRanges(ctx context.Context, tracker admin.PositionTracker, model models.Transformation) (context.Context, error) {
	modelIDs := []string{model.GetID()}

	if provider, ok := model.GetHandler().(transformation.DependencyHandler); ok {
		modelIDs = append(modelIDs, provider.GetFlattenedDependencies()...)
	}

	return admin.WithProcessedRanges(ctx, tracker, modelIDs)
}
