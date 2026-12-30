package models

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ethpandaops/cbt/pkg/clickhouse"
	"github.com/sirupsen/logrus"
)

const (
	visibilityPublic  = "public"
	visibilityPrivate = "private"

	// privateDatabasePrefix is put before the database of a private transformation.
	privateDatabasePrefix = "private_"
)

var (
	// ErrInvalidVisibility is returned for a visibility a model can't have
	ErrInvalidVisibility = errors.New("invalid visibility")
	// ErrPublicReasonRequired is returned when a model is forced public without saying why
	ErrPublicReasonRequired = errors.New("visibility: public needs a public_reason")
	// ErrUnknownAlsoRead is returned when an also_reads entry names no model
	ErrUnknownAlsoRead = errors.New("also_reads names a model that does not exist")
	// ErrNothingPrivate is returned when a model is forced public but reads nothing private
	ErrNothingPrivate = errors.New("visibility: public is only for a model that reads a private one")
)

// ModelVisibility is the resolved visibility of a model.
type ModelVisibility struct {
	ID         string `json:"id"` // Before a private transformation moves to its private database
	Type       Type   `json:"type"`
	Visibility string `json:"visibility"`
	// PublicReason is set on a model that is public although it reads private ones.
	PublicReason string `json:"public_reason,omitempty"`
	// PrivateReads are the private models this one reads.
	PrivateReads []string `json:"private_reads,omitempty"`
}

// Visibilities loads the configured models and returns the visibility of each, sorted by ID. Overrides don't affect it.
// It needs every model: an also_reads entry that names none is an error, since the model's visibility may depend on it.
func Visibilities(log logrus.FieldLogger, cfg *Config) ([]ModelVisibility, error) {
	s := &service{config: cfg, log: log, dag: NewDependencyGraph()}
	s.templateEngine = NewTemplateEngine(&clickhouse.Config{}, s.dag, cfg.Env)

	if err := s.Start(); err != nil {
		return nil, err
	}

	if len(s.unknownReads) > 0 {
		return nil, fmt.Errorf("%w: %s also_reads %s", ErrUnknownAlsoRead, s.unknownReads[0][0], s.unknownReads[0][1])
	}

	return s.visibilities, nil
}

// resolveVisibilities works out which models are private: those marked private, and every transformation that reads a
// private model, unless it is forced public. Readers of a model that is forced public don't inherit through it.
func (s *service) resolveVisibilities() error {
	private, err := s.markedPrivate()
	if err != nil {
		return err
	}

	reads := make(map[string][]string, len(s.transformationModels))

	for _, model := range s.transformationModels {
		if reader, ok := model.GetHandler().(interface {
			GetFlattenedDependencies() []string
			GetAlsoReads() []string
		}); ok {
			reads[model.GetID()] = slices.Concat(reader.GetFlattenedDependencies(), reader.GetAlsoReads())
		}
	}

	// also_reads may form cycles, so repeat until nothing changes instead of walking the graph.
	for changed := true; changed; {
		changed = false

		for _, model := range s.transformationModels {
			id := model.GetID()
			if !private[id] && model.GetConfig().Visibility != visibilityPublic && len(privateReads(id, reads[id], private)) > 0 {
				private[id] = true
				changed = true
			}
		}
	}

	for _, model := range s.externalModels {
		s.visibilities = append(s.visibilities, newModelVisibility(model.GetID(), TypeExternal, private, nil))
	}

	for _, model := range s.transformationModels {
		visibility := newModelVisibility(model.GetID(), TypeTransformation, private, reads[model.GetID()])
		visibility.PublicReason = strings.TrimSpace(model.GetConfig().PublicReason)

		if err := visibility.validateForced(model.GetConfig().Visibility == visibilityPublic); err != nil {
			return err
		}

		s.visibilities = append(s.visibilities, visibility)
	}

	slices.SortFunc(s.visibilities, func(a, b ModelVisibility) int { return strings.Compare(a.ID, b.ID) })

	return nil
}

// markedPrivate returns the models marked private, and an error for a mark that a model can't have.
func (s *service) markedPrivate() (map[string]bool, error) {
	private := make(map[string]bool)

	for _, model := range s.externalModels {
		config := model.GetConfig()

		switch config.Visibility {
		case "":
		case visibilityPrivate:
			private[config.GetID()] = true
		default:
			return nil, fmt.Errorf("%w: external model %s has %q, want %q or none", ErrInvalidVisibility, config.GetID(), config.Visibility, visibilityPrivate)
		}
	}

	for _, model := range s.transformationModels {
		switch mark := model.GetConfig().Visibility; mark {
		case "", visibilityPublic:
		case visibilityPrivate:
			private[model.GetID()] = true
		default:
			return nil, fmt.Errorf("%w: %s has %q, want %q, %q or none", ErrInvalidVisibility, model.GetID(), mark, visibilityPrivate, visibilityPublic)
		}
	}

	return private, nil
}

// privateReads returns the private models among those that id reads, sorted.
func privateReads(id string, reads []string, private map[string]bool) []string {
	var found []string

	for _, read := range reads {
		if private[read] && read != id && !slices.Contains(found, read) {
			found = append(found, read)
		}
	}

	slices.Sort(found)

	return found
}

func newModelVisibility(id string, modelType Type, private map[string]bool, reads []string) ModelVisibility {
	visibility := visibilityPublic
	if private[id] {
		visibility = visibilityPrivate
	}

	return ModelVisibility{ID: id, Type: modelType, Visibility: visibility, PrivateReads: privateReads(id, reads, private)}
}

// validateForced checks that a model is forced public only for a reason, and only when it would be private otherwise.
func (v *ModelVisibility) validateForced(forced bool) error {
	switch {
	case forced && v.PublicReason == "":
		return fmt.Errorf("%w: %s", ErrPublicReasonRequired, v.ID)
	case forced && len(v.PrivateReads) == 0:
		return fmt.Errorf("%w: %s", ErrNothingPrivate, v.ID)
	case !forced && v.PublicReason != "":
		return fmt.Errorf("%w: %s has a public_reason without visibility: %s", ErrInvalidVisibility, v.ID, visibilityPublic)
	}

	return nil
}

// movePrivateModels gives every private transformation its private database, and points its readers there.
func (s *service) movePrivateModels(transformations []Transformation) {
	moved := make(map[string]string)

	for _, visibility := range s.visibilities {
		if visibility.Type == TypeTransformation && visibility.Visibility == visibilityPrivate {
			moved[visibility.ID] = privateDatabasePrefix + visibility.ID
		}
	}

	if len(moved) == 0 {
		return
	}

	for _, model := range transformations {
		if _, ok := moved[model.GetID()]; ok {
			config := model.GetConfig()
			config.Database = privateDatabasePrefix + config.Database
		}

		if reader, ok := model.GetHandler().(interface{ MoveReads(moved map[string]string) }); ok {
			reader.MoveReads(moved)
		}
	}
}
