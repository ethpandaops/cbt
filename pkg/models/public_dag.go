package models

import (
	"errors"
	"slices"

	"github.com/ethpandaops/cbt/pkg/models/transformation"
	"github.com/ethpandaops/cbt/pkg/models/visibility"
)

// ErrModelNotVisible is returned for a model that is private or doesn't exist.
var ErrModelNotVisible = errors.New("model not found")

// publicDAG hides private models. It implements every method itself instead of embedding
// DAGReader, so a method added to the interface can't pass private models through.
type publicDAG struct {
	dag DAGReader
}

var _ DAGReader = (*publicDAG)(nil)

// PublicDAG returns a view of the graph without its private models. They look the same as models that don't exist.
func PublicDAG(dag DAGReader) DAGReader {
	return &publicDAG{dag: dag}
}

func (d *publicDAG) GetNode(id string) (Node, error) {
	node, err := d.dag.GetNode(id)
	if err != nil || !isPublic(node) {
		return Node{}, ErrModelNotVisible
	}

	return node, nil
}

func (d *publicDAG) GetTransformationNode(id string) (Transformation, error) {
	model, err := d.dag.GetTransformationNode(id)
	if err != nil || model.GetConfig().Visibility == visibility.Private {
		return nil, ErrModelNotVisible
	}

	return model, nil
}

func (d *publicDAG) GetExternalNode(id string) (External, error) {
	model, err := d.dag.GetExternalNode(id)
	if err != nil || model.GetConfig().Visibility == visibility.Private {
		return nil, ErrModelNotVisible
	}

	return model, nil
}

func (d *publicDAG) GetDependencies(id string) []string {
	return d.neighbors(id, d.dag.GetDependencies)
}

func (d *publicDAG) GetStructuredDependencies(id string) []transformation.Dependency {
	if d.isHidden(id) {
		return nil
	}

	deps := d.dag.GetStructuredDependencies(id)
	visible := make([]transformation.Dependency, 0, len(deps))

	for _, dep := range deps {
		if dep.IsGroup {
			dep.GroupDeps = d.visible(dep.GroupDeps)
			if len(dep.GroupDeps) == 0 {
				continue
			}
		} else if d.isHidden(dep.SingleDep) {
			continue
		}

		visible = append(visible, dep)
	}

	return visible
}

func (d *publicDAG) GetDependents(id string) []string {
	return d.neighbors(id, d.dag.GetDependents)
}

func (d *publicDAG) GetAllDependencies(id string) []string {
	return d.neighbors(id, d.dag.GetAllDependencies)
}

func (d *publicDAG) GetAllDependents(id string) []string {
	return d.neighbors(id, d.dag.GetAllDependents)
}

func (d *publicDAG) GetTransformationNodes() []Transformation {
	return slices.DeleteFunc(slices.Clone(d.dag.GetTransformationNodes()), func(model Transformation) bool {
		return model.GetConfig().Visibility == visibility.Private
	})
}

func (d *publicDAG) GetExternalNodes() []Node {
	return slices.DeleteFunc(slices.Clone(d.dag.GetExternalNodes()), func(node Node) bool { return !isPublic(node) })
}

func (d *publicDAG) IsPathBetween(from, to string) bool {
	return !d.isHidden(from) && !d.isHidden(to) && d.dag.IsPathBetween(from, to)
}

func (d *publicDAG) neighbors(id string, get func(string) []string) []string {
	if d.isHidden(id) {
		return nil
	}

	return d.visible(get(id))
}

func (d *publicDAG) visible(ids []string) []string {
	return slices.DeleteFunc(slices.Clone(ids), d.isHidden)
}

func (d *publicDAG) isHidden(id string) bool {
	_, err := d.GetNode(id)

	return err != nil
}

func isPublic(node Node) bool {
	switch model := node.Model.(type) {
	case Transformation:
		return model.GetConfig().Visibility != visibility.Private
	case External:
		return model.GetConfig().Visibility != visibility.Private
	default:
		return false
	}
}
