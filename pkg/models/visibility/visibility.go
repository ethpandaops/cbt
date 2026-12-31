// Package visibility defines who may see a model.
package visibility

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"gopkg.in/yaml.v3"
)

// Visibility is who may see a model.
type Visibility string

const (
	// Public models are visible to everyone.
	Public Visibility = "public"
	// Private models are visible only to people who may see private models.
	Private Visibility = "private"
)

var (
	// ErrInvalid is returned for a visibility that is neither public nor private.
	ErrInvalid = errors.New("visibility must be public or private")
	// ErrMultipleDocuments is returned for YAML with a second document, whose keys would be ignored.
	ErrMultipleDocuments = errors.New("model has more than one YAML document")
)

// Parse returns the visibility in a model's YAML, or Public when the key is absent.
// A key without a value is an error, which decoding into a string would miss.
func Parse(data []byte) (Visibility, error) {
	var model struct {
		Visibility yaml.Node `yaml:"visibility"`
	}

	decoder := yaml.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(&model); err != nil {
		return "", fmt.Errorf("failed to parse visibility: %w", err)
	}

	if err := decoder.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		return "", ErrMultipleDocuments
	}

	if model.Visibility.IsZero() {
		return Public, nil
	}

	var v Visibility
	if err := model.Visibility.Decode(&v); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalid, err)
	}

	if v != Public && v != Private {
		return "", fmt.Errorf("%w: got %q", ErrInvalid, v)
	}

	return v, nil
}
