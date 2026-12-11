package models

import (
	"errors"
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

var (
	// ErrOverridesFileShape is returned when an overrides file has no
	// models.overrides section.
	ErrOverridesFileShape = errors.New("overrides file has no models.overrides section")
	// ErrOverridesFileEmptyEntry is returned when an overrides file entry has no value.
	ErrOverridesFileEmptyEntry = errors.New("overrides file entry is empty")
)

// Config represents the complete coordinator configuration
type Config struct {
	External       ExternalConfig       `yaml:"external"`
	Transformation TransformationConfig `yaml:"transformations"`
	Overrides      map[string]*Override `yaml:"overrides,omitempty"`
	// OverridesPaths lists YAML files whose models.overrides entries are added
	// to Overrides, so a model repository can ship its overrides next to its
	// models. Later files replace earlier files' entries for the same model, and
	// entries in Overrides replace them all.
	OverridesPaths []string          `yaml:"overridesPaths,omitempty"`
	Env            map[string]string `yaml:"env,omitempty"`
}

// ExternalConfig defines configuration for external models
type ExternalConfig struct {
	Paths           []string `yaml:"paths"`
	DefaultCluster  string   `yaml:"defaultCluster"`
	DefaultDatabase string   `yaml:"defaultDatabase"`
}

// TransformationConfig defines configuration for transformation models
type TransformationConfig struct {
	Paths           []string `yaml:"paths"`
	DefaultDatabase string   `yaml:"defaultDatabase"`
}

// Validate validates and sets defaults for the configuration, and loads the
// overrides in OverridesPaths.
func (c *Config) Validate() error {
	c.External.SetDefaults()
	c.Transformation.SetDefaults()

	return c.loadOverridesPaths()
}

// overridesFile is the part of a config file that OverridesPaths reads. The
// pointer tells a missing section, such as a misspelled key, from an empty one.
type overridesFile struct {
	Models struct {
		Overrides *map[string]*Override `yaml:"overrides"`
	} `yaml:"models"`
}

func (c *Config) loadOverridesPaths() error {
	if len(c.OverridesPaths) == 0 {
		return nil
	}

	merged := make(map[string]*Override)

	for _, path := range c.OverridesPaths {
		data, err := os.ReadFile(path) //nolint:gosec // Operator-configured overrides file
		if err != nil {
			return fmt.Errorf("reading overrides file %s: %w", path, err)
		}

		var file overridesFile
		if err := yaml.Unmarshal(data, &file); err != nil {
			return fmt.Errorf("parsing overrides file %s: %w", path, err)
		}

		if file.Models.Overrides == nil {
			return fmt.Errorf("%w: %s", ErrOverridesFileShape, path)
		}

		for id, override := range *file.Models.Overrides {
			if override == nil {
				return fmt.Errorf("%w: %s in %s", ErrOverridesFileEmptyEntry, id, path)
			}

			merged[id] = override
		}
	}

	for id, override := range c.Overrides {
		merged[id] = override
	}

	c.Overrides = merged

	return nil
}

// SetDefaults sets default paths for external models
func (c *ExternalConfig) SetDefaults() {
	if len(c.Paths) == 0 {
		c.Paths = []string{"models/external"}
	}
}

// SetDefaults sets default paths for transformation models
func (c *TransformationConfig) SetDefaults() {
	if len(c.Paths) == 0 {
		c.Paths = []string{"models/transformations"}
	}
}
