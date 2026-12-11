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
	// ErrOverridesFileUnknownField is returned when an overrides file entry has
	// a field other than enabled and config.
	ErrOverridesFileUnknownField = errors.New("overrides file entry has an unknown field")
)

// Config represents the complete coordinator configuration
type Config struct {
	External       ExternalConfig       `yaml:"external"`
	Transformation TransformationConfig `yaml:"transformations"`
	Overrides      map[string]*Override `yaml:"overrides,omitempty"`
	// OverridesPaths lists YAML files whose models.overrides entries are added
	// to Overrides, so a model repository can ship its overrides next to its
	// models. For the same key, a later file's enabled and config replace an
	// earlier file's, and Overrides' replace them all; a field an entry leaves
	// out keeps the value from below.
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

// overridesFileFields is an overrides file's entries as plain maps, to check
// their field names, which Override's decoder ignores when unknown.
type overridesFileFields struct {
	Models struct {
		Overrides map[string]map[string]any `yaml:"overrides"`
	} `yaml:"models"`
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

		var fields overridesFileFields
		if err := yaml.Unmarshal(data, &fields); err != nil {
			return fmt.Errorf("parsing overrides file %s: %w", path, err)
		}

		for id, override := range *file.Models.Overrides {
			if override == nil {
				return fmt.Errorf("%w: %s in %s", ErrOverridesFileEmptyEntry, id, path)
			}

			for field := range fields.Models.Overrides[id] {
				if field != "enabled" && field != "config" {
					return fmt.Errorf("%w: %s.%s in %s", ErrOverridesFileUnknownField, id, field, path)
				}
			}

			merged[id] = mergeOverride(merged[id], override)
		}
	}

	for id, override := range c.Overrides {
		if override == nil {
			continue
		}

		merged[id] = mergeOverride(merged[id], override)
	}

	c.Overrides = merged

	return nil
}

// mergeOverride returns top with the fields it leaves out taken from base, so
// an entry that only sets config keeps a lower layer's enabled: false.
func mergeOverride(base, top *Override) *Override {
	if base == nil || top == nil {
		return top
	}

	merged := *top
	if merged.Enabled == nil {
		merged.Enabled = base.Enabled
	}

	if merged.rawConfig == nil {
		merged.rawConfig = base.rawConfig
	}

	return &merged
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
