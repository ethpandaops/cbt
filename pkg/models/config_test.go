package models

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestConfigValidate_OverridesPaths(t *testing.T) {
	dir := t.TempDir()
	first := filepath.Join(dir, "first.yaml")
	second := filepath.Join(dir, "second.yaml")

	require.NoError(t, os.WriteFile(first, []byte(`
models:
  overrides:
    analytics.a:
      enabled: false
    analytics.b:
      enabled: false
`), 0o600))
	require.NoError(t, os.WriteFile(second, []byte(`
models:
  overrides:
    analytics.b:
      enabled: true
`), 0o600))

	enabled := true
	config := Config{
		OverridesPaths: []string{first, second},
		Overrides: map[string]*Override{
			"analytics.a": {Enabled: &enabled},
			"analytics.c": {Enabled: &enabled},
		},
	}

	require.NoError(t, config.Validate())
	require.Len(t, config.Overrides, 3)
	assert.False(t, config.Overrides["analytics.a"].IsDisabled(), "inline entry replaces the file's")
	assert.False(t, config.Overrides["analytics.b"].IsDisabled(), "a later file replaces an earlier one")
	assert.False(t, config.Overrides["analytics.c"].IsDisabled())
}

func TestConfigValidate_OverridesPathsMissingFile(t *testing.T) {
	config := Config{OverridesPaths: []string{filepath.Join(t.TempDir(), "missing.yaml")}}

	require.ErrorContains(t, config.Validate(), "missing.yaml")
}

func TestConfigValidate_OverridesPathsRejectsWrongShape(t *testing.T) {
	tests := map[string]struct {
		content string
		err     error
	}{
		"overrides without models": {content: "overrides:\n  analytics.a:\n    enabled: false\n", err: ErrOverridesFileShape},
		"misspelled key":           {content: "models:\n  override:\n    analytics.a:\n      enabled: false\n", err: ErrOverridesFileShape},
		"empty file":               {content: "", err: ErrOverridesFileShape},
		"entry without a value":    {content: "models:\n  overrides:\n    analytics.a:\n", err: ErrOverridesFileEmptyEntry},
		"misspelled field":         {content: "models:\n  overrides:\n    analytics.a:\n      enabld: false\n", err: ErrOverridesFileUnknownField},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "overrides.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tt.content), 0o600))

			config := Config{OverridesPaths: []string{path}}
			require.ErrorIs(t, config.Validate(), tt.err)
		})
	}
}

func TestConfigValidate_OverridesPathsAllowsEmptySection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "overrides.yaml")
	require.NoError(t, os.WriteFile(path, []byte("models:\n  overrides: {}\n"), 0o600))

	config := Config{OverridesPaths: []string{path}}
	require.NoError(t, config.Validate())
	assert.Empty(t, config.Overrides)
}

func TestConfigValidate_OverridesPathsMergesFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "overrides.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
models:
  overrides:
    analytics.a:
      enabled: false
    analytics.b:
      config:
        schedule: "@every 1m"
    analytics.c:
      enabled: false
`), 0o600))

	var inline map[string]*Override
	require.NoError(t, yaml.Unmarshal([]byte(`
analytics.a:
  config:
    schedule: "@every 5m"
analytics.b:
  enabled: false
analytics.c:
`), &inline))

	config := Config{OverridesPaths: []string{path}, Overrides: inline}
	require.NoError(t, config.Validate())

	a := config.Overrides["analytics.a"]
	assert.True(t, a.IsDisabled(), "an inline entry with only config keeps the file's enabled: false")
	require.NoError(t, a.ResolveConfig(TypeTransformation))
	assert.Equal(t, "@every 5m", *a.Config.(*TransformationOverride).Schedule)

	b := config.Overrides["analytics.b"]
	assert.True(t, b.IsDisabled())
	require.NoError(t, b.ResolveConfig(TypeTransformation))
	assert.Equal(t, "@every 1m", *b.Config.(*TransformationOverride).Schedule, "an inline entry without config keeps the file's")

	assert.True(t, config.Overrides["analytics.c"].IsDisabled(), "an inline entry with no value keeps the file's")
}
