package models

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
