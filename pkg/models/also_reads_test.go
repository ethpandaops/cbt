package models

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ethpandaops/cbt/pkg/clickhouse"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startModels loads models from file name to content, with "raw" and "analytics" as the default databases.
func startModels(t *testing.T, externals, transformations map[string]string, overrides map[string]*Override) (*service, error) {
	t.Helper()

	write := func(files map[string]string) string {
		dir := t.TempDir()
		for name, content := range files {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600))
		}

		return dir
	}

	svc, err := NewService(logrus.New(), &Config{
		External:       ExternalConfig{Paths: []string{write(externals)}, DefaultDatabase: "raw"},
		Transformation: TransformationConfig{Paths: []string{write(transformations)}, DefaultDatabase: "analytics"},
		Overrides:      overrides,
	}, &clickhouse.Config{})
	require.NoError(t, err)

	s, ok := svc.(*service)
	require.True(t, ok)

	err = s.Start()

	return s, err
}

// externalBlocks is an external model without a visibility.
var externalBlocks = externalWith("blocks", "") //nolint:gochecknoglobals // Shared fixture

// externalWith is an external model with an extra frontmatter line.
func externalWith(table, extra string) string {
	return "---\ntable: " + table + "\n" + extra + "\ninterval:\n  type: block\ncache:\n  incremental_scan_interval: 10s\n  full_scan_interval: 5m\n---\nSELECT 1 AS min, 2 AS max"
}

// incrementalModel is an incremental transformation of the given interval type, with extra frontmatter lines.
func incrementalModel(table, intervalType, extra string) string {
	return "---\ntype: incremental\ntable: " + table + "\ninterval:\n  type: " + intervalType +
		"\n  max: 10\nschedules:\n  forwardfill: \"@every 1m\"\n" + extra + "\n---\nSELECT 1"
}

func TestAlsoReadsStaysOutOfTheGraph(t *testing.T) {
	externals := map[string]string{"blocks.sql": externalBlocks}
	labels := "type: scheduled\ntable: labels\nschedule: \"@every 1h\"\nexec: \"true\"\n"
	disabled := false

	// daily reads a model that depends on it, one with another interval type and one that is disabled.
	s, err := startModels(t, externals, map[string]string{
		"daily.sql":  incrementalModel("daily", "block", "dependencies: [\"{{external}}.blocks\"]\nalso_reads: [\"{{transformation}}.weekly\", \"{{transformation}}.slots\", \"{{transformation}}.off\", \"raw.blocks\"]"),
		"weekly.sql": incrementalModel("weekly", "block", "dependencies: [\"{{transformation}}.daily\"]"),
		"slots.sql":  incrementalModel("slots", "slot", "dependencies: [\"{{transformation}}.labels\"]"),
		"off.sql":    incrementalModel("off", "block", "dependencies: [\"{{external}}.blocks\"]"),
		"labels.yml": labels + "also_reads: [\"{{transformation}}.daily\"]\n",
	}, map[string]*Override{"off": {Enabled: &disabled}})
	require.NoError(t, err)

	assert.Equal(t, []string{"raw.blocks"}, s.GetDAG().GetDependencies("analytics.daily"))
	assert.Equal(t, []string{"analytics.weekly"}, s.GetDAG().GetDependents("analytics.daily"))
	assert.Empty(t, s.GetDAG().GetDependencies("analytics.labels"))
}

// A model runs even when only some models are loaded and one it reads isn't among them.
func TestAlsoReadsMayNameAnUnloadedModel(t *testing.T) {
	s, err := startModels(t, map[string]string{"blocks.sql": externalBlocks}, map[string]string{
		"daily.sql": incrementalModel("daily", "block", "dependencies: [\"{{external}}.blocks\"]\nalso_reads: [\"{{transformation}}.labels\"]"),
	}, nil)
	require.NoError(t, err)
	assert.Len(t, s.GetDAG().GetTransformationNodes(), 1)
}
