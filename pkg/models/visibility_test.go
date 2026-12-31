package models

import (
	"testing"

	"github.com/ethpandaops/cbt/pkg/clickhouse"
	"github.com/ethpandaops/cbt/pkg/models/visibility"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// loadVisibilities loads one model of each kind, all with the given extra YAML line, and returns the visibility of each.
func loadVisibilities(t *testing.T, line string, kinds ...string) (map[string]visibility.Visibility, error) {
	t.Helper()

	incremental := "type: incremental\ninterval:\n  type: slot\n  max: 10\nschedules:\n  forwardfill: \"@every 1m\"\ndependencies: [\"{{external}}.base\"]\n"
	scheduled := "type: scheduled\nschedule: \"@every 1h\"\n"
	external := "interval:\n  type: slot\ncache:\n  incremental_scan_interval: 1m\n  full_scan_interval: 1h\n"

	externalDir, transformationDir := t.TempDir(), t.TempDir()
	writeFile(t, externalDir, "base.sql", "---\ntable: base\n"+external+"---\nSELECT 1")

	for _, kind := range kinds {
		header := "table: " + kind + "\n" + line + "\n"

		switch kind {
		case "external":
			writeFile(t, externalDir, kind+".sql", "---\n"+header+external+"---\nSELECT 1")
		case "incremental_sql":
			writeFile(t, transformationDir, kind+".sql", "---\n"+header+incremental+"---\nSELECT 1")
		case "incremental_exec":
			writeFile(t, transformationDir, kind+".yml", header+incremental+"exec: \"true\"\n")
		case "scheduled_sql":
			writeFile(t, transformationDir, kind+".sql", "---\n"+header+scheduled+"---\nSELECT 1")
		case "scheduled_exec":
			writeFile(t, transformationDir, kind+".yaml", header+scheduled+"exec: \"true\"\n")
		}
	}

	svc, err := NewService(newTestLogger(), &Config{
		External:       ExternalConfig{Paths: []string{externalDir}, DefaultDatabase: "db"},
		Transformation: TransformationConfig{Paths: []string{transformationDir}, DefaultDatabase: "db"},
	}, &clickhouse.Config{})
	require.NoError(t, err)

	if err := svc.Start(); err != nil {
		return nil, err
	}

	got := make(map[string]visibility.Visibility)

	for _, node := range svc.GetDAG().GetExternalNodes() {
		model, ok := node.Model.(External)
		require.True(t, ok)

		config := model.GetConfig()
		got[config.Table] = config.Visibility
	}

	for _, model := range svc.GetDAG().GetTransformationNodes() {
		got[model.GetConfig().Table] = model.GetConfig().Visibility
	}

	return got, nil
}

func TestModelVisibility(t *testing.T) {
	kinds := []string{"external", "incremental_sql", "incremental_exec", "scheduled_sql", "scheduled_exec"}

	for line, want := range map[string]visibility.Visibility{
		"":                    visibility.Public,
		"visibility: public":  visibility.Public,
		"visibility: private": visibility.Private,
	} {
		t.Run("valid "+line, func(t *testing.T) {
			got, err := loadVisibilities(t, line, kinds...)
			require.NoError(t, err)
			assert.Len(t, got, len(kinds)+1)

			for _, kind := range kinds {
				assert.Equal(t, want, got[kind], kind)
			}

			assert.Equal(t, visibility.Public, got["base"])
		})
	}

	for _, line := range []string{
		"visibility: Private",
		"visibility: hidden",
		"visibility: true",
		"visibility: [private]",
		"visibility: \"\"",
		"visibility: # private",
		"visibility: null",
		"visiblity: private",
		"Visibility: private",
	} {
		for _, kind := range kinds {
			t.Run("invalid "+line+" "+kind, func(t *testing.T) {
				_, err := loadVisibilities(t, line, kind)
				require.ErrorContains(t, err, kind+".")
			})
		}
	}
}

// A public model that reads a private one stays public.
func TestVisibilityIsNotInherited(t *testing.T) {
	externalDir, transformationDir := t.TempDir(), t.TempDir()
	writeFile(t, externalDir, "secret.sql", "---\ntable: secret\nvisibility: private\ninterval:\n  type: slot\ncache:\n  incremental_scan_interval: 1m\n  full_scan_interval: 1h\n---\nSELECT 1")
	writeFile(t, transformationDir, "reader.sql", "---\ntable: reader\ntype: scheduled\nschedule: \"@every 1h\"\ndependencies: [\"{{external}}.secret\"]\n---\nSELECT 1")

	svc, err := NewService(newTestLogger(), &Config{
		External:       ExternalConfig{Paths: []string{externalDir}, DefaultDatabase: "db"},
		Transformation: TransformationConfig{Paths: []string{transformationDir}, DefaultDatabase: "db"},
	}, &clickhouse.Config{})
	require.NoError(t, err)
	require.NoError(t, svc.Start())

	reader, err := svc.GetDAG().GetTransformationNode("db.reader")
	require.NoError(t, err)
	assert.Equal(t, visibility.Public, reader.GetConfig().Visibility)
}

// Only the first document of a YAML model is read, so a mark in a second one would be lost.
func TestVisibilityInASecondDocumentIsRejected(t *testing.T) {
	model := "type: scheduled\ntable: a\nschedule: \"@every 1h\"\nexec: \"true\"\n"

	_, err := NewTransformation([]byte("---\n"+model), "a.yml")
	require.NoError(t, err)

	_, err = NewTransformation([]byte(model+"---\nvisibility: private\n"), "a.yml")
	require.ErrorIs(t, err, visibility.ErrMultipleDocuments)
}
