package cmd

import (
	"bytes"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVisibilityReadsDefaultPaths(t *testing.T) {
	restoreSeams(t)
	t.Chdir(t.TempDir())

	require.NoError(t, os.MkdirAll("models/external", 0o750))
	require.NoError(t, os.WriteFile("models/external/example.sql",
		[]byte("---\ndatabase: raw\ntable: example\nvisibility: private\ninterval:\n  type: slot\ncache:\n  incremental_scan_interval: 10s\n  full_scan_interval: 1h\n---\nSELECT 0 AS min, 1 AS max\n"), 0o600))
	require.NoError(t, os.WriteFile("config.yaml", nil, 0o600))

	var out bytes.Buffer

	rootCmd.SetOut(&out)
	rootCmd.SetArgs([]string{"visibility"})
	t.Cleanup(func() {
		rootCmd.SetOut(nil)
		rootCmd.SetArgs(nil)
	})

	require.NoError(t, rootCmd.Execute())
	assert.JSONEq(t, `[{"id": "raw.example", "type": "external", "visibility": "private"}]`, out.String())
}
