package models

import (
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	onBlocks  = "dependencies: [\"{{external}}.blocks\"]"
	forced    = "\nvisibility: public\npublic_reason: daily totals only"
	readsFrom = "\n---\nSELECT * FROM "
)

func dependsOn(models ...string) string {
	return "dependencies:\n  - " + strings.Join(models, "\n  - ")
}

func databases(s *service) map[string]string {
	got := make(map[string]string)
	for _, model := range s.GetDAG().GetTransformationNodes() {
		got[model.GetConfig().Table] = model.GetConfig().Database
	}

	return got
}

func TestVisibilityIsInherited(t *testing.T) {
	secret := externalWith("secret", "visibility: private")

	s, err := startModels(t, map[string]string{"blocks.sql": externalBlocks, "secret.sql": secret}, map[string]string{
		"plain.sql":        incrementalModel("plain", "block", onBlocks),
		"child.sql":        incrementalModel("child", "block", dependsOn(`"{{external}}.secret"`)),
		"grandchild.sql":   incrementalModel("grandchild", "block", dependsOn(`"{{transformation}}.child"`)),
		"one_of_two.sql":   incrementalModel("one_of_two", "block", dependsOn(`"{{external}}.blocks"`, `"{{external}}.secret"`)),
		"either.sql":       incrementalModel("either", "block", dependsOn(`["{{transformation}}.plain", "{{transformation}}.child"]`)),
		"other_unit.sql":   incrementalModel("other_unit", "slot", dependsOn(`"{{transformation}}.labels"`)+"\nalso_reads: [\"{{transformation}}.child\"]"),
		"totals.sql":       incrementalModel("totals", "block", dependsOn(`"{{transformation}}.grandchild"`)+forced),
		"after_totals.sql": incrementalModel("after_totals", "block", dependsOn(`"{{transformation}}.totals"`)),
		"totals_and.sql":   incrementalModel("totals_and", "block", dependsOn(`"{{transformation}}.totals"`, `"{{transformation}}.child"`)),
		"marked.sql":       incrementalModel("marked", "block", onBlocks+"\nvisibility: private"),
		"labels.yml":       "type: scheduled\ntable: labels\nschedule: \"@every 1h\"\nexec: \"true\"\n",
		"report.yml":       "type: scheduled\ntable: report\nschedule: \"@every 1h\"\nexec: \"true\"\ndependencies: [\"{{transformation}}.marked\"]\n",
	}, nil)
	require.NoError(t, err)

	assert.Equal(t, map[string]string{
		"plain":        "analytics",
		"child":        "private_analytics",
		"grandchild":   "private_analytics",
		"one_of_two":   "private_analytics",
		"either":       "private_analytics",
		"other_unit":   "private_analytics",
		"totals":       "analytics",
		"after_totals": "analytics",
		"totals_and":   "private_analytics",
		"marked":       "private_analytics",
		"labels":       "analytics",
		"report":       "private_analytics",
	}, databases(s))
	assert.Equal(t, []string{"private_analytics.child"}, s.GetDAG().GetDependencies("private_analytics.grandchild"))
	assert.Contains(t, s.visibilities, ModelVisibility{
		ID: "analytics.totals", Type: TypeTransformation, Visibility: "public",
		PublicReason: "daily totals only", PrivateReads: []string{"analytics.grandchild"},
	})
}

// Models that read each other through also_reads are private together.
func TestVisibilityFollowsAlsoReadsCycles(t *testing.T) {
	externals := map[string]string{"blocks.sql": externalBlocks}
	a := "dependencies: [\"{{external}}.blocks\"]\nalso_reads: [\"{{transformation}}.b\"]"

	s, err := startModels(t, externals, map[string]string{
		"a.sql": incrementalModel("a", "block", a),
		"b.sql": incrementalModel("b", "block", dependsOn(`"{{transformation}}.a"`)),
	}, nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"a": "analytics", "b": "analytics"}, databases(s))

	s, err = startModels(t, externals, map[string]string{
		"a.sql": incrementalModel("a", "block", a),
		"b.sql": incrementalModel("b", "block", dependsOn(`"{{transformation}}.a"`)+"\nvisibility: private"),
	}, nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"a": "private_analytics", "b": "private_analytics"}, databases(s))
}

// SQL finds the tables it reads through .dep, wherever they are and whether or not they run here.
func TestVisibilityMovesReadsInSQL(t *testing.T) {
	disabled := false
	reader := "---\ntype: scheduled\ntable: totals\nschedule: \"@every 1h\"\n" + dependsOn(`"{{transformation}}.marked"`) +
		"\nalso_reads: [\"{{transformation}}.off\", \"{{transformation}}.plain\"]" + forced + readsFrom +
		`{{ index .dep "{{transformation}}" "marked" "helpers" "from" }}, {{ index .dep "{{transformation}}" "off" "helpers" "from" }}, ` +
		`{{ index .dep "{{transformation}}" "plain" "helpers" "from" }} INTO {{ .self.database }}`

	s, err := startModels(t, map[string]string{"blocks.sql": externalBlocks}, map[string]string{
		"marked.sql": incrementalModel("marked", "block", onBlocks+"\nvisibility: private"),
		"off.sql":    incrementalModel("off", "block", onBlocks+"\nvisibility: private"),
		"plain.sql":  incrementalModel("plain", "block", onBlocks),
		"totals.sql": reader,
	}, map[string]*Override{"off": {Enabled: &disabled}})
	require.NoError(t, err)

	model, err := s.GetDAG().GetTransformationNode("analytics.totals")
	require.NoError(t, err)

	sql, err := s.RenderTransformation(model, 0, 1, time.Unix(0, 0))
	require.NoError(t, err)
	assert.Equal(t, "SELECT * FROM `private_analytics`.`marked`, `private_analytics`.`off`, `analytics`.`plain` INTO analytics", sql)
}

// A script gets the database of each table it reads in its environment.
func TestVisibilityMovesReadsInScripts(t *testing.T) {
	s, err := startModels(t, map[string]string{"blocks.sql": externalBlocks}, map[string]string{
		"marked.sql": incrementalModel("marked", "block", onBlocks+"\nvisibility: private"),
		"plain.sql":  incrementalModel("plain", "block", onBlocks),
		"report.yml": "type: scheduled\ntable: report\nschedule: \"@every 1h\"\nexec: \"true\"\ndependencies: [\"{{transformation}}.plain\"]\nalso_reads: [\"{{transformation}}.marked\"]\n",
	}, nil)
	require.NoError(t, err)

	model, err := s.GetDAG().GetTransformationNode("private_analytics.report")
	require.NoError(t, err)

	env, err := s.GetTransformationEnvironmentVariables(model, 0, 1, time.Unix(0, 0))
	require.NoError(t, err)
	assert.Contains(t, *env, "SELF_DATABASE=private_analytics")
	assert.Contains(t, *env, "DEP_ANALYTICS_PLAIN_DATABASE=analytics")
	assert.Contains(t, *env, "DEP_PRIVATE_ANALYTICS_MARKED_DATABASE=private_analytics")
}

func TestInvalidVisibilityIsRejected(t *testing.T) {
	tests := []struct {
		name            string
		external, model string
		want            string
	}{
		{"unknown value", "", "visibility: hidden", `analytics.a has "hidden"`},
		{"misspelled key", "", "visiblity: private", "field visiblity not found"},
		{"misspelled key on an external", "visiblity: private", "", "field visiblity not found"},
		{"blank value", "", "visibility:", "a.sql has no value"},
		{"empty value", "", `visibility: ""`, "a.sql has no value"},
		{"blank value on an external", "visibility: # private", "", "input.sql has no value"},
		{"public external", "visibility: public", "", `external model raw.input has "public"`},
		{"forced without a reason", "visibility: private", "visibility: public", "needs a public_reason: analytics.a"},
		{"forced with a blank reason", "visibility: private", "visibility: public\npublic_reason: \" \"", "needs a public_reason: analytics.a"},
		{"forced without private reads", "", "visibility: public\npublic_reason: totals", "reads a private one: analytics.a"},
		{"reason alone", "visibility: private", "public_reason: totals", "analytics.a has a public_reason without"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := startModels(t, map[string]string{"input.sql": externalWith("input", tt.external)}, map[string]string{
				"a.sql": incrementalModel("a", "block", dependsOn(`"{{external}}.input"`)+"\n"+tt.model),
			}, nil)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// A network that disables a private input still keeps what is built from it private.
func TestVisibilityIgnoresOverrides(t *testing.T) {
	disabled := false
	files := map[string]string{
		"marked.sql": incrementalModel("marked", "block", onBlocks+"\nvisibility: private"),
		"reader.sql": incrementalModel("reader", "block", onBlocks+"\nalso_reads: [\"{{transformation}}.marked\"]"),
	}

	s, err := startModels(t, map[string]string{"blocks.sql": externalBlocks}, files, map[string]*Override{"marked": {Enabled: &disabled}})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"reader": "private_analytics"}, databases(s))
}

func TestVisibilities(t *testing.T) {
	s, err := startModels(t, map[string]string{"input.sql": externalWith("input", "visibility: private")}, map[string]string{
		"a.sql": incrementalModel("a", "block", dependsOn(`"{{external}}.input"`)),
	}, nil)
	require.NoError(t, err)

	got, err := Visibilities(logrus.New(), s.config)
	require.NoError(t, err)
	assert.Equal(t, []ModelVisibility{
		{ID: "analytics.a", Type: TypeTransformation, Visibility: "private", PrivateReads: []string{"raw.input"}},
		{ID: "raw.input", Type: TypeExternal, Visibility: "private"},
	}, got)
}

// Only some of the models may be loaded, so a private input of a forced public model may be missing.
func TestForcedPublicStartsWithoutItsPrivateInput(t *testing.T) {
	s, err := startModels(t, map[string]string{"blocks.sql": externalBlocks}, map[string]string{
		"totals.sql": incrementalModel("totals", "block", onBlocks+"\nalso_reads: [\"{{transformation}}.secret\"]"+forced),
	}, nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"totals": "analytics"}, databases(s))
}

func TestVisibilitiesNeedsEveryModel(t *testing.T) {
	s, err := startModels(t, map[string]string{"blocks.sql": externalBlocks}, map[string]string{
		"a.sql": incrementalModel("a", "block", onBlocks+"\nalso_reads: [\"{{transformation}}.lables\"]"),
	}, nil)
	require.NoError(t, err)

	_, err = Visibilities(logrus.New(), s.config)
	require.ErrorIs(t, err, ErrUnknownAlsoRead)
	require.ErrorContains(t, err, "analytics.a also_reads analytics.lables")
}
