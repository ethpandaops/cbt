// Package models provides template rendering functionality for model SQL transformations
package models

import (
	"bytes"
	"fmt"
	"maps"
	"strings"
	"text/template"
	"time"

	"github.com/Masterminds/sprig/v3"
	"github.com/ethpandaops/cbt/pkg/clickhouse"
	"github.com/ethpandaops/cbt/pkg/models/transformation"
)

// TemplateEngine provides template rendering with Sprig functions
type TemplateEngine struct {
	funcMap       template.FuncMap
	dag           *DependencyGraph
	clickhouseCfg *clickhouse.Config
	globalEnv     map[string]string
	readable      map[string]Node // Every model by ID, disabled ones included, for also_reads
}

// NewTemplateEngine creates a new template engine for rendering models
func NewTemplateEngine(clickhouseCfg *clickhouse.Config, dag *DependencyGraph, globalEnv map[string]string) *TemplateEngine {
	return &TemplateEngine{
		funcMap:       sprig.TxtFuncMap(),
		dag:           dag,
		clickhouseCfg: clickhouseCfg,
		globalEnv:     globalEnv,
	}
}

// setReadable sets the models that also_reads can name.
func (t *TemplateEngine) setReadable(externals []External, transformations []Transformation) {
	t.readable = make(map[string]Node, len(externals)+len(transformations))

	for _, model := range externals {
		t.readable[model.GetID()] = Node{NodeType: NodeTypeExternal, Model: model}
	}

	for _, model := range transformations {
		t.readable[model.GetID()] = Node{NodeType: NodeTypeTransformation, Model: model}
	}
}

// RenderTransformation renders a transformation model template with variables
func (t *TemplateEngine) RenderTransformation(model Transformation, position, interval uint64, startTime time.Time) (string, error) {
	variables, err := t.buildTransformationVariables(model, position, interval, startTime)
	if err != nil {
		return "", fmt.Errorf("failed to build variables: %w", err)
	}

	tmpl, err := template.New("model").Funcs(t.funcMap).Parse(model.GetValue())
	if err != nil {
		return "", fmt.Errorf("failed to parse template: %w", err)
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, variables); err != nil {
		return "", fmt.Errorf("failed to execute template: %w", err)
	}

	return buf.String(), nil
}

func (t *TemplateEngine) buildTransformationVariables(model Transformation, position, interval uint64, startTime time.Time) (map[string]any, error) {
	config := model.GetConfig()

	variables := t.buildBaseVariables(config, position, interval, startTime)

	deps, err := t.buildDependencyVariables(model)
	if err != nil {
		return nil, err
	}

	variables["dep"] = deps
	return variables, nil
}

// buildBaseVariables creates the base template variables
func (t *TemplateEngine) buildBaseVariables(config *transformation.Config, position, interval uint64, startTime time.Time) map[string]any {
	// Merge global and model-specific env vars (model-specific overrides global)
	mergedEnv := make(map[string]string)
	maps.Copy(mergedEnv, t.globalEnv)
	maps.Copy(mergedEnv, config.Env)

	return map[string]any{
		"clickhouse": map[string]any{
			"cluster":      t.clickhouseCfg.Cluster,
			"local_suffix": t.clickhouseCfg.LocalSuffix,
		},
		"self": map[string]any{
			"database": config.Database,
			"table":    config.Table,
			"interval": interval,
		},
		"task": map[string]any{
			"start": startTime.Unix(),
		},
		"bounds": map[string]any{
			"start": position,
			"end":   position + interval,
		},
		"env": mergedEnv,
	}
}

// buildDependencyVariables processes all dependencies and builds the dep variables
func (t *TemplateEngine) buildDependencyVariables(model Transformation) (map[string]any, error) {
	deps := map[string]any{}

	// Get dependencies from handler if it supports them
	handler := model.GetHandler()
	if handler == nil {
		return deps, nil
	}

	depProvider, ok := handler.(interface{ GetFlattenedDependencies() []string })
	if !ok {
		return deps, nil
	}

	// Helper function to add a dep entry
	addDepEntry := func(database, table string, data map[string]any) {
		db := map[string]any{}
		if existing, ok := deps[database].(map[string]any); ok {
			db = existing
		}
		db[table] = data
		deps[database] = db
	}

	// Get original dependencies to preserve placeholder mappings
	type origDepProvider interface {
		GetOriginalDependencies() []transformation.Dependency
	}

	var originalDeps []transformation.Dependency
	if origProvider, ok := handler.(origDepProvider); ok {
		originalDeps = origProvider.GetOriginalDependencies()
	}

	allDeps := depProvider.GetFlattenedDependencies()

	// Build mapping from resolved ID to original ID for placeholder tracking
	resolvedToOriginal := make(map[string]string)
	if len(originalDeps) > 0 {
		// Flatten original dependencies and match them to resolved dependencies
		idx := 0
		for _, origDep := range originalDeps {
			origIDs := origDep.GetAllDependencies()
			for _, origID := range origIDs {
				if idx < len(allDeps) {
					resolvedToOriginal[allDeps[idx]] = origID
					idx++
				}
			}
		}
	}

	// Process all dependencies
	for _, depID := range allDeps {
		originalID := resolvedToOriginal[depID]
		if originalID == "" {
			originalID = depID
		}
		if err := t.processSingleDependencyID(depID, originalID, addDepEntry); err != nil {
			return nil, err
		}
	}

	if reader, ok := handler.(interface {
		GetAlsoReads() []string
		GetOriginalAlsoReads() []string
	}); ok {
		originals := reader.GetOriginalAlsoReads()
		for i, id := range reader.GetAlsoReads() {
			if err := t.processNode(t.readable[id], id, originals[i], addDepEntry); err != nil {
				return nil, err
			}
		}
	}

	return deps, nil
}

// processSingleDependencyID processes a single dependency ID
func (t *TemplateEngine) processSingleDependencyID(depID, originalDep string, addDepEntry func(string, string, map[string]any)) error {
	dep, err := t.dag.GetNode(depID)
	if err != nil {
		return fmt.Errorf("failed to get dependency: %w", err)
	}

	return t.processNode(dep, depID, originalDep, addDepEntry)
}

// processNode adds the entries of a model that is read
func (t *TemplateEngine) processNode(dep Node, depID, originalDep string, addDepEntry func(string, string, map[string]any)) error {
	switch dep.NodeType {
	case NodeTypeTransformation:
		return t.processTransformationDependency(dep, depID, originalDep, addDepEntry)
	case NodeTypeExternal:
		return t.processExternalDependency(dep, depID, originalDep, addDepEntry)
	default:
		return nil
	}
}

// processTransformationDependency processes a transformation dependency
func (t *TemplateEngine) processTransformationDependency(dep Node, depID, originalDep string, addDepEntry func(string, string, map[string]any)) error {
	transformModel, ok := dep.Model.(Transformation)
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotTransformationModel, depID)
	}

	tConfig := transformModel.GetConfig()
	depData := map[string]any{
		"database": tConfig.Database,
		"table":    tConfig.Table,
		"helpers": map[string]any{
			"from": buildFromClause("", tConfig.Database, tConfig.Table, ""),
		},
	}

	// Add entry with resolved database
	addDepEntry(tConfig.Database, tConfig.Table, depData)

	// If original had a placeholder, also add entry with placeholder key
	if originalDep != depID && strings.Contains(originalDep, ".") {
		placeholderDB := strings.SplitN(originalDep, ".", 2)[0]
		addDepEntry(placeholderDB, tConfig.Table, depData)
	}

	return nil
}

// processExternalDependency processes an external dependency
func (t *TemplateEngine) processExternalDependency(dep Node, depID, originalDep string, addDepEntry func(string, string, map[string]any)) error {
	external, ok := dep.Model.(External)
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotExternalModel, depID)
	}

	eConfig := external.GetConfig()
	depData := map[string]any{
		"cluster":  eConfig.Cluster,
		"database": eConfig.Database,
		"table":    eConfig.Table,
		"helpers": map[string]any{
			"from": buildFromClause(eConfig.Cluster, eConfig.Database, eConfig.Table, t.clickhouseCfg.LocalSuffix),
		},
	}

	// Add entry with resolved database
	addDepEntry(eConfig.Database, eConfig.Table, depData)

	// If original had a placeholder, also add entry with placeholder key
	if originalDep != depID && strings.Contains(originalDep, ".") {
		placeholderDB := strings.SplitN(originalDep, ".", 2)[0]
		addDepEntry(placeholderDB, eConfig.Table, depData)
	}

	return nil
}

// GetTransformationEnvironmentVariables builds environment variables for transformation execution
func (t *TemplateEngine) GetTransformationEnvironmentVariables(model Transformation, position, interval uint64, startTime time.Time) (*[]string, error) {
	config := model.GetConfig()

	// Start with built-in environment variables
	env := []string{
		"CLICKHOUSE_URL=" + t.clickhouseCfg.URL,
		"SELF_DATABASE=" + config.Database,
		"SELF_TABLE=" + config.Table,
		fmt.Sprintf("TASK_START=%d", startTime.Unix()),
		fmt.Sprintf("TASK_MODEL=%s.%s", config.Database, config.Table),
		fmt.Sprintf("TASK_INTERVAL=%d", interval),
		fmt.Sprintf("BOUNDS_START=%d", position),
		fmt.Sprintf("BOUNDS_END=%d", position+interval),
	}

	if t.clickhouseCfg.Cluster != "" {
		env = append(env,
			"CLICKHOUSE_CLUSTER="+t.clickhouseCfg.Cluster,
			"CLICKHOUSE_LOCAL_SUFFIX="+t.clickhouseCfg.LocalSuffix)
	}

	// Add global custom environment variables
	for key, value := range t.globalEnv {
		env = append(env, fmt.Sprintf("%s=%s", key, value))
	}

	// Add transformation-specific environment variables (override globals)
	for key, value := range config.Env {
		env = append(env, fmt.Sprintf("%s=%s", key, value))
	}

	// Process all dependencies from handler
	var allDeps []string
	handler := model.GetHandler()
	if handler != nil {
		if depProvider, ok := handler.(interface{ GetFlattenedDependencies() []string }); ok {
			allDeps = depProvider.GetFlattenedDependencies()
		}
	}
	nodes := make(map[string]Node, len(allDeps))

	for _, depID := range allDeps {
		dep, err := t.dag.GetNode(depID)
		if err != nil {
			return nil, fmt.Errorf("failed to get dependency: %w", err)
		}

		nodes[depID] = dep
	}

	if reader, ok := handler.(interface{ GetAlsoReads() []string }); ok {
		for _, id := range reader.GetAlsoReads() {
			allDeps = append(allDeps, id)
			nodes[id] = t.readable[id]
		}
	}

	for _, depID := range allDeps {
		dep := nodes[depID]
		uppercaseName := strings.ToUpper(strings.ReplaceAll(depID, ".", "_"))

		if dep.NodeType == NodeTypeTransformation {
			transformModel, ok := dep.Model.(Transformation)
			if !ok {
				return nil, fmt.Errorf("%w: %s", ErrNotTransformationModel, depID)
			}

			tConfig := transformModel.GetConfig()

			env = append(env,
				fmt.Sprintf("DEP_%s_DATABASE=%s", uppercaseName, tConfig.Database),
				fmt.Sprintf("DEP_%s_TABLE=%s", uppercaseName, tConfig.Table),
			)
		}

		if dep.NodeType == NodeTypeExternal {
			external, ok := dep.Model.(External)
			if !ok {
				return nil, fmt.Errorf("%w: %s", ErrNotExternalModel, depID)
			}

			eConfig := external.GetConfig()

			env = append(env,
				fmt.Sprintf("DEP_%s_DATABASE=%s", uppercaseName, eConfig.Database),
				fmt.Sprintf("DEP_%s_TABLE=%s", uppercaseName, eConfig.Table),
			)
		}
	}

	return &env, nil
}

// RenderExternal renders an external model template with variables
func (t *TemplateEngine) RenderExternal(model External, cacheState map[string]any) (string, error) {
	variables := t.buildExternalVariables(model, cacheState)

	tmpl, err := template.New("model").Funcs(t.funcMap).Parse(model.GetValue())
	if err != nil {
		return "", fmt.Errorf("failed to parse template: %w", err)
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, variables); err != nil {
		return "", fmt.Errorf("failed to execute template: %w", err)
	}

	return buf.String(), nil
}

func (t *TemplateEngine) buildExternalVariables(model External, cacheState map[string]any) map[string]any {
	config := model.GetConfig()

	variables := map[string]any{
		"clickhouse": map[string]any{
			"cluster":      t.clickhouseCfg.Cluster,
			"local_suffix": t.clickhouseCfg.LocalSuffix,
		},
		"self": map[string]any{
			"cluster":  config.Cluster,
			"database": config.Database,
			"table":    config.Table,
			"helpers": map[string]any{
				"from": buildFromClause(config.Cluster, config.Database, config.Table, t.clickhouseCfg.LocalSuffix),
			},
		},
		"env": t.globalEnv,
	}

	// Add cache state if provided
	if cacheState != nil {
		variables["cache"] = cacheState
	}

	return variables
}

// buildFromClause constructs a ClickHouse FROM clause with optional cluster function
func buildFromClause(cluster, database, table, localSuffix string) string {
	tableName := table
	if cluster != "" && localSuffix != "" {
		tableName = table + localSuffix
	}
	dbTable := fmt.Sprintf("`%s`.`%s`", database, tableName)
	if cluster != "" {
		return fmt.Sprintf("cluster('%s', %s)", cluster, dbTable)
	}
	return dbTable
}
