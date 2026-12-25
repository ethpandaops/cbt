package admin

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/ethpandaops/cbt/pkg/clickhouse"
	"github.com/ethpandaops/cbt/pkg/models/modelid"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test service creation (ethPandaOps requirement)
func TestNewService(t *testing.T) {
	log := logrus.New()
	log.SetLevel(logrus.WarnLevel)
	mockClient := &mockClickhouseClient{}
	cluster := "test_cluster"
	localSuffix := "_local"
	adminDatabase := "admin_db"
	adminTable := "admin_table"
	redisClient := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	config := TableConfig{
		IncrementalDatabase: adminDatabase,
		IncrementalTable:    adminTable,
		ScheduledDatabase:   adminDatabase,
		ScheduledTable:      "cbt_scheduled",
	}
	svc := NewService(log, mockClient, cluster, localSuffix, config, redisClient)
	assert.NotNil(t, svc)

	// Verify it implements the Service interface
	var _ = svc

	// Verify admin database and table are set
	assert.Equal(t, adminDatabase, svc.GetIncrementalAdminDatabase())
	assert.Equal(t, adminTable, svc.GetIncrementalAdminTable())
}

// Test RecordCompletion
func TestRecordCompletion(t *testing.T) {
	tests := []struct {
		name     string
		modelID  string
		position uint64
		interval uint64
		wantErr  bool
		errMatch error
	}{
		{
			name:     "valid model ID",
			modelID:  "database.table",
			position: 1000,
			interval: 100,
			wantErr:  false,
		},
		{
			name:     "invalid model ID - no dot",
			modelID:  "invalidmodel",
			position: 1000,
			interval: 100,
			wantErr:  true,
			errMatch: modelid.ErrInvalid,
		},
		{
			name:     "invalid model ID - multiple dots",
			modelID:  "database.schema.table",
			position: 1000,
			interval: 100,
			wantErr:  true,
			errMatch: modelid.ErrInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockClient := &mockClickhouseClient{}
			log := logrus.New()
			log.SetLevel(logrus.WarnLevel)
			config := TableConfig{
				IncrementalDatabase: "admin",
				IncrementalTable:    "tracking",
				ScheduledDatabase:   "admin",
				ScheduledTable:      "cbt_scheduled",
			}
			svc := NewService(log, mockClient, "", "", config, nil)

			ctx := context.Background()
			err := svc.RecordCompletion(ctx, tt.modelID, tt.position, tt.interval)

			if tt.wantErr {
				require.Error(t, err)
				if tt.errMatch != nil {
					require.ErrorIs(t, err, tt.errMatch)
				}
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// Test GetCoverage
func TestGetCoverage(t *testing.T) {
	tests := []struct {
		name        string
		modelID     string
		startPos    uint64
		endPos      uint64
		queryResult bool
		expectedCov bool
		wantErr     bool
	}{
		{
			name:        "fully covered range",
			modelID:     "database.table",
			startPos:    100,
			endPos:      200,
			queryResult: true,
			expectedCov: true,
			wantErr:     false,
		},
		{
			name:        "not covered range",
			modelID:     "database.table",
			startPos:    100,
			endPos:      200,
			queryResult: false,
			expectedCov: false,
			wantErr:     false,
		},
		{
			name:        "invalid model ID",
			modelID:     "invalid",
			startPos:    100,
			endPos:      200,
			expectedCov: false,
			wantErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockClient := &mockClickhouseClient{
				coverageResult: tt.queryResult,
			}
			log := logrus.New()
			log.SetLevel(logrus.WarnLevel)
			config := TableConfig{
				IncrementalDatabase: "admin",
				IncrementalTable:    "tracking",
				ScheduledDatabase:   "admin",
				ScheduledTable:      "cbt_scheduled",
			}
			svc := NewService(log, mockClient, "", "", config, nil)

			ctx := context.Background()
			covered, err := svc.GetCoverage(ctx, tt.modelID, tt.startPos, tt.endPos)

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expectedCov, covered)
			}
		})
	}
}

// Mock ClickHouse client for testing
type mockClickhouseClient struct {
	queryError     error
	coverageResult bool
	executeError   error
}

func (m *mockClickhouseClient) Execute(_ context.Context, _ string) error {
	return m.executeError
}

func (m *mockClickhouseClient) QueryOne(_ context.Context, _ string, result any) error {
	if m.queryError != nil {
		return m.queryError
	}

	if m.coverageResult {
		setUint(result, "FullyCovered", 1)
	}

	return nil
}

func (m *mockClickhouseClient) QueryMany(_ context.Context, _ string, _ any) error {
	return m.queryError
}

func (m *mockClickhouseClient) BulkInsert(_ context.Context, _ string, _ any) error {
	return nil
}

func (m *mockClickhouseClient) Start() error {
	return nil
}

func (m *mockClickhouseClient) Stop() error {
	return nil
}

// Ensure mock implements the interface
var _ clickhouse.ClientInterface = (*mockClickhouseClient)(nil)

// Test ConsolidateHistoricalData
func TestConsolidateHistoricalData(t *testing.T) {
	tests := []struct {
		name                string
		modelID             string
		rangeStartPos       uint64
		rangeEndPos         uint64
		rangeRowCount       uint64
		mockRangeError      error
		expectedRowsDeleted uint64
		wantErr             bool
		errMatch            error
	}{
		{
			name:                "successful consolidation",
			modelID:             "database.table",
			rangeStartPos:       0,
			rangeEndPos:         400,
			rangeRowCount:       4,
			expectedRowsDeleted: 4,
			wantErr:             false,
		},
		{
			name:                "no consolidation needed (no ranges found)",
			modelID:             "database.empty",
			rangeStartPos:       0,
			rangeEndPos:         0,
			rangeRowCount:       0,
			expectedRowsDeleted: 0,
			wantErr:             false,
		},
		{
			name:                "single row found (should not consolidate)",
			modelID:             "database.single",
			rangeStartPos:       100,
			rangeEndPos:         200,
			rangeRowCount:       1,
			expectedRowsDeleted: 0,
			wantErr:             false,
		},
		{
			name:                "invalid model ID",
			modelID:             "invalid",
			expectedRowsDeleted: 0,
			wantErr:             true,
			errMatch:            modelid.ErrInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockClient := &consolidationMockClient{
				rangeStartPos: tt.rangeStartPos,
				rangeEndPos:   tt.rangeEndPos,
				rangeRowCount: tt.rangeRowCount,
				rangeError:    tt.mockRangeError,
			}
			log := logrus.New()
			log.SetLevel(logrus.WarnLevel)
			config := TableConfig{
				IncrementalDatabase: "admin",
				IncrementalTable:    "tracking",
				ScheduledDatabase:   "admin",
				ScheduledTable:      "cbt_scheduled",
			}
			svc := NewService(log, mockClient, "", "", config, nil)

			ctx := context.Background()
			rowsDeleted, err := svc.ConsolidateHistoricalData(ctx, tt.modelID)

			if tt.wantErr {
				require.Error(t, err)
				if tt.errMatch != nil {
					require.ErrorIs(t, err, tt.errMatch)
				}
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expectedRowsDeleted, rowsDeleted)
			}
		})
	}
}

// Test ConsolidateHistoricalData query structure
func TestConsolidateHistoricalDataQueryStructure(t *testing.T) {
	tests := []struct {
		name             string
		modelID          string
		expectedInQuery  []string // Strings that should appear in the consolidation query
		expectedInDelete []string // Strings that should appear in the DELETE query
		useCluster       bool
		clusterName      string
		localSuffix      string
	}{
		{
			name:    "non-cluster mode - query structure",
			modelID: "mydb.mytable",
			expectedInQuery: []string{
				"WITH ordered_rows AS",
				"island_groups AS",
				"consolidated_ranges AS",
				"MAX(position + interval) OVER",
				"COALESCE(prev_max_end, 0)",
				"HAVING COUNT(*) > 1",
				"WHERE database = 'mydb' AND table = 'mytable'",
			},
			expectedInDelete: []string{
				"DELETE FROM",
				"WHERE database = 'mydb' AND table = 'mytable'",
				"(position, interval) IN (",
			},
			useCluster:  false,
			clusterName: "",
			localSuffix: "",
		},
		{
			name:    "cluster mode - query structure",
			modelID: "mydb.mytable",
			expectedInQuery: []string{
				"WITH ordered_rows AS",
				"island_groups AS",
				"consolidated_ranges AS",
			},
			expectedInDelete: []string{
				"DELETE FROM",
				"ON CLUSTER 'test_cluster'",
				"WHERE database = 'mydb' AND table = 'mytable'",
				"(position, interval) IN (",
			},
			useCluster:  true,
			clusterName: "test_cluster",
			localSuffix: "_local",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockClient := &queryCapturingClient{
				queries: []string{},
			}

			log := logrus.New()
			log.SetLevel(logrus.WarnLevel)
			config := TableConfig{
				IncrementalDatabase: "admin",
				IncrementalTable:    "cbt_incremental",
				ScheduledDatabase:   "admin",
				ScheduledTable:      "cbt_scheduled",
			}

			var svc Service
			if tt.useCluster {
				svc = NewService(log, mockClient, tt.clusterName, tt.localSuffix, config, nil)
			} else {
				svc = NewService(log, mockClient, "", "", config, nil)
			}

			ctx := context.Background()
			_, err := svc.ConsolidateHistoricalData(ctx, tt.modelID)
			require.NoError(t, err)

			// Should have 4 queries: SELECT (range scan), SELECT (island members),
			// INSERT (consolidated row), DELETE (members by key)
			require.Len(t, mockClient.queries, 4, "Expected 4 queries: SELECT range, SELECT members, INSERT, DELETE")

			consolidationQuery := mockClient.queries[0]
			insertQuery := mockClient.queries[2]
			deleteQuery := mockClient.queries[3]

			// Verify consolidation query structure (should be 3-CTE)
			for _, expected := range tt.expectedInQuery {
				assert.Contains(t, consolidationQuery, expected,
					"Consolidation query should contain: %s", expected)
			}

			// Verify it uses the 3-CTE structure
			assert.NotContains(t, consolidationQuery, "with_lag AS",
				"Should NOT use lagInFrame approach")
			assert.NotContains(t, consolidationQuery, "with_max AS",
				"Should NOT use complex multi-CTE structure")
			assert.NotContains(t, consolidationQuery, "row_number() OVER",
				"Should NOT use row numbering approach")

			// Verify INSERT query has consolidated row
			assert.Contains(t, insertQuery, "INSERT INTO",
				"Should have INSERT statement")

			// Verify DELETE query structure (should use interval-based deletion)
			for _, expected := range tt.expectedInDelete {
				assert.Contains(t, deleteQuery, expected,
					"DELETE query should contain: %s", expected)
			}

			// Verify explicit-key deletion strategy (safe against out-of-order deletes)
			assert.Contains(t, deleteQuery, "(position, interval) IN (",
				"DELETE should delete by explicit (position, interval) keys")
			assert.NotContains(t, deleteQuery, "interval !=",
				"DELETE should NOT use interval-based exclusion (clips newer consolidated rows)")
			assert.NotContains(t, deleteQuery, "updated_date_time <",
				"DELETE should NOT use timestamp-based deletion")
		})
	}
}

// Test consolidation with cluster configuration
func TestConsolidateHistoricalDataClusterMode(t *testing.T) {
	mockClient := &queryCapturingClient{
		queries: []string{},
	}

	log := logrus.New()
	log.SetLevel(logrus.WarnLevel)
	config := TableConfig{
		IncrementalDatabase: "admin",
		IncrementalTable:    "cbt_incremental",
		ScheduledDatabase:   "admin",
		ScheduledTable:      "cbt_scheduled",
	}

	svc := NewService(log, mockClient, "my_cluster", "_local", config, nil)

	ctx := context.Background()
	_, err := svc.ConsolidateHistoricalData(ctx, "database.table")
	require.NoError(t, err)

	// Check DELETE query uses cluster syntax
	require.Len(t, mockClient.queries, 4)
	deleteQuery := mockClient.queries[3]

	assert.Contains(t, deleteQuery, "ON CLUSTER 'my_cluster'",
		"DELETE in cluster mode should use ON CLUSTER")
	assert.Contains(t, deleteQuery, "`admin`.`cbt_incremental_local`",
		"DELETE in cluster mode should use local suffix")
	assert.Contains(t, deleteQuery, "SETTINGS lightweight_deletes_sync = 0",
		"ON CLUSTER DELETE should not wait for every replica inside the DDL task")
}

// TestConsolidateHistoricalDataExcludesConsolidatedKey verifies the DELETE never
// names the consolidated row's own (position, interval) key. This is the property
// that stops a stale or out-of-order delete from clipping a newer consolidated row.
func TestConsolidateHistoricalDataExcludesConsolidatedKey(t *testing.T) {
	mockClient := &queryCapturingClient{
		// Island members include a row whose key already equals the consolidated
		// row's key (start=1000, span=1000); it must be kept, the rest deleted.
		consolidationMembers: []ProcessedRange{
			{Position: 1000, Interval: 1000}, // == consolidated key -> must NOT be deleted
			{Position: 1000, Interval: 500},  // granular -> must be deleted
			{Position: 1500, Interval: 500},  // granular -> must be deleted
		},
	}

	log := logrus.New()
	log.SetLevel(logrus.WarnLevel)
	config := TableConfig{
		IncrementalDatabase: "admin",
		IncrementalTable:    "cbt_incremental",
		ScheduledDatabase:   "admin",
		ScheduledTable:      "cbt_scheduled",
	}

	svc := NewService(log, mockClient, "", "", config, nil)

	_, err := svc.ConsolidateHistoricalData(context.Background(), "mydb.mytable")
	require.NoError(t, err)

	require.Len(t, mockClient.queries, 4)
	deleteQuery := mockClient.queries[3]

	assert.Contains(t, deleteQuery, "(1000, 500)", "granular row must be deleted")
	assert.Contains(t, deleteQuery, "(1500, 500)", "granular row must be deleted")
	assert.NotContains(t, deleteQuery, "(1000, 1000)",
		"the consolidated row's own key must be excluded from the delete")
}

// TestConsolidateHistoricalDataChunksLargeDelete verifies a very large island is
// removed across multiple batched DELETEs rather than one oversized IN-list that
// could exceed ClickHouse's max_query_size.
func TestConsolidateHistoricalDataChunksLargeDelete(t *testing.T) {
	n := consolidationDeleteBatchSize + 1 // one past a single batch -> forces 2 batches

	members := make([]ProcessedRange, 0, n)
	for i := range n {
		members = append(members, ProcessedRange{Position: uint64(i) * 10, Interval: 10})
	}

	mockClient := &queryCapturingClient{consolidationMembers: members}

	log := logrus.New()
	log.SetLevel(logrus.WarnLevel)
	config := TableConfig{
		IncrementalDatabase: "admin",
		IncrementalTable:    "cbt_incremental",
		ScheduledDatabase:   "admin",
		ScheduledTable:      "cbt_scheduled",
	}

	svc := NewService(log, mockClient, "", "", config, nil)

	_, err := svc.ConsolidateHistoricalData(context.Background(), "mydb.mytable")
	require.NoError(t, err)

	deletes := 0

	for _, q := range mockClient.queries {
		if strings.Contains(q, "DELETE FROM") {
			deletes++
		}
	}

	assert.Equal(t, 2, deletes, "large island should be deleted across 2 batches")
}

// consolidationMockClient is a specialized mock for consolidation testing
type consolidationMockClient struct {
	rangeStartPos uint64
	rangeEndPos   uint64
	rangeRowCount uint64
	rangeError    error
	executeError  error
	queries       []string
}

func (m *consolidationMockClient) Execute(_ context.Context, query string) error {
	m.queries = append(m.queries, query)
	return m.executeError
}

func (m *consolidationMockClient) QueryOne(_ context.Context, query string, result any) error {
	m.queries = append(m.queries, query)

	if m.rangeError != nil {
		return m.rangeError
	}

	// Use reflection to set fields by name
	v := reflect.ValueOf(result).Elem()

	if startPosField := v.FieldByName("StartPos"); startPosField.IsValid() && startPosField.CanSet() {
		startPosField.SetUint(m.rangeStartPos)
	}

	if endPosField := v.FieldByName("EndPos"); endPosField.IsValid() && endPosField.CanSet() {
		endPosField.SetUint(m.rangeEndPos)
	}

	if rowCountField := v.FieldByName("RowCount"); rowCountField.IsValid() && rowCountField.CanSet() {
		rowCountField.SetUint(m.rangeRowCount)
	}

	return nil
}

func (m *consolidationMockClient) QueryMany(_ context.Context, query string, result any) error {
	m.queries = append(m.queries, query)

	rows, ok := result.(*[]ProcessedRange)
	if !ok || m.rangeRowCount == 0 {
		return nil
	}

	// Synthesize evenly-spaced island members spanning [start, end) so the
	// consolidation flow has concrete rows to delete by key.
	span := m.rangeEndPos - m.rangeStartPos
	step := span / m.rangeRowCount

	members := make([]ProcessedRange, 0, m.rangeRowCount)
	for i := range m.rangeRowCount {
		members = append(members, ProcessedRange{
			Position: m.rangeStartPos + i*step,
			Interval: step,
		})
	}

	*rows = members

	return nil
}

func (m *consolidationMockClient) BulkInsert(_ context.Context, _ string, _ any) error {
	return nil
}

func (m *consolidationMockClient) Start() error {
	return nil
}

func (m *consolidationMockClient) Stop() error {
	return nil
}

// Ensure consolidation mock implements the interface
var _ clickhouse.ClientInterface = (*consolidationMockClient)(nil)

// TestHyphenatedDatabaseNamesInQueries tests that SQL queries properly escape hyphenated database names
func TestHyphenatedDatabaseNamesInQueries(t *testing.T) {
	tests := []struct {
		name          string
		adminDatabase string
		adminTable    string
		modelID       string
		position      uint64
		interval      uint64
		expectedInSQL []string // Strings that should appear in the SQL
	}{
		{
			name:          "simple hyphenated database",
			adminDatabase: "admin-db",
			adminTable:    "cbt",
			modelID:       "source-database.events",
			position:      1000,
			interval:      100,
			expectedInSQL: []string{
				"`admin-db`.`cbt`",
				"'source-database'",
				"'events'",
			},
		},
		{
			name:          "hyphenated admin and model databases",
			adminDatabase: "fusake-devnet-3",
			adminTable:    "admin_cbt",
			modelID:       "analytics-db.aggregates",
			position:      2000,
			interval:      200,
			expectedInSQL: []string{
				"`fusake-devnet-3`.`admin_cbt`",
				"'analytics-db'",
				"'aggregates'",
			},
		},
		{
			name:          "multiple hyphens in names",
			adminDatabase: "my-super-admin-db",
			adminTable:    "tracking-table",
			modelID:       "data-lake-2024.user-events",
			position:      3000,
			interval:      300,
			expectedInSQL: []string{
				"`my-super-admin-db`.`tracking-table`",
				"'data-lake-2024'",
				"'user-events'",
			},
		},
		{
			name:          "numeric with hyphens",
			adminDatabase: "admin-2024-01",
			adminTable:    "cbt-v2",
			modelID:       "db-2024-01.metrics",
			position:      4000,
			interval:      400,
			expectedInSQL: []string{
				"`admin-2024-01`.`cbt-v2`",
				"'db-2024-01'",
				"'metrics'",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create a mock client that captures queries
			mockClient := &queryCapturingClient{
				queries: []string{},
			}

			log := logrus.New()
			log.SetLevel(logrus.WarnLevel)

			// Create service with hyphenated admin database/table
			config := TableConfig{
				IncrementalDatabase: tt.adminDatabase,
				IncrementalTable:    tt.adminTable,
				ScheduledDatabase:   tt.adminDatabase,
				ScheduledTable:      "cbt_scheduled",
			}
			svc := NewService(log, mockClient, "", "", config, nil)
			ctx := context.Background()

			// Test RecordCompletion (INSERT query)
			err := svc.RecordCompletion(ctx, tt.modelID, tt.position, tt.interval)
			require.NoError(t, err)

			// Check that the INSERT query has proper escaping
			require.Len(t, mockClient.queries, 1, "Expected one INSERT query")
			insertQuery := mockClient.queries[0]

			for _, expected := range tt.expectedInSQL {
				assert.Contains(t, insertQuery, expected,
					"INSERT query should contain %s", expected)
			}

			// Reset queries
			mockClient.queries = []string{}

			// Test GetFirstPosition (SELECT query)
			_, err = svc.GetFirstPosition(ctx, tt.modelID)
			require.NoError(t, err)

			require.Len(t, mockClient.queries, 1, "Expected one SELECT query")
			selectQuery := mockClient.queries[0]

			// Check for proper escaping in SELECT
			assert.Contains(t, selectQuery, fmt.Sprintf("`%s`.`%s`", tt.adminDatabase, tt.adminTable),
				"SELECT query should have escaped admin table reference")

			// Check SELECT query has proper WHERE clause
			parts := strings.Split(tt.modelID, ".")
			assert.Contains(t, selectQuery, fmt.Sprintf("database = '%s'", parts[0]),
				"SELECT query should have database in WHERE clause")
			assert.Contains(t, selectQuery, fmt.Sprintf("table = '%s'", parts[1]),
				"SELECT query should have table in WHERE clause")

			// Reset queries
			mockClient.queries = []string{}

			// Test GetNextUnprocessedPosition
			_, err = svc.GetNextUnprocessedPosition(ctx, tt.modelID)
			require.NoError(t, err)

			require.Len(t, mockClient.queries, 1, "Expected one SELECT query")
			selectQuery2 := mockClient.queries[0]

			assert.Contains(t, selectQuery2, fmt.Sprintf("`%s`.`%s`", tt.adminDatabase, tt.adminTable),
				"SELECT query should have escaped admin table reference")
			assert.Contains(t, selectQuery2, fmt.Sprintf("database = '%s'", parts[0]),
				"SELECT query should have database in WHERE clause")
			assert.Contains(t, selectQuery2, fmt.Sprintf("table = '%s'", parts[1]),
				"SELECT query should have table in WHERE clause")
		})
	}
}

// queryCapturingClient is a mock ClickHouse client that captures queries for inspection
type queryCapturingClient struct {
	queries              []string
	consolidationMembers []ProcessedRange
}

func (m *queryCapturingClient) Execute(_ context.Context, query string) error {
	m.queries = append(m.queries, query)
	return nil
}

func (m *queryCapturingClient) QueryOne(_ context.Context, query string, result any) error {
	m.queries = append(m.queries, query)

	// Use reflection to set fields by name, avoiding struct tag mismatches
	v := reflect.ValueOf(result).Elem()

	// Handle consolidation range query fields
	if startPosField := v.FieldByName("StartPos"); startPosField.IsValid() && startPosField.CanSet() {
		startPosField.SetUint(1000)
	}

	if endPosField := v.FieldByName("EndPos"); endPosField.IsValid() && endPosField.CanSet() {
		endPosField.SetUint(2000)
	}

	if rowCountField := v.FieldByName("RowCount"); rowCountField.IsValid() && rowCountField.CanSet() {
		rowCountField.SetUint(5)
	}

	return nil
}

func (m *queryCapturingClient) QueryMany(_ context.Context, query string, result any) error {
	m.queries = append(m.queries, query)

	// Consolidation island-member fetch.
	if rows, ok := result.(*[]ProcessedRange); ok {
		if m.consolidationMembers != nil {
			*rows = m.consolidationMembers
		} else {
			*rows = []ProcessedRange{
				{Position: 1000, Interval: 500},
				{Position: 1500, Interval: 500},
			}
		}

		return nil
	}

	return nil
}

func (m *queryCapturingClient) BulkInsert(_ context.Context, _ string, _ any) error {
	return nil
}

func (m *queryCapturingClient) Start() error {
	return nil
}

func (m *queryCapturingClient) Stop() error {
	return nil
}

// deletePeriodMockClient is a specialized mock for DeletePeriod testing.
// It returns configurable overlapping rows from QueryMany and captures all queries.
type deletePeriodMockClient struct {
	overlappingRows []ProcessedRange
	queryError      error
	executeError    error
	queries         []string
}

func (m *deletePeriodMockClient) Execute(_ context.Context, query string) error {
	m.queries = append(m.queries, query)
	return m.executeError
}

func (m *deletePeriodMockClient) QueryOne(_ context.Context, query string, _ any) error {
	m.queries = append(m.queries, query)
	return nil
}

func (m *deletePeriodMockClient) QueryMany(_ context.Context, query string, result any) error {
	m.queries = append(m.queries, query)

	if m.queryError != nil {
		return m.queryError
	}

	// Set overlapping rows via reflection
	if ranges, ok := result.(*[]ProcessedRange); ok {
		*ranges = m.overlappingRows
	}

	return nil
}

func (m *deletePeriodMockClient) BulkInsert(_ context.Context, _ string, _ any) error {
	return nil
}

func (m *deletePeriodMockClient) Start() error { return nil }
func (m *deletePeriodMockClient) Stop() error  { return nil }

var _ clickhouse.ClientInterface = (*deletePeriodMockClient)(nil)

func TestDeletePeriod(t *testing.T) {
	tests := []struct {
		name               string
		modelID            string
		startPos           uint64
		endPos             uint64
		overlappingRows    []ProcessedRange
		expectedDeleted    uint64
		expectedRemainders []ProcessedRange // position, interval pairs
		wantErr            bool
		errMatch           error
	}{
		{
			name:     "fully contained in one row",
			modelID:  "database.table",
			startPos: 130,
			endPos:   170,
			overlappingRows: []ProcessedRange{
				{Position: 100, Interval: 100}, // [100, 200)
			},
			expectedDeleted: 1,
			expectedRemainders: []ProcessedRange{
				{Position: 100, Interval: 30}, // [100, 130)
				{Position: 170, Interval: 30}, // [170, 200)
			},
		},
		{
			name:     "spans multiple rows",
			modelID:  "database.table",
			startPos: 140,
			endPos:   170,
			overlappingRows: []ProcessedRange{
				{Position: 100, Interval: 50}, // [100, 150)
				{Position: 160, Interval: 40}, // [160, 200)
			},
			expectedDeleted: 2,
			expectedRemainders: []ProcessedRange{
				{Position: 100, Interval: 40}, // [100, 140)
				{Position: 170, Interval: 30}, // [170, 200)
			},
		},
		{
			name:     "exactly matches one row",
			modelID:  "database.table",
			startPos: 100,
			endPos:   200,
			overlappingRows: []ProcessedRange{
				{Position: 100, Interval: 100}, // [100, 200)
			},
			expectedDeleted:    1,
			expectedRemainders: []ProcessedRange{},
		},
		{
			name:     "left edge overlap only",
			modelID:  "database.table",
			startPos: 50,
			endPos:   150,
			overlappingRows: []ProcessedRange{
				{Position: 100, Interval: 100}, // [100, 200)
			},
			expectedDeleted: 1,
			expectedRemainders: []ProcessedRange{
				{Position: 150, Interval: 50}, // [150, 200)
			},
		},
		{
			name:     "right edge overlap only",
			modelID:  "database.table",
			startPos: 150,
			endPos:   250,
			overlappingRows: []ProcessedRange{
				{Position: 100, Interval: 100}, // [100, 200)
			},
			expectedDeleted: 1,
			expectedRemainders: []ProcessedRange{
				{Position: 100, Interval: 50}, // [100, 150)
			},
		},
		{
			name:               "no overlapping rows",
			modelID:            "database.table",
			startPos:           300,
			endPos:             400,
			overlappingRows:    []ProcessedRange{},
			expectedDeleted:    0,
			expectedRemainders: []ProcessedRange{},
		},
		{
			name:     "covers everything",
			modelID:  "database.table",
			startPos: 0,
			endPos:   500,
			overlappingRows: []ProcessedRange{
				{Position: 100, Interval: 50}, // [100, 150)
				{Position: 150, Interval: 50}, // [150, 200)
			},
			expectedDeleted:    2,
			expectedRemainders: []ProcessedRange{},
		},
		{
			name:     "overlapping rows",
			modelID:  "database.table",
			startPos: 130,
			endPos:   160,
			overlappingRows: []ProcessedRange{
				{Position: 100, Interval: 100}, // [100, 200)
				{Position: 140, Interval: 40},  // [140, 180)
				{Position: 150, Interval: 20},  // [150, 170)
			},
			expectedDeleted: 3,
			expectedRemainders: []ProcessedRange{
				{Position: 100, Interval: 30}, // [100, 130)
				{Position: 160, Interval: 40}, // [160, 200)
				{Position: 160, Interval: 20}, // [160, 180)
				{Position: 160, Interval: 10}, // [160, 170)
			},
		},
		{
			name:     "overlapping left edges",
			modelID:  "database.table",
			startPos: 150,
			endPos:   180,
			overlappingRows: []ProcessedRange{
				{Position: 100, Interval: 100}, // [100, 200)
				{Position: 120, Interval: 130}, // [120, 250)
			},
			expectedDeleted: 2,
			expectedRemainders: []ProcessedRange{
				{Position: 100, Interval: 50}, // [100, 150)
				{Position: 180, Interval: 20}, // [180, 200)
				{Position: 120, Interval: 30}, // [120, 150)
				{Position: 180, Interval: 70}, // [180, 250)
			},
		},
		{
			name:            "invalid model ID",
			modelID:         "invalid",
			startPos:        100,
			endPos:          200,
			expectedDeleted: 0,
			wantErr:         true,
			errMatch:        modelid.ErrInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockClient := &deletePeriodMockClient{
				overlappingRows: tt.overlappingRows,
			}
			log := logrus.New()
			log.SetLevel(logrus.WarnLevel)
			config := TableConfig{
				IncrementalDatabase: "admin",
				IncrementalTable:    "tracking",
				ScheduledDatabase:   "admin",
				ScheduledTable:      "cbt_scheduled",
			}
			svc := NewService(log, mockClient, "", "", config, nil)

			ctx := context.Background()
			deleted, err := svc.DeletePeriod(ctx, tt.modelID, tt.startPos, tt.endPos)

			if tt.wantErr {
				require.Error(t, err)
				if tt.errMatch != nil {
					require.ErrorIs(t, err, tt.errMatch)
				}

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expectedDeleted, deleted)

			if tt.expectedDeleted == 0 {
				// Only the SELECT query should have been issued
				assert.Len(t, mockClient.queries, 1)

				return
			}

			// Verify remainder inserts: SELECT + DELETE + one INSERT per remainder
			expectedQueryCount := 1 + 1 + len(tt.expectedRemainders) // SELECT + DELETE + INSERTs
			assert.Len(t, mockClient.queries, expectedQueryCount,
				"Expected %d queries: 1 SELECT + 1 DELETE + %d INSERTs",
				expectedQueryCount, len(tt.expectedRemainders))

			// Verify each remainder INSERT
			for i, rem := range tt.expectedRemainders {
				insertQuery := mockClient.queries[2+i] // skip SELECT and DELETE
				assert.Contains(t, insertQuery, "INSERT INTO")
				assert.Contains(t, insertQuery,
					fmt.Sprintf("%d, %d", rem.Position, rem.Interval),
					"INSERT query %d should contain remainder (%d, %d)",
					i, rem.Position, rem.Interval)
			}
		})
	}
}

func TestDeletePeriodQueryStructure(t *testing.T) {
	tests := []struct {
		name             string
		modelID          string
		startPos         uint64
		endPos           uint64
		useCluster       bool
		clusterName      string
		localSuffix      string
		expectedInSelect []string
		expectedInDelete []string
	}{
		{
			name:     "non-cluster mode",
			modelID:  "mydb.mytable",
			startPos: 100,
			endPos:   200,
			expectedInSelect: []string{
				"SELECT position, interval",
				"FROM `admin`.`cbt_incremental` FINAL",
				"WHERE database = 'mydb' AND table = 'mytable'",
				"AND position + interval > 100",
				"AND position < 200",
			},
			expectedInDelete: []string{
				"DELETE FROM `admin`.`cbt_incremental`",
				"WHERE database = 'mydb' AND table = 'mytable'",
				"AND position + interval > 100",
				"AND position < 200",
			},
		},
		{
			name:        "cluster mode",
			modelID:     "mydb.mytable",
			startPos:    100,
			endPos:      200,
			useCluster:  true,
			clusterName: "test_cluster",
			localSuffix: "_local",
			expectedInSelect: []string{
				"SELECT position, interval",
				"FROM `admin`.`cbt_incremental` FINAL",
			},
			expectedInDelete: []string{
				"DELETE FROM `admin`.`cbt_incremental_local`",
				"ON CLUSTER 'test_cluster'",
				"SETTINGS lightweight_deletes_sync = 0",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockClient := &deletePeriodMockClient{
				overlappingRows: []ProcessedRange{
					{Position: 100, Interval: 100},
				},
			}
			log := logrus.New()
			log.SetLevel(logrus.WarnLevel)
			config := TableConfig{
				IncrementalDatabase: "admin",
				IncrementalTable:    "cbt_incremental",
				ScheduledDatabase:   "admin",
				ScheduledTable:      "cbt_scheduled",
			}

			var svc Service
			if tt.useCluster {
				svc = NewService(log, mockClient, tt.clusterName, tt.localSuffix, config, nil)
			} else {
				svc = NewService(log, mockClient, "", "", config, nil)
			}

			ctx := context.Background()
			_, err := svc.DeletePeriod(ctx, tt.modelID, tt.startPos, tt.endPos)
			require.NoError(t, err)

			require.GreaterOrEqual(t, len(mockClient.queries), 2,
				"Expected at least SELECT + DELETE queries")

			selectQuery := mockClient.queries[0]
			for _, expected := range tt.expectedInSelect {
				assert.Contains(t, selectQuery, expected,
					"SELECT query should contain: %s", expected)
			}

			deleteQuery := mockClient.queries[1]
			for _, expected := range tt.expectedInDelete {
				assert.Contains(t, deleteQuery, expected,
					"DELETE query should contain: %s", expected)
			}
		})
	}
}

func TestParseModelID(t *testing.T) {
	tests := []struct {
		name             string
		modelID          string
		expectedDatabase string
		expectedTable    string
		expectError      bool
	}{
		{
			name:             "valid model ID",
			modelID:          "my_database.my_table",
			expectedDatabase: "my_database",
			expectedTable:    "my_table",
			expectError:      false,
		},
		{
			name:             "valid model ID with underscores",
			modelID:          "analytics_db.block_propagation",
			expectedDatabase: "analytics_db",
			expectedTable:    "block_propagation",
			expectError:      false,
		},
		{
			name:        "invalid - no dot",
			modelID:     "no_dot_here",
			expectError: true,
		},
		{
			name:        "invalid - multiple dots",
			modelID:     "db.schema.table",
			expectError: true,
		},
		{
			name:        "invalid - empty string",
			modelID:     "",
			expectError: true,
		},
		{
			name:        "invalid - just a dot",
			modelID:     ".",
			expectError: false, // Actually produces empty strings, but modelid.Parse doesn't validate empty parts
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database, table, err := modelid.Parse(tt.modelID)
			if tt.expectError {
				require.Error(t, err)
				assert.ErrorIs(t, err, modelid.ErrInvalid)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expectedDatabase, database)
				assert.Equal(t, tt.expectedTable, table)
			}
		})
	}
}

func TestBuildTableRef(t *testing.T) {
	tests := []struct {
		name     string
		database string
		table    string
		expected string
	}{
		{
			name:     "standard names",
			database: "my_database",
			table:    "my_table",
			expected: "`my_database`.`my_table`",
		},
		{
			name:     "names with special characters would be escaped",
			database: "db",
			table:    "table",
			expected: "`db`.`table`",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := buildTableRef(tt.database, tt.table)
			assert.Equal(t, tt.expected, result)
		})
	}
}
