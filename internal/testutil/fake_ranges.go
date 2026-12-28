package testutil

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/ethpandaops/cbt/pkg/models/modelid"
)

// Range is one row of the incremental admin table: a processed position and interval.
type Range struct {
	Position uint64
	Interval uint64
}

// FakeRangesClient is a FakeClickHouseClient that answers the admin service's processed
// range queries from Ranges, keyed by model ID. Queries counts them, and BeforeQuery and
// AfterQuery, when set, run on either side of each answer so a test can change Ranges
// while a caller is working.
type FakeRangesClient struct {
	FakeClickHouseClient

	Ranges      map[string][]Range
	Queries     int
	BeforeQuery func()
	AfterQuery  func()
}

// QueryMany appends a row to dest for every range of every model named in query.
func (f *FakeRangesClient) QueryMany(_ context.Context, query string, dest any) error {
	f.Queries++

	if f.QueryManyErr != nil {
		return f.QueryManyErr
	}

	if f.BeforeQuery != nil {
		f.BeforeQuery()
	}

	rows := reflect.ValueOf(dest).Elem()

	for modelID, ranges := range f.Ranges {
		database, table, err := modelid.Parse(modelID)
		if err != nil {
			return err
		}

		if !strings.Contains(query, fmt.Sprintf("('%s', '%s')", database, table)) &&
			!strings.Contains(query, fmt.Sprintf("database = '%s' AND table = '%s'", database, table)) {
			continue
		}

		for _, r := range ranges {
			row := reflect.New(rows.Type().Elem()).Elem()
			setUintField(row, "Position", r.Position)
			setUintField(row, "Interval", r.Interval)

			if field := row.FieldByName("Database"); field.IsValid() {
				field.SetString(database)
				row.FieldByName("Table").SetString(table)
			}

			rows.Set(reflect.Append(rows, row))
		}
	}

	if f.AfterQuery != nil {
		f.AfterQuery()
	}

	return nil
}
