package curves

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/parquet-go/parquet-go"
)

const bucketCount = 19

var scenarios = [...]string{
	"base", "parallel_up", "parallel_down", "steepener", "flattener", "short_up", "short_down",
}

type curveRow struct {
	BucketID     *int32   `parquet:"bucket_id,optional"`
	TenorYears   *float32 `parquet:"tenor_years,optional"`
	ScenarioCode *string  `parquet:"scenario_code,optional"`
	DF           *float64 `parquet:"df,optional"`
}

func validateParquet(data []byte) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("invalid curve Parquet: %v", value)
		}
	}()
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return fmt.Errorf("open curve Parquet: %w", err)
	}
	const rowCount = bucketCount * len(scenarios)
	if file.NumRows() != int64(rowCount) {
		return fmt.Errorf("curve Parquet must contain %d rows, got %d", rowCount, file.NumRows())
	}
	if schemaErr := validateSchema(file.Schema()); schemaErr != nil {
		return schemaErr
	}
	reader := parquet.NewGenericReader[curveRow](file)
	defer func() { _ = reader.Close() }()
	var rows [rowCount]curveRow
	n, err := reader.Read(rows[:])
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read curve Parquet: %w", err)
	}
	if n != rowCount {
		return fmt.Errorf("read %d curve rows, expected %d", n, rowCount)
	}
	return validateRows(rows[:])
}

func validateSchema(schema *parquet.Schema) error {
	columns := [...]struct {
		name string
		kind parquet.Kind
	}{
		{"bucket_id", parquet.Int32},
		{"tenor_years", parquet.Float},
		{"scenario_code", parquet.ByteArray},
		{"df", parquet.Double},
	}
	if len(schema.Fields()) != len(columns) {
		return fmt.Errorf("curve Parquet must contain exactly four columns")
	}
	for _, column := range columns {
		leaf, ok := schema.Lookup(column.name)
		if !ok || leaf.Node.Repeated() || leaf.Node.Type().Kind() != column.kind {
			return fmt.Errorf("invalid curve Parquet column %s", column.name)
		}
		switch column.kind {
		case parquet.Int32:
			logical := leaf.Node.Type().LogicalType()
			if logical == nil || logical.Integer == nil || !logical.Integer.IsSigned || logical.Integer.BitWidth != 32 {
				return fmt.Errorf("bucket_id must be a signed int32")
			}
		case parquet.ByteArray:
			logical := leaf.Node.Type().LogicalType()
			if logical == nil || logical.UTF8 == nil {
				return fmt.Errorf("scenario_code must be a Parquet string")
			}
		}
	}
	return nil
}

func validateRows(rows []curveRow) error {
	var seen [bucketCount][len(scenarios)]bool
	for i := range rows {
		row := &rows[i]
		if row.BucketID == nil || row.TenorYears == nil || row.ScenarioCode == nil || row.DF == nil {
			return fmt.Errorf("curve Parquet contains a null value in row %d", i+1)
		}
		bucket := *row.BucketID
		scenario := slices.Index(scenarios[:], *row.ScenarioCode)
		if bucket < 1 || bucket > bucketCount || scenario < 0 {
			return fmt.Errorf("invalid curve bucket or scenario in row %d", i+1)
		}
		if seen[bucket-1][scenario] {
			return fmt.Errorf("duplicate curve for bucket %d and scenario %s", bucket, *row.ScenarioCode)
		}
		if tenor, df := float64(*row.TenorYears), *row.DF; !finite(tenor) || tenor <= 0 || !finite(df) {
			return fmt.Errorf("invalid tenor_years or df in row %d", i+1)
		}
		seen[bucket-1][scenario] = true
	}
	return nil
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
