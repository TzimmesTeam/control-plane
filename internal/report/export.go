package report

import (
	"encoding/csv"
	"net/http"
	"strconv"
	"strings"

	"github.com/xuri/excelize/v2"
)

var columns = []string{"deal", "sequence", "date", "event", "amount", "balance", "days", "currency", "scenario", "bucket", "pv"}

func textCell(value string) string {
	trimmed := strings.TrimSpace(value)
	if len(trimmed) > 0 && strings.ContainsAny(trimmed[:1], "=+-@") {
		return "'" + value
	}
	return value
}
func fields(row *Payment) []string {
	return []string{row.Deal, strconv.FormatInt(row.Sequence, 10), row.Date, textCell(row.Event), row.Amount, row.Balance, strconv.Itoa(int(row.Days)), row.Currency, textCell(row.Scenario), row.Bucket, row.PV}
}
func export(writer http.ResponseWriter, format string, walk func(visit) error) error {
	writer.Header().Set("Content-Disposition", "attachment; filename=payments."+format)
	if format == "csv" {
		writer.Header().Set("Content-Type", "text/csv; charset=utf-8")
		output := csv.NewWriter(writer)
		if err := output.Write(columns); err != nil {
			return err
		}
		if err := walk(func(row *Payment, _ int64) error { return output.Write(fields(row)) }); err != nil {
			return err
		}
		output.Flush()
		return output.Error()
	}
	writer.Header().Set("Content-Type", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
	return spreadsheet(writer, walk, 1048575)
}
func spreadsheet(writer http.ResponseWriter, walk func(visit) error, capacity int) error {
	book := excelize.NewFile()
	defer func() { _ = book.Close() }()
	var stream *excelize.StreamWriter
	sheet, number := 0, 0
	write := func(values []string) error {
		number++
		cells := make([]any, len(values))
		for index, value := range values {
			cells[index] = value
		}
		return stream.SetRow("A"+strconv.Itoa(number), cells)
	}
	open := func() error {
		sheet++
		number = 0
		name := "Sheet" + strconv.Itoa(sheet)
		if sheet > 1 {
			if err := stream.Flush(); err != nil {
				return err
			}
			if _, err := book.NewSheet(name); err != nil {
				return err
			}
		}
		var err error
		stream, err = book.NewStreamWriter(name)
		if err != nil {
			return err
		}
		return write(columns)
	}
	if err := open(); err != nil {
		return err
	}
	if err := walk(func(row *Payment, _ int64) error {
		if number > capacity {
			if err := open(); err != nil {
				return err
			}
		}
		return write(fields(row))
	}); err != nil {
		return err
	}
	if err := stream.Flush(); err != nil {
		return err
	}
	return book.Write(writer)
}
