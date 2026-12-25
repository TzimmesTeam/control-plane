package s3

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func TestPlanReadsOnlyPinnedParquetMetadata(t *testing.T) {
	data := parquetData(t, []idRow{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5}})
	expectedRanges := []string{
		"bytes=0-3",
		fmt.Sprintf("bytes=4-%d", len(data)-1),
	}
	for _, name := range []string{"pinned", "ETag only", "version only", "head revision mismatch", "ignored range", "changed range revision", "changed range version", "precondition failed"} {
		t.Run(name, func(t *testing.T) {
			checkPinnedPlan(t, data, expectedRanges, name)
		})
	}
}

func TestPlanRowGroupsHandlesEmptyAndOversizedGroups(t *testing.T) {
	empty := parquetData(t, []idRow{})
	if batches, err := planRowGroups(t.Context(), "run", bytes.NewReader(empty), int64(len(empty)), 1, 10, 1); err != nil || len(batches) != 0 {
		t.Fatalf("empty file: %v, %v", batches, err)
	}
	data := parquetData(t, []idRow{{ID: 1}, {ID: 2}, {ID: 3}})
	batches, err := planRowGroups(t.Context(), "run", bytes.NewReader(data), int64(len(data)), 1, 2, 1)
	if err != nil || len(batches) != 2 || batches[0].DealCount != 2 || batches[0].RowGroupCount != 1 {
		t.Fatalf("oversized group was split: %v, %v", batches, err)
	}
	if _, err := planRowGroups(t.Context(), "run", bytes.NewReader(data), int64(len(data)), 1, 1, 1); err == nil || !strings.Contains(err.Error(), "max_batches") {
		t.Fatalf("batch limit: %v", err)
	}
}

func servePinnedObject(t *testing.T, r *http.Request, data []byte, name, version, etag string, ranges *[]string) (*http.Response, error) {
	if versionID := r.URL.Query().Get("versionId"); versionID != version {
		t.Errorf("%s used version %q", r.Method, versionID)
	}
	header := http.Header{}
	header.Set("Last-Modified", "Tue, 10 Dec 2024 12:00:00 GMT")
	var ifMatch string
	if etag != "" {
		ifMatch = strconv.Quote(etag)
		header.Set("ETag", ifMatch)
	}
	if version != "" {
		header.Set("X-Amz-Version-Id", version)
	}
	resp := &http.Response{Header: header, StatusCode: http.StatusOK, Request: r}
	var body []byte
	switch r.Method {
	case http.MethodHead:
		header.Set("Content-Length", strconv.Itoa(len(data)))
		if name == "head revision mismatch" {
			header.Set("ETag", `"etag-2"`)
		}
	case http.MethodGet:
		if match := r.Header.Get("If-Match"); match != ifMatch {
			t.Errorf("unexpected If-Match: %q", match)
		}
		requested := r.Header.Get("Range")
		*ranges = append(*ranges, requested)
		var first, last int
		if !parseRange(requested, &first, &last, len(data)) {
			return nil, fmt.Errorf("invalid range %q", requested)
		}
		body = data[first : last+1]
		resp.StatusCode = http.StatusPartialContent
		header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, len(data)))
		switch name {
		case "ignored range":
			resp.StatusCode = http.StatusOK
			header.Del("Content-Range")
			body = data
		case "changed range revision":
			header.Set("ETag", `"etag-2"`)
		case "changed range version":
			header.Set("X-Amz-Version-Id", "version-2")
		case "precondition failed":
			resp.StatusCode = http.StatusPreconditionFailed
			body = []byte(`<Error><Code>PreconditionFailed</Code></Error>`)
		}
		header.Set("Content-Length", strconv.Itoa(len(body)))
	default:
		return nil, fmt.Errorf("unexpected S3 request %s", r.Method)
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return resp, nil
}

func checkPinnedPlan(t *testing.T, data []byte, expectedRanges []string, name string) {
	ranges := []string{}
	version, etag := "version-1", "etag-1"
	if name == "ETag only" {
		version = ""
	}
	if name == "version only" {
		etag = ""
	}
	client, err := minio.New("localhost:9000", &minio.Options{
		Region: "us-east-1",
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return servePinnedObject(t, r, data, name, version, etag, &ranges)
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &Client{mc: client}
	run := &models.Run{
		ID: "run", PreparedURI: "s3://curated/deals.parquet",
		SourceVersion: version, SourceETag: etag,
	}
	batches, revision, err := store.Plan(t.Context(), run, 4, 10)
	switch name {
	case "pinned", "ETag only", "version only":
		if err != nil {
			t.Fatal(err)
		}
	default:
		checkRejectedPlan(t, name, batches, ranges, err)
		return
	}
	if !slices.Equal(ranges, expectedRanges) || revision.Size != int64(len(data)) ||
		revision.VersionID != version || revision.ETag != etag {
		t.Fatalf("unexpected reads or revision: %v, %+v", ranges, revision)
	}
	checkPlannedGroups(t, batches)
}

func checkPlannedGroups(t *testing.T, batches []models.Batch) {
	t.Helper()
	if len(batches) != 2 || batches[0].FirstRowGroup == nil || batches[1].FirstRowGroup == nil || *batches[0].FirstRowGroup != 0 || batches[0].RowGroupCount != 2 || batches[0].DealCount != 4 ||
		*batches[1].FirstRowGroup != 2 || batches[1].RowGroupCount != 1 || batches[1].DealCount != 1 {
		t.Fatalf("unexpected row-group plan: %+v", batches)
	}
}

func checkRejectedPlan(t *testing.T, name string, batches []models.Batch, ranges []string, err error) {
	t.Helper()
	if err == nil || len(batches) != 0 {
		t.Fatalf("unsafe object was planned: %v, %v", batches, err)
	}
	if (name == "changed range version" || name == "changed range revision") && !errors.Is(err, models.ErrConflict) {
		t.Fatalf("changed range revision: %v", err)
	}
	if name == "head revision mismatch" && (!errors.Is(err, models.ErrConflict) || len(ranges) != 0) {
		t.Fatalf("mismatched ETag was not detected before reading: %v, %v", ranges, err)
	}
}

func TestPlanCoverageAtThreshold(t *testing.T) {
	for _, size := range []int{499999, 500000, 500001} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			checkCoverage(t, size)
		})
	}
}

func TestPlanWorkerSlots(t *testing.T) {
	data := parquetData(t, make([]idRow, 19)) // Ten row groups, the last has one row.
	for _, tc := range []struct {
		slots, limit, size int
		want               []int
	}{
		{1, 10, 32, []int{19}},
		{3, 10, 32, []int{6, 6, 7}},
		{5, 10, 32, []int{4, 4, 4, 4, 3}},
		{5, 2, 32, []int{10, 9}},
		{3, 10, 6, []int{6, 6, 6, 1}},
	} {
		got, err := planRowGroups(t.Context(), "run", bytes.NewReader(data), int64(len(data)), tc.size, tc.limit, tc.slots)
		if err != nil || len(got) != len(tc.want) {
			t.Fatalf("plan %+v: %v, %v", tc, got, err)
		}
		first := 0
		for i, batch := range got {
			if *batch.FirstRowGroup != first || batch.DealCount != tc.want[i] {
				t.Fatalf("plan %+v: batch %d = %+v", tc, i, batch)
			}
			first += batch.RowGroupCount
		}
	}
}

func parseRange(v string, first, last *int, size int) bool {
	_, err := fmt.Sscanf(v, "bytes=%d-%d", first, last)
	return err == nil && *first >= 0 && *last < size && *first <= *last
}

func checkCoverage(t *testing.T, size int) {
	// A skewed, oversized group followed by small groups and a partial tail.
	groups := []format.RowGroup{{NumRows: 50001}}
	left := size - 50001
	for i := 0; i < 2000; i++ {
		groups = append(groups, format.RowGroup{NumRows: 200})
		left -= 200
	}
	groups = append(groups, format.RowGroup{NumRows: int64(left)})
	file := coverageFile(t, size, groups)
	batches, err := planRowGroups(t.Context(), "run", bytes.NewReader(file.Bytes()), int64(file.Len()), 10000, 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	next, total := 0, 0
	for i, batch := range batches {
		if batch.FirstRowGroup == nil || *batch.FirstRowGroup != next || batch.Seq != i+1 {
			t.Fatalf("coverage discontinuity: %+v", batch)
		}
		end := next + batch.RowGroupCount
		count := 0
		for _, group := range groups[next:end] {
			count += int(group.NumRows)
		}
		if count != batch.DealCount || count > 10000 && batch.RowGroupCount != 1 {
			t.Fatalf("unexpected assignment: %+v", batch)
		}
		next, total = end, total+count
	}
	if total != size || next != len(groups) {
		t.Fatalf("coverage: %d rows, %d groups", total, next)
	}
}

func coverageFile(t *testing.T, size int, groups []format.RowGroup) *bytes.Buffer {
	meta := format.FileMetaData{Version: 1, Schema: []format.SchemaElement{{Name: strings.Repeat("x", 16<<10)}}, NumRows: int64(size), RowGroups: groups}
	footer, err := thrift.Marshal(&thrift.CompactProtocol{}, &meta)
	if err != nil {
		t.Fatal(err)
	}
	var file bytes.Buffer
	file.WriteString("PAR1")
	file.Write(footer)
	sizeBytes := len(footer)
	if sizeBytes < 0 || sizeBytes > maxFooterSize {
		t.Fatal("oversized test footer")
	}
	if err := binary.Write(&file, binary.LittleEndian, uint32(sizeBytes)); err != nil { // #nosec G115 -- test footer is capped at 64 MiB above.
		t.Fatal(err)
	}
	file.WriteString("PAR1")
	return &file
}
