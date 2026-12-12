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

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func TestV2PlanReadsOnlyPinnedParquetMetadata(t *testing.T) {
	data := parquetData(t, []idRow{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5}})
	footerSize := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
	expectedRanges := []string{
		"bytes=0-3",
		fmt.Sprintf("bytes=%d-%d", len(data)-8, len(data)-1),
		fmt.Sprintf("bytes=%d-%d", len(data)-8-footerSize, len(data)-9),
	}
	for _, name := range []string{"pinned", "ETag only", "version only", "head revision mismatch", "ignored range", "changed range revision", "precondition failed"} {
		t.Run(name, func(t *testing.T) {
			checkPinnedPlan(t, data, expectedRanges, name)
		})
	}
}

func TestPlanRowGroupsHandlesEmptyAndOversizedGroups(t *testing.T) {
	empty := parquetData(t, []idRow{})
	if batches, err := planRowGroups(t.Context(), "run", bytes.NewReader(empty), int64(len(empty)), 1, 10); err != nil || len(batches) != 0 {
		t.Fatalf("empty file: %v, %v", batches, err)
	}
	data := parquetData(t, []idRow{{ID: 1}, {ID: 2}, {ID: 3}})
	batches, err := planRowGroups(t.Context(), "run", bytes.NewReader(data), int64(len(data)), 1, 2)
	if err != nil || len(batches) != 2 || batches[0].DealCount != 2 || batches[0].RowGroupCount != 1 {
		t.Fatalf("oversized group was split: %v, %v", batches, err)
	}
	if _, err := planRowGroups(t.Context(), "run", bytes.NewReader(data), int64(len(data)), 1, 1); err == nil || !strings.Contains(err.Error(), "max_batches") {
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
		if _, err := fmt.Sscanf(requested, "bytes=%d-%d", &first, &last); err != nil || first < 0 || last >= len(data) || first > last {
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
		ID: "run", ContractVersion: models.ContractV2, PreparedURI: "s3://curated/deals.parquet",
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
	if name == "head revision mismatch" && (!errors.Is(err, models.ErrConflict) || len(ranges) != 0) {
		t.Fatalf("mismatched ETag was not detected before reading: %v, %v", ranges, err)
	}
}
