package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/parquet-go/parquet-go"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func parquetData[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer := parquet.NewGenericWriter[T](&buf, parquet.MaxRowsPerRowGroup(2))
	if _, err := writer.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

type idRow struct {
	ID int64 `parquet:"deal_id"`
}

func TestPlanRejectsInvalidParquet(t *testing.T) {
	data := []byte("bad")
	if _, err := planRowGroups(t.Context(), "run", bytes.NewReader(data), int64(len(data)), 2, 10, 1); err == nil {
		t.Fatal("corrupt input accepted")
	}
}
func TestResolveSnapshotAcrossDatesAndRejectAmbiguity(t *testing.T) {
	keys := make([]string, 0, 3)
	keys = append(keys, "source=x/ingest_date=2020-01-01/snapshot_id=ab12/deals.parquet", "source=x/ingest_date=2020-01-01/snapshot_id=ab123/deals.parquet")
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		var body strings.Builder
		fmt.Fprint(&body, `<ListBucketResult><Name>curated</Name><IsTruncated>false</IsTruncated>`)
		for _, key := range keys {
			fmt.Fprintf(&body, "<Contents><Key>%s</Key><Size>10</Size></Contents>", key)
		}
		fmt.Fprint(&body, "</ListBucketResult>")
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/xml"}}, Body: io.NopCloser(strings.NewReader(body.String())), Request: r}, nil
	})
	client, err := New(&Config{Endpoint: "localhost:9000", Region: "us-east-1", CuratedBucket: "curated", PreparedPrefix: "source=x/"})
	if err != nil {
		t.Fatal(err)
	}
	client.mc, err = minio.New("localhost:9000", &minio.Options{Region: "us-east-1", Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	uri, err := client.Resolve(context.Background(), "ab12")
	if err != nil || !strings.Contains(uri, "2020-01-01/snapshot_id=ab12/") {
		t.Fatalf("date guessed or wrong ID matched: %s %v", uri, err)
	}
	keys = append(keys, "source=x/ingest_date=2020-01-02/snapshot_id=ab12/deals.parquet")
	if _, err := client.Resolve(context.Background(), "ab12"); err == nil {
		t.Fatal("ambiguous snapshot accepted")
	}
	if _, err := client.Resolve(context.Background(), "missing"); !errors.Is(err, models.ErrPreparedNotFound) {
		t.Fatal("missing snapshot accepted")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestPreparedKeyMustIdentifySnapshot(t *testing.T) {
	if _, err := New(&Config{PreparedKey: "deals.parquet"}); err == nil {
		t.Fatal("constant snapshot key accepted")
	}
	c, err := New(&Config{Endpoint: "localhost:9000", PreparedKey: "snapshots/{snapshot_id}/deals.parquet", CuratedBucket: "curated"})
	if err != nil {
		t.Fatal(err)
	}
	uri, err := c.Resolve(context.Background(), "ab12")
	if err != nil || uri != "s3://curated/snapshots/ab12/deals.parquet" {
		t.Fatal(uri, err)
	}
}

func TestPlanClassifiesAnUnpublishedObject(t *testing.T) {
	mc, err := minio.New("localhost:9000", &minio.Options{
		Region: "us-east-1",
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodHead {
				t.Errorf("expected a HEAD request, got %s", r.Method)
			}
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &Client{mc: mc}
	run := &models.Run{PreparedURI: "s3://curated/prepared/deals.parquet"}
	if _, _, err := store.Plan(t.Context(), run, 2, 10); !errors.Is(err, models.ErrPreparedNotFound) {
		t.Fatalf("missing object error: %v", err)
	}
	run.SourceVersion = "uploaded-version"
	if _, _, err := store.Plan(t.Context(), run, 2, 10); !errors.Is(err, models.ErrConflict) {
		t.Fatalf("missing version error: %v", err)
	}
}
