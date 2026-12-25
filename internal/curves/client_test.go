package curves

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func testRows() []curveRow {
	rows := make([]curveRow, 0, bucketCount*len(scenarios))
	for bucket := int32(1); bucket <= bucketCount; bucket++ {
		for _, scenario := range scenarios {
			id, tenor, df := bucket, float32(bucket)/12, 99.0
			rows = append(rows, curveRow{BucketID: &id, TenorYears: &tenor, ScenarioCode: &scenario, DF: &df})
		}
	}
	return rows
}

func encodeParquet[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var body bytes.Buffer
	if err := parquet.Write(&body, rows); err != nil {
		t.Fatal(err)
	}
	return body.Bytes()
}

func TestFetchCurvesReturnsOriginalParquet(t *testing.T) {
	data := encodeParquet(t, testRows())
	for _, date := range []string{"2026-11-28", ""} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/gateway/team/curves" || r.Header.Get("Accept") != "application/octet-stream" {
				t.Error("unexpected request", r.Method, r.URL, r.Header)
			}
			if r.Header.Get("X-Metabase-Apikey") != "test-key" {
				t.Error("missing curves API key")
			}
			query := r.URL.Query()
			if query.Get("format") != "parquet" || query.Get("snapshot_date") != date || query.Has("snapshot_date") != (date != "") {
				t.Error("unexpected query", query)
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			if _, err := w.Write(data); err != nil {
				t.Error(err)
			}
		}))
		t.Cleanup(server.Close)
		client, err := New(server.URL+"/gateway/", "/team/curves", "test-key")
		if err != nil {
			t.Fatal(err)
		}
		got, err := client.Fetch(t.Context(), date)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatal("fetch changed or rejected the vendor Parquet", err)
		}
	}
}

func TestFetchCurvesRejectsUnusableResponses(t *testing.T) {
	for _, tc := range []struct {
		status int
		data   string
		want   string
	}{
		{http.StatusServiceUnavailable, "down", "HTTP 503"},
		{http.StatusForbidden, "denied", "HTTP 403"},
		{http.StatusOK, "not parquet", "open curve Parquet"},
		{http.StatusOK, strings.Repeat("x", maxParquetSize+1), "exceeds"},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, present := r.Header[http.CanonicalHeaderKey("X-Metabase-Apikey")]; present {
				t.Error("unexpected API key header")
			}
			w.WriteHeader(tc.status)
			if _, err := w.Write([]byte(tc.data)); err != nil {
				t.Error(err)
			}
		}))
		t.Cleanup(server.Close)
		client, err := New(server.URL, "/api/v1/curves", "")
		if err != nil {
			t.Fatal(err)
		}
		if data, err := client.Fetch(t.Context(), ""); data != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatal("expected curve fetch to fail with", tc.want, err)
		}
	}
}

func TestRejectsIncompleteOrAmbiguousCurves(t *testing.T) {
	rows := testRows()
	if err := validateParquet(encodeParquet(t, rows[1:])); err == nil || !strings.Contains(err.Error(), "133 rows") {
		t.Fatal("accepted incomplete curves", err)
	}
	rows[0] = rows[1]
	if err := validateParquet(encodeParquet(t, rows)); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatal("accepted duplicate bucket/scenario", err)
	}
	rows[0].DF = nil
	if err := validateParquet(encodeParquet(t, rows)); err == nil || !strings.Contains(err.Error(), "null") {
		t.Fatal("accepted a null discount factor", err)
	}
}

func TestFetchCurvesRejectsCrossOriginRedirect(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("unexpected request to redirect target")
	}))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Metabase-Apikey") != "test-key" {
			t.Error("missing key on configured origin")
		}
		http.Redirect(w, r, target.URL+"/curves?format=parquet&snapshot_date=2026-12-01", http.StatusTemporaryRedirect)
	}))
	defer source.Close()

	client, err := New(source.URL, "/curves", "test-key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Fetch(t.Context(), "2026-12-01"); err == nil || !strings.Contains(err.Error(), "HTTP 307") {
		t.Fatalf("cross-origin redirect: %v", err)
	}
}
