package report

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAnalyticsScan(t *testing.T) {
	const generation = "c85dbe30-6581-415a-bfc0-53b7ebcf7f7a"
	row := fmt.Sprintf(`{"generation":%q,"ordinal":0,"scenario":"base","pv":"1.23456789"}`, generation)
	for _, tc := range []struct {
		name, count, data string
		selection         filter
		want              int
		invalid           bool
	}{
		{"lost filtered generation", "0", "", filter{Scenario: "base"}, 0, true},
		{"empty selection", "1", "", filter{Scenario: "other"}, 0, false},
		{"decimal", "1", row, filter{Scenario: "base"}, 1, false},
		{"duplicate", "1", row + row, filter{}, 1, true},
		{"wrong scenario", "1", row, filter{Scenario: "other"}, 0, true},
		{"truncated", "1", "", filter{}, 0, true},
		{"late exception", "1", row + "Code: 123", filter{}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := analyticsServer(t, generation, tc.count, tc.selection.Scenario, tc.data)
			defer server.Close()
			worker := Reporter{Analytics: server.URL, Password: "test"}
			seen := 0
			err := worker.scan(t.Context(), generation, 0, 1, 0, &tc.selection, func(p *Payment, index int64) error {
				if p.PV != "1.23456789" || index != 0 {
					t.Error("incorrect payment")
				}
				seen++
				return nil
			})
			if (err != nil) != tc.invalid || seen != tc.want || errors.Is(err, errMissing) != (tc.count == "0") {
				t.Fatalf("rows=%d err=%v", seen, err)
			}
		})
	}
}

func analyticsServer(t *testing.T, generation, count, scenario, data string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		params := r.URL.Query()
		if !ok || user != "reporter" || pass != "test" || params.Get("param_generation") != generation {
			t.Error("wrong credentials or generation")
		}
		if strings.HasPrefix(params.Get("query"), "SELECT count()") {
			_, _ = fmt.Fprintln(w, count)
			return
		}
		if params.Get("param_scenario") != scenario {
			t.Error("missing filter")
		}
		_, _ = fmt.Fprint(w, data)
	}))
}

func TestVerifyImportChecksOrderAndDigest(t *testing.T) {
	const gen = "c85dbe30-6581-415a-bfc0-53b7ebcf7f7a"
	first := record{gen, 0, Payment{Deal: "1", Currency: "643", Scenario: "base", Bucket: "1d", PV: "1.25"}}
	second := record{gen, 1, Payment{Deal: "2", Currency: "643", Scenario: "base", Bucket: "1d", PV: "2.75"}}
	var expected bytes.Buffer
	enc := json.NewEncoder(&expected)
	values := totals{}
	for _, row := range []record{first, second} {
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
		if err := values.add(&row.Payment); err != nil {
			t.Fatal(err)
		}
	}
	sum := sha256.Sum256(expected.Bytes())
	totals, err := values.reduce()
	if err != nil {
		t.Fatal(err)
	}
	manifest := &Manifest{Summary: Summary{Rows: 2, Totals: totals}}
	reversedFirst, reversedSecond := second, first
	reversedFirst.Ordinal, reversedSecond.Ordinal = 0, 1
	for _, tc := range []struct {
		name, want string
		rows       []record
	}{
		{"verified", "", []record{first, second}},
		{"duplicates", "invalid analytics row", []record{first, first}},
		{"out of order", "invalid analytics row", []record{second, first}},
		{"reordered payments", "analytics readback mismatch", []record{reversedFirst, reversedSecond}},
		{"missing generation", "incomplete analytics generation", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := readbackServer(t, tc.rows)
			defer server.Close()
			worker := Reporter{Analytics: server.URL}
			err := worker.verifyImport(t.Context(), gen, manifest, sum[:])
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || err.Error() != tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
}

func TestAnalyticsPageLimit(t *testing.T) {
	f := filter{Scenario: "base"}
	page, _ := f.scanParams("generation", 20, 51)
	if page.Get("param_max_rows") != "51" || !strings.Contains(page.Get("query"), "ORDER BY ordinal LIMIT {max_rows:UInt64} SETTINGS") || page.Get("param_scenario") != "base" {
		t.Fatal(page)
	}
	full, _ := f.scanParams("generation", 0, 0)
	if strings.Contains(full.Get("query"), "LIMIT") || full.Has("param_max_rows") {
		t.Fatal(full)
	}
}

func BenchmarkVerifyImport(b *testing.B) {
	const gen = "c85dbe30-6581-415a-bfc0-53b7ebcf7f7a"
	var data bytes.Buffer
	enc := json.NewEncoder(&data)
	values := totals{}
	const count = 4096
	for i := range count {
		row := record{gen, int64(i), Payment{Deal: fmt.Sprint(i), Currency: "643", Scenario: "base", Bucket: "1d", PV: "1.25"}}
		if err := enc.Encode(row); err != nil {
			b.Fatal(err)
		}
		if err := values.add(&row.Payment); err != nil {
			b.Fatal(err)
		}
	}
	sums, err := values.reduce()
	if err != nil {
		b.Fatal(err)
	}
	manifest := &Manifest{Summary: Summary{Rows: count, Totals: sums}}
	digest := sha256.Sum256(data.Bytes())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(data.Bytes()) }))
	defer srv.Close()
	worker := Reporter{Analytics: srv.URL}
	b.ReportAllocs()
	for b.Loop() {
		if err := worker.verifyImport(b.Context(), gen, manifest, digest[:]); err != nil {
			b.Fatal(err)
		}
	}
}

func readbackServer(t *testing.T, rows []record) *httptest.Server {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Query().Get("query"), "SELECT *") {
			t.Error("unexpected query before full readback")
		}
		output := json.NewEncoder(w)
		for i := range rows {
			if err := output.Encode(&rows[i]); err != nil {
				t.Error(err)
			}
		}
	}))

	return server
}
