package report

import (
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
			err := worker.scan(t.Context(), generation, 0, 1, &tc.selection, func(p *Payment, index int64) error {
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
