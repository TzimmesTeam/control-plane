package report

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func TestParallelVerificationPreservesManifestOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan int, 3)
	finishFirst := make(chan struct{})
	type outcome struct {
		parts []*verifiedPart
		err   error
	}
	result := make(chan outcome, 1)
	go func() {
		parts, err := verifyParts(ctx, 3, 2, func(ctx context.Context, index int) (*verifiedPart, error) {
			started <- index
			if index == 0 {
				select {
				case <-finishFirst:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &verifiedPart{Deals: []int64{int64(index + 1)}}, nil
		})
		result <- outcome{parts, err}
	}()
	var dispatched []int
	for range 3 {
		select {
		case index := <-started:
			dispatched = append(dispatched, index)
		case <-ctx.Done():
			t.Fatal("later parts must make progress while the first part is blocked")
		}
	}
	close(finishFirst)
	got := <-result
	if got.err != nil || len(got.parts) != 3 {
		t.Fatal(got.err, dispatched)
	}
	for index, part := range got.parts {
		if !slices.Equal(part.Deals, []int64{int64(index + 1)}) {
			t.Fatal("part order changed", index, part.Deals)
		}
	}
}

func TestVerificationMergeChecksCoverageAndPreservesTotals(t *testing.T) {
	base := Dimension{"643", "base", "all"}
	stress := Dimension{"643", "parallel_up", "all"}
	parts := []*verifiedPart{
		{Deals: []int64{2}, Pages: []Part{{First: 2, Rows: 2}}, Totals: []Total{{base, "0.00000001", ""}, {stress, "1.00000001", ""}}},
		{Deals: []int64{1}, Pages: []Part{{First: 1, Rows: 2}}, Totals: []Total{{base, "1.00000001", ""}, {stress, "-1.00000000", ""}}},
	}
	input := verificationFixture()
	result, err := input.assemble(parts)
	if err != nil || result.Summary.Rows != 4 || result.Summary.Deals != 2 || result.Parts[0].First != 2 {
		t.Fatal("assembly changed coverage or order", result, err)
	}
	want := []Total{{base, "1.00000002", "0.00000000"}, {stress, "0.00000001", "-1.00000001"}}
	if !slices.Equal(result.Summary.Totals, want) {
		t.Fatalf("got %+v, want %+v", result.Summary.Totals, want)
	}
	parts[1].Deals[0] = 2
	if _, err := verificationFixture().assemble(parts); !errors.Is(err, models.ErrInvalid) {
		t.Fatal("duplicate deal in different parts accepted", err)
	}
}

func verificationFixture() *verificationInput {
	return &verificationInput{
		run: &models.Run{ID: "run"}, job: &models.VerificationJob{},
		currencies: map[int64]string{1: "643", 2: "643"},
	}
}
