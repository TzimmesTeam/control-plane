package report

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/TzimmesTeam/control-plane/internal/cashflowv3"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/storage/s3"
)

// Each operation is bounded. A complete result can span many such operations.
const verificationPartTimeout = 4 * time.Minute

type verificationInput struct {
	run        *models.Run
	job        *models.VerificationJob
	manifest   *pb.ResultManifest
	batch      models.Batch
	currencies map[int64]string
	date       time.Time
}

type verifiedPart struct {
	Deals  []int64 `json:"deals"`
	Pages  []Part  `json:"pages"`
	Totals []Total `json:"totals"`
}

func (worker *Reporter) Verify(ctx context.Context, run *models.Run, job *models.VerificationJob) (*models.ReportObject, error) {
	input, err := worker.loadVerification(ctx, run, job)
	if err != nil {
		return nil, err
	}
	parts, err := verifyParts(ctx, len(input.manifest.Parts), worker.VerifyParallelism, func(ctx context.Context, index int) (*verifiedPart, error) {
		return worker.verifyPart(ctx, input, index)
	})
	if err != nil {
		return nil, err
	}
	result, err := input.assemble(parts)
	if err != nil {
		return nil, err
	}
	final, cancel := context.WithTimeout(ctx, verificationPartTimeout)
	defer cancel()
	ref, err := worker.saveCheckedReport(final, run, job.Verification.Owner+"/accepted.json", result)
	return &ref, err
}

func (worker *Reporter) loadVerification(ctx context.Context, run *models.Run, job *models.VerificationJob) (input *verificationInput, err error) {
	defer func() {
		if cause := recover(); cause != nil {
			input = nil
			err = fmt.Errorf("%w: invalid prepared currencies: %v", models.ErrInvalid, cause)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, verificationPartTimeout)
	defer cancel()
	task := &job.Task
	raw, err := worker.readManifest(ctx, run, task, &job.Verification.Source)
	if err != nil {
		return nil, err
	}
	batch := models.Batch{ID: task.BatchID, TaskID: task.ID, DealCount: task.DealCount, FirstRowGroup: task.FirstRowGroup, RowGroupCount: task.RowGroupCount}
	currencies, err := worker.Store.Currencies(ctx, run, &batch)
	if err != nil {
		return nil, err
	}
	date, err := time.Parse(time.DateOnly, run.ReportDate)
	if err != nil {
		return nil, err
	}
	return &verificationInput{run: run, job: job, manifest: raw, batch: batch, currencies: currencies, date: date}, nil
}

func verifyParts(ctx context.Context, count, parallelism int, verify func(context.Context, int) (*verifiedPart, error)) ([]*verifiedPart, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	parts := make([]*verifiedPart, count)
	var next atomic.Int64
	var workers sync.WaitGroup
	for range min(count, max(1, parallelism)) {
		workers.Go(func() {
			defer func() {
				if cause := recover(); cause != nil {
					cancel(fmt.Errorf("panic while verifying result part: %v", cause))
				}
			}()
			for ctx.Err() == nil {
				index := int(next.Add(1)) - 1
				if index >= count {
					return
				}
				part, err := verify(ctx, index)
				if err != nil {
					cancel(err)
					return
				}
				parts[index] = part
			}
		})
	}
	workers.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return parts, nil
}

func (worker *Reporter) verifyPart(ctx context.Context, input *verificationInput, index int) (*verifiedPart, error) {
	ctx, cancel := context.WithTimeout(ctx, verificationPartTimeout)
	defer cancel()
	indexText := strconv.Itoa(index)
	if checkpoint, exists := input.job.Verification.Parts[indexText]; exists {
		data, err := worker.Store.ReadReport(ctx, input.run, checkpoint)
		if err != nil {
			return nil, err
		}
		var part verifiedPart
		if err := json.Unmarshal(data, &part); err != nil {
			return nil, fmt.Errorf("%w: invalid verification checkpoint: %w", models.ErrInvalid, err)
		}
		return &part, nil
	}

	owner := input.job.Verification.Owner + "/part-" + indexText
	part, err := worker.convertPart(ctx, input, index, owner)
	if err != nil {
		return nil, err
	}
	ref, err := worker.saveCheckedReport(ctx, input.run, owner+"/checkpoint.json", part)
	if err != nil {
		return nil, err
	}
	if err := worker.Repo.SaveVerifiedPart(ctx, input.job, index, &ref); err != nil {
		return nil, err
	}
	return part, nil
}

func (worker *Reporter) convertPart(ctx context.Context, input *verificationInput, index int, owner string) (*verifiedPart, error) {
	pair := input.manifest.Parts[index]
	name := strings.TrimSuffix(input.job.Verification.Source.Key, "manifest.pb") + strconv.Itoa(index)
	flows, err := readPart[flow](ctx, worker, input.run, pair.GetCashflow(), name+"-cf.parquet", 100000)
	if err != nil {
		return nil, err
	}
	scenarios := input.job.Task.Scenarios
	prices, err := readPart[price](ctx, worker, input.run, pair.GetValuation(), name+"-pv.parquet", int64(len(flows)*len(scenarios)))
	if err != nil {
		return nil, err
	}
	var deals []int64
	local := make(map[int64]string)
	for _, row := range flows {
		if _, seen := local[row.Deal]; !seen {
			local[row.Deal] = input.currencies[row.Deal]
			deals = append(deals, row.Deal)
		}
	}
	output := Manifest{}
	values := totals{}
	emit, flush := worker.pageWriter(ctx, input.run, &input.batch, owner, &output, values)
	if joinErr := join(flows, prices, scenarios, local, input.date, emit); joinErr != nil {
		return nil, joinErr
	}
	if flushErr := flush(); flushErr != nil {
		return nil, flushErr
	}
	totals, err := values.reduce()
	if err != nil {
		return nil, err
	}
	return &verifiedPart{Deals: deals, Pages: output.Parts, Totals: totals}, nil
}

func (input *verificationInput) assemble(parts []*verifiedPart) (*Manifest, error) {
	result := &Manifest{Schema: 1, Source: &input.job.Verification.Source, Summary: Summary{RunID: input.run.ID}}
	values := totals{}
	for _, part := range parts {
		for _, deal := range part.Deals {
			if _, expected := input.currencies[deal]; !expected {
				return nil, fmt.Errorf("%w: duplicate or unexpected deal %d", models.ErrInvalid, deal)
			}
			delete(input.currencies, deal)
			result.Summary.Deals++
		}
		result.Parts = append(result.Parts, part.Pages...)
		for _, page := range part.Pages {
			result.Summary.Rows += int64(page.Rows)
		}
		if err := values.merge(part.Totals); err != nil {
			return nil, err
		}
	}
	if len(input.currencies) != 0 {
		return nil, fmt.Errorf("%w: missing deals", models.ErrInvalid)
	}
	var err error
	result.Summary.Totals, err = values.reduce()
	return result, err
}

func (worker *Reporter) saveCheckedReport(ctx context.Context, run *models.Run, key string, payload any) (s3.Object, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return s3.Object{}, err
	}
	ref, err := worker.Store.PutReport(ctx, run, key, data)
	if err != nil {
		return s3.Object{}, err
	}
	_, err = worker.Store.ReadReport(ctx, run, ref)
	return ref, err
}
