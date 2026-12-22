package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/minio/minio-go/v7"
	"github.com/parquet-go/parquet-go"
	"io"
	"strconv"
	"strings"
)

type Object = models.ReportObject

const maxObject = 32 << 20

func Digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func (client *Client) PutReport(ctx context.Context, run *models.Run, name string, data []byte) (Object, error) {
	if len(data) == 0 || len(data) > maxObject {
		return Object{}, errors.New("invalid report object size")
	}
	key := "runs/" + run.ID + "/" + name
	info, err := client.mc.PutObject(ctx, run.ReportBucket, key, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
	if err != nil {
		return Object{}, err
	}
	if info.VersionID == "" || info.VersionID == "null" || info.Size != int64(len(data)) {
		return Object{}, errors.New("reports require S3 versioning")
	}
	return Object{Key: key, Version: info.VersionID, SHA256: Digest(data), Size: len(data)}, nil
}

func (client *Client) ReadReport(ctx context.Context, run *models.Run, obj Object) ([]byte, error) {
	if !strings.HasPrefix(obj.Key, "runs/"+run.ID+"/") || strings.Contains(obj.Key, "..") || obj.Size <= 0 || obj.Size > maxObject || obj.Version == "" || obj.Version == "null" {
		return nil, fmt.Errorf("%w: invalid report object", models.ErrInvalid)
	}
	body, info, _, err := (minio.Core{Client: client.mc}).GetObject(ctx, run.ReportBucket, obj.Key, minio.GetObjectOptions{VersionID: obj.Version})
	if err != nil {
		return nil, err
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(io.LimitReader(body, int64(obj.Size)+1))
	if err != nil {
		return nil, err
	}
	if info.VersionID != obj.Version || len(data) != obj.Size || Digest(data) != obj.SHA256 {
		return nil, fmt.Errorf("%w: invalid report checksum or version", models.ErrInvalid)
	}
	return data, nil
}

type currencyRow struct {
	Deal     *int64 `parquet:"deal_id,optional"`
	Currency *int32 `parquet:"currency_id,optional"`
}

func (client *Client) Currencies(ctx context.Context, run *models.Run, batch *models.Batch) (map[int64]string, error) {
	bucket, key, err := ParseURI(run.PreparedURI)
	if err != nil {
		return nil, err
	}
	reader := &pinnedReader{ctx: ctx, core: minio.Core{Client: client.mc}, bucket: bucket, key: key, revision: models.ObjectRevision{VersionID: run.SourceVersion, ETag: run.SourceETag, Size: run.SourceSize}}
	file, err := parquet.OpenFile(reader, run.SourceSize, parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		return nil, err
	}
	groups, err := batchGroups(file, batch)
	if err != nil {
		return nil, err
	}
	currencies := make(map[int64]string, batch.DealCount)
	for _, group := range groups {
		if group.NumRows() > int64(batch.DealCount-len(currencies)) {
			return nil, errors.New("excess prepared rows")
		}
		rows := make([]currencyRow, group.NumRows())
		decoder := parquet.NewGenericRowGroupReader[currencyRow](group)
		count, readErr := decoder.Read(rows)
		closeErr := decoder.Close()
		if count != len(rows) || readErr != nil && !errors.Is(readErr, io.EOF) || closeErr != nil {
			return nil, errors.New("cannot read prepared currencies")
		}
		for _, row := range rows {
			if row.Deal == nil || row.Currency == nil || currencies[*row.Deal] != "" {
				return nil, errors.New("missing or duplicate currency mapping")
			}
			currencies[*row.Deal] = strconv.Itoa(int(*row.Currency))
		}
	}
	if len(currencies) != batch.DealCount {
		return nil, errors.New("incomplete currency mapping")
	}
	return currencies, nil
}

func batchGroups(file *parquet.File, batch *models.Batch) ([]parquet.RowGroup, error) {
	groups := file.RowGroups()
	if batch.FirstRowGroup == nil || *batch.FirstRowGroup < 0 || batch.RowGroupCount <= 0 || *batch.FirstRowGroup > len(groups)-batch.RowGroupCount {
		return nil, errors.New("invalid batch bounds")
	}
	start := *batch.FirstRowGroup
	return groups[start : start+batch.RowGroupCount], nil
}
