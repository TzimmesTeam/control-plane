package s3

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/minio/minio-go/v7"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

type pinnedReader struct {
	ctx      context.Context
	core     minio.Core
	bucket   string
	key      string
	revision models.ObjectRevision
}

func (r *pinnedReader) ReadAt(buf []byte, offset int64) (int, error) {
	if offset < 0 || offset > r.revision.Size || int64(len(buf)) > r.revision.Size-offset {
		return 0, io.EOF
	}
	if len(buf) == 0 {
		return 0, nil
	}
	end := offset + int64(len(buf)) - 1
	options := minio.GetObjectOptions{VersionID: r.revision.VersionID}
	if r.revision.ETag != "" {
		if err := options.SetMatchETag(r.revision.ETag); err != nil {
			return 0, err
		}
	}
	if err := options.SetRange(offset, end); err != nil {
		return 0, err
	}
	body, info, headers, err := r.core.GetObject(r.ctx, r.bucket, r.key, options)
	if err != nil {
		return 0, err
	}
	defer func() { _ = body.Close() }()

	wantRange := fmt.Sprintf("bytes %d-%d/%d", offset, end, r.revision.Size)
	if headers.Get("Content-Range") != wantRange || info.Size != int64(len(buf)) {
		return 0, fmt.Errorf("S3 returned an unexpected range; wanted %s", wantRange)
	}
	if r.revision.ETag != "" && info.ETag != r.revision.ETag ||
		r.revision.VersionID != "" && info.VersionID != r.revision.VersionID {
		return 0, fmt.Errorf("%w: S3 returned a different prepared object revision", models.ErrConflict)
	}
	return io.ReadFull(body, buf)
}

// Bound the footer allocation before trusting the file trailer on a remote object.
const maxFooterSize = 64 << 20

func readFooter(reader io.ReaderAt, size int64) (*format.FileMetaData, error) {
	const headerSize, trailerSize = 4, 8
	if size < headerSize+trailerSize {
		return nil, fmt.Errorf("invalid prepared Parquet size: %d", size)
	}
	var header [headerSize]byte
	if _, err := reader.ReadAt(header[:], 0); err != nil {
		return nil, fmt.Errorf("read Parquet header: %w", err)
	}
	// A single bounded tail read usually contains both the trailer and footer.
	tail := make([]byte, min(size-headerSize, 16<<10))
	if _, err := reader.ReadAt(tail, size-int64(len(tail))); err != nil {
		return nil, fmt.Errorf("read Parquet tail: %w", err)
	}
	trailer := tail[len(tail)-trailerSize:]
	if string(header[:]) != "PAR1" || string(trailer[4:]) != "PAR1" {
		return nil, fmt.Errorf("invalid prepared Parquet magic bytes")
	}
	footerSize := int64(binary.LittleEndian.Uint32(trailer[:4]))
	if footerSize == 0 || footerSize > size-headerSize-trailerSize || footerSize > maxFooterSize {
		return nil, fmt.Errorf("invalid or oversized prepared Parquet footer: %d bytes", footerSize)
	}
	cached := tail[:len(tail)-trailerSize]
	var footer []byte
	if footerSize <= int64(len(cached)) {
		footer = cached[int64(len(cached))-footerSize:]
	} else {
		footer = make([]byte, footerSize)
		prefix := footer[:len(footer)-len(cached)]
		if _, err := reader.ReadAt(prefix, size-trailerSize-footerSize); err != nil {
			return nil, fmt.Errorf("read Parquet footer: %w", err)
		}
		copy(footer[len(prefix):], cached)
	}
	var meta format.FileMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, footer, &meta); err != nil {
		return nil, fmt.Errorf("decode Parquet footer: %w", err)
	}
	if len(meta.Schema) == 0 || meta.NumRows < 0 || meta.NumRows > math.MaxInt {
		return nil, fmt.Errorf("invalid prepared Parquet schema or row count")
	}
	return &meta, nil
}

func planRowGroups(ctx context.Context, runID string, reader io.ReaderAt, size int64, batchSize, maxBatches, workerSlots int) ([]models.Batch, error) {
	footer, err := readFooter(reader, size)
	if err != nil {
		return nil, err
	}
	batches := []models.Batch{}
	first, count := 0, 0
	var total int64
	addBatch := func(end int) error {
		if len(batches) >= maxBatches {
			return fmt.Errorf("snapshot exceeds max_batches=%d", maxBatches)
		}
		seq, firstGroup := len(batches)+1, first
		batches = append(batches, models.Batch{
			ID: batchID(runID, seq), RunID: runID, Seq: seq, DealCount: count,
			FirstRowGroup: &firstGroup, RowGroupCount: end - first,
		})
		first, count = end, 0
		return nil
	}
	for i := range footer.RowGroups {
		group := &footer.RowGroups[i]
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if group.NumRows < 0 || group.NumRows > footer.NumRows-total {
			return nil, fmt.Errorf("invalid row count in Parquet row group %d", i)
		}
		rows := int(group.NumRows)
		total += group.NumRows
		// Cut at the group boundary nearest the remaining rows per worker.
		// Keep greedy packing if extra cuts could exceed the batch limit.
		slots := min(workerSlots, maxBatches) - len(batches)
		if cutBeforeGroup(slots, len(footer.RowGroups)-i, count, rows, int(footer.NumRows-total), batchSize, len(footer.RowGroups) <= maxBatches || footer.NumRows <= int64(batchSize)) {
			if err := addBatch(i); err != nil {
				return nil, err
			}
		}
		count += rows
	}
	if total != footer.NumRows {
		return nil, fmt.Errorf("parquet row-group counts differ from the file row count")
	}
	if count > 0 {
		if err := addBatch(len(footer.RowGroups)); err != nil {
			return nil, err
		}
	}
	return batches, nil
}

func cutBeforeGroup(slots, groups, count, rows, remaining, batchSize int, allowed bool) bool {
	if count == 0 || rows == 0 {
		return false
	}
	if rows > batchSize-count {
		return true
	}
	if !allowed || slots <= 1 {
		return false
	}
	target := 1 + (remaining+rows+count-1)/slots
	return count+rows/2 >= target || groups < slots
}
