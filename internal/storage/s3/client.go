package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"strings"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

type Config struct {
	WorkerSlots    int
	Endpoint       string
	Region         string
	AccessKey      string
	SecretKey      string
	UseSSL         bool
	CuratedBucket  string
	PreparedPrefix string
	PreparedKey    string
}
type Client struct {
	mc  *minio.Client
	cfg Config
}

func New(cfg *Config) (*Client, error) {
	if cfg.PreparedKey != "" && !strings.Contains(cfg.PreparedKey, "{snapshot_id}") {
		return nil, fmt.Errorf("prepared_key must contain {snapshot_id}")
	}
	mc, err := minio.New(cfg.Endpoint, &minio.Options{Creds: credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""), Secure: cfg.UseSSL, Region: cfg.Region})
	if err != nil {
		return nil, err
	}
	return &Client{mc: mc, cfg: *cfg}, nil
}
func URI(bucket, key string) string { return "s3://" + bucket + "/" + key }
func ParseURI(uri string) (string, string, error) {
	rest, ok := strings.CutPrefix(uri, "s3://")
	bucket, key, found := strings.Cut(rest, "/")
	if !ok || !found || bucket == "" || key == "" || strings.ContainsAny(bucket, "?# ") {
		return "", "", fmt.Errorf("invalid S3 object URI")
	}
	return bucket, key, nil
}

func (c *Client) Resolve(ctx context.Context, snapshot string) (string, error) {
	if c.cfg.PreparedKey != "" {
		return URI(c.cfg.CuratedBucket, strings.ReplaceAll(c.cfg.PreparedKey, "{snapshot_id}", snapshot)), nil
	}
	var key string
	suffix := "snapshot_id=" + snapshot + "/deals.parquet"
	for obj := range c.mc.ListObjects(ctx, c.cfg.CuratedBucket, minio.ListObjectsOptions{Prefix: c.cfg.PreparedPrefix, Recursive: true}) {
		if obj.Err != nil {
			return "", obj.Err
		}
		if obj.Key != suffix && !strings.HasSuffix(obj.Key, "/"+suffix) {
			continue
		}
		if key != "" {
			return "", fmt.Errorf("snapshot %s has multiple prepared objects; register prepared_uri explicitly", snapshot)
		}
		key = obj.Key
	}
	if key == "" {
		return "", fmt.Errorf("%w for snapshot %s", models.ErrPreparedNotFound, snapshot)
	}
	return URI(c.cfg.CuratedBucket, key), nil
}
func (c *Client) upload(ctx context.Context, uri string, data []byte, contentType string) (minio.UploadInfo, error) {
	bucket, key, err := ParseURI(uri)
	if err != nil {
		return minio.UploadInfo{}, err
	}
	return c.mc.PutObject(ctx, bucket, key, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{ContentType: contentType})
}

func (c *Client) SaveCurves(ctx context.Context, run *models.Run, data []byte) (string, models.ObjectRevision, error) {
	uri := URI(c.cfg.CuratedBucket, fmt.Sprintf("curve_snapshots/run_id=%s/plan=%s/curves.parquet", run.ID, run.PlanningToken))
	info, err := c.upload(ctx, uri, data, "application/vnd.apache.parquet")
	if err != nil {
		return "", models.ObjectRevision{}, err
	}
	revision := models.ObjectRevision{VersionID: info.VersionID, ETag: strings.Trim(info.ETag, "\"")}
	if !hasObjectIdentity(revision) {
		return "", models.ObjectRevision{}, errors.New("S3 did not identify the uploaded curves revision")
	}
	return uri, revision, nil
}

func (c *Client) Plan(ctx context.Context, run *models.Run, batchSize, maxBatches int) ([]models.Batch, models.ObjectRevision, error) {
	bucket, key, err := ParseURI(run.PreparedURI)
	if err != nil {
		return nil, models.ObjectRevision{}, err
	}
	info, err := c.mc.StatObject(ctx, bucket, key, minio.StatObjectOptions{VersionID: run.SourceVersion})
	if err != nil {
		switch minio.ToErrorResponse(err).Code {
		case "NoSuchKey", "NoSuchVersion":
			if run.SourceVersion != "" {
				return nil, models.ObjectRevision{}, fmt.Errorf("%w: source_version_id does not identify a stored object", models.ErrConflict)
			}
			return nil, models.ObjectRevision{}, fmt.Errorf("%w: %s", models.ErrPreparedNotFound, run.PreparedURI)
		}
		return nil, models.ObjectRevision{}, fmt.Errorf("stat prepared object: %w", err)
	}
	revision := models.ObjectRevision{VersionID: info.VersionID, ETag: info.ETag, Size: info.Size}
	if run.SourceVersion != "" && run.SourceVersion != revision.VersionID {
		return nil, models.ObjectRevision{}, fmt.Errorf("%w: source_version_id differs from stored object", models.ErrConflict)
	}
	if run.SourceETag != "" && run.SourceETag != revision.ETag {
		return nil, models.ObjectRevision{}, fmt.Errorf("%w: source_etag differs from stored object", models.ErrConflict)
	}
	if !hasObjectIdentity(revision) {
		return nil, models.ObjectRevision{}, errors.New("S3 did not identify the prepared object revision")
	}

	reader := &pinnedReader{
		ctx: ctx, core: minio.Core{Client: c.mc}, bucket: bucket, key: key, revision: revision,
	}
	batches, planErr := planRowGroups(ctx, run.ID, reader, revision.Size, batchSize, maxBatches, c.cfg.WorkerSlots)
	return batches, revision, planErr
}
func hasObjectIdentity(revision models.ObjectRevision) bool {
	return revision.ETag != "" || (revision.VersionID != "" && revision.VersionID != "null")
}
func batchID(runID string, seq int) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("%s/batch/%d", runID, seq))).String()
}
