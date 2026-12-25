package curves

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

const maxParquetSize = 1 << 20

type Client struct {
	endpoint *url.URL
	apiKey   string
	http     *http.Client
}

func New(baseURL, path, apiKey string) (*Client, error) {
	base, err := url.Parse(baseURL)
	if err != nil || base.Hostname() == "" || (base.Scheme != "http" && base.Scheme != "https") || base.User != nil || strings.ContainsAny(baseURL, "?#") {
		return nil, fmt.Errorf("CURVES_BASE_URL must be an HTTP(S) URL without credentials, query or fragment")
	}
	route, err := url.Parse(path)
	if err != nil || !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") || strings.ContainsAny(path, "?#") {
		return nil, fmt.Errorf("CURVES_PATH must be an absolute path without query or fragment")
	}
	return &Client{
		endpoint: base.JoinPath(route.EscapedPath()),
		apiKey:   apiKey,
		http: &http.Client{
			Timeout:       10 * time.Second,
			CheckRedirect: checkRedirect,
		},
	}, nil
}

func (c *Client) Fetch(ctx context.Context, snapshotDate string) ([]byte, error) {
	endpoint := *c.endpoint
	query := url.Values{"format": {"parquet"}}
	if snapshotDate != "" {
		query.Set("snapshot_date", snapshotDate)
	}
	endpoint.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/octet-stream")
	if c.apiKey != "" {
		req.Header.Set("X-Metabase-Apikey", c.apiKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("curves API returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxParquetSize+1))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if len(data) > maxParquetSize {
		return nil, fmt.Errorf("curve Parquet exceeds %d bytes", maxParquetSize)
	}
	if err := validateParquet(data); err != nil {
		return nil, err
	}
	return data, nil
}

func checkRedirect(req *http.Request, via []*http.Request) error {
	original := via[0].URL
	query, pinned := req.URL.Query(), original.Query()
	if req.URL.Scheme != original.Scheme || req.URL.Host != original.Host || req.URL.User != nil ||
		!slices.Equal(query["snapshot_date"], pinned["snapshot_date"]) ||
		!slices.Equal(query["format"], pinned["format"]) || len(via) >= 10 {
		return http.ErrUseLastResponse
	}
	return nil
}
