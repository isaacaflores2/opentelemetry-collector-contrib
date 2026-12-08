// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package maxmind // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/geoipprocessor/internal/provider/maxmindprovider"

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"
)

const (
	// shortcut: fixed timeout and no TLS or header settings. Add a confighttp
	// client block when a source needs a custom CA, mTLS, or headers.
	downloadTimeout = 5 * time.Minute
	// maxDownloadSize limits the response body size.
	maxDownloadSize = 1 << 30
)

var (
	errNoMMDBInArchive  = errors.New("no .mmdb file found in archive")
	errDownloadTooLarge = errors.New("database download exceeds size limit")
)

// httpDownloader implements databaseDownloader over HTTP. Its fields are
// accessed only by the refresh loop goroutine.
type httpDownloader struct {
	client *http.Client
	dir    string

	// etag and lastModified are sent as conditional request headers.
	etag         string
	lastModified string
	// path is the file of the last successful download.
	path string
}

var _ databaseDownloader = (*httpDownloader)(nil)

// newHTTPDownloader creates a downloader that writes files to dir.
func newHTTPDownloader(dir string) *httpDownloader {
	return &httpDownloader{client: &http.Client{Timeout: downloadTimeout}, dir: dir}
}

// Download implements databaseDownloader. A 304 response returns the current
// path. Basic auth credentials come from the URL userinfo. Returned errors
// never contain the URL.
func (*httpDownloader) Download(_ context.Context, _ string) (string, error) {
	// TODO(#3)
	panic("not implemented")
}

// extractMMDB streams r into dir and returns the path of the database file,
// named <sha256 of r>.mmdb. r may be a tar.gz, tar, or raw .mmdb stream.
// LICENSE and COPYRIGHT entries from an archive are written next to the database.
// If the file already exists, the existing path is returned.
func extractMMDB(_ io.Reader, _ string) (string, error) {
	// TODO(#3)
	panic("not implemented")
}

// redactURLError returns the cause of a *url.Error, which contains the URL and
// its credentials.
func redactURLError(_ error) error {
	// TODO(#3)
	panic("not implemented")
}
