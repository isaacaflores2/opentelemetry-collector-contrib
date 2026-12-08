// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package maxmind

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/processor/processortest"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/geoipprocessor/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/geoipprocessor/internal/provider/maxmindprovider/testdata"
)

var knownIP = netip.AddrFrom4([4]byte{1, 2, 3, 4})

type downloadFunc func(ctx context.Context, url string) (string, error)

func (f downloadFunc) Download(ctx context.Context, url string) (string, error) { return f(ctx, url) }

type resolverExtension struct {
	component.StartFunc
	component.ShutdownFunc
	url string
}

func (r *resolverExtension) ResolveDatabaseURL(context.Context) (string, error) { return r.url, nil }

type hostWithExtensions struct {
	component.Host
	extensions map[component.ID]component.Component
}

func (h hostWithExtensions) GetExtensions() map[component.ID]component.Component { return h.extensions }

// copyDB copies the generated test database name into dir as dst and returns its path.
func copyDB(t *testing.T, dbDir, name, dir, dst string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dbDir, name))
	require.NoError(t, err)
	path := filepath.Join(dir, dst)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

func newTestProvider(t *testing.T, cfg *DownloadConfig, dl databaseDownloader) (*maxMindDownloadProvider, *observer.ObservedLogs) {
	t.Helper()
	core, logs := observer.New(zap.DebugLevel)
	set := processortest.NewNopSettings(metadata.Type)
	set.Logger = zap.New(core)
	p := newMaxMindDownloadProvider(cfg, set)
	p.baseDir = t.TempDir()
	p.downloader = dl
	t.Cleanup(func() { require.NoError(t, p.Close(t.Context())) })
	return p, logs
}

func testConfig(mutate func(*DownloadConfig)) *DownloadConfig {
	cfg := createDefaultDownloadConfig()
	cfg.DatabaseURL = "https://example.com/db.mmdb"
	if mutate != nil {
		mutate(cfg)
	}
	return cfg
}

func TestDownloadProviderStart(t *testing.T) {
	t.Parallel()
	dbDir := testdata.GenerateLocalDB(t, "./testdata")
	resolverID := component.MustNewID("resolver")
	errDownload := errors.New("download failed")

	testCases := []struct {
		name       string
		cfg        *DownloadConfig
		extensions map[component.ID]component.Component
		// download is called with the provider dir and the requested URL.
		download      func(dir, url string) (string, error)
		wantErr       string
		wantAvailable bool
		wantLog       string
	}{
		{
			name: "download succeeds",
			cfg:  testConfig(nil),
			download: func(dir, _ string) (string, error) {
				return copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", dir, "a.mmdb"), nil
			},
			wantAvailable: true,
			wantLog:       "GeoIP database loaded",
		},
		{
			name:     "download fails with skip",
			cfg:      testConfig(nil),
			download: func(string, string) (string, error) { return "", errDownload },
			wantLog:  "GeoIP database is not available at startup, enrichment is skipped until a download succeeds",
		},
		{
			name:     "download fails with fail",
			cfg:      testConfig(func(c *DownloadConfig) { c.OnStartupError = StartupErrorModeFail }),
			download: func(string, string) (string, error) { return "", errDownload },
			wantErr:  "loading geoip database: downloading database: download failed",
		},
		{
			name: "resolver URL is downloaded",
			cfg: testConfig(func(c *DownloadConfig) {
				c.DatabaseURL = ""
				c.DatabaseURLResolver = &resolverID
			}),
			extensions: map[component.ID]component.Component{resolverID: &resolverExtension{url: "https://resolved"}},
			download: func(dir, url string) (string, error) {
				if url != "https://resolved" {
					return "", fmt.Errorf("unexpected url %q", url)
				}
				return copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", dir, "a.mmdb"), nil
			},
			wantAvailable: true,
		},
		{
			name:     "resolver extension not found",
			cfg:      testConfig(func(c *DownloadConfig) { c.DatabaseURLResolver = &resolverID }),
			download: func(string, string) (string, error) { return "", errDownload },
			wantErr:  `database_url_resolver "resolver": extension not found`,
		},
		{
			name: "resolver extension has wrong type",
			cfg:  testConfig(func(c *DownloadConfig) { c.DatabaseURLResolver = &resolverID }),
			extensions: map[component.ID]component.Component{resolverID: struct {
				component.StartFunc
				component.ShutdownFunc
			}{}},
			download: func(string, string) (string, error) { return "", errDownload },
			wantErr:  `database_url_resolver "resolver": extension does not implement ResolveDatabaseURL`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var p *maxMindDownloadProvider
			p, logs := newTestProvider(t, tc.cfg, downloadFunc(func(_ context.Context, url string) (string, error) {
				return tc.download(p.dir, url)
			}))

			host := hostWithExtensions{Host: componenttest.NewNopHost(), extensions: tc.extensions}
			err := p.Start(t.Context(), host)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				// A failed Start stops the loop and deletes the provider files.
				if p.dir != "" {
					_, statErr := os.Stat(p.dir)
					assert.ErrorIs(t, statErr, fs.ErrNotExist)
				}
				return
			}
			require.NoError(t, err)

			_, err = p.Location(t.Context(), knownIP)
			if tc.wantAvailable {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errDatabaseUnavailable)
			}
			if tc.wantLog != "" {
				assert.Equal(t, 1, logs.FilterMessage(tc.wantLog).Len())
			}
		})
	}
}

func TestDownloadProviderStartTimeoutContinuesDownload(t *testing.T) {
	t.Parallel()
	dbDir := testdata.GenerateLocalDB(t, "./testdata")
	release := make(chan struct{})
	var p *maxMindDownloadProvider
	p, _ = newTestProvider(t, testConfig(func(c *DownloadConfig) { c.StartupTimeout = 10 * time.Millisecond }),
		downloadFunc(func(context.Context, string) (string, error) {
			<-release
			return copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", p.dir, "a.mmdb"), nil
		}))

	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	_, err := p.Location(t.Context(), knownIP)
	require.ErrorIs(t, err, errDatabaseUnavailable)

	close(release)
	require.Eventually(t, func() bool {
		_, err := p.Location(t.Context(), knownIP)
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
}

func TestDownloadProviderRefresh(t *testing.T) {
	t.Parallel()
	dbDir := testdata.GenerateLocalDB(t, "./testdata")

	testCases := []struct {
		name string
		// next returns the second download result. first is the path of the first one.
		next       func(dir, first string) string
		wantErr    string
		wantSwap   bool
		wantFirst  bool // first file still exists
		wantLocate bool
		// wantNextDeleted is true when the second download can't be used and its file is deleted.
		wantNextDeleted bool
		// lockDir makes the provider dir read-only after the second download, so
		// deleting the first file fails.
		lockDir bool
	}{
		{
			name:       "same path keeps database",
			next:       func(_, first string) string { return first },
			wantFirst:  true,
			wantLocate: true,
		},
		{
			name:       "new path swaps and deletes old file",
			next:       func(dir, _ string) string { return copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", dir, "b.mmdb") },
			wantSwap:   true,
			wantLocate: true,
		},
		{
			name:            "unsupported database type is rejected",
			next:            func(dir, _ string) string { return copyDB(t, dbDir, "GeoIP2-ISP-Test.mmdb", dir, "b.mmdb") },
			wantErr:         "rejected downloaded database: unsupported geo IP database type type: GeoIP2-ISP",
			wantFirst:       true,
			wantLocate:      true,
			wantNextDeleted: true,
		},
		{
			name: "corrupt database is deleted",
			next: func(dir, _ string) string {
				path := filepath.Join(dir, "b.mmdb")
				require.NoError(t, os.WriteFile(path, []byte("not a database"), 0o600))
				return path
			},
			wantErr:         "opening database: could not open geoip database",
			wantFirst:       true,
			wantLocate:      true,
			wantNextDeleted: true,
		},
		{
			name:       "cleanup failure is not a load failure",
			next:       func(dir, _ string) string { return copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", dir, "b.mmdb") },
			lockDir:    true,
			wantSwap:   true,
			wantFirst:  true,
			wantLocate: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.lockDir && runtime.GOOS == "windows" {
				t.Skip("directory permissions do not prevent deletes on Windows")
			}
			var p *maxMindDownloadProvider
			var calls atomic.Int32
			var first, next string
			p, _ = newTestProvider(t, testConfig(nil), downloadFunc(func(context.Context, string) (string, error) {
				if calls.Add(1) == 1 {
					first = copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", p.dir, "a.mmdb")
					return first, nil
				}
				next = tc.next(p.dir, first)
				if tc.lockDir {
					require.NoError(t, os.Chmod(p.dir, 0o500))
				}
				return next, nil
			}))
			require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
			if tc.lockDir {
				// Registered after newTestProvider, so it runs before Close deletes the dir.
				t.Cleanup(func() { require.NoError(t, os.Chmod(p.dir, 0o700)) })
			}
			before := p.current()

			err := p.loadDatabase(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tc.wantSwap, before != p.current())
			_, statErr := os.Stat(first)
			assert.Equal(t, tc.wantFirst, statErr == nil)
			_, err = p.Location(t.Context(), knownIP)
			assert.Equal(t, tc.wantLocate, err == nil)
			_, statErr = os.Stat(next)
			assert.Equal(t, tc.wantNextDeleted, errors.Is(statErr, fs.ErrNotExist))
		})
	}
}

func TestDownloadProviderExpire(t *testing.T) {
	t.Parallel()
	dbDir := testdata.GenerateLocalDB(t, "./testdata")
	const expiredMsg = "GeoIP database expired, geo location information will be unavailable until a download succeeds"

	testCases := []struct {
		name            string
		refreshInterval time.Duration
		refreshFails    bool
		wantExpired     bool
	}{
		{
			// The default refresh_interval never ticks, so only the expiry timer fires.
			name:            "no successful check within max_age",
			refreshInterval: defaultRefreshInterval,
			refreshFails:    true,
			wantExpired:     true,
		},
		{
			name:            "successful checks reset expiry",
			refreshInterval: 10 * time.Millisecond,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var p *maxMindDownloadProvider
			var path string
			var calls atomic.Int32
			p, logs := newTestProvider(t, testConfig(func(c *DownloadConfig) {
				c.MaxAge = 50 * time.Millisecond
				c.RefreshInterval = tc.refreshInterval
			}), downloadFunc(func(context.Context, string) (string, error) {
				if calls.Add(1) == 1 {
					path = copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", p.dir, "a.mmdb")
					return path, nil
				}
				if tc.refreshFails {
					return "", errors.New("download failed")
				}
				return path, nil // unchanged database
			}))
			require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))

			if !tc.wantExpired {
				assert.Never(t, func() bool {
					_, err := p.Location(t.Context(), knownIP)
					return err != nil
				}, 200*time.Millisecond, 10*time.Millisecond)
				assert.Greater(t, calls.Load(), int32(1))
				assert.Equal(t, 0, logs.FilterMessage(expiredMsg).Len())
				return
			}

			// The expiry log is written after the database is replaced and its file deleted.
			require.Eventually(t, func() bool {
				return logs.FilterMessage(expiredMsg).Len() == 1
			}, 5*time.Second, 10*time.Millisecond)
			_, err := p.Location(t.Context(), knownIP)
			require.ErrorIs(t, err, errDatabaseUnavailable)
			_, err = os.Stat(path)
			assert.ErrorIs(t, err, fs.ErrNotExist)
		})
	}
}

func TestDownloadProviderClose(t *testing.T) {
	t.Parallel()
	dbDir := testdata.GenerateLocalDB(t, "./testdata")

	t.Run("without start", func(t *testing.T) {
		t.Parallel()
		p := newMaxMindDownloadProvider(testConfig(nil), processortest.NewNopSettings(metadata.Type))
		require.NoError(t, p.Close(t.Context()))
	})

	// The load ignores cancellation. Close must wait for it, so no database
	// is stored after Close returns.
	t.Run("waits for in-flight load", func(t *testing.T) {
		t.Parallel()
		// Outside the provider dir, so the load can open it after Close ran.
		outside := t.TempDir()
		started := make(chan struct{})
		release := make(chan struct{})
		p, _ := newTestProvider(t, testConfig(func(c *DownloadConfig) { c.StartupTimeout = time.Millisecond }),
			downloadFunc(func(context.Context, string) (string, error) {
				close(started)
				<-release
				return copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", outside, "a.mmdb"), nil
			}))
		require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
		<-started

		closed := make(chan error, 1)
		go func() { closed <- p.Close(t.Context()) }()
		select {
		case err := <-closed:
			t.Fatalf("Close returned before the in-flight load finished: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		close(release)
		require.NoError(t, <-closed)

		_, err := p.Location(t.Context(), knownIP)
		require.ErrorIs(t, err, errDatabaseUnavailable)
		_, err = os.Stat(filepath.Join(outside, "a.mmdb"))
		assert.ErrorIs(t, err, fs.ErrNotExist)
	})

	t.Run("after start deletes files", func(t *testing.T) {
		t.Parallel()
		var p *maxMindDownloadProvider
		p, _ = newTestProvider(t, testConfig(nil), downloadFunc(func(context.Context, string) (string, error) {
			return copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", p.dir, "a.mmdb"), nil
		}))
		require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
		require.NoError(t, p.Close(t.Context()))

		_, err := p.Location(t.Context(), knownIP)
		require.ErrorIs(t, err, errDatabaseUnavailable)
		_, err = os.Stat(p.dir)
		assert.ErrorIs(t, err, fs.ErrNotExist)
	})
}

// TestDownloadProviderConcurrentSwap runs lookups during swaps, so -race and
// unmapped-memory faults surface. Replaced readers are closed and their files
// deleted, so exactly one database file remains.
func TestDownloadProviderConcurrentSwap(t *testing.T) {
	t.Parallel()
	dbDir := testdata.GenerateLocalDB(t, "./testdata")
	var p *maxMindDownloadProvider
	var n atomic.Int32
	p, _ = newTestProvider(t, testConfig(nil), downloadFunc(func(context.Context, string) (string, error) {
		return copyDB(t, dbDir, "GeoLite2-City-Test.mmdb", p.dir, fmt.Sprintf("%d.mmdb", n.Add(1))), nil
	}))
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for ctx.Err() == nil {
				if _, err := p.Location(ctx, knownIP); err != nil {
					t.Errorf("Location: %v", err)
					return
				}
			}
		})
	}
	for range 50 {
		err := p.loadDatabase(t.Context())
		require.NoError(t, err)
	}
	cancel()
	wg.Wait()

	files, err := os.ReadDir(p.dir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	assert.Equal(t, filepath.Base(p.current().path), files[0].Name())
}
