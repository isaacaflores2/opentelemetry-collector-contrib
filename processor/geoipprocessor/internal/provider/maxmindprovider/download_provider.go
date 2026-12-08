// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package maxmind // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/geoipprocessor/internal/provider/maxmindprovider"

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/geoipprocessor/internal/provider"
)

// errDatabaseUnavailable is returned by Location while no valid database is loaded.
var errDatabaseUnavailable = errors.New("geoip database is not available")

var _ provider.GeoIPProvider = (*maxMindDownloadProvider)(nil)

// maxMindDownloadProvider downloads a MaxMind City database, refreshes it,
// and enforces the database lifecycle in a single loop:
//   - the database is refreshed every refresh_interval
//   - the database is not used, and is deleted, after max_age without a successful check
//   - Location returns errDatabaseUnavailable while no database is loaded
//
// Location holds the read lock for the whole lookup. A replaced reader is
// closed only after the write lock was acquired, so no lookup still uses it.
type maxMindDownloadProvider struct {
	cfg    *DownloadConfig
	logger *zap.Logger

	downloader databaseDownloader
	// resolver is set in Start: the database_url_resolver extension, or
	// staticURLResolver for database_url.
	resolver databaseURLResolver
	// baseDir is the parent of dir. Empty means os.TempDir. dir holds the files this provider owns.
	baseDir string
	dir     string

	// mu guards currentDatabase.
	mu              sync.RWMutex
	currentDatabase *database

	shutdownCancel context.CancelFunc
	// wg tracks the refresh loop, so Close can wait for it to exit.
	wg sync.WaitGroup
}

func newMaxMindDownloadProvider(cfg *DownloadConfig, set processor.Settings) *maxMindDownloadProvider {
	return &maxMindDownloadProvider{cfg: cfg, logger: set.Logger}
}

// Location implements provider.GeoIPProvider for MaxMind.
// Returns errDatabaseUnavailable while a valid database has not been downloaded from the configured URL.
func (m *maxMindDownloadProvider) Location(ctx context.Context, addr netip.Addr) (attribute.Set, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.currentDatabase == nil {
		return attribute.Set{}, errDatabaseUnavailable
	}
	return m.currentDatabase.Location(ctx, addr)
}

// Close implements provider.GeoIPProvider. It stops the refresh loop, closes
// the current database, and deletes the provider files. It is safe to call
// when Start never ran.
func (m *maxMindDownloadProvider) Close(context.Context) error {
	// Stop the refresh loop.
	if m.shutdownCancel != nil {
		m.shutdownCancel()
	}

	// Wait for the loop to exit before closing the provider, so an in-flight
	// load can't store a database or write a file after the cleanup below.
	// Cancel aborts the download, and each attempt is bounded by downloadTimeout.
	m.wg.Wait()
	err := m.replace(nil)

	// Delete the database files. The directory is removed only when the provider owns it.
	if m.dir != "" {
		if rmErr := os.RemoveAll(m.dir); rmErr != nil {
			err = errors.Join(err, fmt.Errorf("deleting geoip storage directory: %w", rmErr))
		}
	}
	return err
}

// replace stores db (nil to stop enrichment), then closes the previous
// database and deletes its file. db is already downloaded and opened, so the
// write lock covers only the pointer change. The previous reader is closed
// after Unlock: Lock waited for in-flight lookups, and new lookups see db.
func (m *maxMindDownloadProvider) replace(db *database) error {
	m.mu.Lock()
	old := m.currentDatabase
	m.currentDatabase = db
	m.mu.Unlock()
	if old == nil {
		return nil
	}
	err := old.close()
	if err != nil {
		return fmt.Errorf("close old database: %w", err)
	}
	return nil
}

// Start resolves database_url_resolver, creates the provider directory, and starts the
// refresh loop. It waits up to startup_timeout for the first download. The
// download continues in the background after the timeout. A missing or
// invalid resolver extension always fails, regardless of on_startup_error.
func (m *maxMindDownloadProvider) Start(ctx context.Context, host component.Host) error {
	m.resolver = staticURLResolver(m.cfg.DatabaseURL)
	if id := m.cfg.DatabaseURLResolver; id != nil {
		ext, ok := host.GetExtensions()[*id]
		if !ok {
			return fmt.Errorf("database_url_resolver %q: extension not found", id)
		}
		resolver, ok := ext.(databaseURLResolver)
		if !ok {
			return fmt.Errorf("database_url_resolver %q: extension does not implement ResolveDatabaseURL", id)
		}
		m.resolver = resolver
	}

	dir, err := os.MkdirTemp(m.baseDir, "otelcol-geoipprocessor-")
	if err != nil {
		return fmt.Errorf("creating geoip storage directory: %w", err)
	}

	m.dir = dir
	if m.downloader == nil {
		m.downloader = newHTTPDownloader(dir)
	}

	var shutdownCtx context.Context
	shutdownCtx, m.shutdownCancel = context.WithCancel(context.Background())
	initialDownloadChan := make(chan error, 1)

	// start the background refresh loop
	m.wg.Add(1)
	go func(ctx context.Context) {
		defer m.wg.Done()

		// attempt the initial download
		err := m.loadDatabase(ctx)
		initialDownloadChan <- err

		// initialize optional timers to avoid using a nil timer
		failureTimer := time.NewTimer(m.cfg.FailureRetryInterval)
		expiryTimer := time.NewTimer(m.cfg.MaxAge)
		if err == nil {
			// a database was loaded, so a failure timer is not required
			failureTimer.Stop()
		} else {
			// no database was loaded, so expiry timer is not required
			expiryTimer.Stop()
		}

		ticker := time.NewTicker(m.cfg.RefreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-failureTimer.C:
				if err := m.loadDatabase(ctx); err != nil {
					failureTimer.Reset(m.cfg.FailureRetryInterval)
					continue
				}
				expiryTimer.Reset(m.cfg.MaxAge)
			case <-ticker.C:
				if err := m.loadDatabase(ctx); err == nil {
					failureTimer.Stop() // a pending retry is no longer needed
					expiryTimer.Reset(m.cfg.MaxAge)
				}
				ticker.Reset(m.cfg.RefreshInterval)
			case <-expiryTimer.C:
				err := m.replace(nil)
				m.logger.Error(
					"GeoIP database expired, geo location information will be unavailable until a download succeeds",
					zap.Duration("max_age", m.cfg.MaxAge),
					zap.Error(err),
				)
				failureTimer.Reset(m.cfg.FailureRetryInterval)
			}
		}
	}(shutdownCtx)

	// wait for the first download to complete
	var startErr error
	select {
	case startErr = <-initialDownloadChan:
		if startErr == nil {
			return nil
		}
	case <-time.After(m.cfg.StartupTimeout):
		startErr = fmt.Errorf("no database after startup_timeout %s", m.cfg.StartupTimeout)
	case <-ctx.Done():
		startErr = ctx.Err()
	}

	// handle startup error
	if m.cfg.OnStartupError == StartupErrorModeFail {
		// The collector does not call Close after a failed Start, so stop the
		// loop and delete the files here.
		closeErr := m.Close(ctx)
		return errors.Join(fmt.Errorf("loading geoip database: %w", startErr), closeErr)
	}

	m.logger.Warn(
		"GeoIP database is not available at startup, enrichment is skipped until a download succeeds",
		zap.Error(startErr),
		zap.Duration("startup_timeout", m.cfg.StartupTimeout),
	)
	return nil
}

// current returns the current database, or nil.
func (m *maxMindDownloadProvider) current() *database {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.currentDatabase
}

// databaseURLResolver is implemented by the extension referenced by
// database_url_resolver.
type databaseURLResolver interface {
	// ResolveDatabaseURL returns the URL to download the database from. It is
	// called before every download attempt, so the URL may be short-lived.
	ResolveDatabaseURL(ctx context.Context) (string, error)
}

// staticURLResolver is the default databaseURLResolver. It returns database_url.
type staticURLResolver string

func (s staticURLResolver) ResolveDatabaseURL(context.Context) (string, error) {
	return string(s), nil
}

// databaseDownloader downloads the database into the provider directory.
type databaseDownloader interface {
	// Download returns the path of the current database file. It returns the
	// same path when the database is unchanged.
	Download(ctx context.Context, url string) (string, error)
}

// database contains the base provider that holds the opened database
// and the file it was opened from.
type database struct {
	*maxMindProvider
	path string
}

// close closes the reader and deletes its file.
func (d *database) close() error {
	closeErr := d.Close(context.Background())
	removeErr := removeFile(d.path)
	return errors.Join(closeErr, removeErr)
}

// loadDatabase resolves the URL, downloads the database, and replaces the
// current database when the path changed. It logs the outcome: info when a new
// database is loaded, error on failure.
func (m *maxMindDownloadProvider) loadDatabase(ctx context.Context) (err error) {
	defer func() {
		switch {
		case err == nil:
			m.logger.Info("GeoIP database loaded")
		case errors.Is(err, context.Canceled):
			// Close canceled the loop. This is not a load failure.
		default:
			m.logger.Error("Failed to load GeoIP database", zap.Error(err))
		}
	}()

	// Bounds the resolver too, so a hung extension cannot delay expiry.
	loadCtx, cancel := context.WithTimeout(ctx, downloadTimeout)
	defer cancel()
	url, err := m.resolver.ResolveDatabaseURL(loadCtx)
	if err != nil {
		return fmt.Errorf("resolving database url: %w", err)
	}
	path, err := m.downloader.Download(loadCtx, url)
	if err != nil {
		return fmt.Errorf("downloading database: %w", err)
	}

	if db := m.current(); db != nil && db.path == path {
		return nil
	}
	db, err := openDatabase(path)
	if err != nil {
		// The file can't be used, so delete it.
		removeErr := removeFile(path)
		return errors.Join(err, removeErr)
	}

	// The new database is in use even if the previous one was not cleaned up,
	// so a cleanup failure is not a load failure.
	cleanupErr := m.replace(db)
	if cleanupErr != nil {
		m.logger.Warn("Failed to clean up previous GeoIP database", zap.Error(cleanupErr))
	}
	return nil
}

// openDatabase opens the database at path and rejects types other than City.
// A rejected database is closed. The caller deletes the file.
func openDatabase(path string) (*database, error) {
	p, err := newMaxMindProvider(&Config{DatabasePath: path})
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}

	dbType := p.geoReader.Metadata().DatabaseType
	switch dbType {
	case geoIP2CityDBType, geoLite2CityDBType:
		return &database{maxMindProvider: p, path: path}, nil
	}

	// p was never published, so no lookup can use it.
	rejectErr := fmt.Errorf("rejected downloaded database: %w type: %s", errUnsupportedDB, dbType)
	closeErr := p.Close(context.Background())
	if closeErr != nil {
		return nil, errors.Join(rejectErr, fmt.Errorf("closing rejected database: %w", closeErr))
	}
	return nil, rejectErr
}

// removeFile deletes path. A missing file is not an error.
func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("deleting database file: %w", err)
	}
	return nil
}
