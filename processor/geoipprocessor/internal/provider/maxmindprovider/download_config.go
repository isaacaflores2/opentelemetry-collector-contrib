// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package maxmind // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/geoipprocessor/internal/provider/maxmindprovider"

import (
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configopaque"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/geoipprocessor/internal/provider"
)

// StartupErrorMode controls the behavior when the first database download fails.
type StartupErrorMode string

const (
	// StartupErrorModeSkip starts the collector and skips enrichment until a database is available.
	StartupErrorModeSkip StartupErrorMode = "skip"
	// StartupErrorModeFail fails the collector startup.
	StartupErrorModeFail StartupErrorMode = "fail"
)

const (
	defaultRefreshInterval      = 24 * time.Hour
	defaultFailureRetryInterval = time.Minute
	defaultMaxAge               = 30 * 24 * time.Hour
	defaultStartupTimeout       = 30 * time.Second

	// minRefreshInterval bounds the request rate against licensed sources.
	minRefreshInterval = time.Hour
	// maxAllowedAge is the longest time a database may be used without a
	// successful check against its source (MaxMind EULA).
	maxAllowedAge = 30 * 24 * time.Hour
)

// DownloadConfig defines configuration for the MaxMind download provider.
type DownloadConfig struct {
	// DatabaseURL is the URL to download the database from. It may contain
	// basic auth credentials in its userinfo. Exactly one of DatabaseURL or
	// DatabaseURLResolver must be set.
	DatabaseURL configopaque.String `mapstructure:"database_url"`

	// DatabaseURLResolver is the ID of an extension that resolves the URL to
	// download the database from, before each download attempt.
	DatabaseURLResolver *component.ID `mapstructure:"database_url_resolver"`

	// RefreshInterval is the time between database refresh attempts during normal operation.
	RefreshInterval time.Duration `mapstructure:"refresh_interval"`

	// FailureRetryInterval the download retry internal when no database is available.
	// It is intended to be shorter than RefreshInterval so that the provider can quickly recover.
	// It is ignored when a database is available.
	FailureRetryInterval time.Duration `mapstructure:"failure_retry_interval"`

	// MaxAge is the longest time the database is used without a successful
	// check. After MaxAge, enrichment stops and the database is deleted.
	MaxAge time.Duration `mapstructure:"max_age"`

	// OnStartupError controls the behavior when no database is available
	// after StartupTimeout.
	OnStartupError StartupErrorMode `mapstructure:"on_startup_error"`

	// StartupTimeout is the longest time Start waits for the first download.
	StartupTimeout time.Duration `mapstructure:"startup_timeout"`

	// prevent unkeyed literal initialization
	_ struct{}
}

var _ provider.Config = (*DownloadConfig)(nil)

func createDefaultDownloadConfig() *DownloadConfig {
	return &DownloadConfig{
		RefreshInterval:      defaultRefreshInterval,
		FailureRetryInterval: defaultFailureRetryInterval,
		MaxAge:               defaultMaxAge,
		OnStartupError:       StartupErrorModeSkip,
		StartupTimeout:       defaultStartupTimeout,
	}
}

// Validate implements provider.Config.
// Rules: exactly one of database_url (absolute URL) or database_url_resolver;
// 0 < max_age <= maxAllowedAge; minRefreshInterval <= refresh_interval < max_age;
// startup_timeout > 0; on_startup_error is skip or fail.
func (*DownloadConfig) Validate() error {
	// TODO(#1)
	return nil
}
