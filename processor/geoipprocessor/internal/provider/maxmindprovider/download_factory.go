// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package maxmind // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/geoipprocessor/internal/provider/maxmindprovider"

import (
	"context"

	"go.opentelemetry.io/collector/processor"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/geoipprocessor/internal/provider"
)

// DownloadTypeStr is the value of the provider key in the configuration.
const DownloadTypeStr = "maxmind_download"

// DownloadFactory is the factory for the MaxMind download provider.
type DownloadFactory struct{}

var _ provider.GeoIPProviderFactory = (*DownloadFactory)(nil)

// CreateDefaultConfig implements provider.GeoIPProviderFactory.
func (*DownloadFactory) CreateDefaultConfig() provider.Config {
	return createDefaultDownloadConfig()
}

// CreateGeoIPProvider implements provider.GeoIPProviderFactory. It performs
// no I/O. The first download happens in Start.
func (*DownloadFactory) CreateGeoIPProvider(_ context.Context, set processor.Settings, cfg provider.Config) (provider.GeoIPProvider, error) {
	return newMaxMindDownloadProvider(cfg.(*DownloadConfig), set), nil
}
