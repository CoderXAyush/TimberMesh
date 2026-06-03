package gateway

import (
	"time"

	"github.com/timbermesh/platform/internal/platform"
)

// Config holds API Gateway settings.
type Config struct {
	Addr            string
	AuthURL         string
	InventoryURL    string
	OTelEndpoint    string
	ServiceName     string
	TrafficInterval time.Duration
}

// LoadConfig reads gateway configuration from the environment.
func LoadConfig() (Config, error) {
	interval, err := platform.EnvDuration("GATEWAY_TRAFFIC_INTERVAL", 0)
	if err != nil {
		return Config{}, err
	}
	return Config{
		Addr:            platform.EnvOr("GATEWAY_ADDR", ":8080"),
		AuthURL:         platform.EnvOr("AUTH_SERVICE_URL", "http://localhost:8081"),
		InventoryURL:    platform.EnvOr("INVENTORY_SERVICE_URL", "http://localhost:8082"),
		OTelEndpoint:    platform.EnvOr("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
		ServiceName:     platform.EnvOr("OTEL_SERVICE_NAME", "api-gateway"),
		TrafficInterval: interval,
	}, nil
}
