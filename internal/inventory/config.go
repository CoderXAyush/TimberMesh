package inventory

import "github.com/timbermesh/platform/internal/platform"

// Config holds Inventory Service settings.
type Config struct {
	Addr         string
	OTelEndpoint string
	ServiceName  string
}

// LoadConfig reads inventory service configuration.
func LoadConfig() Config {
	return Config{
		Addr:         platform.EnvOr("INVENTORY_ADDR", ":8082"),
		OTelEndpoint: platform.EnvOr("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
		ServiceName:  platform.EnvOr("OTEL_SERVICE_NAME", "inventory-service"),
	}
}
