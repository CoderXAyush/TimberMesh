package auth

import "github.com/timbermesh/platform/internal/platform"

// Config holds Auth Service settings.
type Config struct {
	Addr         string
	OTelEndpoint string
	ServiceName  string
}

// LoadConfig reads auth service configuration.
func LoadConfig() Config {
	return Config{
		Addr:         platform.EnvOr("AUTH_ADDR", ":8081"),
		OTelEndpoint: platform.EnvOr("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
		ServiceName:  platform.EnvOr("OTEL_SERVICE_NAME", "auth-service"),
	}
}
