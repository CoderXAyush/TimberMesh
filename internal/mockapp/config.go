package mockapp

import (
	"fmt"
	"os"
	"time"
)

// Config holds mock order service settings.
type Config struct {
	Addr             string
	TrafficInterval  time.Duration
	OTelEndpoint     string
	ServiceName      string
	InsecureOTLP     bool
}

// LoadConfig reads mock-app configuration from the environment.
func LoadConfig() (Config, error) {
	cfg := Config{
		Addr:         envOr("MOCK_APP_ADDR", ":8080"),
		OTelEndpoint: envOr("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
		ServiceName:  envOr("OTEL_SERVICE_NAME", "order-service"),
		InsecureOTLP: envOr("OTEL_EXPORTER_OTLP_INSECURE", "true") == "true",
	}

	intervalStr := envOr("MOCK_APP_TRAFFIC_INTERVAL", "750ms")
	d, err := time.ParseDuration(intervalStr)
	if err != nil {
		return Config{}, fmt.Errorf("MOCK_APP_TRAFFIC_INTERVAL: %w", err)
	}
	cfg.TrafficInterval = d
	return cfg, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
