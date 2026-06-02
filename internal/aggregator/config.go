package aggregator

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration loaded from the environment.
type Config struct {
	KafkaBrokers   []string
	KafkaTopic     string
	KafkaGroupID   string
	RedisAddr      string
	RedisPassword  string
	RedisDB        int
	WorkerCount    int
	JobBufferSize  int
	ReadMinBytes   int
	ReadMaxBytes   int
	ReadMaxWait    time.Duration
	CommitInterval time.Duration
	HTTPAddr       string
	ChunkDataDir   string
	TieringEnabled bool
	TierAgeThreshold time.Duration
	TierPollInterval time.Duration
	S3Endpoint     string
	S3AccessKey    string
	S3SecretKey    string
	S3Bucket       string
	S3UseSSL       bool
	EnablePprof    bool
}

// LoadConfig reads aggregator settings from environment variables.
func LoadConfig() (Config, error) {
	cfg := Config{
		KafkaBrokers:   splitCSV(envOr("KAFKA_BROKERS", "localhost:9092")),
		KafkaTopic:     envOr("KAFKA_TOPIC", "timbermesh.telemetry.raw"),
		KafkaGroupID:   envOr("KAFKA_GROUP_ID", "timbermesh-aggregator"),
		RedisAddr:      envOr("REDIS_ADDR", "localhost:6379"),
		RedisPassword:  os.Getenv("REDIS_PASSWORD"),
		ReadMinBytes:   1,
		ReadMaxBytes:   10e6,
		ReadMaxWait:    500 * time.Millisecond,
		CommitInterval: time.Second,
		HTTPAddr:         envOr("AGGREGATOR_HTTP_ADDR", ":8090"),
		ChunkDataDir:     envOr("CHUNK_DATA_DIR", "./data/chunks"),
		S3Endpoint:       envOr("S3_ENDPOINT", "localhost:9000"),
		S3AccessKey:      envOr("S3_ACCESS_KEY", "timbermesh"),
		S3SecretKey:      envOr("S3_SECRET_KEY", "timbermeshsecret"),
		S3Bucket:         envOr("S3_BUCKET", "timbermesh-cold"),
		TieringEnabled:   envOr("TIERING_ENABLED", "true") == "true",
		EnablePprof:      envOr("AGGREGATOR_PPROF", "true") == "true",
	}

	var err error
	cfg.TierAgeThreshold, err = envDuration("TIER_AGE_THRESHOLD", 2*time.Hour)
	if err != nil {
		return Config{}, err
	}
	cfg.TierPollInterval, err = envDuration("TIER_POLL_INTERVAL", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	cfg.S3UseSSL = envOr("S3_USE_SSL", "false") == "true"

	cfg.RedisDB, err = envInt("REDIS_DB", 0)
	if err != nil {
		return Config{}, err
	}
	cfg.WorkerCount, err = envInt("AGGREGATOR_WORKERS", 8)
	if err != nil {
		return Config{}, err
	}
	cfg.JobBufferSize, err = envInt("AGGREGATOR_JOB_BUFFER", 256)
	if err != nil {
		return Config{}, err
	}

	if cfg.WorkerCount < 1 {
		return Config{}, fmt.Errorf("AGGREGATOR_WORKERS must be >= 1")
	}
	if cfg.JobBufferSize < 1 {
		return Config{}, fmt.Errorf("AGGREGATOR_JOB_BUFFER must be >= 1")
	}

	return cfg, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

func envInt(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}

func splitCSV(s string) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == ',' {
			part := trimSpace(s[start:i])
			if part != "" {
				out = append(out, part)
			}
			start = i + 1
		}
	}
	if len(out) == 0 {
		return []string{s}
	}
	return out
}

func trimSpace(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}
