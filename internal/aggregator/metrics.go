package aggregator

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics exposes Prometheus counters for aggregator operations.
type Metrics struct {
	SpansIndexed   prometheus.Counter
	IndexFailures  prometheus.Counter
	MessagesTotal  prometheus.Counter
	MessagesFailed prometheus.Counter
	TierUploads    prometheus.Counter
	JobQueueDepth  prometheus.Gauge
}

// NewMetrics registers aggregator Prometheus metrics.
func NewMetrics() *Metrics {
	return &Metrics{
		SpansIndexed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "timbermesh_spans_indexed_total",
			Help: "Total spans indexed into Redis",
		}),
		IndexFailures: promauto.NewCounter(prometheus.CounterOpts{
			Name: "timbermesh_index_failures_total",
			Help: "Total span indexing failures",
		}),
		MessagesTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "timbermesh_kafka_messages_consumed_total",
			Help: "Total Kafka messages consumed",
		}),
		MessagesFailed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "timbermesh_kafka_messages_failed_total",
			Help: "Total Kafka messages that failed processing",
		}),
		TierUploads: promauto.NewCounter(prometheus.CounterOpts{
			Name: "timbermesh_tier_uploads_total",
			Help: "Total chunk files uploaded to cold storage",
		}),
		JobQueueDepth: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "timbermesh_consumer_job_queue_depth",
			Help: "Approximate depth of the internal ingest job queue",
		}),
	}
}
