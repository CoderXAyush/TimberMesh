package aggregator

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/segmentio/kafka-go"
)

// ingestJob carries a Kafka message into the worker pool.
type ingestJob struct {
	msg kafka.Message
}

// Consumer reads OTLP payloads from Kafka and indexes span metadata via workers.
type Consumer struct {
	cfg         Config
	reader      *kafka.Reader
	parser      *Parser
	indexer     *Indexer
	chunks      *ChunkWriter
	metrics     *Metrics
	log         *slog.Logger

	processed atomic.Uint64
	failed    atomic.Uint64
}

// NewConsumer wires Kafka, parser, indexer, and optional chunk writer.
func NewConsumer(cfg Config, parser *Parser, indexer *Indexer, chunks *ChunkWriter, metrics *Metrics, log *slog.Logger) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.KafkaBrokers,
		Topic:          cfg.KafkaTopic,
		GroupID:        cfg.KafkaGroupID,
		MinBytes:       cfg.ReadMinBytes,
		MaxBytes:       cfg.ReadMaxBytes,
		MaxWait:        cfg.ReadMaxWait,
		CommitInterval: cfg.CommitInterval,
	})
	return &Consumer{
		cfg:       cfg,
		reader:    reader,
		parser:    parser,
		indexer:   indexer,
		chunks:    chunks,
		metrics: metrics,
		log:     log,
	}
}

// Run starts the fetch loop and worker pool until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) error {
	jobs := make(chan ingestJob, c.cfg.JobBufferSize)
	errCh := make(chan error, 1)

	var wg sync.WaitGroup
	for i := 0; i < c.cfg.WorkerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			c.worker(ctx, workerID, jobs)
		}(i)
	}

	go func() {
		defer close(jobs)
		if err := c.fetchLoop(ctx, jobs); err != nil && ctx.Err() == nil {
			select {
			case errCh <- err:
			default:
			}
		}
	}()

	wg.Wait()

	select {
	case err := <-errCh:
		return err
	default:
		return ctx.Err()
	}
}

func (c *Consumer) fetchLoop(ctx context.Context, jobs chan<- ingestJob) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("kafka fetch: %w", err)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case jobs <- ingestJob{msg: msg}:
			if c.metrics != nil {
				c.metrics.JobQueueDepth.Set(float64(len(jobs)))
			}
		}
	}
}

func (c *Consumer) worker(ctx context.Context, workerID int, jobs <-chan ingestJob) {
	for {
		select {
		case <-ctx.Done():
			return
		case job, ok := <-jobs:
			if !ok {
				return
			}
			c.handleMessage(ctx, workerID, job.msg)
		}
	}
}

func (c *Consumer) handleMessage(ctx context.Context, workerID int, msg kafka.Message) {
	if c.metrics != nil {
		c.metrics.MessagesTotal.Inc()
	}
	spans, err := c.parser.ParseExportRequest(msg.Value)
	if err != nil {
		c.failed.Add(1)
		if c.metrics != nil {
			c.metrics.MessagesFailed.Inc()
		}
		c.log.Debug("parse skipped", "worker", workerID, "error", err, "size", len(msg.Value))
		return
	}
	if len(spans) == 0 {
		return
	}

	service := spans[0].ServiceName
	if c.chunks != nil {
		rel, werr := c.chunks.Write(ctx, service, msg.Value)
		if werr != nil {
			c.log.Warn("chunk write", "worker", workerID, "error", werr)
		} else if rel != "" {
			for i := range spans {
				spans[i].PayloadLocal = rel
			}
		}
	}

	if err := c.indexer.IndexSpans(ctx, spans); err != nil {
		c.failed.Add(1)
		if c.metrics != nil {
			c.metrics.IndexFailures.Add(float64(len(spans)))
			c.metrics.MessagesFailed.Inc()
		}
		c.log.Error("index failed", "worker", workerID, "error", err, "spans", len(spans))
		return
	}
	if err := c.reader.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
		c.log.Warn("kafka commit failed", "worker", workerID, "error", err, "offset", msg.Offset)
	}
	c.processed.Add(uint64(len(spans)))
	if c.metrics != nil {
		c.metrics.SpansIndexed.Add(float64(len(spans)))
	}
}

// Stats returns processed and failed counters.
func (c *Consumer) Stats() (processed, failed uint64) {
	return c.processed.Load(), c.failed.Load()
}

// Close shuts down the Kafka reader.
func (c *Consumer) Close() error {
	return c.reader.Close()
}
