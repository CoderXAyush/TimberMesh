package aggregator

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	keySpanHashPrefix = "timbermesh:span:"
	keyTimelineZSet   = "timbermesh:spans:timeline"
	keyTraceSpanSet   = "timbermesh:trace:"
)

// Indexer persists span metadata into Redis hashes and a time-ordered sorted set.
type Indexer struct {
	client *redis.Client
}

// NewIndexer constructs a Redis-backed trace metadata indexer.
func NewIndexer(client *redis.Client) *Indexer {
	return &Indexer{client: client}
}

// IndexSpan writes span fields to a Redis hash and adds a timeline entry.
func (idx *Indexer) IndexSpan(ctx context.Context, meta SpanMeta) error {
	spanKey := keySpanHashPrefix + meta.TraceID + ":" + meta.SpanID
	traceMembersKey := keyTraceSpanSet + meta.TraceID + ":spans"

	fields := map[string]interface{}{
		"trace_id":      meta.TraceID,
		"span_id":       meta.SpanID,
		"parent_id":     meta.ParentID,
		"service_name":  meta.ServiceName,
		"name":          meta.Name,
		"duration_ns":   strconv.FormatInt(meta.DurationNS, 10),
		"start_time_ns": strconv.FormatInt(meta.StartTimeNS, 10),
		"has_error":     strconv.FormatBool(meta.HasError),
		"indexed_at":    time.Now().UTC().Format(time.RFC3339Nano),
	}
	if meta.PayloadLocal != "" {
		fields["payload_local"] = meta.PayloadLocal
	}

	pipe := idx.client.Pipeline()
	pipe.HSet(ctx, spanKey, fields)
	pipe.ZAdd(ctx, keyTimelineZSet, redis.Z{
		Score:  float64(meta.StartTimeNS),
		Member: meta.TraceID + ":" + meta.SpanID,
	})
	pipe.SAdd(ctx, traceMembersKey, meta.SpanID)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("redis index span %s/%s: %w", meta.TraceID, meta.SpanID, err)
	}
	return nil
}

// IndexSpans indexes multiple spans sequentially; callers may parallelize per span.
func (idx *Indexer) IndexSpans(ctx context.Context, spans []SpanMeta) error {
	for i := range spans {
		if err := idx.IndexSpan(ctx, spans[i]); err != nil {
			return err
		}
	}
	return nil
}

// Ping verifies Redis connectivity.
func (idx *Indexer) Ping(ctx context.Context) error {
	return idx.client.Ping(ctx).Err()
}

// UpdatePayloadURIByLocalPath sets payload_uri and clears payload_local for matching spans.
func (idx *Indexer) UpdatePayloadURIByLocalPath(ctx context.Context, localRel, uri string) error {
	iter := idx.client.Scan(ctx, 0, keySpanHashPrefix+"*", 200).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		local, err := idx.client.HGet(ctx, key, "payload_local").Result()
		if err != nil || local != localRel {
			continue
		}
		pipe := idx.client.Pipeline()
		pipe.HSet(ctx, key, "payload_uri", uri)
		pipe.HDel(ctx, key, "payload_local")
		if _, err := pipe.Exec(ctx); err != nil {
			return err
		}
	}
	return iter.Err()
}

// Close closes the underlying Redis client.
func (idx *Indexer) Close() error {
	return idx.client.Close()
}

// NewRedisClient builds a go-redis client from aggregator configuration.
func NewRedisClient(cfg Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
}
