package aggregator

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// TierWorker uploads aged local chunks to object storage and updates Redis pointers.
type TierWorker struct {
	cfg     Config
	store   *ObjectStore
	indexer *Indexer
	log     *slog.Logger
}

// NewTierWorker constructs a background tiering worker.
func NewTierWorker(cfg Config, store *ObjectStore, indexer *Indexer, log *slog.Logger) *TierWorker {
	return &TierWorker{cfg: cfg, store: store, indexer: indexer, log: log}
}

// Run polls for stale chunk files until ctx is canceled.
func (t *TierWorker) Run(ctx context.Context) error {
	if !t.cfg.TieringEnabled || t.store == nil {
		<-ctx.Done()
		return ctx.Err()
	}
	if err := t.store.EnsureBucket(ctx); err != nil {
		return err
	}

	ticker := time.NewTicker(t.cfg.TierPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := t.tick(ctx); err != nil && ctx.Err() == nil {
				t.log.Warn("tier tick", "error", err)
			}
		}
	}
}

func (t *TierWorker) tick(ctx context.Context) error {
	files, err := WalkChunkFiles(t.cfg.ChunkDataDir)
	if err != nil {
		return err
	}
	cutoff := time.Now().Add(-t.cfg.TierAgeThreshold)
	for _, abs := range files {
		info, err := os.Stat(abs)
		if err != nil {
			continue
		}
		if info.ModTime().After(cutoff) {
			continue
		}
		rel, err := filepath.Rel(t.cfg.ChunkDataDir, abs)
		if err != nil {
			continue
		}
		objectKey := strings.ReplaceAll(rel, string(filepath.Separator), "/")
		uri, err := t.store.UploadFile(ctx, abs, objectKey)
		if err != nil {
			t.log.Warn("upload chunk", "path", abs, "error", err)
			continue
		}
		if err := t.indexer.UpdatePayloadURIByLocalPath(ctx, rel, uri); err != nil {
			t.log.Warn("update redis payload uri", "rel", rel, "error", err)
			continue
		}
		if err := os.Remove(abs); err != nil {
			t.log.Warn("remove local chunk", "path", abs, "error", err)
		}
		t.log.Info("tiered chunk to object storage", "uri", uri)
	}
	return nil
}
