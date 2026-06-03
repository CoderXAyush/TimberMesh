package aggregator

import (
	"bufio"
	"compress/gzip"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// ChunkWriter persists raw OTLP payloads to gzip files by date and service hour.
type ChunkWriter struct {
	baseDir string
	mu      sync.Mutex
}

// NewChunkWriter creates a writer rooted at baseDir (e.g. ./data/chunks).
func NewChunkWriter(baseDir string) *ChunkWriter {
	return &ChunkWriter{baseDir: baseDir}
}

// Write stores payload bytes and returns a relative path reference.
func (w *ChunkWriter) Write(ctx context.Context, service string, payload []byte) (string, error) {
	if len(payload) == 0 {
		return "", nil
	}
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	default:
	}

	now := time.Now().UTC()
	if service == "" {
		service = "unknown"
	}
	rel := filepath.Join(
		now.Format("2006-01-02"),
		sanitizePath(service),
		fmt.Sprintf("%02d", now.Hour()),
		fmt.Sprintf("chunk-%d.json.gz", now.UnixNano()),
	)
	abs := filepath.Join(w.baseDir, rel)

	w.mu.Lock()
	defer w.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return "", fmt.Errorf("mkdir chunk dir: %w", err)
	}

	f, err := os.Create(abs)
	if err != nil {
		return "", fmt.Errorf("create chunk: %w", err)
	}
	gw := gzip.NewWriter(f)
	bw := bufio.NewWriter(gw)
	if _, err := bw.Write(payload); err != nil {
		_ = f.Close()
		return "", err
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		return "", err
	}
	if err := gw.Close(); err != nil {
		_ = f.Close()
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	return rel, nil
}

func sanitizePath(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			out = append(out, c)
		} else {
			out = append(out, '_')
		}
	}
	if len(out) == 0 {
		return "unknown"
	}
	return string(out)
}
