package aggregator

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// App orchestrates the aggregator HTTP surface, consumer, and tier worker.
type App struct {
	cfg        Config
	log        *slog.Logger
	consumer   *Consumer
	indexer    *Indexer
	tierWorker *TierWorker
	metrics    *Metrics
	httpSrv    *http.Server
}

// NewApp constructs the aggregator application with injected dependencies.
func NewApp(cfg Config, log *slog.Logger) (*App, error) {
	redisClient := NewRedisClient(cfg)
	indexer := NewIndexer(redisClient)
	parser := NewParser()
	chunks := NewChunkWriter(cfg.ChunkDataDir)
	metrics := NewMetrics()
	consumer := NewConsumer(cfg, parser, indexer, chunks, metrics, log)

	store, err := NewObjectStore(cfg)
	if err != nil {
		return nil, err
	}
	tierWorker := NewTierWorker(cfg, store, indexer, log)

	mux := http.NewServeMux()
	app := &App{
		cfg:        cfg,
		log:        log,
		consumer:   consumer,
		indexer:    indexer,
		tierWorker: tierWorker,
		metrics:    metrics,
		httpSrv: &http.Server{
			Addr:              cfg.HTTPAddr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		},
	}
	mux.HandleFunc("GET /healthz", app.handleHealth)
	mux.HandleFunc("GET /readyz", app.handleReady)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /api/traces/{traceId}", app.handleGetTrace)
	if cfg.EnablePprof {
		mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}
	return app, nil
}

// Run blocks until a shutdown signal is received or a component exits with error.
func (a *App) Run(ctx context.Context) error {
	if err := a.indexer.Ping(ctx); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	var wg sync.WaitGroup
	errCh := make(chan error, 3)

	wg.Add(1)
	go func() {
		defer wg.Done()
		a.log.Info("kafka consumer starting",
			"topic", a.cfg.KafkaTopic,
			"workers", a.cfg.WorkerCount,
			"brokers", a.cfg.KafkaBrokers,
		)
		if err := a.consumer.Run(ctx); err != nil && ctx.Err() == nil {
			errCh <- err
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if a.cfg.TieringEnabled {
			a.log.Info("tier worker starting",
				"threshold", a.cfg.TierAgeThreshold,
				"poll", a.cfg.TierPollInterval,
			)
			if err := a.tierWorker.Run(ctx); err != nil && ctx.Err() == nil {
				errCh <- err
			}
		} else {
			<-ctx.Done()
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		a.log.Info("http server listening", "addr", a.cfg.HTTPAddr)
		if err := a.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	select {
	case <-sigCh:
		a.log.Info("shutdown signal received")
		cancel()
	case err := <-errCh:
		cancel()
		return err
	case <-ctx.Done():
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()

	if err := a.httpSrv.Shutdown(shutdownCtx); err != nil {
		a.log.Warn("http shutdown", "error", err)
	}

	wg.Wait()

	if err := a.consumer.Close(); err != nil {
		a.log.Warn("consumer close", "error", err)
	}
	if err := a.indexer.Close(); err != nil {
		a.log.Warn("redis close", "error", err)
	}

	processed, failed := a.consumer.Stats()
	a.log.Info("aggregator stopped", "spans_indexed", processed, "failures", failed)
	return nil
}

func (a *App) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (a *App) handleReady(w http.ResponseWriter, r *http.Request) {
	if err := a.indexer.Ping(r.Context()); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "not_ready", "error": err.Error()})
		return
	}
	processed, failed := a.consumer.Stats()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":         "ready",
		"spans_indexed":  processed,
		"index_failures": failed,
		"tiering":        a.cfg.TieringEnabled,
	})
}

func (a *App) handleGetTrace(w http.ResponseWriter, r *http.Request) {
	traceID := r.PathValue("traceId")
	if traceID == "" {
		http.Error(w, "traceId required", http.StatusBadRequest)
		return
	}
	graph, err := a.indexer.GetTraceGraph(r.Context(), traceID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(graph)
}
