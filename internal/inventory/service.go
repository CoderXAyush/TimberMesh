package inventory

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/timbermesh/platform/internal/platform/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Service manages inventory reservations.
type Service struct {
	cfg    Config
	log    *slog.Logger
	tracer trace.Tracer
	server *http.Server
	rng    *rand.Rand
}

// NewService constructs the inventory HTTP server.
func NewService(cfg Config, log *slog.Logger, tracer trace.Tracer) *Service {
	s := &Service{
		cfg:    cfg,
		log:    log,
		tracer: tracer,
		rng:    rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 4)),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("POST /reserve", s.handleReserve)
	mux.HandleFunc("GET /items/{id}", s.handleGetItem)
	s.server = &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

// Run serves until shutdown.
func (s *Service) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	errCh := make(chan error, 1)
	go func() {
		s.log.Info("inventory service listening", "addr", s.cfg.Addr)
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	select {
	case <-sigCh:
		cancel()
	case err := <-errCh:
		cancel()
		return err
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	return s.server.Shutdown(shutdownCtx)
}

func (s *Service) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Service) handleReserve(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	orderID := r.Header.Get("X-Order-ID")
	ctx, span := s.tracer.Start(ctx, "inventory.reserve",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()
	span.SetAttributes(attribute.String("order.id", orderID))

	ctx, lockSpan := s.tracer.Start(ctx, "inventory.lock_stock")
	time.Sleep(time.Duration(3+s.rng.IntN(15)) * time.Millisecond)
	lockSpan.End()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"reserved": "true", "sku": "SKU-42"})
}

func (s *Service) handleGetItem(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")
	ctx, span := s.tracer.Start(ctx, "inventory.get_item",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()
	span.SetAttributes(attribute.String("item.id", id))
	time.Sleep(time.Duration(1+s.rng.IntN(5)) * time.Millisecond)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "qty": 100})
}

// RunApp boots telemetry and the inventory service.
func RunApp(ctx context.Context, log *slog.Logger) error {
	cfg := LoadConfig()
	tp, err := telemetry.NewProvider(ctx, telemetry.Config{
		Endpoint:    cfg.OTelEndpoint,
		ServiceName: cfg.ServiceName,
	})
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = tp.Shutdown(shutdownCtx)
	}()
	return NewService(cfg, log, tp.Tracer("inventory-service")).Run(ctx)
}
