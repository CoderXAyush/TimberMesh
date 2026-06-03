package auth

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
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Service validates tokens for the order mesh.
type Service struct {
	cfg    Config
	log    *slog.Logger
	tracer trace.Tracer
	server *http.Server
	rng    *rand.Rand
}

// NewService constructs the auth HTTP server.
func NewService(cfg Config, log *slog.Logger, tracer trace.Tracer) *Service {
	s := &Service{
		cfg:    cfg,
		log:    log,
		tracer: tracer,
		rng:    rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 3)),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("POST /validate", s.handleValidate)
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
		s.log.Info("auth service listening", "addr", s.cfg.Addr)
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

func (s *Service) handleValidate(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	orderID := r.Header.Get("X-Order-ID")
	ctx, span := s.tracer.Start(ctx, "auth.validate",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()
	span.SetAttributes(attribute.String("order.id", orderID))

	ctx, checkSpan := s.tracer.Start(ctx, "auth.check_token")
	time.Sleep(time.Duration(2+s.rng.IntN(8)) * time.Millisecond)
	if s.rng.IntN(100) < 2 {
		checkSpan.SetStatus(codes.Error, "token invalid")
		checkSpan.End()
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	checkSpan.End()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"valid": "true", "subject": "user-demo"})
}

// RunApp boots telemetry and the auth service.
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
	return NewService(cfg, log, tp.Tracer("auth-service")).Run(ctx)
}
