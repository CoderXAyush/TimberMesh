package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/timbermesh/platform/internal/platform/httpclient"
	"github.com/timbermesh/platform/internal/platform/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Service is the API Gateway with W3C trace propagation to downstream services.
type Service struct {
	cfg    Config
	log    *slog.Logger
	tracer trace.Tracer
	client *http.Client
	server *http.Server
	rng    *rand.Rand
}

// NewService constructs the gateway HTTP server.
func NewService(cfg Config, log *slog.Logger, tracer trace.Tracer) *Service {
	s := &Service{
		cfg:    cfg,
		log:    log,
		tracer: tracer,
		client: httpclient.New(5 * time.Second),
		rng:    rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 2)),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("POST /api/orders", s.handleCreateOrder)
	s.server = &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

// Run serves HTTP and optional synthetic traffic until shutdown.
func (s *Service) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	errCh := make(chan error, 1)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		s.log.Info("api gateway listening", "addr", s.cfg.Addr)
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	if s.cfg.TrafficInterval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.runSyntheticTraffic(ctx)
		}()
	}

	select {
	case <-sigCh:
		s.log.Info("shutdown signal received")
		cancel()
	case err := <-errCh:
		cancel()
		return err
	case <-ctx.Done():
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := s.server.Shutdown(shutdownCtx); err != nil {
		return err
	}
	wg.Wait()
	return nil
}

func (s *Service) runSyntheticTraffic(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.TrafficInterval)
	defer ticker.Stop()
	base := "http://127.0.0.1" + s.cfg.Addr
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/orders", http.NoBody)
			if err != nil {
				continue
			}
			resp, err := s.client.Do(req)
			if err != nil {
				continue
			}
			_ = resp.Body.Close()
		}
	}
}

func (s *Service) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Service) handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ctx, span := s.tracer.Start(ctx, "gateway.create_order",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()

	orderID := fmt.Sprintf("ord-%d", s.rng.IntN(1_000_000))
	span.SetAttributes(attribute.String("order.id", orderID))

	if err := s.callAuth(ctx, orderID); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	if err := s.callInventory(ctx, orderID); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{
		"id":     orderID,
		"status": "confirmed",
	})
}

func (s *Service) callAuth(ctx context.Context, orderID string) error {
	ctx, span := s.tracer.Start(ctx, "gateway.call_auth")
	defer span.End()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.AuthURL+"/validate", http.NoBody)
	if err != nil {
		return err
	}
	req.Header.Set("X-Order-ID", orderID)
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("auth failed: %s", string(body))
	}
	return nil
}

func (s *Service) callInventory(ctx context.Context, orderID string) error {
	ctx, span := s.tracer.Start(ctx, "gateway.call_inventory")
	defer span.End()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.InventoryURL+"/reserve", http.NoBody)
	if err != nil {
		return err
	}
	req.Header.Set("X-Order-ID", orderID)
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("inventory failed: %s", string(body))
	}
	return nil
}

// RunApp boots telemetry and the gateway service.
func RunApp(ctx context.Context, log *slog.Logger) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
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

	svc := NewService(cfg, log, tp.Tracer("api-gateway"))
	return svc.Run(ctx)
}
