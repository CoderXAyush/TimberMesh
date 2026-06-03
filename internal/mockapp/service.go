package mockapp

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// OrderService is an instrumented HTTP order API that emits trace spans.
type OrderService struct {
	cfg    Config
	log    *slog.Logger
	tracer trace.Tracer
	server *http.Server
	rng    *rand.Rand
}

// NewOrderService wires HTTP handlers and OpenTelemetry tracing.
func NewOrderService(cfg Config, log *slog.Logger, tracer trace.Tracer) *OrderService {
	svc := &OrderService{
		cfg:    cfg,
		log:    log,
		tracer: tracer,
		rng:    rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1)),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", svc.handleHealth)
	mux.HandleFunc("POST /orders", svc.handleCreateOrder)
	mux.HandleFunc("GET /orders/{id}", svc.handleGetOrder)

	svc.server = &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return svc
}

// Run serves HTTP traffic and synthetic load until ctx is canceled.
func (s *OrderService) Run(ctx context.Context) error {
	errCh := make(chan error, 1)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		s.log.Info("order service listening", "addr", s.cfg.Addr)
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		s.runSyntheticTraffic(ctx)
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		return err
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.server.Shutdown(shutdownCtx); err != nil {
		return err
	}
	wg.Wait()
	return nil
}

func (s *OrderService) runSyntheticTraffic(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.TrafficInterval)
	defer ticker.Stop()

	client := &http.Client{Timeout: 3 * time.Second}
	base := "http://127.0.0.1" + s.cfg.Addr

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/orders", http.NoBody)
			if err != nil {
				continue
			}
			resp, err := client.Do(req)
			if err != nil {
				s.log.Debug("synthetic request failed", "error", err)
				continue
			}
			_ = resp.Body.Close()
		}
	}
}

func (s *OrderService) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *OrderService) handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ctx, span := s.tracer.Start(ctx, "create_order",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()

	orderID := fmt.Sprintf("ord-%d", s.rng.IntN(1_000_000))
	amount := float64(s.rng.IntN(50000)) / 100.0
	span.SetAttributes(SpanAttr(orderID, amount)...)

	if err := s.simulateOrderPipeline(ctx, orderID, amount); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id":     orderID,
		"amount": amount,
		"status": "confirmed",
	})
}

func (s *OrderService) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")
	ctx, span := s.tracer.Start(ctx, "get_order",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()
	span.SetAttributes(attribute.String("order.id", id))

	s.simulateInventoryLookup(ctx, id)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"id": id, "status": "confirmed"})
}

func (s *OrderService) simulateOrderPipeline(ctx context.Context, orderID string, amount float64) error {
	ctx, validateSpan := s.tracer.Start(ctx, "validate_order")
	if amount <= 0 {
		err := fmt.Errorf("invalid order amount")
		validateSpan.RecordError(err)
		validateSpan.SetStatus(codes.Error, err.Error())
		validateSpan.End()
		return err
	}
	validateSpan.End()

	ctx, paySpan := s.tracer.Start(ctx, "charge_payment")
	s.sleepJitter(2, 12)
	if s.rng.IntN(100) < 3 {
		err := fmt.Errorf("payment gateway timeout")
		paySpan.RecordError(err)
		paySpan.SetStatus(codes.Error, err.Error())
		paySpan.End()
		return err
	}
	paySpan.End()

	return s.simulateInventoryLookup(ctx, orderID)
}

func (s *OrderService) simulateInventoryLookup(ctx context.Context, orderID string) error {
	ctx, span := s.tracer.Start(ctx, "reserve_inventory")
	defer span.End()
	span.SetAttributes(attribute.String("order.id", orderID))
	s.sleepJitter(3, 18)
	return nil
}

func (s *OrderService) sleepJitter(minMS, maxMS int) {
	if maxMS <= minMS {
		time.Sleep(time.Duration(minMS) * time.Millisecond)
		return
	}
	delay := minMS + s.rng.IntN(maxMS-minMS+1)
	time.Sleep(time.Duration(delay) * time.Millisecond)
}
