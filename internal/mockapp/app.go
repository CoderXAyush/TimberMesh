package mockapp

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

// App coordinates telemetry and the order HTTP service.
type App struct {
	cfg       Config
	log       *slog.Logger
	telemetry *TelemetryProvider
	service   *OrderService
}

// NewApp constructs the mock microservice with injected telemetry.
func NewApp(cfg Config, log *slog.Logger) (*App, error) {
	return &App{cfg: cfg, log: log}, nil
}

// Run starts OTLP export and the HTTP server until interrupted.
func (a *App) Run(ctx context.Context) error {
	telemetry, err := NewTelemetryProvider(ctx, a.cfg)
	if err != nil {
		return err
	}
	a.telemetry = telemetry

	tracer := telemetry.Tracer("order-service")
	a.service = NewOrderService(a.cfg, a.log, tracer)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	errCh := make(chan error, 1)
	go func() {
		if err := a.service.Run(ctx); err != nil && ctx.Err() == nil {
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

	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
	defer shutdownCancel()
	if err := a.telemetry.Shutdown(shutdownCtx); err != nil {
		a.log.Warn("telemetry shutdown", "error", err)
	}
	a.log.Info("mock app stopped")
	return nil
}
