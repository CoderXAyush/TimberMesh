package mockapp

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// TelemetryProvider wraps OTLP export and tracer lifecycle.
type TelemetryProvider struct {
	tracerProvider *sdktrace.TracerProvider
	shutdown       func(context.Context) error
}

// NewTelemetryProvider configures async OTLP HTTP export to the collector.
func NewTelemetryProvider(ctx context.Context, cfg Config) (*TelemetryProvider, error) {
	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(cfg.OTelEndpoint),
		otlptracehttp.WithInsecure(),
	)
	if err != nil {
		return nil, fmt.Errorf("otlp exporter: %w", err)
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(cfg.ServiceName),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("resource: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter,
			sdktrace.WithBatchTimeout(200*time.Millisecond),
			sdktrace.WithMaxExportBatchSize(512),
		),
		sdktrace.WithResource(res),
	)

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	return &TelemetryProvider{
		tracerProvider: tp,
		shutdown:       tp.Shutdown,
	}, nil
}

// Tracer returns a named tracer for the order service.
func (t *TelemetryProvider) Tracer(name string) trace.Tracer {
	return t.tracerProvider.Tracer(name)
}

// Shutdown flushes pending spans.
func (t *TelemetryProvider) Shutdown(ctx context.Context) error {
	return t.shutdown(ctx)
}

// SpanAttr builds common order attributes without heap churn for static keys.
func SpanAttr(orderID string, amount float64) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("order.id", orderID),
		attribute.Float64("order.amount", amount),
	}
}
