package telemetry

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"

	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.27.0"
)

const instrumentationName = "github.com/QuantumNous/new-api/telemetry"

var provider atomic.Pointer[sdktrace.TracerProvider]

func Init() error {
	if common.GetEnvOrDefaultBool("OTEL_SDK_DISABLED", false) ||
		!common.GetEnvOrDefaultBool("OTEL_INSTRUMENTATION_GENAI_ENABLED", false) {
		return nil
	}

	if provider.Load() != nil {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return fmt.Errorf("create OTLP trace exporter: %w", err)
	}
	res, err := resource.New(
		ctx,
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
		resource.WithAttributes(
			semconv.ServiceName(common.GetEnvOrDefaultString("OTEL_SERVICE_NAME", "new-api")),
			semconv.ServiceVersion(common.Version),
		),
	)
	if err != nil {
		_ = exporter.Shutdown(ctx)
		return fmt.Errorf("create OpenTelemetry resource: %w", err)
	}

	configured := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithBatcher(exporter),
	)
	if !provider.CompareAndSwap(nil, configured) {
		_ = configured.Shutdown(ctx)
		return nil
	}

	common.SysLog("OpenTelemetry GenAI tracing enabled")
	return nil
}

func Shutdown(ctx context.Context) error {
	configured := provider.Swap(nil)
	if configured == nil {
		return nil
	}
	return configured.Shutdown(ctx)
}

func tracerProvider() *sdktrace.TracerProvider {
	return provider.Load()
}
