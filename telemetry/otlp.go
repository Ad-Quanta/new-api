package telemetry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	instrumentationName   = "github.com/QuantumNous/new-api/telemetry"
	genAIDetailsEventName = "gen_ai.client.inference.operation.details"
	genAIErrorEventName   = "gen_ai.client.operation.exception"
	defaultContentBytes   = 256 << 10
	maxContentBytes       = 1 << 20
)

type runtime struct {
	logger          otellog.Logger
	tracer          trace.Tracer
	loggerProvider  *sdklog.LoggerProvider
	tracerProvider  *sdktrace.TracerProvider
	captureContent  bool
	maxContentBytes int
}

var (
	telemetryMu sync.RWMutex
	telemetry   *runtime
)

func Init() error {
	if common.GetEnvOrDefaultBool("OTEL_SDK_DISABLED", false) ||
		!common.GetEnvOrDefaultBool("GENAI_TELEMETRY_ENABLED", false) {
		return nil
	}
	if err := validateOTLPEndpoints(); err != nil {
		return err
	}

	telemetryMu.RLock()
	alreadyInitialized := telemetry != nil
	telemetryMu.RUnlock()
	if alreadyInitialized {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	logExporter, err := otlploghttp.New(ctx)
	if err != nil {
		return fmt.Errorf("create OTLP log exporter: %w", err)
	}
	traceExporter, err := otlptracehttp.New(ctx)
	if err != nil {
		_ = logExporter.Shutdown(ctx)
		return fmt.Errorf("create OTLP trace exporter: %w", err)
	}
	res, err := telemetryResource(ctx)
	if err != nil {
		_ = logExporter.Shutdown(ctx)
		_ = traceExporter.Shutdown(ctx)
		return err
	}
	sampler, err := traceSampler()
	if err != nil {
		_ = logExporter.Shutdown(ctx)
		_ = traceExporter.Shutdown(ctx)
		return err
	}

	loggerProvider := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logExporter)),
	)
	tracerProvider := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
		sdktrace.WithBatcher(traceExporter),
	)
	configured := &runtime{
		logger: loggerProvider.Logger(
			instrumentationName,
			otellog.WithInstrumentationVersion(common.Version),
		),
		tracer: tracerProvider.Tracer(
			instrumentationName,
			trace.WithInstrumentationVersion(common.Version),
		),
		loggerProvider: loggerProvider,
		tracerProvider: tracerProvider,
		captureContent: common.GetEnvOrDefaultBool(
			"OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT",
			false,
		),
		maxContentBytes: min(
			positiveEnv("GENAI_TELEMETRY_MAX_CONTENT_BYTES", defaultContentBytes),
			maxContentBytes,
		),
	}

	telemetryMu.Lock()
	if telemetry != nil {
		telemetryMu.Unlock()
		_ = loggerProvider.Shutdown(ctx)
		_ = tracerProvider.Shutdown(ctx)
		return nil
	}
	telemetry = configured
	telemetryMu.Unlock()

	common.SysLog("GenAI telemetry enabled with OpenTelemetry semantic conventions")
	return nil
}

func Enabled() bool {
	return currentTelemetry() != nil
}

func currentTelemetry() *runtime {
	telemetryMu.RLock()
	defer telemetryMu.RUnlock()
	return telemetry
}

func emitInteraction(ctx context.Context, interaction Interaction) {
	current := currentTelemetry()
	if current == nil {
		return
	}
	body, err := common.Marshal(interaction)
	if err != nil {
		common.SysError("marshal GenAI interaction failed: " + err.Error())
		return
	}

	record := interactionLogRecord(interaction, string(body))
	current.logger.Emit(ctx, record)
	if interaction.ErrorType != "" {
		current.logger.Emit(ctx, exceptionLogRecord(interaction))
	}
}

func Shutdown(ctx context.Context) error {
	telemetryMu.Lock()
	current := telemetry
	telemetry = nil
	telemetryMu.Unlock()
	if current == nil {
		return nil
	}
	return errors.Join(
		current.loggerProvider.Shutdown(ctx),
		current.tracerProvider.Shutdown(ctx),
	)
}

func interactionLogRecord(interaction Interaction, body string) otellog.Record {
	var record otellog.Record
	timestamp, err := time.Parse(time.RFC3339Nano, interaction.Timestamp)
	if err != nil {
		timestamp = time.Now()
	}
	record.SetTimestamp(timestamp)
	record.SetObservedTimestamp(time.Now())
	record.SetEventName(genAIDetailsEventName)
	record.SetSeverity(otellog.SeverityInfo)
	record.SetSeverityText("INFO")
	record.SetBody(attribute.StringValue(body))
	record.AddAttributes(interactionAttributes(interaction)...)
	return record
}

func exceptionLogRecord(interaction Interaction) otellog.Record {
	var record otellog.Record
	record.SetTimestamp(time.Now())
	record.SetObservedTimestamp(time.Now())
	record.SetEventName(genAIErrorEventName)
	record.SetSeverity(otellog.SeverityWarn)
	record.SetSeverityText("WARN")
	record.AddAttributes(
		attribute.String("exception.type", interaction.ErrorType),
		attribute.String("gen_ai.operation.name", interaction.OperationName),
		attribute.String("gen_ai.provider.name", interaction.Provider),
	)
	return record
}

func interactionAttributes(interaction Interaction) []attribute.KeyValue {
	attributes := make([]attribute.KeyValue, 0, 24)
	attributes = appendString(attributes, "gen_ai.operation.name", interaction.OperationName)
	attributes = appendString(attributes, "gen_ai.provider.name", interaction.Provider)
	attributes = appendString(attributes, "gen_ai.request.model", interaction.RequestModel)
	attributes = appendString(attributes, "gen_ai.response.model", interaction.ResponseModel)
	attributes = appendString(attributes, "gen_ai.response.id", interaction.ResponseID)
	attributes = appendString(attributes, "gen_ai.conversation.id", interaction.ConversationID)
	attributes = appendString(attributes, "gen_ai.request.previous_response.id", interaction.PreviousResponseID)
	attributes = appendString(attributes, "gen_ai.request.reasoning.level", interaction.ReasoningLevel)
	attributes = appendString(attributes, "gen_ai.output.type", interaction.OutputType)
	attributes = appendString(attributes, "server.address", interaction.ServerAddress)
	attributes = appendString(attributes, "error.type", interaction.ErrorType)
	attributes = appendString(attributes, "newapi.request.id", interaction.RequestID)
	if interaction.ServerPort > 0 {
		attributes = append(attributes, attribute.Int("server.port", interaction.ServerPort))
	}
	if interaction.RequestMaxTokens > 0 {
		attributes = append(attributes, attribute.Int("gen_ai.request.max_tokens", interaction.RequestMaxTokens))
	}
	if interaction.Provider == "openai" {
		attributes = appendString(attributes, "openai.api.type", "responses")
		attributes = appendString(attributes, "openai.request.service_tier", interaction.RequestServiceTier)
		attributes = appendString(attributes, "openai.response.service_tier", interaction.ResponseServiceTier)
		attributes = appendString(attributes, "openai.response.system_fingerprint", interaction.SystemFingerprint)
	}
	if interaction.Stream {
		attributes = append(attributes, attribute.Bool("gen_ai.request.stream", true))
		if interaction.HasTTFT {
			attributes = append(attributes, attribute.Float64(
				"gen_ai.response.time_to_first_chunk",
				float64(interaction.TTFTMs)/1000,
			))
		}
	}
	if interaction.ConversationCompacted {
		attributes = append(attributes, attribute.Bool("gen_ai.conversation.compacted", true))
	}
	if interaction.InputTokens > 0 {
		attributes = append(attributes, attribute.Int("gen_ai.usage.input_tokens", interaction.InputTokens))
	}
	if interaction.OutputTokens > 0 {
		attributes = append(attributes, attribute.Int("gen_ai.usage.output_tokens", interaction.OutputTokens))
	}
	if interaction.CachedTokens > 0 {
		attributes = append(attributes, attribute.Int("gen_ai.usage.cache_read.input_tokens", interaction.CachedTokens))
	}
	if interaction.CacheWriteTokens > 0 {
		attributes = append(attributes, attribute.Int("gen_ai.usage.cache_write.input_tokens", interaction.CacheWriteTokens))
	}
	if interaction.ReasoningTokens > 0 {
		attributes = append(attributes, attribute.Int("gen_ai.usage.reasoning.output_tokens", interaction.ReasoningTokens))
	}
	if len(interaction.FinishReasons) > 0 {
		attributes = append(attributes, attribute.StringSlice("gen_ai.response.finish_reasons", interaction.FinishReasons))
	}
	return attributes
}
func appendString(values []attribute.KeyValue, key, value string) []attribute.KeyValue {
	if value == "" {
		return values
	}
	return append(values, attribute.String(key, value))
}

func telemetryResource(ctx context.Context) (*resource.Resource, error) {
	attributes := []attribute.KeyValue{
		semconv.ServiceName(common.GetEnvOrDefaultString("OTEL_SERVICE_NAME", "new-api")),
	}
	if version := strings.TrimSpace(os.Getenv("OTEL_SERVICE_VERSION")); version != "" {
		attributes = append(attributes, semconv.ServiceVersion(version))
	}
	res, err := resource.New(
		ctx,
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
		resource.WithAttributes(attributes...),
	)
	if err != nil {
		return nil, fmt.Errorf("create OpenTelemetry resource: %w", err)
	}
	return res, nil
}

func validateOTLPEndpoints() error {
	shared := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	logs := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"))
	traces := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"))
	if shared == "" && (logs == "" || traces == "") {
		return errors.New(
			"GENAI_TELEMETRY_ENABLED requires OTEL_EXPORTER_OTLP_ENDPOINT or both signal-specific endpoints",
		)
	}
	return nil
}

func traceSampler() (sdktrace.Sampler, error) {
	name := strings.TrimSpace(os.Getenv("OTEL_TRACES_SAMPLER"))
	if name == "" {
		name = "parentbased_always_on"
	}
	ratio := func() (sdktrace.Sampler, error) {
		value := strings.TrimSpace(os.Getenv("OTEL_TRACES_SAMPLER_ARG"))
		if value == "" {
			return nil, errors.New("OTEL_TRACES_SAMPLER_ARG is required for ratio sampling")
		}
		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil || parsed < 0 || parsed > 1 {
			return nil, fmt.Errorf("invalid OTEL_TRACES_SAMPLER_ARG %q", value)
		}
		return sdktrace.TraceIDRatioBased(parsed), nil
	}

	switch name {
	case "always_on":
		return sdktrace.AlwaysSample(), nil
	case "always_off":
		return sdktrace.NeverSample(), nil
	case "parentbased_always_on":
		return sdktrace.ParentBased(sdktrace.AlwaysSample()), nil
	case "parentbased_always_off":
		return sdktrace.ParentBased(sdktrace.NeverSample()), nil
	case "traceidratio":
		return ratio()
	case "parentbased_traceidratio":
		sampler, err := ratio()
		if err != nil {
			return nil, err
		}
		return sdktrace.ParentBased(sampler), nil
	default:
		return nil, fmt.Errorf("unsupported OTEL_TRACES_SAMPLER %q", name)
	}
}

func positiveEnv(name string, fallback int) int {
	value := common.GetEnvOrDefault(name, fallback)
	if value <= 0 {
		return fallback
	}
	return value
}
