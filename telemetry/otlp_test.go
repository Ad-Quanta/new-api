package telemetry

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	lognoop "go.opentelemetry.io/otel/log/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestInteractionLogRecordUsesGenAISemanticConventions(t *testing.T) {
	interaction := Interaction{
		Timestamp:           "2026-08-29T00:00:00Z",
		RequestID:           "req-1",
		OperationName:       "chat",
		Provider:            "openai",
		RequestModel:        "gpt-5",
		ResponseModel:       "gpt-5-2026-08-01",
		ConversationID:      "conversation-1",
		PreviousResponseID:  "resp-previous",
		ResponseID:          "resp-1",
		OutputType:          "json",
		RequestServiceTier:  "priority",
		ResponseServiceTier: "priority",
		SystemFingerprint:   "fp-1",
		ServerAddress:       "api.openai.com",
		ServerPort:          443,
		RequestMaxTokens:    1024,
		Stream:              true,
		FinishReasons:       []string{"stop"},
		InputTokens:         100,
		OutputTokens:        20,
		CachedTokens:        40,
		CacheWriteTokens:    5,
		ReasoningTokens:     10,
		ReasoningLevel:      "medium",
		TTFTMs:              250,
		HasTTFT:             true,
	}
	body, err := common.Marshal(interaction)
	require.NoError(t, err)
	record := interactionLogRecord(interaction, string(body))

	assert.Equal(t, genAIDetailsEventName, record.EventName())
	assert.Equal(t, "INFO", record.SeverityText())
	assert.Equal(t, attribute.STRING, record.Body().Type())
	attributes := recordAttributes(&record)
	assert.Equal(t, "chat", attributes["gen_ai.operation.name"].AsString())
	assert.Equal(t, "openai", attributes["gen_ai.provider.name"].AsString())
	assert.Equal(t, "gpt-5", attributes["gen_ai.request.model"].AsString())
	assert.Equal(t, "gpt-5-2026-08-01", attributes["gen_ai.response.model"].AsString())
	assert.Equal(t, "conversation-1", attributes["gen_ai.conversation.id"].AsString())
	assert.Equal(t, "responses", attributes["openai.api.type"].AsString())
	assert.Equal(t, int64(443), attributes["server.port"].AsInt64())
	assert.InDelta(t, 0.25, attributes["gen_ai.response.time_to_first_chunk"].AsFloat64(), 0.0001)
	assert.Equal(t, []string{"stop"}, attributes["gen_ai.response.finish_reasons"].AsStringSlice())
}

func TestNonStreamingRecordOmitsStreamingOnlyAttributes(t *testing.T) {
	record := interactionLogRecord(Interaction{
		Timestamp:     "2026-08-29T00:00:00Z",
		OperationName: "chat",
		Provider:      "anthropic",
		RequestModel:  "claude-sonnet",
		TTFTMs:        250,
	}, "{}")
	attributes := recordAttributes(&record)

	assert.NotContains(t, attributes, "gen_ai.request.stream")
	assert.NotContains(t, attributes, "gen_ai.response.time_to_first_chunk")
	assert.NotContains(t, attributes, "openai.api.type")
}

func TestExceptionRecordUsesStandardNameAndSeverity(t *testing.T) {
	record := exceptionLogRecord(Interaction{
		OperationName: "chat",
		Provider:      "openai",
		ErrorType:     "timeout",
	})
	attributes := recordAttributes(&record)

	assert.Equal(t, genAIErrorEventName, record.EventName())
	assert.Equal(t, "WARN", record.SeverityText())
	assert.Equal(t, "timeout", attributes["exception.type"].AsString())
}

func TestBeginAndFinishCreateClientSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() {
		require.NoError(t, provider.Shutdown(context.Background()))
	})
	configured := &runtime{
		logger:          lognoop.NewLoggerProvider().Logger("test"),
		tracer:          provider.Tracer("test"),
		captureContent:  false,
		maxContentBytes: 1024,
	}
	setTestTelemetry(t, configured)

	ctx := newInteractionTestContext([]byte(`{"model":"gpt-5","stream":true}`))
	ctx.Set(common.RequestIdKey, "req-span")
	common.SetContextKey(ctx, constant.ContextKeyChannelType, constant.ChannelTypeOpenAI)
	common.SetContextKey(ctx, constant.ContextKeyChannelBaseUrl, "https://api.openai.com")
	BeginGenAIResponses(ctx)
	ObserveResponsesResponse(ctx, []byte(`{"id":"resp-span","model":"gpt-5-2026","usage":{"input_tokens":2,"output_tokens":1}}`))
	FinishGenAIResponses(ctx, http.StatusOK)

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	span := spans[0]
	assert.Equal(t, "chat gpt-5", span.Name())
	assert.Equal(t, trace.SpanKindClient, span.SpanKind())
	attributes := spanAttributes(span.Attributes())
	assert.Equal(t, "chat", attributes["gen_ai.operation.name"].AsString())
	assert.Equal(t, "openai", attributes["gen_ai.provider.name"].AsString())
	assert.Equal(t, int64(2), attributes["gen_ai.usage.input_tokens"].AsInt64())
	assert.Equal(t, int64(1), attributes["gen_ai.usage.output_tokens"].AsInt64())
}

func TestValidateOTLPEndpoints(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "http://collector:4318/v1/logs")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	assert.Error(t, validateOTLPEndpoints())

	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://collector:4318/v1/traces")
	assert.NoError(t, validateOTLPEndpoints())

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	assert.NoError(t, validateOTLPEndpoints())
}

func TestTraceSamplerRejectsInvalidConfiguration(t *testing.T) {
	t.Setenv("OTEL_TRACES_SAMPLER", "traceidratio")
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "1.5")
	_, err := traceSampler()
	assert.Error(t, err)
}

func recordAttributes(record *otellog.Record) map[string]attribute.Value {
	values := map[string]attribute.Value{}
	record.WalkAttributes(func(value attribute.KeyValue) bool {
		values[string(value.Key)] = value.Value
		return true
	})
	return values
}

func spanAttributes(attributes []attribute.KeyValue) map[string]attribute.Value {
	values := make(map[string]attribute.Value, len(attributes))
	for _, value := range attributes {
		values[string(value.Key)] = value.Value
	}
	return values
}

func setTestTelemetry(t *testing.T, configured *runtime) {
	t.Helper()
	telemetryMu.Lock()
	previous := telemetry
	telemetry = configured
	telemetryMu.Unlock()
	t.Cleanup(func() {
		telemetryMu.Lock()
		telemetry = previous
		telemetryMu.Unlock()
	})
}

func TestInteractionTimestampFallback(t *testing.T) {
	record := interactionLogRecord(Interaction{OperationName: "chat", Provider: "openai"}, "{}")
	assert.WithinDuration(t, time.Now(), record.Timestamp(), time.Second)
}
