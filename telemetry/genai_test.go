package telemetry

import (
	"context"
	"net/http"
	"testing"

	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestGenAIResponseSpanUsesSemanticConventions(t *testing.T) {
	recorder := useTestTracerProvider(t)
	maxTokens := uint(2048)
	temperature := 0.0
	topP := 0.9

	incomingHeader := http.Header{
		"Traceparent": []string{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
	}
	ctx := StartGenAIResponse(context.Background(), incomingHeader, GenAIRequest{
		Provider:           "openai",
		Model:              "gpt-5",
		ServerURL:          "https://api.openai.com/v1",
		PreviousResponseID: "resp-previous",
		ReasoningLevel:     "medium",
		ServiceTier:        "priority",
		MaxTokens:          &maxTokens,
		Temperature:        &temperature,
		TopP:               &topP,
		Stream:             true,
		Compacted:          true,
	})
	RecordGenAIFirstChunk(ctx)
	RecordGenAIFirstChunk(ctx)
	RecordGenAIResponse(ctx, GenAIResponse{ID: "resp-1", Model: "gpt-5-2026-08-01"})
	RecordGenAIUsage(ctx, &dto.Usage{
		InputTokens:  120,
		OutputTokens: 35,
		InputTokensDetails: &dto.InputTokenDetails{
			CachedTokens:     40,
			CacheWriteTokens: 5,
		},
		CompletionTokenDetails: dto.OutputTokenDetails{ReasoningTokens: 20},
	})
	outgoingHeader := make(http.Header)
	InjectTraceContext(ctx, outgoingHeader)
	EndGenAIResponse(ctx, "")
	EndGenAIResponse(ctx, "ignored_after_end")

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	span := spans[0]
	assert.Equal(t, "chat gpt-5", span.Name())
	assert.Equal(t, trace.SpanKindClient, span.SpanKind())
	assert.True(t, span.Parent().IsRemote())
	assert.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", span.Parent().TraceID().String())
	assert.Contains(t, outgoingHeader.Get("traceparent"), span.SpanContext().SpanID().String())
	assert.Equal(t, codes.Unset, span.Status().Code)
	assert.Empty(t, span.Events())

	attributes := spanAttributes(span.Attributes())
	assert.Equal(t, "chat", attributes["gen_ai.operation.name"].AsString())
	assert.Equal(t, "openai", attributes["gen_ai.provider.name"].AsString())
	assert.Equal(t, "gpt-5", attributes["gen_ai.request.model"].AsString())
	assert.Equal(t, "api.openai.com", attributes["server.address"].AsString())
	assert.Equal(t, int64(443), attributes["server.port"].AsInt64())
	assert.Equal(t, int64(2048), attributes["gen_ai.request.max_tokens"].AsInt64())
	assert.Equal(t, 0.0, attributes["gen_ai.request.temperature"].AsFloat64())
	assert.Equal(t, 0.9, attributes["gen_ai.request.top_p"].AsFloat64())
	assert.True(t, attributes["gen_ai.request.stream"].AsBool())
	assert.True(t, attributes["gen_ai.conversation.compacted"].AsBool())
	assert.Equal(t, "responses", attributes["openai.api.type"].AsString())
	assert.Equal(t, "priority", attributes["openai.request.service_tier"].AsString())
	assert.Equal(t, "resp-1", attributes["gen_ai.response.id"].AsString())
	assert.Equal(t, "gpt-5-2026-08-01", attributes["gen_ai.response.model"].AsString())
	assert.Equal(t, int64(120), attributes["gen_ai.usage.input_tokens"].AsInt64())
	assert.Equal(t, int64(35), attributes["gen_ai.usage.output_tokens"].AsInt64())
	assert.Equal(t, int64(40), attributes["gen_ai.usage.cache_read.input_tokens"].AsInt64())
	assert.Equal(t, int64(5), attributes["gen_ai.usage.cache_write.input_tokens"].AsInt64())
	assert.Equal(t, int64(20), attributes["gen_ai.usage.reasoning.output_tokens"].AsInt64())
	assert.GreaterOrEqual(t, attributes["gen_ai.response.time_to_first_chunk"].AsFloat64(), 0.0)
	assert.NotContains(t, attributes, "gen_ai.input.messages")
	assert.NotContains(t, attributes, "gen_ai.output.messages")
}

func TestGenAIResponseSpanRecordsLowCardinalityError(t *testing.T) {
	recorder := useTestTracerProvider(t)
	ctx := StartGenAIResponse(context.Background(), nil, GenAIRequest{
		Provider:  "anthropic",
		Model:     "claude-sonnet-4-5",
		ServerURL: "https://api.anthropic.com",
	})

	EndGenAIResponse(ctx, "do_request_failed")

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	span := spans[0]
	assert.Equal(t, codes.Error, span.Status().Code)
	attributes := spanAttributes(span.Attributes())
	assert.Equal(t, "do_request_failed", attributes["error.type"].AsString())
	assert.NotContains(t, attributes, "openai.api.type")
}

func TestServerEndpointRejectsAmbiguousAddresses(t *testing.T) {
	tests := []struct {
		name        string
		raw         string
		wantAddress string
		wantPort    int
	}{
		{name: "https", raw: "https://api.example.com/v1", wantAddress: "api.example.com", wantPort: 443},
		{name: "explicit port", raw: "http://10.0.0.1:8080/v1", wantAddress: "10.0.0.1", wantPort: 8080},
		{name: "ipv6", raw: "https://[2001:db8::1]:8443/v1", wantAddress: "2001:db8::1", wantPort: 8443},
		{name: "missing scheme", raw: "api.example.com/v1"},
		{name: "invalid port", raw: "https://api.example.com:70000/v1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			address, port := serverEndpoint(tt.raw)
			assert.Equal(t, tt.wantAddress, address)
			assert.Equal(t, tt.wantPort, port)
		})
	}
}

func TestGenAIProviderUsesStandardNames(t *testing.T) {
	tests := []struct {
		channelType int
		want        string
	}{
		{channelType: constant.ChannelTypeOpenAI, want: "openai"},
		{channelType: constant.ChannelTypeAzure, want: "azure.ai.openai"},
		{channelType: constant.ChannelTypeGemini, want: "gcp.gemini"},
		{channelType: constant.ChannelTypeVertexAi, want: "gcp.vertex_ai"},
		{channelType: constant.ChannelTypeUnknown, want: "_OTHER"},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.want, GenAIProvider(tt.channelType))
	}
}

func useTestTracerProvider(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	configured := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := provider.Swap(configured)
	t.Cleanup(func() {
		provider.Store(previous)
		require.NoError(t, configured.Shutdown(context.Background()))
	})
	return recorder
}

func spanAttributes(values []attribute.KeyValue) map[string]attribute.Value {
	result := make(map[string]attribute.Value, len(values))
	for _, value := range values {
		result[string(value.Key)] = value.Value
	}
	return result
}
