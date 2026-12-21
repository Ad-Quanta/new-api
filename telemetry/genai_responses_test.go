package telemetry

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildInteractionCapturesStandardMetadata(t *testing.T) {
	requestBody := []byte(`{
		"model":"gpt-5.6-codex",
		"previous_response_id":"resp-previous",
		"max_output_tokens":2048,
		"reasoning":{"effort":"high"},
		"service_tier":"priority",
		"text":{"format":{"type":"json_schema"}},
		"stream":true
	}`)
	ctx := newInteractionTestContext(requestBody)
	ctx.Request.Header.Set("Thread-Id", "thread-123")
	ctx.Set(common.RequestIdKey, "req-123")
	common.SetContextKey(ctx, constant.ContextKeyChannelType, constant.ChannelTypeOpenAI)
	common.SetContextKey(ctx, constant.ContextKeyChannelBaseUrl, "https://api.openai.com/v1")

	request := requestMetadata{}
	require.NoError(t, common.Unmarshal(requestBody, &request))
	capture := &genAIResponsesCapture{
		telemetry:   testTelemetry(true, 4096),
		startedAt:   time.Now().Add(-time.Second),
		request:     request,
		requestBody: requestBody,
	}
	capture.observeResponse(map[string]any{
		"id":                 "resp-123",
		"model":              "gpt-5.6-codex-2026-08-01",
		"status":             "completed",
		"service_tier":       "priority",
		"system_fingerprint": "fp-123",
		"usage": map[string]any{
			"input_tokens":  120.0,
			"output_tokens": 35.0,
			"input_tokens_details": map[string]any{
				"cached_tokens":      40.0,
				"cache_write_tokens": 5.0,
			},
			"output_tokens_details": map[string]any{"reasoning_tokens": 20.0},
		},
		"output": []any{map[string]any{"finish_reason": "tool_call"}},
	}, []byte(`{"id":"resp-123"}`))

	interaction := capture.buildInteraction(ctx, http.StatusOK)
	assert.Equal(t, "chat", interaction.OperationName)
	assert.Equal(t, "openai", interaction.Provider)
	assert.Equal(t, "gpt-5.6-codex", interaction.RequestModel)
	assert.Equal(t, "gpt-5.6-codex-2026-08-01", interaction.ResponseModel)
	assert.Equal(t, "thread-123", interaction.ConversationID)
	assert.Equal(t, "resp-previous", interaction.PreviousResponseID)
	assert.Equal(t, "resp-123", interaction.ResponseID)
	assert.Equal(t, "json", interaction.OutputType)
	assert.Equal(t, "priority", interaction.RequestServiceTier)
	assert.Equal(t, "priority", interaction.ResponseServiceTier)
	assert.Equal(t, "fp-123", interaction.SystemFingerprint)
	assert.Equal(t, "api.openai.com", interaction.ServerAddress)
	assert.Equal(t, 443, interaction.ServerPort)
	assert.Equal(t, 2048, interaction.RequestMaxTokens)
	assert.Equal(t, "high", interaction.ReasoningLevel)
	assert.Equal(t, []string{"tool_call"}, interaction.FinishReasons)
	assert.Equal(t, 120, interaction.InputTokens)
	assert.Equal(t, 35, interaction.OutputTokens)
	assert.Equal(t, 40, interaction.CachedTokens)
	assert.Equal(t, 5, interaction.CacheWriteTokens)
	assert.Equal(t, 20, interaction.ReasoningTokens)
	assert.JSONEq(t, string(requestBody), string(interaction.RequestBody))
	assert.JSONEq(t, `{"id":"resp-123"}`, string(interaction.ResponseBody))
}

func TestContentCaptureIsDisabledWithoutOptIn(t *testing.T) {
	ctx := newInteractionTestContext([]byte(`{"model":"gpt-5","input":"secret"}`))
	request := requestMetadata{Model: "gpt-5"}
	capture := &genAIResponsesCapture{
		telemetry: testTelemetry(false, 1024),
		startedAt: time.Now(),
		request:   request,
	}
	capture.observeResponse(
		map[string]any{
			"id":     "resp-1",
			"usage":  map[string]any{"input_tokens": 4.0, "output_tokens": 2.0},
			"output": []any{map[string]any{"type": "message", "text": "secret response"}},
		},
		[]byte(`{"output":"secret response"}`),
	)

	interaction := capture.buildInteraction(ctx, http.StatusOK)
	assert.Empty(t, interaction.RequestBody)
	assert.Empty(t, interaction.ResponseBody)
	assert.Equal(t, 4, interaction.InputTokens)
	assert.Equal(t, 2, interaction.OutputTokens)
}

func TestOversizedContentIsOmittedAndMarked(t *testing.T) {
	ctx := newInteractionTestContext([]byte(`{"model":"gpt-5"}`))
	capture := &genAIResponsesCapture{
		telemetry: testTelemetry(true, 8),
		startedAt: time.Now(),
		request:   requestMetadata{Model: "gpt-5"},
	}
	ctx.Set(genAIResponsesCaptureKey, capture)

	ObserveResponsesResponse(ctx, []byte(`{"id":"response-too-large"}`))
	interaction := capture.buildInteraction(ctx, http.StatusOK)

	assert.Equal(t, "response-too-large", interaction.ResponseID)
	assert.Empty(t, interaction.ResponseBody)
	assert.True(t, interaction.ContentTruncated)
}

func TestNonStreamingWriterFallbackParsesCompleteJSON(t *testing.T) {
	ctx := newInteractionTestContext([]byte(`{"model":"gpt-5"}`))
	capture := &genAIResponsesCapture{
		telemetry: testTelemetry(true, 1024),
		startedAt: time.Now(),
		request:   requestMetadata{Model: "gpt-5"},
	}
	ctx.Set(genAIResponsesCaptureKey, capture)
	response := []byte(`{"id":"resp-fallback","model":"gpt-5-2026","usage":{"input_tokens":3,"output_tokens":1}}`)

	ObserveClientResponse(ctx, response[:20], false)
	ObserveClientResponse(ctx, response[20:], false)
	interaction := capture.buildInteraction(ctx, http.StatusOK)

	assert.Equal(t, "resp-fallback", interaction.ResponseID)
	assert.Equal(t, "gpt-5-2026", interaction.ResponseModel)
	assert.Equal(t, 3, interaction.InputTokens)
	assert.Equal(t, 1, interaction.OutputTokens)
	assert.JSONEq(t, string(response), string(interaction.ResponseBody))
}

func TestStreamingErrorUsesProviderErrorType(t *testing.T) {
	ctx := newInteractionTestContext([]byte(`{"model":"gpt-5","stream":true}`))
	capture := &genAIResponsesCapture{
		telemetry: testTelemetry(false, 1024),
		startedAt: time.Now(),
		request:   requestMetadata{Model: "gpt-5", Stream: true},
	}
	ctx.Set(genAIResponsesCaptureKey, capture)

	ObserveResponsesStreamEvent(ctx, `{"type":"error","error":{"type":"server_error","message":"upstream failed"}}`)
	interaction := capture.buildInteraction(ctx, http.StatusOK)

	assert.True(t, interaction.Stream)
	assert.Equal(t, "server_error", interaction.ErrorType)
	assert.Empty(t, interaction.ResponseBody)
}

func TestConversationIDNeverFallsBackToRequestID(t *testing.T) {
	ctx := newInteractionTestContext([]byte(`{"model":"gpt-5"}`))
	ctx.Set(common.RequestIdKey, "request-is-not-a-conversation")
	capture := &genAIResponsesCapture{
		telemetry: testTelemetry(false, 1024),
		startedAt: time.Now(),
		request:   requestMetadata{Model: "gpt-5"},
	}

	interaction := capture.buildInteraction(ctx, http.StatusOK)
	assert.Empty(t, interaction.ConversationID)

	ctx.Request.Header.Set("Session-Id", "session-1")
	interaction = capture.buildInteraction(ctx, http.StatusOK)
	assert.Equal(t, "session-1", interaction.ConversationID)
}

func TestFinishReasonsUseOnlyProviderEvidence(t *testing.T) {
	completed := parseResponse(map[string]any{"status": "completed"})
	assert.Empty(t, completed.FinishReasons)

	incomplete := parseResponse(map[string]any{
		"status":             "incomplete",
		"incomplete_details": map[string]any{"reason": "max_output_tokens"},
	})
	assert.Equal(t, []string{"length"}, incomplete.FinishReasons)
}

func TestServerAddressRequiresKnownPort(t *testing.T) {
	ctx := newInteractionTestContext(nil)
	common.SetContextKey(ctx, constant.ContextKeyChannelBaseUrl, "api.example.com/v1")
	address, port := genAIServer(ctx)
	assert.Empty(t, address)
	assert.Zero(t, port)
}

func testTelemetry(captureContent bool, maxContentBytes int) *runtime {
	return &runtime{
		captureContent:  captureContent,
		maxContentBytes: maxContentBytes,
	}
}

func newInteractionTestContext(body []byte) *gin.Context {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
	ctx.Request.Header.Set("Content-Type", "application/json")
	return ctx
}
