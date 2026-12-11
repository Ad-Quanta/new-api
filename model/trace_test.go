package model

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTraceOperation(t *testing.T) {
	assert.Equal(t, "chat", traceOperation("/v1/chat/completions"))
	assert.Equal(t, "chat", traceOperation("/v1/messages"))
	assert.Equal(t, "text_completion", traceOperation("/v1/completions"))
	assert.Equal(t, "generate_content", traceOperation("/v1beta/models/gemini-2.5-pro:generateContent"))
	assert.Equal(t, "embeddings", traceOperation("/v1beta/models/text-embedding-004:embedContent"))
	assert.Equal(t, "responses", traceOperation("/v1/responses"))
	assert.Equal(t, "request", traceOperation("/unknown"))
}

func TestTraceFieldsReadsTruncatedJSON(t *testing.T) {
	input := `{"session_id":"session-1","turn_id":"turn-1","input":"unfinished`
	sessionID, turnID := traceFields(input)
	assert.Equal(t, "session-1", sessionID)
	assert.Equal(t, "turn-1", turnID)
}

func TestTraceProvider(t *testing.T) {
	assert.Equal(t, "az.ai.openai", traceProvider("Azure"))
	assert.Equal(t, "aws.bedrock", traceProvider("AWS"))
}

func TestParseTraceParent(t *testing.T) {
	traceID, spanID, flags, ok := parseTraceParent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	require.True(t, ok)
	assert.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", traceID)
	assert.Equal(t, "00f067aa0ba902b7", spanID)
	assert.Equal(t, uint8(1), flags)
	_, _, _, ok = parseTraceParent("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	assert.True(t, ok)
	_, _, _, ok = parseTraceParent("00-00000000000000000000000000000000-00f067aa0ba902b7-01")
	assert.False(t, ok)
	for _, value := range []string{
		"00-4BF92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	} {
		_, _, _, valid := parseTraceParent(value)
		assert.False(t, valid, value)
	}
	_, _, _, valid := parseTraceParent("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra")
	assert.True(t, valid)
	for _, value := range []string{"UPPER=value", "a=x,a=y", "a=x=y", "a=bad\nvalue"} {
		assert.False(t, isValidTraceState(value), value)
	}
	assert.True(t, isValidTraceState("vendor=value,123@tenant=opaque"))
}

func TestTraceErrorClassificationDoesNotExposeBody(t *testing.T) {
	assert.Equal(t, "client_canceled", traceStatusMessage(context.Canceled, 200))
	assert.Equal(t, "deadline_exceeded", traceStatusMessage(context.DeadlineExceeded, 200))
	err := types.NewError(errors.New("SECRET upstream response"), types.ErrorCodeBadResponse)
	assert.Equal(t, "relay_error: "+string(types.ErrorCodeBadResponse), traceStatusMessage(err, 502))
	assert.NotContains(t, traceStatusMessage(errors.New("SECRET"), 200), "SECRET")
}

func TestRecordTrace(t *testing.T) {
	oldEnabled, oldInput, oldOutput := common.LLMTraceEnabled, common.LLMTraceMaxInputBytes, common.LLMTraceMaxOutputBytes
	common.LLMTraceEnabled, common.LLMTraceMaxInputBytes, common.LLMTraceMaxOutputBytes = true, 1024, 1024
	t.Cleanup(func() {
		common.LLMTraceEnabled, common.LLMTraceMaxInputBytes, common.LLMTraceMaxOutputBytes = oldEnabled, oldInput, oldOutput
	})
	require.NoError(t, LOG_DB.Exec("DELETE FROM traces").Error)
	RecordTrace(TraceParams{RequestID: "req-1", Path: "/v1/chat/completions", System: "openai", Model: "gpt", Input: `{"session_id":"s1","turn_id":"t1"}`, StartedAt: time.Now().Add(-time.Second), StatusCode: 200})
	var row Trace
	require.Eventually(t, func() bool {
		return LOG_DB.First(&row, "request_id = ?", "req-1").Error == nil
	}, time.Second, 10*time.Millisecond)
	assert.Equal(t, "chat", row.Operation)
	assert.Equal(t, "s1", row.SessionID)
	assert.Equal(t, "t1", row.TurnID)
	assert.GreaterOrEqual(t, row.Duration, int64(0))
	assert.Equal(t, "OK", row.Status)

	common.LLMTraceMaxInputBytes = 0
	RecordTrace(TraceParams{RequestID: "req-identity", SessionID: "session-from-header", TurnID: "turn-from-metadata", Output: `{"blocks":[],"complete":false,"truncated":true}`, StatusCode: 200})
	var identity Trace
	require.Eventually(t, func() bool {
		return LOG_DB.First(&identity, "request_id = ?", "req-identity").Error == nil
	}, time.Second, 10*time.Millisecond)
	assert.Equal(t, "session-from-header", identity.SessionID)
	assert.Equal(t, "turn-from-metadata", identity.TurnID)
	assert.Empty(t, identity.Input)
	assert.Contains(t, identity.Attributes, `"output_truncated":true`)
	RecordTrace(TraceParams{RequestID: "req-error", Error: context.Canceled, StreamEndReason: "client_gone", StatusCode: 200, Output: `{"blocks":[],"complete":true,"omitted":true,"truncated":false}`})
	var failed Trace
	require.Eventually(t, func() bool {
		return LOG_DB.First(&failed, "request_id = ?", "req-error").Error == nil
	}, time.Second, 10*time.Millisecond)
	assert.Equal(t, "ERROR", failed.Status)
	assert.Equal(t, "client_gone: client_canceled", failed.StatusMessage)
	assert.Contains(t, failed.Attributes, `"new_api.error.stage":"client_cancel"`)
	assert.Contains(t, failed.Attributes, `"output_omitted":true`)
	assert.NotContains(t, failed.Attributes, "output_truncated")
}
