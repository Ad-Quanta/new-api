package model

import (
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTraceOperation(t *testing.T) {
	assert.Equal(t, "chat", traceOperation("/v1/chat/completions"))
	assert.Equal(t, "responses", traceOperation("/v1/responses"))
	assert.Equal(t, "request", traceOperation("/unknown"))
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
	require.NoError(t, LOG_DB.First(&row, "request_id = ?", "req-1").Error)
	assert.Equal(t, "chat", row.Operation)
	assert.Equal(t, "s1", row.SessionID)
	assert.Equal(t, "t1", row.TurnID)
	assert.GreaterOrEqual(t, row.Duration, int64(0))
	assert.Equal(t, "OK", row.Status)
}
