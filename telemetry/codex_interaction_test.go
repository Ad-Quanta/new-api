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

func TestBuildInteractionCapturesReasoningAndTools(t *testing.T) {
	requestBody := []byte(`{
		"model":"gpt-5.6-codex",
		"instructions":"Be concise",
		"input":[
			{"role":"user","content":[{"type":"input_text","text":"Inspect the repository"}]},
			{"type":"function_call_output","call_id":"call_previous","output":"done"}
		],
		"client_metadata":{"turn_id":"turn-123","root_turn_id":"root-turn-123"},
		"reasoning":{"effort":"high","summary":"detailed"},
		"tools":[
			{"type":"function","name":"search","parameters":{"type":"object"}},
			{"type":"local_shell"},
			{"type":"mcp","server_label":"github"}
		],
		"tool_choice":"auto",
		"prompt_cache_key":"cache-session",
		"stream":true
	}`)
	ctx := newInteractionTestContext(requestBody)
	ctx.Request.Header.Set("Thread-Id", "thread-123")
	ctx.Request.Header.Set("Session-Id", "session-ignored")
	ctx.Set(common.RequestIdKey, "req-123")
	ctx.Set("username", "alice")
	ctx.Set("id", 42)
	ctx.Set("token_id", 7)
	ctx.Set("token_name", "codex-token")
	common.SetContextKey(ctx, constant.ContextKeyChannelId, 9)
	common.SetContextKey(ctx, constant.ContextKeyChannelName, "CPA")
	common.SetContextKey(ctx, constant.ContextKeyChannelType, constant.ChannelTypeOpenAI)

	capture := &codexCapture{
		startedAt:       time.Now().Add(-time.Second),
		firstResponseAt: time.Now().Add(-900 * time.Millisecond),
		stream:          true,
	}
	capture.observeResponse(map[string]any{
		"id":     "resp-123",
		"status": "completed",
		"usage": map[string]any{
			"input_tokens":  120.0,
			"output_tokens": 35.0,
			"input_tokens_details": map[string]any{
				"cached_tokens":      40.0,
				"cache_write_tokens": 5.0,
			},
			"output_tokens_details": map[string]any{"reasoning_tokens": 20.0},
		},
		"output": []any{
			map[string]any{"type": "reasoning", "summary": []any{map[string]any{"text": "Checked the code"}}},
			map[string]any{"type": "function_call", "name": "search", "call_id": "call-1", "arguments": `{"query":"TODO"}`},
			map[string]any{"type": "local_shell_call", "call_id": "call-2", "action": map[string]any{"command": "rg TODO"}},
			map[string]any{"type": "mcp_call", "server_label": "github", "id": "call-3", "input": map[string]any{"repo": "new-api"}},
			map[string]any{"type": "message", "content": []any{map[string]any{"type": "output_text", "text": "Finished"}}},
		},
	}, []byte(`{"id":"resp-123"}`))

	interaction, ok := capture.buildInteraction(ctx, http.StatusOK)
	if !ok {
		t.Fatal("expected interaction")
	}
	if interaction.ThinkingLevel != "high" {
		t.Fatalf("unexpected reasoning effort: %#v", interaction)
	}
	if interaction.ReasoningSummaryRequested != "detailed" || interaction.ReasoningSummary != "Checked the code" {
		t.Fatalf("unexpected reasoning summary: %#v", interaction)
	}
	if interaction.ReasoningTokens != 20 || interaction.CachedTokens != 40 {
		t.Fatalf("unexpected token usage: %#v", interaction)
	}
	if interaction.SessionID != "thread-123" || interaction.ThreadID != "thread-123" {
		t.Fatalf("unexpected session: %#v", interaction)
	}
	if interaction.TurnID != "turn-123" || interaction.RootTurnID != "root-turn-123" {
		t.Fatalf("unexpected turn IDs: %#v", interaction)
	}
	if interaction.RequestToolCount != 3 || !interaction.HasTools {
		t.Fatalf("unexpected request tools: %#v", interaction)
	}
	if interaction.ToolCallCount != 3 || !interaction.HasToolCalls {
		t.Fatalf("unexpected tool calls: %#v", interaction.ToolCalls)
	}
	if interaction.ResponseText != "Finished" || interaction.UserTurnText != "Inspect the repository" {
		t.Fatalf("unexpected normalized text: request=%q response=%q", interaction.UserTurnText, interaction.ResponseText)
	}
	if interaction.UserTurnSource != "user_message" {
		t.Fatalf("unexpected user turn source: %q", interaction.UserTurnSource)
	}
	if interaction.Protocol != "openai_responses" || interaction.Provider != "CPA" || interaction.Model != "gpt-5.6-codex" {
		t.Fatalf("unexpected routing dimensions: %#v", interaction)
	}
	assert.Equal(t, []string{"search", "github"}, interaction.RequestToolNames)
	assert.Equal(t, []string{"function", "local_shell", "mcp"}, interaction.RequestToolTypes)
	assert.Equal(t, []string{"search", "github"}, interaction.CalledToolNames)
	assert.Equal(t, []string{"function_call", "local_shell_call", "mcp_call"}, interaction.CalledToolTypes)
}

func TestParseRequestUsesLatestUserTurnAndAdditionalTools(t *testing.T) {
	request := map[string]any{
		"instructions": "Developer instructions must not appear",
		"input": []any{
			map[string]any{
				"role":    "user",
				"content": []any{map[string]any{"type": "input_text", "text": "Old question"}},
			},
			map[string]any{
				"role":    "developer",
				"content": []any{map[string]any{"type": "input_text", "text": "Hidden context"}},
			},
			map[string]any{
				"type": "additional_tools",
				"tools": []any{
					map[string]any{
						"type": "namespace",
						"name": "functions",
						"tools": []any{
							map[string]any{"type": "custom", "name": "exec"},
							map[string]any{"type": "custom", "name": "wait"},
						},
					},
				},
			},
			map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "input_text", "text": "Current question"},
					map[string]any{"type": "input_text", "text": "with details"},
				},
			},
		},
	}

	userTurn, userTurnSource, _, toolNames, toolTypes, toolCount := parseRequest(request)
	if userTurn != "Current question\nwith details" {
		t.Fatalf("unexpected user turn: %q", userTurn)
	}
	if userTurnSource != "user_message" {
		t.Fatalf("unexpected user turn source: %q", userTurnSource)
	}
	if toolCount != 2 {
		t.Fatalf("unexpected tool count: %d", toolCount)
	}
	if len(toolNames) != 2 || toolNames[0] != "exec" || toolNames[1] != "wait" {
		t.Fatalf("unexpected tool names: %#v", toolNames)
	}
	if len(toolTypes) != 1 || toolTypes[0] != "custom" {
		t.Fatalf("unexpected tool types: %#v", toolTypes)
	}
}

func TestParseRequestClassifiesHandoffSummary(t *testing.T) {
	request := map[string]any{
		"input": []any{
			map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{
						"type": "input_text",
						"text": "Another language model started to solve this problem and produced a summary of its thinking process. Continue from it.",
					},
				},
			},
		},
	}

	userTurn, source, _, _, _, _ := parseRequest(request)
	require.NotEmpty(t, userTurn)
	assert.Equal(t, "handoff_summary", source)
}

func TestParseRequestClassifiesStringInput(t *testing.T) {
	userTurn, source, _, _, _, _ := parseRequest(map[string]any{"input": "run it"})

	assert.Equal(t, "run it", userTurn)
	assert.Equal(t, "input_string", source)
}

func TestStreamingEventsAccumulateTextAndPartialToolCalls(t *testing.T) {
	ctx := newInteractionTestContext([]byte(`{"model":"gpt-5.6-codex","input":"run it","stream":true}`))
	ctx.Set(common.RequestIdKey, "req-stream")
	capture := &codexCapture{startedAt: time.Now()}
	ctx.Set(codexCaptureKey, capture)

	ObserveResponsesStreamEvent(ctx, `{"type":"response.output_text.delta","delta":"hel"}`)
	ObserveResponsesStreamEvent(ctx, `{"type":"response.output_text.delta","delta":"lo"}`)
	ObserveResponsesStreamEvent(ctx, `{"type":"response.output_item.done","item":{"type":"local_shell_call","call_id":"shell-1","action":{"command":"pwd"},"status":"completed"}}`)
	ObserveResponsesStreamEvent(ctx, `{"type":"response.completed","response":{"id":"resp-stream","status":"completed","usage":{"input_tokens":4,"output_tokens":2,"output_tokens_details":{"reasoning_tokens":1}},"output":[]}}`)

	interaction, ok := capture.buildInteraction(ctx, http.StatusOK)
	if !ok {
		t.Fatal("expected interaction")
	}
	if interaction.ResponseText != "hello" {
		t.Fatalf("unexpected response text %q", interaction.ResponseText)
	}
	if interaction.ToolCallCount != 1 || interaction.ToolCalls[0].CallID != "shell-1" {
		t.Fatalf("unexpected partial tool calls: %#v", interaction.ToolCalls)
	}
	if interaction.InputTokens != 4 || interaction.OutputTokens != 2 || interaction.ReasoningTokens != 1 {
		t.Fatalf("unexpected usage: %#v", interaction)
	}
	if len(interaction.RawResponse) == 0 || interaction.ResponseID != "resp-stream" {
		t.Fatalf("missing completed response: %#v", interaction)
	}
}

func TestStreamingErrorEventIsCaptured(t *testing.T) {
	ctx := newInteractionTestContext([]byte(`{"model":"gpt-5.6-codex","input":"run it","stream":true}`))
	ctx.Set(common.RequestIdKey, "req-error")
	capture := &codexCapture{startedAt: time.Now()}
	ctx.Set(codexCaptureKey, capture)

	ObserveResponsesStreamEvent(ctx, `{"type":"error","error":{"type":"server_error","message":"upstream failed"}}`)
	interaction, _ := capture.buildInteraction(ctx, http.StatusOK)
	if interaction.InteractionStatus != "error" || interaction.Error == nil {
		t.Fatalf("unexpected streaming error interaction: %#v", interaction)
	}
	if len(interaction.RawResponse) == 0 {
		t.Fatal("expected raw streaming error response")
	}
}

func TestStructuredResponseIsNotBufferedTwice(t *testing.T) {
	ctx := newInteractionTestContext([]byte(`{"model":"gpt-5.6-codex","input":"run it"}`))
	capture := &codexCapture{startedAt: time.Now()}
	ctx.Set(codexCaptureKey, capture)
	response := []byte(`{"id":"resp-1","status":"completed","output":[]}`)

	ObserveResponsesResponse(ctx, response)
	ObserveClientResponse(ctx, response, false)

	assert.Empty(t, capture.responseBody)
	assert.Equal(t, int64(len(response)), capture.responseBytes)
	assert.NotEmpty(t, capture.responseRaw)
}

func TestSessionIDFallbackOrder(t *testing.T) {
	tests := []struct {
		name           string
		threadID       string
		headerSession  string
		promptCacheKey string
		requestID      string
		want           string
	}{
		{name: "thread", threadID: "thread", headerSession: "header", promptCacheKey: "cache", requestID: "request", want: "thread"},
		{name: "header", headerSession: "header", promptCacheKey: "cache", requestID: "request", want: "header"},
		{name: "cache", promptCacheKey: "cache", requestID: "request", want: "cache"},
		{name: "request", requestID: "request", want: "request"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := []byte(`{"model":"gpt-5.6-codex","prompt_cache_key":"` + test.promptCacheKey + `"}`)
			ctx := newInteractionTestContext(body)
			ctx.Request.Header.Set("Thread-Id", test.threadID)
			ctx.Request.Header.Set("Session-Id", test.headerSession)
			ctx.Set(common.RequestIdKey, test.requestID)
			capture := &codexCapture{startedAt: time.Now()}
			interaction, _ := capture.buildInteraction(ctx, http.StatusOK)
			if interaction.SessionID != test.want {
				t.Fatalf("got session %q, want %q", interaction.SessionID, test.want)
			}
		})
	}
}

func TestReasoningEffortFallsBackToModelSuffix(t *testing.T) {
	effort, summary := parseReasoningRequest(map[string]any{}, "gpt-5.6-codex-high")
	if effort != "high" || summary != "" {
		t.Fatalf("unexpected reasoning values: effort=%q summary=%q", effort, summary)
	}
}

func newInteractionTestContext(body []byte) *gin.Context {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
	ctx.Request.Header.Set("Content-Type", "application/json")
	return ctx
}
