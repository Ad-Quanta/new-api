package controller

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestTraceResponseWriterCapturesTextOnly(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		want        string
	}{
		{name: "json", contentType: "application/json", want: "hello"},
		{name: "audio", contentType: "audio/mpeg", want: ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			context, _ := gin.CreateTestContext(recorder)
			writer := &traceResponseWriter{ResponseWriter: context.Writer, max: 5}
			writer.Header().Set("Content-Type", test.contentType)

			n, err := writer.Write([]byte("hello world"))
			require.NoError(t, err)
			assert.Equal(t, len("hello world"), n)
			assert.Equal(t, "hello world", recorder.Body.String())
			assert.Equal(t, test.want, writer.body.String())
		})
	}
}

func TestTraceStreamProtocols(t *testing.T) {
	cases := []struct {
		name   string
		events []string
		want   string
	}{
		{"responses terminal snapshot", []string{
			`{"type":"response.created","response":{"instructions":"` + strings.Repeat("x", 40000) + `"}}`,
			`{"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"hello"}`,
			`{"type":"response.completed","response":{"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"hello"}]},{"type":"function_call","call_id":"call-1","name":"weather","arguments":"{}"}]}}`,
		}, `{"blocks":[{"index":"0","item":{"type":"message","content":[{"type":"output_text","text":"hello"}]}},{"index":"1","item":{"type":"function_call","call_id":"call-1","name":"weather","arguments":{"_trace_omitted":"tool_payload","bytes":2}}},{"index":"response","status":"completed"}],"complete":true,"truncated":false,"omitted":true}`},
		{"deepseek chat tools", []string{
			`{"choices":[{"index":0,"delta":{"reasoning_content":"think","tool_calls":[{"index":0,"id":"call-1","type":"function","function":{"name":"weather","arguments":"{\"city\":"}}]}}]}`,
			`{"choices":[{"index":0,"delta":{"content":"answer","tool_calls":[{"index":0,"function":{"arguments":"\"Paris\"}"}}]},"finish_reason":"tool_calls"}]}`,
			`[DONE]`,
		}, `{"blocks":[{"index":"0","reasoning_content":"think","content":"answer","finish_reason":"tool_calls"},{"index":"0:tool:0","id":"call-1","type":"function","name":"weather","arguments":{"_trace_omitted":"tool_payload","bytes":16}}],"complete":true,"truncated":false,"omitted":true}`},
		{"claude tools", []string{
			`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tool-1","name":"weather","input":{}}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"city\":"}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\"Paris\"}"}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_stop"}`,
		}, `{"blocks":[{"index":"0","type":"tool_use","id":"tool-1","name":"weather","input":{"_trace_omitted":"tool_payload","bytes":16}}],"complete":true,"truncated":false,"omitted":true}`},
		{"gemini content parts", []string{
			`{"candidates":[{"index":0,"content":{"parts":[{"text":"hello "},{"text":"thinking","thought":true}]}}]}`,
			`{"candidates":[{"index":0,"content":{"parts":[{"text":"world"},{"functionCall":{"name":"weather","args":{"city":"Paris"}},"thoughtSignature":"opaque"}]},"finishReason":"STOP"}]}`,
		}, `{"blocks":[{"index":"0","text":"hello world","thinking":"thinking","finish_reason":"STOP"},{"index":"0:part:1","part":{"functionCall":{"name":"weather","args":{"_trace_omitted":"tool_payload","bytes":16}},"thoughtSignature":{"_trace_omitted":"opaque","bytes":6}}}],"complete":true,"truncated":false,"omitted":true}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			writer := &traceResponseWriter{ResponseWriter: ctx.Writer, max: 32769}
			writer.Header().Set("Content-Type", "text/event-stream")
			var stream strings.Builder
			for _, event := range tc.events {
				stream.WriteString("data: " + event + "\r\n\r\n")
			}
			wire := stream.String()
			// Split across a frame and a JSON token to exercise incremental framing.
			for _, chunk := range []string{wire[:9], wire[9 : len(wire)-3], wire[len(wire)-3:]} {
				_, err := writer.WriteString(chunk)
				require.NoError(t, err)
			}
			assert.Equal(t, wire, recorder.Body.String())
			require.NotNil(t, writer.capture)
			assert.JSONEq(t, tc.want, writer.capture.Output())
		})
	}
}

func TestTraceInterruptedAndBoundedOutput(t *testing.T) {
	capture := helper.NewTraceCapture(256)
	capture.Observe([]byte(`{"choices":[{"index":0,"delta":{"content":"partial"}}]}`))
	assert.False(t, gjson.Get(capture.Output(), "complete").Bool())
	assert.Equal(t, "partial", gjson.Get(capture.Output(), "blocks.0.content").String())
	capture.Observe([]byte(`{"choices":[{"index":0,"delta":{"content":"` + strings.Repeat("界", 200) + `"}}]}`))
	output := capture.Output()
	assert.True(t, gjson.Valid(output))
	assert.True(t, gjson.Get(output, "truncated").Bool())
	assert.LessOrEqual(t, len(output), 256)
	assert.Equal(t, "partial", gjson.Get(output, "blocks.0.content").String())
	capture.Observe([]byte(`{"choices":[{"index":0,"delta":{"content":"later"}}]}`))
	assert.Equal(t, "partial", gjson.Get(capture.Output(), "blocks.0.content").String(), "A dropped middle fragment must not be silently joined to later text")

	responses := helper.NewTraceCapture(1024)
	responses.Observe([]byte(`{"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"hello"}`))
	responses.Observe([]byte(`{"type":"response.output_item.done","output_index":0,"item":{"type":"message","content":[{"type":"output_text","text":"hello"}]}}`))
	assert.JSONEq(t, `{"blocks":[{"index":"0","item":{"type":"message","content":[{"type":"output_text","text":"hello"}]}}],"complete":false,"truncated":false}`, responses.Output())
	responses.Observe([]byte(`{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error"}}}`))
	responses.Observe([]byte(`[DONE]`))
	assert.False(t, gjson.Get(responses.Output(), "complete").Bool())
	assert.Equal(t, "server_error", gjson.Get(responses.Output(), "blocks.1.error.code").String())
}

func TestTraceMultipleChoicesAndThinking(t *testing.T) {
	capture := helper.NewTraceCapture(1024)
	capture.Write([]byte(": ping\r\n\r\ndata: {\"choices\":[\n"))
	capture.Write([]byte("data: {\"index\":1,\"delta\":{\"content\":\"second\"}},{\"index\":0,\"delta\":{\"content\":\"first\"}}]}\n\ndata: [DONE]\n\n"))
	assert.JSONEq(t, `{"blocks":[{"index":"1","content":"second"},{"index":"0","content":"first"}],"complete":true,"truncated":false}`, capture.Output())
	claude := helper.NewTraceCapture(1024)
	claude.Observe([]byte(`{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`))
	claude.Observe([]byte(`{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"reason"}}`))
	claude.Observe([]byte(`{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"opaque"}}`))
	claude.Observe([]byte(`{"type":"message_stop"}`))
	assert.JSONEq(t, `{"blocks":[{"index":"0","type":"thinking","thinking":"reason","signature":{"_trace_omitted":"opaque","bytes":6}}],"complete":true,"truncated":false,"omitted":true}`, claude.Output())
}

func TestTraceContentFiltering(t *testing.T) {
	long := strings.Repeat("x", 6000)
	args, err := common.Marshal(map[string]any{"source": long, "signature": "business-signature", "id": "business-id"})
	require.NoError(t, err)
	body, err := common.Marshal(map[string]any{"input": []any{
		map[string]any{"type": "function_call", "call_id": "call-1", "name": "execute", "arguments": string(args)},
		map[string]any{"type": "function_call_output", "call_id": "call-1", "output": long},
		map[string]any{"type": "reasoning", "encrypted_content": "opaque-secret"},
		map[string]any{"type": "input_image", "image_url": "data:image/png;base64,AAAA"},
	}})
	require.NoError(t, err)
	input, filtered := helper.TraceInput(body, 32768)
	assert.False(t, filtered)
	assert.True(t, gjson.Get(input, "_trace_filtered").Bool())
	assert.NotContains(t, input, "opaque-secret")
	assert.NotContains(t, input, "AAAA")
	assert.Equal(t, "call-1", gjson.Get(input, "input.0.call_id").String())
	assert.Equal(t, "execute", gjson.Get(input, "input.0.name").String())
	assert.Equal(t, "tool_payload", gjson.Get(input, "input.0.arguments._trace_omitted").String())
	assert.NotContains(t, input, "business-signature")
	assert.NotContains(t, input, long)
	assert.Equal(t, "tool_payload", gjson.Get(input, "input.1.output._trace_omitted").String())
	assert.Contains(t, string(body), "opaque-secret", "Forwarded payload must not be mutated")

	for _, fixture := range []string{
		`{"content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"BINARY"}},{"type":"redacted_thinking","data":"OPAQUE"}]}`,
		`{"contents":[{"parts":[{"inlineData":{"mimeType":"audio/wav","data":"BINARY"}},{"thoughtSignature":"OPAQUE"}]}]}`,
		`{"messages":[{"content":[{"type":"input_audio","input_audio":{"format":"wav","data":"BINARY"}}]}]}`,
	} {
		output := helper.TraceJSONPreview([]byte(fixture), 32768)
		assert.NotContains(t, output, "BINARY")
		assert.NotContains(t, output, "OPAQUE")
		assert.True(t, gjson.Get(output, "_trace_filtered").Bool())
	}
	invalid := helper.TraceJSONPreview([]byte(`{"image_url":"data:image/png;base64,SECRET`), 128)
	assert.NotContains(t, invalid, "SECRET")
}

func TestTraceToolBudgetReservesAnswer(t *testing.T) {
	for _, protocol := range []string{"responses", "chat", "claude", "gemini"} {
		t.Run(protocol, func(t *testing.T) {
			capture := helper.NewTraceCapture(2048)
			large := strings.Repeat("x", 6000)
			var events []map[string]any
			switch protocol {
			case "responses":
				events = []map[string]any{{"type": "response.completed", "response": map[string]any{"status": "completed", "output": []any{
					map[string]any{"type": "function_call", "call_id": "call-1", "name": "execute", "arguments": large},
					map[string]any{"type": "message", "content": []any{map[string]any{"type": "output_text", "text": "FINAL ANSWER"}}},
				}}}}
			case "chat":
				events = []map[string]any{
					{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"tool_calls": []any{map[string]any{"index": 0, "id": "call-1", "function": map[string]any{"name": "execute", "arguments": large}}}}}}},
					{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": "FINAL ANSWER"}}}},
				}
			case "claude":
				events = []map[string]any{
					{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "tool_use", "id": "call-1", "name": "execute", "input": map[string]any{}}},
					{"type": "content_block_delta", "index": 0, "delta": map[string]any{"partial_json": large}},
					{"type": "content_block_start", "index": 1, "content_block": map[string]any{"type": "text", "text": "FINAL ANSWER"}},
				}
			case "gemini":
				events = []map[string]any{{"candidates": []any{map[string]any{"index": 0, "content": map[string]any{"parts": []any{
					map[string]any{"functionCall": map[string]any{"id": "call-1", "name": "execute", "args": map[string]any{"source": large}}},
					map[string]any{"text": "FINAL ANSWER"},
				}}}}}}
			}
			for _, event := range events {
				encoded, err := common.Marshal(event)
				require.NoError(t, err)
				capture.Observe(encoded)
			}
			output := capture.Output()
			assert.True(t, gjson.Valid(output))
			assert.LessOrEqual(t, len(output), 2048)
			assert.Contains(t, output, "FINAL ANSWER")
			assert.Contains(t, output, "call-1")
			assert.Contains(t, output, "execute")
			assert.False(t, gjson.Get(output, "truncated").Bool())
			assert.True(t, gjson.Get(output, "omitted").Bool())
		})
	}
}

func TestTraceToolPayloadsAreAlwaysOmitted(t *testing.T) {
	for _, body := range []string{
		`{"input":[{"type":"function_call","call_id":"call-1","name":"execute","status":"completed","arguments":"SECRET"},{"type":"function_call_output","call_id":"call-1","output":"SECRET"}]}`,
		`{"messages":[{"role":"assistant","content":"answer","tool_calls":[{"id":"call-1","type":"function","function":{"name":"execute","arguments":"SECRET"}}]},{"role":"tool","tool_call_id":"call-1","content":"SECRET"}]}`,
		`{"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"call-1","name":"execute","input":{"cmd":"SECRET"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","is_error":true,"content":"SECRET"}]}]}`,
		`{"contents":[{"parts":[{"functionCall":{"id":"call-1","name":"execute","args":{"cmd":"SECRET"}}},{"functionResponse":{"id":"call-1","name":"execute","response":{"output":"SECRET"}}}]}]}`,
		`{"output":[{"type":"custom_tool_call","call_id":"call-1","name":"execute","input":"SECRET"},{"type":"custom_tool_call_output","call_id":"call-1","output":"SECRET"}]}`,
	} {
		input, filtered := helper.TraceInput([]byte(body), 32768)
		assert.False(t, filtered)
		assert.True(t, gjson.Get(input, "_trace_filtered").Bool())
		assert.True(t, gjson.Valid(input))
		assert.NotContains(t, input, "SECRET")
		assert.Contains(t, input, "call-1")
		assert.Contains(t, input, "execute")
		assert.Contains(t, input, "tool_payload")
		assert.Contains(t, body, "SECRET", "Original request remains unchanged")
		assert.JSONEq(t, input, helper.TraceJSONPreview([]byte(body), 32768))
		if strings.Contains(body, `"is_error":true`) {
			assert.True(t, gjson.Get(input, "messages.1.content.0.is_error").Bool())
		}
		if strings.Contains(body, `"status":"completed"`) {
			assert.Equal(t, "completed", gjson.Get(input, "input.0.status").String())
		} else {
			assert.NotContains(t, input, `"status"`, "Do not invent execution status")
		}
	}
	output := helper.TraceJSONPreview([]byte(`{"metadata":{"arguments":"business-value"},"choices":[{"message":{"content":"answer"}}]}`), 32768)
	assert.Equal(t, "business-value", gjson.Get(output, "metadata.arguments").String())
	assert.Equal(t, "answer", gjson.Get(output, "choices.0.message.content").String())
}

func TestTraceOversizedTerminalPreservesPartialAnswer(t *testing.T) {
	for _, size := range []int{2000, 70000} {
		capture := helper.NewTraceCapture(512)
		capture.Observe([]byte(`{"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"USEFUL_PREFIX"}`))
		terminal, err := common.Marshal(map[string]any{"type": "response.completed", "response": map[string]any{"status": "completed", "output": []any{map[string]any{"type": "message", "content": []any{map[string]any{"type": "output_text", "text": "USEFUL_PREFIX" + strings.Repeat("x", size)}}}}}})
		require.NoError(t, err)
		capture.Observe(terminal)
		output := capture.Output()
		assert.Contains(t, output, "USEFUL_PREFIX")
		assert.True(t, gjson.Get(output, "truncated").Bool())
		assert.LessOrEqual(t, len(output), 512)
	}
}

func TestTraceErrorAndOmissionMarkers(t *testing.T) {
	capture := helper.NewTraceCapture(1024)
	capture.Observe([]byte(`{"error":{"type":"upstream_error","message":"failed"}}`))
	capture.Observe([]byte(`[DONE]`))
	output := capture.Output()
	assert.False(t, gjson.Get(output, "complete").Bool())
	assert.Equal(t, "upstream_error", gjson.Get(output, "blocks.0.error.type").String())
	assert.NotContains(t, output, "failed")
	for _, args := range []string{`{"_trace_omitted":"tool_payload","bytes":"SECRET"}`, `{"_trace_omitted":"tool_payload","bytes":2,"secret":"SECRET"}`} {
		input, _ := helper.TraceInput([]byte(`{"input":[{"type":"function_call","arguments":`+args+`}]}`), 1024)
		assert.NotContains(t, input, "SECRET")
		assert.Greater(t, gjson.Get(input, "input.0.arguments.bytes").Int(), int64(2))
	}
}

func TestTraceOversizedInputPreservesPreview(t *testing.T) {
	body, err := common.Marshal(map[string]any{"messages": []any{map[string]any{"role": "user", "content": "LATEST_QUESTION " + strings.Repeat("界", 1000)}}})
	require.NoError(t, err)
	input, truncated := helper.TraceInput(body, 512)
	assert.True(t, truncated)
	assert.True(t, gjson.Valid(input))
	assert.Contains(t, input, "LATEST_QUESTION")
	assert.NotEmpty(t, gjson.Get(input, "messages").Array())
	assert.LessOrEqual(t, len(input), 512)
}

func TestTraceOversizedInputRetainsUserMessage(t *testing.T) {
	limit := 512
	body, err := common.Marshal(map[string]any{
		"instructions": strings.Repeat("x", helper.TraceProcessingLimit(limit)+1024),
		"input": []any{
			map[string]any{"type": "message", "role": "developer", "content": []any{map[string]any{"type": "input_text", "text": "rules"}}},
			map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "RETURNED_QUESTION"}}},
		},
	})
	require.NoError(t, err)
	prefix := body[:min(len(body), helper.TraceProcessingLimit(limit)+1)]
	input, truncated := helper.TraceInput(prefix, limit)
	assert.True(t, truncated)
	assert.True(t, gjson.Valid(input))
	assert.LessOrEqual(t, len(input), limit)
	assert.Equal(t, "RETURNED_QUESTION", gjson.Get(input, "input.0.content.0.text").String())
}

func TestTraceOversizedInputFiltersUserToolPayload(t *testing.T) {
	body := []byte(`{"instructions":"` + strings.Repeat("x", helper.TraceProcessingLimit(512)+1) + `","messages":[{"role":"user","id":9007199254740993,"content":[{"type":"tool_result","content":"SECRET_TOOL_RESULT"},{"type":"text","text":"visible"}]}]}`)
	input, truncated := helper.TraceInput(body, 512)
	require.True(t, truncated)
	assert.NotContains(t, input, "SECRET_TOOL_RESULT")
	assert.Contains(t, input, "visible")
	assert.Equal(t, "9007199254740993", gjson.Get(input, "messages.0.id").Raw)
}

func TestTraceCaptureBudgetDoesNotAffectForwarding(t *testing.T) {
	for _, contentType := range []string{"application/json", "text/event-stream"} {
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		writer := &traceResponseWriter{ResponseWriter: ctx.Writer, max: 513, rawMax: helper.TraceProcessingLimit(512)}
		writer.Header().Set("Content-Type", contentType)
		body := `{"secret":"` + strings.Repeat("x", 70000) + `"}`
		if contentType == "text/event-stream" {
			body = "data: " + body + "\n\ndata: [DONE]\n\n"
		}
		_, err := writer.WriteString(body)
		require.NoError(t, err)
		assert.Equal(t, body, recorder.Body.String())
		assert.LessOrEqual(t, writer.body.Len(), helper.TraceProcessingLimit(512)+1)
		if contentType == "application/json" {
			output := helper.TraceJSONPreview(writer.body.Bytes(), 512)
			assert.True(t, gjson.Get(output, "truncated").Bool())
			assert.Equal(t, "capture_budget", gjson.Get(output, "_trace_omitted").String())
		}
		if writer.capture != nil {
			assert.True(t, gjson.Get(writer.capture.Output(), "truncated").Bool())
			assert.True(t, gjson.Get(writer.capture.Output(), "complete").Bool())
		}
	}
	for _, limit := range []int{1, 32, 512} {
		input, truncated := helper.TraceInput([]byte(strings.Repeat("x", 70000)), limit)
		assert.True(t, truncated)
		assert.LessOrEqual(t, len(input), limit)
		if input != "" {
			assert.True(t, gjson.Valid(input))
		}
	}
}

func TestTraceFilteredPayloadPreservesNumbersAndAnswer(t *testing.T) {
	body := []byte(`{"output":[{"type":"function_call","call_id":"call-1","name":"execute","arguments":"{\"id\":9007199254740993,\"image\":\"data:image/png;base64,SECRET\"}"},{"type":"message","content":[{"type":"output_text","text":"FINAL ANSWER"}]}],"id_number":9007199254740993}`)
	output := helper.TraceJSONPreview(body, 32768)
	assert.Equal(t, "9007199254740993", gjson.Get(output, "id_number").Raw)
	assert.Equal(t, "tool_payload", gjson.Get(output, "output.0.arguments._trace_omitted").String())
	assert.NotContains(t, output, "SECRET")

	large, err := common.Marshal(map[string]any{"output": []any{
		map[string]any{"type": "function_call", "call_id": "call-1", "name": "execute", "arguments": strings.Repeat("x", 6000)},
		map[string]any{"type": "message", "content": []any{map[string]any{"type": "output_text", "text": "FINAL ANSWER"}}},
	}})
	require.NoError(t, err)
	output = helper.TraceJSONPreview(large, 1024)
	assert.True(t, gjson.Valid(output))
	assert.LessOrEqual(t, len(output), 1024)
	assert.Contains(t, output, "FINAL ANSWER")
	assert.Contains(t, output, "call-1")
	assert.True(t, gjson.Get(output, "_trace_filtered").Bool())

	capture := helper.NewTraceCapture(32768)
	for _, fragment := range []string{`{"image":"data:image/png;`, `base64,SECRET","id":9007199254740993}`} {
		event, err := common.Marshal(map[string]any{"type": "response.function_call_arguments.delta", "output_index": 0, "delta": fragment})
		require.NoError(t, err)
		capture.Observe(event)
	}
	output = capture.Output()
	assert.NotContains(t, output, "SECRET")
	assert.NotContains(t, output, "9007199254740993")
	assert.False(t, gjson.Get(output, "truncated").Bool())
	assert.True(t, gjson.Get(output, "omitted").Bool())
}

func TestTraceIdentityAndInput(t *testing.T) {
	headers := http.Header{}
	headers.Set("Session-Id", "session-1")
	headers.Set("X-Codex-Turn-Metadata", `{"turn_id":"turn-1"}`)
	session, turn := helper.TraceIdentity(headers, nil)
	assert.Equal(t, "session-1", session)
	assert.Equal(t, "turn-1", turn)
	body, err := common.Marshal(map[string]any{"instructions": strings.Repeat("x", 40000), "messages": []any{map[string]any{"role": "tool", "tool_call_id": "call-1", "content": "result"}}, "metadata": map[string]string{"session_id": "explicit-session", "turn_id": "explicit-turn"}})
	require.NoError(t, err)
	session, turn = helper.TraceIdentity(headers, body)
	assert.Equal(t, "explicit-session", session)
	assert.Equal(t, "explicit-turn", turn)
	input, truncated := helper.TraceInput(body, 256)
	assert.True(t, truncated)
	assert.JSONEq(t, `{"messages":[{"role":"tool","tool_call_id":"call-1","content":{"_trace_omitted":"tool_payload","bytes":6}}],"truncated":true,"_trace_filtered":true}`, input)
	session, turn = helper.TraceIdentity(nil, []byte(`{"prompt_cache_key":"cache","previous_response_id":"response","metadata":{"user_id":"user"}}`))
	assert.Empty(t, session)
	assert.Empty(t, turn)
	input, truncated = helper.TraceInput(body, 0)
	assert.Empty(t, input)
	assert.False(t, truncated)
	session, turn = helper.TraceIdentity(nil, []byte(`{"metadata":{"user_id":"{\"session_id\":\"claude-session\"}"}}`))
	assert.Equal(t, "claude-session", session)
	assert.Empty(t, turn)
	preview := helper.TraceJSONPreview([]byte(`{"text":"`+strings.Repeat("界", 100)+`"}`), 128)
	assert.True(t, gjson.Valid(preview))
	assert.LessOrEqual(t, len(preview), 128)
	assert.True(t, gjson.Get(preview, "truncated").Bool())
	assert.Empty(t, helper.TraceJSONPreview(nil, 128))
}
