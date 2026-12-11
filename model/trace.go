package model

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/bytedance/gopkg/util/gopool"
	"github.com/tidwall/gjson"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Trace stores one request-level LLM observation.
type Trace struct {
	ID            string `json:"id" gorm:"primaryKey;size:32"`
	RequestID     string `json:"request_id" gorm:"index;size:64"`
	TraceID       string `json:"trace_id" gorm:"index;size:32"`
	SpanID        string `json:"span_id" gorm:"index;size:16"`
	ParentSpanID  string `json:"parent_span_id" gorm:"index;size:16"`
	TraceFlags    uint8  `json:"trace_flags"`
	Operation     string `json:"operation" gorm:"index;size:64"`
	Provider      string `json:"provider" gorm:"size:64"`
	Model         string `json:"model" gorm:"size:255"`
	Status        string `json:"status" gorm:"size:16"`
	StatusCode    string `json:"status_code" gorm:"size:16"`
	StatusMessage string `json:"status_message" gorm:"type:text"`
	Kind          string `json:"kind" gorm:"size:32"`
	StartedAt     int64  `json:"started_at" gorm:"index"`
	EndedAt       int64  `json:"ended_at"`
	Duration      int64  `json:"duration"`
	IsStream      bool   `json:"is_stream"`
	SessionID     string `json:"session_id" gorm:"index;size:255"`
	TurnID        string `json:"turn_id" gorm:"index;size:255"`
	Input         string `json:"input" gorm:"type:text"`
	Output        string `json:"output" gorm:"type:text"`
	Attributes    string `json:"attributes" gorm:"type:text"`
	CreatedAt     int64  `json:"created_at" gorm:"index"`
}

type TraceParams struct {
	InputTruncated  bool
	SessionID       string
	TurnID          string
	RequestID       string
	Path            string
	System          string
	ClientProtocol  string
	Input           string
	Output          string
	Model           string
	Error           error
	StartedAt       time.Time
	StatusCode      int
	TraceParent     string
	TraceState      string
	IsStream        bool
	FirstResponseAt time.Time
	StreamEndReason string
}

const (
	traceWriteQueueSize = 1024
	traceWriteWorkers   = 4
	traceWriteTimeout   = time.Second
)

var traceWrites = make(chan *Trace, traceWriteQueueSize)

var traceWriterOnce sync.Once

func startTraceWriter() {
	traceWriterOnce.Do(func() {
		for range traceWriteWorkers {
			gopool.Go(func() {
				for row := range traceWrites {
					ctx, cancel := context.WithTimeout(context.Background(), traceWriteTimeout)
					_ = LOG_DB.WithContext(ctx).Create(row).Error
					cancel()
				}
			})
		}
	})
}

func newTraceID() (string, bool) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", false
	}
	return hex.EncodeToString(b), true
}

func traceStatus(err error, status int) string {
	if err != nil || status >= 400 {
		return "ERROR"
	}
	return "OK"
}

func traceStatusMessage(err error, status int) string {
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return "client_canceled"
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return "deadline_exceeded"
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return "unexpected_eof"
		}
		if errors.Is(err, io.EOF) {
			return "eof"
		}
		if errors.Is(err, net.ErrClosed) {
			return "connection_closed"
		}
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return "network_timeout"
		}
		var apiError *types.NewAPIError
		if errors.As(err, &apiError) {
			return "relay_error: " + string(apiError.GetErrorCode())
		}
		return "stream_or_transport_error"
	}
	if status >= 400 {
		return "HTTP request failed"
	}
	return ""
}

func parseTraceParent(value string) (string, string, uint8, bool) {
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.HeaderCarrier(http.Header{"Traceparent": []string{value}}))
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return "", "", 0, false
	}
	return sc.TraceID().String(), sc.SpanID().String(), uint8(sc.TraceFlags()), true
}

func traceOperation(path string) string {
	switch {
	case strings.Contains(path, "/chat/completions"), strings.HasSuffix(path, "/messages"):
		return "chat"
	case strings.Contains(path, ":generateContent"), strings.Contains(path, ":streamGenerateContent"):
		return "generate_content"
	case strings.Contains(path, ":embedContent"), strings.Contains(path, ":batchEmbedContents"), strings.HasSuffix(path, "/embeddings"):
		return "embeddings"
	case strings.HasSuffix(path, "/completions"):
		return "text_completion"
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) >= 2 && parts[0] == "v1" {
		return parts[1]
	}
	return "request"
}

func traceProvider(system string) string {
	switch strings.ToLower(system) {
	case "azure":
		return "az.ai.openai"
	case "aws":
		return "aws.bedrock"
	case "vertexai":
		return "vertex_ai"
	case "mistral":
		return "mistral_ai"
	default:
		return strings.ToLower(system)
	}
}

func traceFields(input string) (string, string) {
	read := func(names ...string) string {
		for _, name := range names {
			value := gjson.Get(input, name)
			if value.Type == gjson.String && value.String() != "" {
				return value.String()
			}
		}
		return ""
	}
	return truncateTraceID(read("session_id", "sessionId", "conversation_id", "conversationId")), truncateTraceID(read("turn_id", "turnId"))
}

func truncateTraceID(value string) string {
	if len(value) > 255 {
		value = value[:255]
	}
	return strings.ToValidUTF8(value, "")
}

func truncateTrace(value string, max int, attributes map[string]interface{}, key string) string {
	if max <= 0 {
		return ""
	}
	if len(value) > max {
		attributes[key] = true
		value = value[:max]
		for !utf8.ValidString(value) && len(value) > 0 {
			value = value[:len(value)-1]
		}
	}
	return strings.ToValidUTF8(value, "")
}

func RecordTrace(params TraceParams) {
	if !common.LLMTraceEnabled || LOG_DB == nil {
		return
	}
	endedAt := time.Now()
	if params.StartedAt.IsZero() {
		params.StartedAt = endedAt
	}
	attributes := map[string]any{"new_api.client.protocol": params.ClientProtocol, "new_api.stream": params.IsStream}
	if params.FirstResponseAt.After(params.StartedAt) {
		attributes["new_api.first_response_ms"] = params.FirstResponseAt.Sub(params.StartedAt).Milliseconds()
	}
	sessionID, turnID := traceFields(params.Input)
	if params.SessionID != "" {
		sessionID = truncateTraceID(params.SessionID)
	}
	if params.TurnID != "" {
		turnID = truncateTraceID(params.TurnID)
	}
	input := truncateTrace(params.Input, common.LLMTraceMaxInputBytes, attributes, "input_truncated")
	if params.InputTruncated {
		attributes["input_truncated"] = true
	}
	output := truncateTrace(params.Output, common.LLMTraceMaxOutputBytes, attributes, "output_truncated")
	if gjson.Get(output, "truncated").Bool() {
		attributes["output_truncated"] = true
	}
	if gjson.Get(input, "_trace_filtered").Bool() {
		attributes["input_omitted"] = true
	}
	if gjson.Get(output, "omitted").Bool() || gjson.Get(output, "_trace_filtered").Bool() {
		attributes["output_omitted"] = true
	}
	if params.StreamEndReason != "" {
		attributes["new_api.stream.end_reason"] = params.StreamEndReason
	}
	traceID, generated := newTraceID()
	if !generated {
		common.SysError("failed to generate trace id")
		return
	}
	parentSpanID, flags := "", uint8(1)
	traceState := ""
	if incomingTraceID, incomingSpanID, incomingFlags, ok := parseTraceParent(params.TraceParent); ok {
		traceID, parentSpanID, flags = incomingTraceID, incomingSpanID, incomingFlags
		if isValidTraceState(params.TraceState) {
			traceState = params.TraceState
		}
	}
	status := traceStatus(params.Error, params.StatusCode)
	statusCode := ""
	if params.StatusCode > 0 {
		statusCode = strconv.Itoa(params.StatusCode)
	}
	statusMessage := traceStatusMessage(params.Error, params.StatusCode)
	if params.Error != nil {
		attributes["error.type"] = statusMessage
		stage := "relay"
		switch params.StreamEndReason {
		case "scanner_error":
			stage = "upstream_read"
		case "client_gone":
			stage = "client_cancel"
		case "ping_fail":
			stage = "downstream_write"
		case "timeout":
			stage = "stream_timeout"
		case "done", "eof", "handler_stop", "panic":
			stage = "stream_processing"
		}
		attributes["new_api.error.stage"] = stage
		if params.StreamEndReason != "" {
			statusMessage = params.StreamEndReason + ": " + statusMessage
		}
	}
	if params.StatusCode > 0 {
		attributes["http.response.status_code"] = params.StatusCode
	}
	if traceState != "" {
		attributes["tracestate"] = traceState
	}
	operation, provider := traceOperation(params.Path), traceProvider(params.System)
	attributes["gen_ai.operation.name"] = operation
	if provider != "" {
		attributes["gen_ai.system"] = provider
	}
	if params.Model != "" {
		attributes["gen_ai.request.model"] = params.Model
	}
	id, ok := newTraceID()
	if !ok {
		common.SysError("failed to generate trace id")
		return
	}
	spanID, ok := newTraceID()
	if !ok {
		common.SysError("failed to generate span id")
		return
	}
	row := &Trace{
		ID: id, TraceID: traceID, SpanID: spanID[:16], ParentSpanID: parentSpanID, TraceFlags: flags, RequestID: params.RequestID,
		Operation: operation, Provider: provider, Model: params.Model,
		Status: status, StatusCode: statusCode, StatusMessage: statusMessage, Kind: "SERVER",
		StartedAt: params.StartedAt.UnixNano(), EndedAt: endedAt.UnixNano(), Duration: endedAt.Sub(params.StartedAt).Milliseconds(),
		IsStream: params.IsStream, SessionID: sessionID, TurnID: turnID, Input: input, Output: output,
		CreatedAt: endedAt.Unix(), Attributes: common.MapToJsonStr(attributes),
	}
	startTraceWriter()
	select {
	case traceWrites <- row:
	default:
	}
}

func isValidTraceState(value string) bool {
	_, err := trace.ParseTraceState(value)
	return len(value) <= 512 && err == nil
}
