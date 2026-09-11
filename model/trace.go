package model

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
)

// Trace stores one request-level LLM observation.
type Trace struct {
	ID                string `json:"id" gorm:"primaryKey;size:32"`
	RequestID         string `json:"request_id" gorm:"index;size:64"`
	TraceID           string `json:"trace_id" gorm:"index;size:32"`
	SpanID            string `json:"span_id" gorm:"index;size:16"`
	ParentSpanID      string `json:"parent_span_id" gorm:"index;size:16"`
	TraceState        string `json:"trace_state" gorm:"type:text"`
	TraceFlags        uint8  `json:"trace_flags"`
	Operation         string `json:"operation" gorm:"index;size:64"`
	Provider          string `json:"provider" gorm:"size:64"`
	Model             string `json:"model" gorm:"size:255"`
	Status            string `json:"status" gorm:"size:16"`
	StatusCode        string `json:"status_code" gorm:"size:16"`
	StatusMessage     string `json:"status_message" gorm:"type:text"`
	Kind              string `json:"kind" gorm:"size:32"`
	Error             string `json:"error" gorm:"type:text"`
	StartedAt         int64  `json:"started_at" gorm:"index"`
	EndedAt           int64  `json:"ended_at"`
	Duration          int64  `json:"duration"`
	IsStream          bool   `json:"is_stream"`
	SessionID         string `json:"session_id" gorm:"index;size:255"`
	TurnID            string `json:"turn_id" gorm:"index;size:255"`
	Input             string `json:"input" gorm:"type:text"`
	Output            string `json:"output" gorm:"type:text"`
	Attributes        string `json:"attributes" gorm:"type:text"`
	Events            string `json:"events" gorm:"type:text"`
	Links             string `json:"links" gorm:"type:text"`
	DroppedAttributes int    `json:"dropped_attributes_count" gorm:"column:dropped_attributes_count"`
	DroppedEvents     int    `json:"dropped_events_count" gorm:"column:dropped_events_count"`
	DroppedLinks      int    `json:"dropped_links_count" gorm:"column:dropped_links_count"`
	CreatedAt         int64  `json:"created_at" gorm:"index"`
}

type TraceParams struct {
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
		return "request failed"
	}
	if status >= 400 {
		return "HTTP request failed"
	}
	return ""
}

func parseTraceParent(value string) (string, string, uint8, bool) {
	parts := strings.Split(value, "-")
	if len(parts) != 4 || len(parts[0]) != 2 || strings.EqualFold(parts[0], "ff") || len(parts[1]) != 32 || len(parts[2]) != 16 || len(parts[3]) != 2 {
		return "", "", 0, false
	}
	if strings.Trim(parts[1], "0") == "" || strings.Trim(parts[2], "0") == "" || !isHex(strings.Join(parts, "")) {
		return "", "", 0, false
	}
	flags, err := strconv.ParseUint(parts[3], 16, 8)
	if err != nil {
		return "", "", 0, false
	}
	return parts[1], parts[2], uint8(flags), true
}

func isHex(value string) bool {
	for _, r := range value {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return true
}

func traceOperation(path string) string {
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
	var fields map[string]interface{}
	if common.UnmarshalJsonStr(input, &fields) != nil {
		return "", ""
	}
	read := func(names ...string) string {
		for _, name := range names {
			if value, ok := fields[name].(string); ok && value != "" {
				return value
			}
		}
		return ""
	}
	return truncateTraceID(read("session_id", "sessionId", "conversation_id", "conversationId")), truncateTraceID(read("turn_id", "turnId"))
}

func truncateTraceID(value string) string {
	if len(value) > 255 {
		return value[:255]
	}
	return value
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
	attributes := map[string]interface{}{"new_api.client.protocol": params.ClientProtocol, "new_api.stream": params.IsStream}
	if params.FirstResponseAt.After(params.StartedAt) {
		attributes["new_api.first_response_ms"] = params.FirstResponseAt.Sub(params.StartedAt).Milliseconds()
	}
	sessionID, turnID := traceFields(params.Input)
	input := truncateTrace(params.Input, common.LLMTraceMaxInputBytes, attributes, "input_truncated")
	output := truncateTrace(params.Output, common.LLMTraceMaxOutputBytes, attributes, "output_truncated")
	traceID, generated := newTraceID()
	if !generated {
		common.SysError("failed to generate trace id")
		return
	}
	parentSpanID, flags := "", uint8(1)
	traceState := ""
	if incomingTraceID, incomingSpanID, incomingFlags, ok := parseTraceParent(params.TraceParent); ok {
		traceID, parentSpanID, flags = incomingTraceID, incomingSpanID, incomingFlags
		if len(params.TraceState) <= 512 && isValidTraceState(params.TraceState) {
			traceState = params.TraceState
		}
	}
	status := traceStatus(params.Error, params.StatusCode)
	statusCode := ""
	if params.StatusCode > 0 {
		statusCode = strconv.Itoa(params.StatusCode)
	}
	statusMessage := traceStatusMessage(params.Error, params.StatusCode)
	if params.StatusCode > 0 {
		attributes["http.response.status_code"] = params.StatusCode
	}
	attributes["gen_ai.operation.name"] = traceOperation(params.Path)
	if provider := traceProvider(params.System); provider != "" {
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
		ID: id, TraceID: traceID, SpanID: spanID[:16], ParentSpanID: parentSpanID, TraceState: traceState, TraceFlags: flags, RequestID: params.RequestID,
		Operation: traceOperation(params.Path), Provider: traceProvider(params.System), Model: params.Model,
		Status: status, StatusCode: statusCode, StatusMessage: statusMessage, Kind: "SERVER", Error: statusMessage,
		StartedAt: params.StartedAt.UnixNano(), EndedAt: endedAt.UnixNano(), Duration: endedAt.Sub(params.StartedAt).Milliseconds(),
		IsStream: params.IsStream, SessionID: sessionID, TurnID: turnID, Input: input, Output: output,
		CreatedAt: endedAt.Unix(), Attributes: common.MapToJsonStr(attributes), Events: "[]", Links: "[]",
	}
	if err := LOG_DB.Create(row).Error; err != nil {
		common.SysError(fmt.Sprintf("failed to record trace: %s", err.Error()))
	}
}

func isValidTraceState(value string) bool {
	if value == "" {
		return true
	}
	members := strings.Split(value, ",")
	if len(members) > 32 {
		return false
	}
	seen := make(map[string]struct{}, len(members))
	for _, member := range members {
		parts := strings.SplitN(strings.TrimSpace(member), "=", 2)
		key := strings.TrimSpace(parts[0])
		if len(parts) != 2 || key == "" || parts[1] == "" || strings.ContainsAny(key, " \t") {
			return false
		}
		if _, ok := seen[key]; ok {
			return false
		}
		seen[key] = struct{}{}
	}
	return true
}
