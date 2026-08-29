package telemetry

import (
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	kitreasoning "github.com/QuantumNous/new-api/relaykit/relayconvert/reasoning"

	"github.com/gin-gonic/gin"
)

const codexCaptureKey = "codex_interaction_capture"

const handoffSummaryPrefix = "Another language model started to solve this problem and produced a summary of its thinking process."

type ToolCall struct {
	Type   string `json:"type"`
	Name   string `json:"name,omitempty"`
	CallID string `json:"call_id,omitempty"`
	Status string `json:"status,omitempty"`
}

type Interaction struct {
	Timestamp                 string          `json:"timestamp"`
	EventName                 string          `json:"-"`
	RequestID                 string          `json:"request_id"`
	ClientRequestID           string          `json:"client_request_id,omitempty"`
	User                      string          `json:"user,omitempty"`
	UserID                    int             `json:"user_id"`
	TokenID                   int             `json:"token_id"`
	TokenName                 string          `json:"token_name,omitempty"`
	SessionID                 string          `json:"session_id"`
	ThreadID                  string          `json:"thread_id,omitempty"`
	ParentThreadID            string          `json:"parent_thread_id,omitempty"`
	TurnID                    string          `json:"turn_id,omitempty"`
	RootTurnID                string          `json:"root_turn_id,omitempty"`
	PromptCacheKey            string          `json:"prompt_cache_key,omitempty"`
	API                       string          `json:"api"`
	Protocol                  string          `json:"protocol"`
	Provider                  string          `json:"provider"`
	Model                     string          `json:"model"`
	ChannelID                 int             `json:"channel_id"`
	UsedChannels              []string        `json:"used_channels,omitempty"`
	Stream                    bool            `json:"stream"`
	StatusCode                int             `json:"status_code"`
	InteractionStatus         string          `json:"interaction_status"`
	ResponseID                string          `json:"response_id,omitempty"`
	InputTokens               int             `json:"input_tokens"`
	OutputTokens              int             `json:"output_tokens"`
	CachedTokens              int             `json:"cached_tokens"`
	CacheWriteTokens          int             `json:"cache_write_tokens"`
	ReasoningTokens           int             `json:"reasoning_tokens"`
	ThinkingLevel             string          `json:"thinking_level,omitempty"`
	ReasoningSummaryRequested string          `json:"reasoning_summary_requested,omitempty"`
	ReasoningSummary          string          `json:"reasoning_summary,omitempty"`
	TTFTMs                    int64           `json:"ttft_ms"`
	DurationMs                int64           `json:"duration_ms"`
	UserTurnText              string          `json:"user_turn_text,omitempty"`
	UserTurnSource            string          `json:"user_turn_source,omitempty"`
	ResponseText              string          `json:"response_text,omitempty"`
	ToolChoice                json.RawMessage `json:"tool_choice,omitempty"`
	ToolCalls                 []ToolCall      `json:"tool_calls,omitempty"`
	RequestToolNames          []string        `json:"request_tool_names,omitempty"`
	RequestToolTypes          []string        `json:"request_tool_types,omitempty"`
	CalledToolNames           []string        `json:"called_tool_names,omitempty"`
	CalledToolTypes           []string        `json:"called_tool_types,omitempty"`
	RequestToolCount          int             `json:"request_tool_count"`
	HasTools                  bool            `json:"has_tools"`
	ToolCallCount             int             `json:"tool_call_count"`
	HasToolCalls              bool            `json:"has_tool_calls"`
	RawRequest                json.RawMessage `json:"raw_request,omitempty"`
	RawResponse               json.RawMessage `json:"raw_response,omitempty"`
	Error                     any             `json:"error,omitempty"`
	RequestBytes              int64           `json:"request_bytes"`
	ResponseBytes             int64           `json:"response_bytes"`
}

type codexCapture struct {
	mu sync.Mutex

	startedAt        time.Time
	firstResponseAt  time.Time
	responseRaw      json.RawMessage
	responseText     strings.Builder
	responseBody     []byte
	responseBytes    int64
	response         map[string]any
	partialToolCalls []ToolCall
	stream           bool
}

func BeginCodexInteraction(c *gin.Context) {
	if c == nil || !Enabled() {
		return
	}
	c.Set(codexCaptureKey, &codexCapture{startedAt: time.Now()})
}

func ObserveClientResponse(c *gin.Context, data []byte, stream bool) {
	capture := getCodexCapture(c)
	if capture == nil || len(data) == 0 {
		return
	}

	capture.mu.Lock()
	defer capture.mu.Unlock()

	if capture.firstResponseAt.IsZero() {
		capture.firstResponseAt = time.Now()
	}
	capture.responseBytes += int64(len(data))
	capture.stream = capture.stream || stream
	if stream {
		return
	}

	if len(capture.responseRaw) == 0 {
		capture.responseBody = append(capture.responseBody, data...)
	}
}

func ObserveResponsesResponse(c *gin.Context, responseBody []byte) {
	capture := getCodexCapture(c)
	if capture == nil || len(responseBody) == 0 {
		return
	}

	var response map[string]any
	if err := common.Unmarshal(responseBody, &response); err != nil {
		return
	}
	capture.observeResponse(response, responseBody)
}

func ObserveResponsesStreamEvent(c *gin.Context, data string) {
	capture := getCodexCapture(c)
	if capture == nil || data == "" {
		return
	}

	var event map[string]any
	if err := common.Unmarshal([]byte(data), &event); err != nil {
		return
	}

	capture.mu.Lock()
	if capture.firstResponseAt.IsZero() {
		capture.firstResponseAt = time.Now()
	}
	capture.stream = true
	if eventType, _ := event["type"].(string); eventType == "response.output_text.delta" {
		if delta, _ := event["delta"].(string); delta != "" {
			capture.responseText.WriteString(delta)
		}
	}
	if eventType, _ := event["type"].(string); eventType == "response.output_item.done" {
		if item, ok := event["item"].(map[string]any); ok {
			if call, ok := parseToolCall(item); ok {
				capture.partialToolCalls = appendToolCall(capture.partialToolCalls, call)
			}
		}
	}
	response, _ := event["response"].(map[string]any)
	if response == nil && event["error"] != nil {
		response = event
	}
	capture.mu.Unlock()

	if response == nil {
		return
	}
	raw, err := common.Marshal(response)
	if err != nil {
		return
	}
	capture.observeResponse(response, raw)
}

func FinishCodexInteraction(c *gin.Context, statusCode int) {
	capture := getCodexCapture(c)
	if capture == nil {
		return
	}
	interaction, ok := capture.buildInteraction(c, statusCode)
	if ok {
		EmitInteraction(interaction)
	}
}

func getCodexCapture(c *gin.Context) *codexCapture {
	if c == nil {
		return nil
	}
	value, ok := c.Get(codexCaptureKey)
	if !ok {
		return nil
	}
	capture, _ := value.(*codexCapture)
	return capture
}

func (c *codexCapture) observeResponse(response map[string]any, raw []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.firstResponseAt.IsZero() {
		c.firstResponseAt = time.Now()
	}
	c.responseRaw = append(c.responseRaw[:0], raw...)
	c.response = response
}

func (c *codexCapture) buildInteraction(ctx *gin.Context, statusCode int) (Interaction, bool) {
	endedAt := time.Now()
	c.mu.Lock()
	startedAt := c.startedAt
	firstResponseAt := c.firstResponseAt
	responseRaw := append(json.RawMessage(nil), c.responseRaw...)
	responseBody := append([]byte(nil), c.responseBody...)
	responseText := c.responseText.String()
	responseBytes := c.responseBytes
	response := c.response
	partialToolCalls := append([]ToolCall(nil), c.partialToolCalls...)
	stream := c.stream
	c.mu.Unlock()

	requestRaw, requestBytes := readRequestBody(ctx)
	var request map[string]any
	if len(requestRaw) > 0 {
		_ = common.Unmarshal(requestRaw, &request)
	}
	if len(responseRaw) == 0 && len(responseBody) > 0 {
		responseRaw = responseBody
		if response == nil {
			_ = common.Unmarshal(responseBody, &response)
		}
	}
	if responseBytes == 0 {
		responseBytes = int64(len(responseRaw))
	}

	model, _ := request["model"].(string)
	if model == "" {
		model = ctx.GetString("original_model")
	}
	threadID := firstHeader(ctx, "Thread-Id", "Thread_id")
	headerSessionID := firstHeader(ctx, "Session-Id", "Session_id")
	promptCacheKey := stringValue(request["prompt_cache_key"])
	sessionID := threadID
	if sessionID == "" {
		sessionID = headerSessionID
	}
	if sessionID == "" {
		sessionID = promptCacheKey
	}
	requestID := ctx.GetString(common.RequestIdKey)
	if sessionID == "" {
		sessionID = requestID
	}

	userTurnText, userTurnSource, toolChoice, requestToolNames, requestToolTypes, requestToolCount := parseRequest(request)
	clientMetadata, _ := request["client_metadata"].(map[string]any)
	thinkingLevel, reasoningSummaryRequested := parseReasoningRequest(request, model)
	parsed := parseResponse(response)
	for _, call := range partialToolCalls {
		parsed.ToolCalls = appendToolCall(parsed.ToolCalls, call)
		parsed.CalledToolNames = appendUnique(parsed.CalledToolNames, call.Name)
		parsed.CalledToolTypes = appendUnique(parsed.CalledToolTypes, call.Type)
	}
	if responseText == "" {
		responseText = parsed.Text
	}

	interactionStatus := parsed.Status
	if interactionStatus == "" {
		switch {
		case ctx.Request != nil && ctx.Request.Context().Err() != nil:
			interactionStatus = "client_disconnected"
		case parsed.Error != nil:
			interactionStatus = "error"
		case statusCode >= 400:
			interactionStatus = "error"
		default:
			interactionStatus = "completed"
		}
	}
	ttft := int64(0)
	if !firstResponseAt.IsZero() {
		ttft = firstResponseAt.Sub(startedAt).Milliseconds()
	}
	channelType := common.GetContextKeyInt(ctx, constant.ContextKeyChannelType)
	provider := strings.TrimSpace(common.GetContextKeyString(ctx, constant.ContextKeyChannelName))
	if provider == "" && channelType == constant.ChannelTypeCodex {
		provider = "codex"
	} else if provider == "" {
		provider = strings.ToLower(constant.GetChannelTypeName(channelType))
	}

	return Interaction{
		Timestamp:                 endedAt.UTC().Format(time.RFC3339Nano),
		EventName:                 "llm.interaction",
		RequestID:                 requestID,
		ClientRequestID:           firstHeader(ctx, "X-Client-Request-Id"),
		User:                      ctx.GetString("username"),
		UserID:                    ctx.GetInt("id"),
		TokenID:                   ctx.GetInt("token_id"),
		TokenName:                 ctx.GetString("token_name"),
		SessionID:                 sessionID,
		ThreadID:                  threadID,
		ParentThreadID:            firstHeader(ctx, "X-Codex-Parent-Thread-Id"),
		TurnID:                    stringValue(clientMetadata["turn_id"]),
		RootTurnID:                stringValue(clientMetadata["root_turn_id"]),
		PromptCacheKey:            promptCacheKey,
		API:                       ctx.Request.URL.Path,
		Protocol:                  "openai_responses",
		Provider:                  provider,
		Model:                     model,
		ChannelID:                 common.GetContextKeyInt(ctx, constant.ContextKeyChannelId),
		UsedChannels:              ctx.GetStringSlice("use_channel"),
		Stream:                    stream || boolValue(request["stream"]),
		StatusCode:                statusCode,
		InteractionStatus:         interactionStatus,
		ResponseID:                parsed.ID,
		InputTokens:               parsed.InputTokens,
		OutputTokens:              parsed.OutputTokens,
		CachedTokens:              parsed.CachedTokens,
		CacheWriteTokens:          parsed.CacheWriteTokens,
		ReasoningTokens:           parsed.ReasoningTokens,
		ThinkingLevel:             thinkingLevel,
		ReasoningSummaryRequested: reasoningSummaryRequested,
		ReasoningSummary:          parsed.ReasoningSummary,
		TTFTMs:                    ttft,
		DurationMs:                endedAt.Sub(startedAt).Milliseconds(),
		UserTurnText:              userTurnText,
		UserTurnSource:            userTurnSource,
		ResponseText:              responseText,
		ToolChoice:                toolChoice,
		ToolCalls:                 parsed.ToolCalls,
		RequestToolNames:          requestToolNames,
		RequestToolTypes:          requestToolTypes,
		CalledToolNames:           parsed.CalledToolNames,
		CalledToolTypes:           parsed.CalledToolTypes,
		RequestToolCount:          requestToolCount,
		HasTools:                  requestToolCount > 0,
		ToolCallCount:             len(parsed.ToolCalls),
		HasToolCalls:              len(parsed.ToolCalls) > 0,
		RawRequest:                requestRaw,
		RawResponse:               responseRaw,
		Error:                     parsed.Error,
		RequestBytes:              requestBytes,
		ResponseBytes:             responseBytes,
	}, true
}

type parsedResponse struct {
	ID               string
	Status           string
	Text             string
	InputTokens      int
	OutputTokens     int
	CachedTokens     int
	CacheWriteTokens int
	ReasoningTokens  int
	ReasoningSummary string
	ToolCalls        []ToolCall
	CalledToolNames  []string
	CalledToolTypes  []string
	Error            any
}

func parseResponse(response map[string]any) parsedResponse {
	if response == nil {
		return parsedResponse{}
	}
	result := parsedResponse{
		ID:     stringValue(response["id"]),
		Status: stringValue(response["status"]),
		Error:  response["error"],
	}
	usage, _ := response["usage"].(map[string]any)
	result.InputTokens = intValue(usage["input_tokens"])
	result.OutputTokens = intValue(usage["output_tokens"])
	inputDetails, _ := usage["input_tokens_details"].(map[string]any)
	result.CachedTokens = intValue(inputDetails["cached_tokens"])
	result.CacheWriteTokens = intValue(inputDetails["cache_write_tokens"])
	outputDetails, _ := usage["output_tokens_details"].(map[string]any)
	result.ReasoningTokens = intValue(outputDetails["reasoning_tokens"])

	var textParts []string
	var summaryParts []string
	outputs, _ := response["output"].([]any)
	for _, value := range outputs {
		item, _ := value.(map[string]any)
		itemType := stringValue(item["type"])
		switch itemType {
		case "message":
			content, _ := item["content"].([]any)
			for _, contentValue := range content {
				part, _ := contentValue.(map[string]any)
				if text := stringValue(part["text"]); text != "" {
					textParts = append(textParts, text)
				}
			}
		case "reasoning":
			summary, _ := item["summary"].([]any)
			for _, summaryValue := range summary {
				part, _ := summaryValue.(map[string]any)
				if text := stringValue(part["text"]); text != "" {
					summaryParts = append(summaryParts, text)
				}
			}
		default:
			call, ok := parseToolCall(item)
			if !ok {
				continue
			}
			result.ToolCalls = appendToolCall(result.ToolCalls, call)
			result.CalledToolNames = appendUnique(result.CalledToolNames, call.Name)
			result.CalledToolTypes = appendUnique(result.CalledToolTypes, call.Type)
		}
	}
	result.Text = strings.Join(textParts, "\n")
	result.ReasoningSummary = strings.Join(summaryParts, "\n")
	return result
}

func parseRequest(request map[string]any) (string, string, json.RawMessage, []string, []string, int) {
	if request == nil {
		return "", "", nil, nil, nil, 0
	}

	var toolChoice json.RawMessage
	var toolNames []string
	var toolTypes []string
	requestToolCount := 0
	if tools, ok := request["tools"]; ok {
		collectRequestedTools(tools, &toolNames, &toolTypes, &requestToolCount)
	}
	collectAdditionalTools(request["input"], &toolNames, &toolTypes, &requestToolCount)
	if choice, ok := request["tool_choice"]; ok {
		toolChoice, _ = common.Marshal(choice)
	}
	userTurnText, userTurnSource := lastUserTurn(request["input"])
	return userTurnText, userTurnSource, toolChoice, toolNames, toolTypes, requestToolCount
}

func lastUserTurn(input any) (string, string) {
	if text, ok := input.(string); ok {
		if text == "" {
			return "", ""
		}
		return text, "input_string"
	}
	items, _ := input.([]any)
	for i := len(items) - 1; i >= 0; i-- {
		item, _ := items[i].(map[string]any)
		if stringValue(item["role"]) != "user" {
			continue
		}
		var parts []string
		collectInput(item["content"], &parts)
		text := strings.Join(parts, "\n")
		if strings.HasPrefix(strings.TrimSpace(text), handoffSummaryPrefix) {
			return text, "handoff_summary"
		}
		if text != "" {
			return text, "user_message"
		}
		return "", ""
	}
	return "", ""
}

func collectAdditionalTools(value any, names, types *[]string, count *int) {
	items, _ := value.([]any)
	for _, value := range items {
		item, _ := value.(map[string]any)
		if stringValue(item["type"]) == "additional_tools" {
			collectRequestedTools(item["tools"], names, types, count)
		}
	}
}

func collectRequestedTools(value any, names, types *[]string, count *int) {
	switch current := value.(type) {
	case []any:
		for _, item := range current {
			collectRequestedTools(item, names, types, count)
		}
	case map[string]any:
		toolType := stringValue(current["type"])
		if toolType == "namespace" || toolType == "additional_tools" {
			collectRequestedTools(current["tools"], names, types, count)
			return
		}
		toolName := firstString(current, "name", "server_label")
		if function, ok := current["function"].(map[string]any); ok {
			if toolName == "" {
				toolName = stringValue(function["name"])
			}
			if toolType == "" {
				toolType = "function"
			}
		}
		*names = appendUnique(*names, toolName)
		*types = appendUnique(*types, toolType)
		(*count)++
	}
}

func parseToolCall(item map[string]any) (ToolCall, bool) {
	itemType := stringValue(item["type"])
	if !isToolCallType(itemType) {
		return ToolCall{}, false
	}
	return ToolCall{
		Type:   itemType,
		Name:   firstString(item, "name", "server_label"),
		CallID: firstString(item, "call_id", "id"),
		Status: stringValue(item["status"]),
	}, true
}

func appendToolCall(calls []ToolCall, call ToolCall) []ToolCall {
	for i := range calls {
		if calls[i].Type == call.Type && calls[i].CallID == call.CallID && calls[i].Name == call.Name {
			calls[i] = call
			return calls
		}
	}
	return append(calls, call)
}

func collectInput(value any, texts *[]string) {
	switch current := value.(type) {
	case string:
		if texts != nil && current != "" {
			*texts = append(*texts, current)
		}
	case []any:
		for _, item := range current {
			collectInput(item, texts)
		}
	case map[string]any:
		if texts != nil {
			if text := stringValue(current["text"]); text != "" {
				*texts = append(*texts, text)
			}
		}
		if content, ok := current["content"]; ok {
			collectInput(content, texts)
		}
	}
}

func parseReasoningRequest(request map[string]any, model string) (string, string) {
	reasoning, _ := request["reasoning"].(map[string]any)
	effort := stringValue(reasoning["effort"])
	if effort == "" {
		effort = stringValue(request["reasoning_effort"])
	}
	if effort == "" {
		effort, _ = kitreasoning.ParseOpenAIReasoningEffortFromModelSuffix(model)
	}
	return effort, stringValue(reasoning["summary"])
}

func readRequestBody(c *gin.Context) (json.RawMessage, int64) {
	storage, err := common.GetBodyStorage(c)
	if err != nil {
		return nil, 0
	}
	size := storage.Size()
	body, err := storage.Bytes()
	if err != nil {
		return nil, size
	}
	return append(json.RawMessage(nil), body...), size
}

func firstHeader(c *gin.Context, names ...string) string {
	if c == nil || c.Request == nil {
		return ""
	}
	for _, name := range names {
		if value := strings.TrimSpace(c.Request.Header.Get(name)); value != "" {
			return value
		}
	}
	return ""
}

func firstString(values map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := stringValue(values[key]); value != "" {
			return value
		}
	}
	return ""
}

func stringValue(value any) string {
	switch current := value.(type) {
	case string:
		return current
	case json.Number:
		return current.String()
	case float64:
		return strconv.FormatFloat(current, 'f', -1, 64)
	default:
		return ""
	}
}

func intValue(value any) int {
	switch current := value.(type) {
	case int:
		return current
	case float64:
		return int(current)
	case json.Number:
		parsed, _ := strconv.Atoi(current.String())
		return parsed
	default:
		return 0
	}
}

func boolValue(value any) bool {
	result, _ := value.(bool)
	return result
}

func isToolCallType(value string) bool {
	return strings.HasSuffix(value, "_call")
}

func appendUnique(values []string, additions ...string) []string {
	seen := make(map[string]struct{}, len(values)+len(additions))
	for _, value := range values {
		if value != "" {
			seen[value] = struct{}{}
		}
	}
	for _, value := range additions {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		values = append(values, value)
	}
	return values
}
