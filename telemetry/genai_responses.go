package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const genAIResponsesCaptureKey = "genai_responses_capture"

type Interaction struct {
	Timestamp             string          `json:"timestamp"`
	RequestID             string          `json:"request_id,omitempty"`
	OperationName         string          `json:"operation_name"`
	Provider              string          `json:"provider"`
	RequestModel          string          `json:"request_model"`
	ResponseModel         string          `json:"response_model,omitempty"`
	ConversationID        string          `json:"conversation_id,omitempty"`
	PreviousResponseID    string          `json:"previous_response_id,omitempty"`
	ResponseID            string          `json:"response_id,omitempty"`
	OutputType            string          `json:"output_type,omitempty"`
	RequestServiceTier    string          `json:"request_service_tier,omitempty"`
	ResponseServiceTier   string          `json:"response_service_tier,omitempty"`
	SystemFingerprint     string          `json:"system_fingerprint,omitempty"`
	ServerAddress         string          `json:"server_address,omitempty"`
	ServerPort            int             `json:"server_port,omitempty"`
	RequestMaxTokens      int             `json:"request_max_tokens,omitempty"`
	Stream                bool            `json:"stream,omitempty"`
	ConversationCompacted bool            `json:"conversation_compacted,omitempty"`
	StatusCode            int             `json:"status_code"`
	FinishReasons         []string        `json:"finish_reasons,omitempty"`
	ErrorType             string          `json:"error_type,omitempty"`
	InputTokens           int             `json:"input_tokens,omitempty"`
	OutputTokens          int             `json:"output_tokens,omitempty"`
	CachedTokens          int             `json:"cached_tokens,omitempty"`
	CacheWriteTokens      int             `json:"cache_write_tokens,omitempty"`
	ReasoningTokens       int             `json:"reasoning_tokens,omitempty"`
	ReasoningLevel        string          `json:"reasoning_level,omitempty"`
	TTFTMs                int64           `json:"ttft_ms,omitempty"`
	HasTTFT               bool            `json:"-"`
	DurationMs            int64           `json:"duration_ms"`
	RequestBody           json.RawMessage `json:"request_body,omitempty"`
	ResponseBody          json.RawMessage `json:"response_body,omitempty"`
	ContentTruncated      bool            `json:"content_truncated,omitempty"`
}

type requestMetadata struct {
	Model              string `json:"model"`
	PreviousResponseID string `json:"previous_response_id"`
	MaxOutputTokens    int    `json:"max_output_tokens"`
	Stream             bool   `json:"stream"`
	ServiceTier        string `json:"service_tier"`
	Reasoning          struct {
		Effort string `json:"effort"`
	} `json:"reasoning"`
	Text struct {
		Format struct {
			Type string `json:"type"`
		} `json:"format"`
	} `json:"text"`
}

type responseMetadata struct {
	ID                string
	Model             string
	ServiceTier       string
	SystemFingerprint string
	FinishReasons     []string
	ErrorType         string
	HasError          bool
	InputTokens       int
	OutputTokens      int
	CachedTokens      int
	CacheWriteTokens  int
	ReasoningTokens   int
}

type genAIResponsesCapture struct {
	mu sync.Mutex

	telemetry        *runtime
	span             trace.Span
	startedAt        time.Time
	request          requestMetadata
	requestBody      json.RawMessage
	firstResponseAt  time.Time
	response         responseMetadata
	responseBody     json.RawMessage
	responseFallback []byte
	stream           bool
	contentTruncated bool
}

func BeginGenAIResponses(c *gin.Context) {
	current := currentTelemetry()
	if c == nil || c.Request == nil || current == nil {
		return
	}

	startedAt := time.Now()
	requestBody := readRequestBody(c)
	var request requestMetadata
	_ = common.Unmarshal(requestBody, &request)
	requestModel := request.Model
	if requestModel == "" {
		requestModel = c.GetString("original_model")
	}
	conversationID := firstHeader(c, "Thread-Id", "Thread_id", "Session-Id", "Session_id")
	serverAddress, serverPort := genAIServer(c)
	interaction := Interaction{
		RequestID:             c.GetString(common.RequestIdKey),
		OperationName:         "chat",
		Provider:              genAIProvider(common.GetContextKeyInt(c, constant.ContextKeyChannelType)),
		RequestModel:          requestModel,
		ConversationID:        conversationID,
		PreviousResponseID:    request.PreviousResponseID,
		OutputType:            outputType(request.Text.Format.Type),
		RequestServiceTier:    requestServiceTier(request.ServiceTier),
		ServerAddress:         serverAddress,
		ServerPort:            serverPort,
		RequestMaxTokens:      request.MaxOutputTokens,
		Stream:                request.Stream,
		ConversationCompacted: c.Request.URL.Path == "/v1/responses/compact",
		ReasoningLevel:        request.Reasoning.Effort,
	}
	spanContext, span := current.tracer.Start(
		c.Request.Context(),
		spanName(interaction),
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithTimestamp(startedAt),
		trace.WithAttributes(interactionAttributes(interaction)...),
	)
	c.Request = c.Request.WithContext(spanContext)

	capture := &genAIResponsesCapture{
		telemetry: current,
		span:      span,
		startedAt: startedAt,
		request:   request,
	}
	if current.captureContent {
		if len(requestBody) <= current.maxContentBytes {
			capture.requestBody = append(json.RawMessage(nil), requestBody...)
		} else {
			capture.contentTruncated = true
		}
	}
	c.Set(genAIResponsesCaptureKey, capture)
}

func ObserveClientResponse(c *gin.Context, data []byte, stream bool) {
	capture := getGenAIResponsesCapture(c)
	if capture == nil || capture.telemetry == nil || len(data) == 0 {
		return
	}

	capture.mu.Lock()
	defer capture.mu.Unlock()
	if capture.firstResponseAt.IsZero() {
		capture.firstResponseAt = time.Now()
	}
	capture.stream = capture.stream || stream
	if stream || !capture.telemetry.captureContent || len(capture.responseBody) > 0 {
		return
	}
	remaining := capture.telemetry.maxContentBytes - len(capture.responseFallback)
	if remaining <= 0 {
		capture.contentTruncated = true
		return
	}
	if len(data) > remaining {
		data = data[:remaining]
		capture.contentTruncated = true
	}
	capture.responseFallback = append(capture.responseFallback, data...)
}

func ObserveResponsesResponse(c *gin.Context, responseBody []byte) {
	capture := getGenAIResponsesCapture(c)
	if capture == nil || len(responseBody) == 0 {
		return
	}
	var response map[string]any
	if common.Unmarshal(responseBody, &response) == nil {
		capture.observeResponse(response, responseBody)
	}
}

func ObserveResponsesStreamEvent(c *gin.Context, data string) {
	capture := getGenAIResponsesCapture(c)
	if capture == nil || data == "" {
		return
	}
	var event map[string]any
	if common.Unmarshal([]byte(data), &event) != nil {
		return
	}

	capture.mu.Lock()
	if capture.firstResponseAt.IsZero() {
		capture.firstResponseAt = time.Now()
	}
	capture.stream = true
	capture.mu.Unlock()

	response, _ := event["response"].(map[string]any)
	if response == nil && event["error"] != nil {
		response = event
	}
	if response == nil {
		return
	}
	raw, err := common.Marshal(response)
	if err == nil {
		capture.observeResponse(response, raw)
	}
}

func FinishGenAIResponses(c *gin.Context, statusCode int) {
	capture := getGenAIResponsesCapture(c)
	if capture == nil {
		return
	}
	if capture.span != nil {
		defer capture.span.End()
	}
	interaction := capture.buildInteraction(c, statusCode)
	if capture.span != nil {
		capture.span.SetAttributes(interactionAttributes(interaction)...)
		if interaction.ErrorType != "" {
			capture.span.SetStatus(codes.Error, "")
		}
	}
	emitInteraction(c.Request.Context(), interaction)
}

func getGenAIResponsesCapture(c *gin.Context) *genAIResponsesCapture {
	if c == nil {
		return nil
	}
	value, exists := c.Get(genAIResponsesCaptureKey)
	if !exists {
		return nil
	}
	capture, _ := value.(*genAIResponsesCapture)
	return capture
}

func (c *genAIResponsesCapture) observeResponse(response map[string]any, raw []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.firstResponseAt.IsZero() {
		c.firstResponseAt = time.Now()
	}
	c.response = parseResponse(response)
	if c.telemetry == nil || !c.telemetry.captureContent {
		return
	}
	if len(raw) <= c.telemetry.maxContentBytes {
		c.responseBody = append(c.responseBody[:0], raw...)
		return
	}
	c.responseBody = nil
	c.contentTruncated = true
}

func (c *genAIResponsesCapture) buildInteraction(ctx *gin.Context, statusCode int) Interaction {
	endedAt := time.Now()
	c.mu.Lock()
	firstResponseAt := c.firstResponseAt
	response := c.response
	requestBody := append(json.RawMessage(nil), c.requestBody...)
	responseBody := append(json.RawMessage(nil), c.responseBody...)
	responseFallback := append([]byte(nil), c.responseFallback...)
	stream := c.stream
	contentTruncated := c.contentTruncated
	c.mu.Unlock()

	if len(responseBody) == 0 && len(responseFallback) > 0 {
		var fallback map[string]any
		if common.Unmarshal(responseFallback, &fallback) == nil {
			response = parseResponse(fallback)
			responseBody = responseFallback
		} else {
			contentTruncated = true
		}
	}
	ttft := int64(0)
	hasTTFT := !firstResponseAt.IsZero()
	if hasTTFT {
		ttft = firstResponseAt.Sub(c.startedAt).Milliseconds()
	}
	requestModel := c.request.Model
	if requestModel == "" {
		requestModel = ctx.GetString("original_model")
	}
	serverAddress, serverPort := genAIServer(ctx)
	return Interaction{
		Timestamp:             endedAt.UTC().Format(time.RFC3339Nano),
		RequestID:             ctx.GetString(common.RequestIdKey),
		OperationName:         "chat",
		Provider:              genAIProvider(common.GetContextKeyInt(ctx, constant.ContextKeyChannelType)),
		RequestModel:          requestModel,
		ResponseModel:         response.Model,
		ConversationID:        firstHeader(ctx, "Thread-Id", "Thread_id", "Session-Id", "Session_id"),
		PreviousResponseID:    c.request.PreviousResponseID,
		ResponseID:            response.ID,
		OutputType:            outputType(c.request.Text.Format.Type),
		RequestServiceTier:    requestServiceTier(c.request.ServiceTier),
		ResponseServiceTier:   response.ServiceTier,
		SystemFingerprint:     response.SystemFingerprint,
		ServerAddress:         serverAddress,
		ServerPort:            serverPort,
		RequestMaxTokens:      c.request.MaxOutputTokens,
		Stream:                stream || c.request.Stream,
		ConversationCompacted: ctx.Request.URL.Path == "/v1/responses/compact",
		StatusCode:            statusCode,
		FinishReasons:         response.FinishReasons,
		ErrorType:             interactionErrorType(ctx, statusCode, response.ErrorType, response.HasError),
		InputTokens:           response.InputTokens,
		OutputTokens:          response.OutputTokens,
		CachedTokens:          response.CachedTokens,
		CacheWriteTokens:      response.CacheWriteTokens,
		ReasoningTokens:       response.ReasoningTokens,
		ReasoningLevel:        c.request.Reasoning.Effort,
		TTFTMs:                ttft,
		HasTTFT:               hasTTFT,
		DurationMs:            endedAt.Sub(c.startedAt).Milliseconds(),
		RequestBody:           requestBody,
		ResponseBody:          responseBody,
		ContentTruncated:      contentTruncated,
	}
}

func parseResponse(response map[string]any) responseMetadata {
	result := responseMetadata{
		ID:                stringValue(response["id"]),
		Model:             stringValue(response["model"]),
		ServiceTier:       stringValue(response["service_tier"]),
		SystemFingerprint: stringValue(response["system_fingerprint"]),
		FinishReasons:     responseFinishReasons(response),
		HasError:          response["error"] != nil,
	}
	if responseError, ok := response["error"].(map[string]any); ok {
		result.ErrorType = firstString(responseError, "type", "code")
	}
	usage, _ := response["usage"].(map[string]any)
	result.InputTokens = intValue(usage["input_tokens"])
	result.OutputTokens = intValue(usage["output_tokens"])
	inputDetails, _ := usage["input_tokens_details"].(map[string]any)
	result.CachedTokens = intValue(inputDetails["cached_tokens"])
	result.CacheWriteTokens = intValue(inputDetails["cache_write_tokens"])
	outputDetails, _ := usage["output_tokens_details"].(map[string]any)
	result.ReasoningTokens = intValue(outputDetails["reasoning_tokens"])
	return result
}

func responseFinishReasons(response map[string]any) []string {
	var reasons []string
	reasons = appendUnique(reasons, stringValue(response["finish_reason"]))
	for _, key := range []string{"choices", "output"} {
		items, _ := response[key].([]any)
		for _, value := range items {
			item, _ := value.(map[string]any)
			reasons = appendUnique(reasons, stringValue(item["finish_reason"]))
		}
	}
	if len(reasons) > 0 || stringValue(response["status"]) != "incomplete" {
		return reasons
	}
	details, _ := response["incomplete_details"].(map[string]any)
	reason := stringValue(details["reason"])
	if reason == "max_output_tokens" {
		reason = "length"
	}
	return appendUnique(reasons, reason)
}

func outputType(format string) string {
	switch format {
	case "json_object", "json_schema":
		return "json"
	case "text":
		return "text"
	default:
		return ""
	}
}

func requestServiceTier(value string) string {
	if value == "auto" {
		return ""
	}
	return value
}

func genAIProvider(channelType int) string {
	switch channelType {
	case constant.ChannelTypeOpenAI, constant.ChannelTypeCodex, constant.ChannelTypeSora:
		return "openai"
	case constant.ChannelTypeAzure:
		return "azure.ai.openai"
	case constant.ChannelTypeAnthropic:
		return "anthropic"
	case constant.ChannelTypeAws:
		return "aws.bedrock"
	case constant.ChannelTypeGemini:
		return "gcp.gemini"
	case constant.ChannelTypeVertexAi:
		return "gcp.vertex_ai"
	case constant.ChannelTypeCohere:
		return "cohere"
	case constant.ChannelTypeDeepSeek:
		return "deepseek"
	case constant.ChannelTypeMistral:
		return "mistral_ai"
	case constant.ChannelTypeMoonshot:
		return "moonshot_ai"
	case constant.ChannelTypePerplexity:
		return "perplexity"
	case constant.ChannelTypeXai:
		return "x_ai"
	default:
		return "_OTHER"
	}
}

func genAIServer(c *gin.Context) (string, int) {
	raw := strings.TrimSpace(common.GetContextKeyString(c, constant.ContextKeyChannelBaseUrl))
	if raw == "" {
		return "", 0
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", 0
	}
	if parsed.Hostname() == "" {
		parsed, err = url.Parse("//" + raw)
		if err != nil {
			return "", 0
		}
	}
	port := 0
	if value := parsed.Port(); value != "" {
		port, _ = strconv.Atoi(value)
	} else if parsed.Scheme == "https" {
		port = 443
	} else if parsed.Scheme == "http" {
		port = 80
	}
	if port == 0 {
		return "", 0
	}
	return parsed.Hostname(), port
}

func interactionErrorType(c *gin.Context, statusCode int, responseType string, hasResponseError bool) string {
	if c != nil && c.Request != nil {
		err := c.Request.Context().Err()
		if errors.Is(err, context.DeadlineExceeded) {
			return "timeout"
		}
		if errors.Is(err, context.Canceled) {
			return "canceled"
		}
	}
	if responseType != "" {
		return responseType
	}
	if statusCode >= 400 {
		return strconv.Itoa(statusCode)
	}
	if hasResponseError {
		return "_OTHER"
	}
	return ""
}

func spanName(interaction Interaction) string {
	if interaction.RequestModel == "" {
		return interaction.OperationName
	}
	return interaction.OperationName + " " + interaction.RequestModel
}

func readRequestBody(c *gin.Context) json.RawMessage {
	storage, err := common.GetBodyStorage(c)
	if err != nil {
		return nil
	}
	body, err := storage.Bytes()
	if err != nil {
		return nil
	}
	return body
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

func appendUnique(values []string, additions ...string) []string {
	for _, addition := range additions {
		if addition == "" {
			continue
		}
		found := false
		for _, value := range values {
			if value == addition {
				found = true
				break
			}
		}
		if !found {
			values = append(values, addition)
		}
	}
	return values
}
