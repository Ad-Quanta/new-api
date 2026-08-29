package telemetry

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var traceContextPropagator = propagation.TraceContext{}

type GenAIRequest struct {
	Provider           string
	Model              string
	ServerURL          string
	PreviousResponseID string
	ReasoningLevel     string
	ServiceTier        string
	MaxTokens          *uint
	Temperature        *float64
	TopP               *float64
	Stream             bool
	Compacted          bool
}

type GenAIResponse struct {
	ID    string
	Model string
}

type genAISpan struct {
	span           trace.Span
	startedAt      time.Time
	stream         bool
	firstChunkOnce sync.Once
	endOnce        sync.Once
}

type genAISpanContextKey struct{}

func InjectTraceContext(ctx context.Context, header http.Header) {
	if tracerProvider() == nil || header == nil {
		return
	}
	traceContextPropagator.Inject(ctx, propagation.HeaderCarrier(header))
}

func StartGenAIResponse(ctx context.Context, header http.Header, request GenAIRequest) context.Context {
	configured := tracerProvider()
	if configured == nil {
		return ctx
	}
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = traceContextPropagator.Extract(ctx, propagation.HeaderCarrier(header))
	}

	attributes := []attribute.KeyValue{
		attribute.String("gen_ai.operation.name", "chat"),
		attribute.String("gen_ai.provider.name", request.Provider),
	}
	attributes = appendString(attributes, "gen_ai.request.model", request.Model)
	serverAddress, serverPort := serverEndpoint(request.ServerURL)
	attributes = appendString(attributes, "server.address", serverAddress)
	if serverPort > 0 {
		attributes = append(attributes, attribute.Int("server.port", serverPort))
	}
	attributes = appendString(attributes, "gen_ai.request.previous_response.id", request.PreviousResponseID)
	attributes = appendString(attributes, "gen_ai.request.reasoning.level", request.ReasoningLevel)
	if request.MaxTokens != nil {
		attributes = append(attributes, attribute.Int64("gen_ai.request.max_tokens", int64(*request.MaxTokens)))
	}
	if request.Temperature != nil {
		attributes = append(attributes, attribute.Float64("gen_ai.request.temperature", *request.Temperature))
	}
	if request.TopP != nil {
		attributes = append(attributes, attribute.Float64("gen_ai.request.top_p", *request.TopP))
	}
	if request.Stream {
		attributes = append(attributes, attribute.Bool("gen_ai.request.stream", true))
	}
	if request.Compacted {
		attributes = append(attributes, attribute.Bool("gen_ai.conversation.compacted", true))
	}
	if request.Provider == "openai" {
		attributes = append(attributes, attribute.String("openai.api.type", "responses"))
		if request.ServiceTier != "" && request.ServiceTier != "auto" {
			attributes = append(attributes, attribute.String("openai.request.service_tier", request.ServiceTier))
		}
	}

	spanName := "chat"
	if request.Model != "" {
		spanName += " " + request.Model
	}
	startedAt := time.Now()
	spanCtx, span := configured.Tracer(instrumentationName).Start(
		ctx,
		spanName,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithTimestamp(startedAt),
		trace.WithAttributes(attributes...),
	)
	return context.WithValue(spanCtx, genAISpanContextKey{}, &genAISpan{
		span:      span,
		startedAt: startedAt,
		stream:    request.Stream,
	})
}

func RecordGenAIResponse(ctx context.Context, response GenAIResponse) {
	current := genAIFromContext(ctx)
	if current == nil {
		return
	}
	attributes := make([]attribute.KeyValue, 0, 2)
	attributes = appendString(attributes, "gen_ai.response.id", response.ID)
	attributes = appendString(attributes, "gen_ai.response.model", response.Model)
	current.span.SetAttributes(attributes...)
}

func RecordGenAIFirstChunk(ctx context.Context) {
	current := genAIFromContext(ctx)
	if current == nil || !current.stream {
		return
	}
	current.firstChunkOnce.Do(func() {
		current.span.SetAttributes(attribute.Float64(
			"gen_ai.response.time_to_first_chunk",
			time.Since(current.startedAt).Seconds(),
		))
	})
}

func RecordGenAIUsage(ctx context.Context, usage *dto.Usage) {
	current := genAIFromContext(ctx)
	if current == nil || usage == nil {
		return
	}

	inputTokens := usage.InputTokens
	if inputTokens == 0 {
		inputTokens = usage.PromptTokens
	}
	outputTokens := usage.OutputTokens
	if outputTokens == 0 {
		outputTokens = usage.CompletionTokens
	}
	cachedTokens := usage.PromptTokensDetails.CachedTokens
	cacheWriteTokens := usage.PromptTokensDetails.CacheCreationTokensTotal()
	if usage.InputTokensDetails != nil {
		if usage.InputTokensDetails.CachedTokens > 0 {
			cachedTokens = usage.InputTokensDetails.CachedTokens
		}
		if value := usage.InputTokensDetails.CacheCreationTokensTotal(); value > 0 {
			cacheWriteTokens = value
		}
	}

	attributes := make([]attribute.KeyValue, 0, 5)
	attributes = appendPositiveInt(attributes, "gen_ai.usage.input_tokens", inputTokens)
	attributes = appendPositiveInt(attributes, "gen_ai.usage.output_tokens", outputTokens)
	attributes = appendPositiveInt(attributes, "gen_ai.usage.cache_read.input_tokens", cachedTokens)
	attributes = appendPositiveInt(attributes, "gen_ai.usage.cache_write.input_tokens", cacheWriteTokens)
	attributes = appendPositiveInt(
		attributes,
		"gen_ai.usage.reasoning.output_tokens",
		usage.CompletionTokenDetails.ReasoningTokens,
	)
	current.span.SetAttributes(attributes...)
}

func EndGenAIResponse(ctx context.Context, errorType string) {
	current := genAIFromContext(ctx)
	if current == nil {
		return
	}
	current.endOnce.Do(func() {
		if errorType != "" {
			current.span.SetAttributes(attribute.String("error.type", errorType))
			current.span.SetStatus(codes.Error, "")
		}
		current.span.End()
	})
}

func GenAIProvider(channelType int) string {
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

func genAIFromContext(ctx context.Context) *genAISpan {
	if ctx == nil {
		return nil
	}
	current, _ := ctx.Value(genAISpanContextKey{}).(*genAISpan)
	return current
}

func serverEndpoint(raw string) (string, int) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", 0
	}
	if parsed.Hostname() == "" {
		parsed, err = url.Parse("//" + strings.TrimSpace(raw))
		if err != nil {
			return "", 0
		}
	}
	address := parsed.Hostname()
	if address == "" {
		return "", 0
	}
	if value := parsed.Port(); value != "" {
		port, err := strconv.Atoi(value)
		if err != nil || port < 1 || port > 65535 {
			return "", 0
		}
		return address, port
	}
	switch parsed.Scheme {
	case "https":
		return address, 443
	case "http":
		return address, 80
	default:
		return "", 0
	}
}

func appendString(values []attribute.KeyValue, key, value string) []attribute.KeyValue {
	if value == "" {
		return values
	}
	return append(values, attribute.String(key, value))
}

func appendPositiveInt(values []attribute.KeyValue, key string, value int) []attribute.KeyValue {
	if value <= 0 {
		return values
	}
	return append(values, attribute.Int(key, value))
}
