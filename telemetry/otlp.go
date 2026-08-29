package telemetry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
)

type otlpAnyValue struct {
	StringValue string          `json:"stringValue,omitempty"`
	IntValue    string          `json:"intValue,omitempty"`
	BoolValue   *bool           `json:"boolValue,omitempty"`
	ArrayValue  *otlpArrayValue `json:"arrayValue,omitempty"`
}

type otlpArrayValue struct {
	Values []otlpAnyValue `json:"values"`
}

type otlpAttribute struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpLogRecord struct {
	TimeUnixNano         string          `json:"timeUnixNano"`
	ObservedTimeUnixNano string          `json:"observedTimeUnixNano"`
	SeverityNumber       int             `json:"severityNumber"`
	SeverityText         string          `json:"severityText"`
	EventName            string          `json:"eventName,omitempty"`
	Body                 otlpAnyValue    `json:"body"`
	Attributes           []otlpAttribute `json:"attributes"`
}

type interactionExporter struct {
	endpoint     string
	headers      http.Header
	client       *http.Client
	queue        chan Interaction
	batchSize    int
	batchBytes   int
	flushEvery   time.Duration
	done         chan struct{}
	lastErrorLog time.Time
	dropped      atomic.Uint64
}

var (
	exporterMu sync.RWMutex
	exporter   *interactionExporter
)

func InitInteractionExporter() error {
	if common.GetEnvOrDefaultBool("OTEL_SDK_DISABLED", false) || !common.GetEnvOrDefaultBool("LLM_TELEMETRY_ENABLED", false) {
		return nil
	}

	endpoint, err := otlpLogsEndpoint()
	if err != nil {
		return err
	}
	queueSize := positiveEnv("LLM_TELEMETRY_QUEUE_SIZE", 1024)
	batchSize := positiveEnv("LLM_TELEMETRY_BATCH_SIZE", 20)
	batchMegabytes := positiveEnv("LLM_TELEMETRY_BATCH_MB", 16)
	flushMilliseconds := positiveEnv("LLM_TELEMETRY_FLUSH_MS", 1000)
	timeoutSeconds := positiveEnv("LLM_TELEMETRY_EXPORT_TIMEOUT_SECONDS", 15)

	configured := &interactionExporter{
		endpoint:   endpoint,
		headers:    parseOTLPHeaders(os.Getenv("OTEL_EXPORTER_OTLP_HEADERS")),
		client:     &http.Client{Timeout: time.Duration(timeoutSeconds) * time.Second},
		queue:      make(chan Interaction, queueSize),
		batchSize:  batchSize,
		batchBytes: batchMegabytes << 20,
		flushEvery: time.Duration(flushMilliseconds) * time.Millisecond,
		done:       make(chan struct{}),
	}

	exporterMu.Lock()
	if exporter != nil {
		exporterMu.Unlock()
		return nil
	}
	exporter = configured
	exporterMu.Unlock()

	go configured.run()
	common.SysLog("LLM interaction telemetry enabled")
	return nil
}

func Enabled() bool {
	exporterMu.RLock()
	defer exporterMu.RUnlock()
	return exporter != nil
}

func EmitInteraction(interaction Interaction) {
	exporterMu.RLock()
	current := exporter
	if current == nil {
		exporterMu.RUnlock()
		return
	}
	select {
	case current.queue <- interaction:
	default:
		current.dropped.Add(1)
	}
	exporterMu.RUnlock()
}

func ShutdownInteractionExporter(ctx context.Context) error {
	exporterMu.Lock()
	current := exporter
	exporter = nil
	exporterMu.Unlock()
	if current == nil {
		return nil
	}

	close(current.queue)
	select {
	case <-current.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *interactionExporter) run() {
	defer close(e.done)
	ticker := time.NewTicker(e.flushEvery)
	defer ticker.Stop()

	batch := make([]otlpLogRecord, 0, e.batchSize)
	batchBytes := 0
	pendingDrops := uint64(0)
	lastDropLog := time.Time{}
	reportDrops := func(force bool) {
		pendingDrops += e.dropped.Swap(0)
		if pendingDrops == 0 || (!force && !lastDropLog.IsZero() && time.Since(lastDropLog) < 30*time.Second) {
			return
		}
		common.SysError(fmt.Sprintf("dropped %d LLM interaction telemetry events because the queue was full", pendingDrops))
		pendingDrops = 0
		lastDropLog = time.Now()
	}
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := e.export(batch); err != nil && time.Since(e.lastErrorLog) >= 30*time.Second {
			common.SysError("export LLM interactions failed: " + err.Error())
			e.lastErrorLog = time.Now()
		}
		batch = batch[:0]
		batchBytes = 0
	}

	for {
		select {
		case interaction, ok := <-e.queue:
			if !ok {
				flush()
				reportDrops(true)
				return
			}
			body, err := common.Marshal(interaction)
			if err != nil {
				if time.Since(e.lastErrorLog) >= 30*time.Second {
					common.SysError("marshal LLM interaction failed: " + err.Error())
					e.lastErrorLog = time.Now()
				}
				continue
			}
			if len(batch) > 0 && batchBytes+len(body) > e.batchBytes {
				flush()
			}
			batch = append(batch, interactionLogRecord(interaction, string(body)))
			batchBytes += len(body)
			if len(batch) >= e.batchSize || batchBytes >= e.batchBytes {
				flush()
			}
		case <-ticker.C:
			flush()
			reportDrops(false)
		}
	}
}

func (e *interactionExporter) export(records []otlpLogRecord) error {
	payload := map[string]any{
		"resourceLogs": []any{
			map[string]any{
				"resource": map[string]any{
					"attributes": resourceAttributes(),
				},
				"scopeLogs": []any{
					map[string]any{
						"scope":      map[string]any{"name": "github.com/QuantumNous/new-api/telemetry"},
						"logRecords": records,
					},
				},
			},
		},
	}
	body, err := common.Marshal(payload)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for key, values := range e.headers {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("OTLP endpoint returned status %d", resp.StatusCode)
	}
	return nil
}

func resourceAttributes() []otlpAttribute {
	values := map[string]string{
		"service.name":                common.GetEnvOrDefaultString("OTEL_SERVICE_NAME", "new-api"),
		"deployment.environment.name": common.GetEnvOrDefaultString("OTEL_RESOURCE_ENVIRONMENT", "production"),
	}
	if version := strings.TrimSpace(os.Getenv("OTEL_SERVICE_VERSION")); version != "" {
		values["service.version"] = version
	}
	for _, part := range strings.Split(os.Getenv("OTEL_RESOURCE_ATTRIBUTES"), ",") {
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		if decoded, err := url.QueryUnescape(value); err == nil {
			value = decoded
		}
		values[key] = value
	}

	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	attributes := make([]otlpAttribute, 0, len(keys))
	for _, key := range keys {
		attributes = append(attributes, stringAttribute(key, values[key]))
	}
	return attributes
}

func interactionLogRecord(interaction Interaction, body string) otlpLogRecord {
	timestamp, err := time.Parse(time.RFC3339Nano, interaction.Timestamp)
	if err != nil {
		timestamp = time.Now()
	}
	now := time.Now()
	attributes := compactAttributes([]otlpAttribute{
		stringAttribute("request_id", interaction.RequestID),
		stringAttribute("client_request_id", interaction.ClientRequestID),
		stringAttribute("user", interaction.User),
		intAttribute("user_id", interaction.UserID),
		intAttribute("token_id", interaction.TokenID),
		stringAttribute("session_id", interaction.SessionID),
		stringAttribute("thread_id", interaction.ThreadID),
		stringAttribute("parent_thread_id", interaction.ParentThreadID),
		stringAttribute("turn_id", interaction.TurnID),
		stringAttribute("root_turn_id", interaction.RootTurnID),
		stringAttribute("api", interaction.API),
		stringAttribute("protocol", interaction.Protocol),
		stringAttribute("provider", interaction.Provider),
		stringAttribute("model", interaction.Model),
		intAttribute("channel_id", interaction.ChannelID),
		boolAttribute("stream", interaction.Stream),
		intAttribute("status_code", interaction.StatusCode),
		stringAttribute("interaction_status", interaction.InteractionStatus),
		intAttribute("input_tokens", interaction.InputTokens),
		intAttribute("output_tokens", interaction.OutputTokens),
		intAttribute("cached_tokens", interaction.CachedTokens),
		intAttribute("reasoning_tokens", interaction.ReasoningTokens),
		stringAttribute("thinking_level", interaction.ThinkingLevel),
		int64Attribute("ttft_ms", interaction.TTFTMs),
		int64Attribute("duration_ms", interaction.DurationMs),
		stringAttribute("user_turn_source", interaction.UserTurnSource),
		intAttribute("request_tool_count", interaction.RequestToolCount),
		boolAttribute("has_tools", interaction.HasTools),
		intAttribute("tool_call_count", interaction.ToolCallCount),
		boolAttribute("has_tool_calls", interaction.HasToolCalls),
		stringArrayAttribute("request_tool_names", interaction.RequestToolNames),
		stringArrayAttribute("request_tool_types", interaction.RequestToolTypes),
		stringArrayAttribute("called_tool_names", interaction.CalledToolNames),
		stringArrayAttribute("called_tool_types", interaction.CalledToolTypes),
	})
	return otlpLogRecord{
		TimeUnixNano:         strconv.FormatInt(timestamp.UnixNano(), 10),
		ObservedTimeUnixNano: strconv.FormatInt(now.UnixNano(), 10),
		SeverityNumber:       9,
		SeverityText:         "info",
		EventName:            interaction.EventName,
		Body:                 otlpAnyValue{StringValue: body},
		Attributes:           attributes,
	}
}

func stringAttribute(key, value string) otlpAttribute {
	return otlpAttribute{Key: key, Value: otlpAnyValue{StringValue: value}}
}

func intAttribute(key string, value int) otlpAttribute {
	return int64Attribute(key, int64(value))
}

func int64Attribute(key string, value int64) otlpAttribute {
	return otlpAttribute{Key: key, Value: otlpAnyValue{IntValue: strconv.FormatInt(value, 10)}}
}

func boolAttribute(key string, value bool) otlpAttribute {
	return otlpAttribute{Key: key, Value: otlpAnyValue{BoolValue: &value}}
}

func stringArrayAttribute(key string, values []string) otlpAttribute {
	array := &otlpArrayValue{Values: make([]otlpAnyValue, 0, len(values))}
	for _, value := range values {
		if value != "" {
			array.Values = append(array.Values, otlpAnyValue{StringValue: value})
		}
	}
	return otlpAttribute{Key: key, Value: otlpAnyValue{ArrayValue: array}}
}

func compactAttributes(attributes []otlpAttribute) []otlpAttribute {
	result := make([]otlpAttribute, 0, len(attributes))
	for _, attribute := range attributes {
		value := attribute.Value
		if value.StringValue == "" && value.IntValue == "" && value.BoolValue == nil &&
			(value.ArrayValue == nil || len(value.ArrayValue.Values) == 0) {
			continue
		}
		result = append(result, attribute)
	}
	return result
}

func otlpLogsEndpoint() (string, error) {
	endpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"))
	if endpoint == "" {
		endpoint = strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
		if endpoint != "" {
			endpoint = strings.TrimRight(endpoint, "/")
			if !strings.HasSuffix(endpoint, "/v1/logs") {
				endpoint += "/v1/logs"
			}
		}
	}
	if endpoint == "" {
		return "", errors.New("LLM_TELEMETRY_ENABLED requires OTEL_EXPORTER_OTLP_ENDPOINT or OTEL_EXPORTER_OTLP_LOGS_ENDPOINT")
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("invalid OTLP logs endpoint %q", endpoint)
	}
	return endpoint, nil
}

func parseOTLPHeaders(raw string) http.Header {
	headers := make(http.Header)
	for _, part := range strings.Split(raw, ",") {
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		if decoded, err := url.QueryUnescape(value); err == nil {
			value = decoded
		}
		headers.Add(key, value)
	}
	return headers
}

func positiveEnv(name string, fallback int) int {
	value := common.GetEnvOrDefault(name, fallback)
	if value <= 0 {
		return fallback
	}
	return value
}
