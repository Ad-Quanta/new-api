package telemetry

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
)

func TestOTLPLogsEndpoint(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318")
	endpoint, err := otlpLogsEndpoint()
	if err != nil || endpoint != "http://collector:4318/v1/logs" {
		t.Fatalf("unexpected endpoint %q: %v", endpoint, err)
	}

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318/v1/logs/")
	endpoint, err = otlpLogsEndpoint()
	if err != nil || endpoint != "http://collector:4318/v1/logs" {
		t.Fatalf("unexpected explicit logs endpoint %q: %v", endpoint, err)
	}
}

func TestParseOTLPHeaders(t *testing.T) {
	headers := parseOTLPHeaders("authorization=Bearer%20secret,x-tenant=codex")
	if headers.Get("Authorization") != "Bearer secret" || headers.Get("X-Tenant") != "codex" {
		t.Fatalf("unexpected headers: %#v", headers)
	}
}

func TestResourceAttributesUseStandardEnvironment(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "new-api")
	t.Setenv("OTEL_SERVICE_VERSION", "v1.0.0-rc.24-codex-telemetry")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment.name=production,node.type=master")

	attributes := resourceAttributes()
	values := make(map[string]string, len(attributes))
	for _, attribute := range attributes {
		values[attribute.Key] = attribute.Value.StringValue
	}
	if values["service.name"] != "new-api" || values["service.version"] != "v1.0.0-rc.24-codex-telemetry" {
		t.Fatalf("unexpected service attributes: %#v", values)
	}
	if values["deployment.environment.name"] != "production" || values["node.type"] != "master" {
		t.Fatalf("unexpected resource attributes: %#v", values)
	}
}

func TestExportSendsOneStructuredLogRecord(t *testing.T) {
	transport := &recordingRoundTripper{}
	exporter := &interactionExporter{
		endpoint: "http://collector:4318/v1/logs",
		headers:  http.Header{"Authorization": []string{"Bearer secret"}},
		client:   &http.Client{Transport: transport},
	}
	interaction := Interaction{
		Timestamp:         "2026-08-24T00:00:00Z",
		EventName:         "llm.interaction",
		RequestID:         "req-1",
		UserID:            42,
		SessionID:         "session-1",
		Model:             "gpt-5.6-codex",
		ThinkingLevel:     "high",
		ToolCallCount:     1,
		HasToolCalls:      true,
		UserTurnText:      "hello",
		UserTurnSource:    "user_message",
		RequestToolNames:  []string{"exec", "wait"},
		RequestToolTypes:  []string{"custom"},
		CalledToolNames:   []string{"exec"},
		CalledToolTypes:   []string{"custom_tool_call"},
		ResponseText:      "world",
		RawRequest:        []byte(`{"input":"hello"}`),
		RawResponse:       []byte(`{"output":"world"}`),
		InteractionStatus: "completed",
	}
	body, err := common.Marshal(interaction)
	if err != nil {
		t.Fatal(err)
	}
	if err := exporter.export([]otlpLogRecord{interactionLogRecord(interaction, string(body))}); err != nil {
		t.Fatal(err)
	}
	if transport.request == nil || transport.request.URL.String() != exporter.endpoint {
		t.Fatalf("unexpected request: %#v", transport.request)
	}
	if transport.request.Header.Get("Authorization") != "Bearer secret" {
		t.Fatalf("missing authorization header: %#v", transport.request.Header)
	}
	var envelope map[string]any
	if err := common.Unmarshal(transport.body, &envelope); err != nil {
		t.Fatal(err)
	}
	resourceLogs := envelope["resourceLogs"].([]any)
	resource := resourceLogs[0].(map[string]any)
	scopeLogs := resource["scopeLogs"].([]any)
	scope := scopeLogs[0].(map[string]any)
	logRecords := scope["logRecords"].([]any)
	record := logRecords[0].(map[string]any)
	if record["eventName"] != "llm.interaction" {
		t.Fatalf("unexpected OTLP event name: %#v", record["eventName"])
	}
	payload := record["body"].(map[string]any)["stringValue"].(string)
	for _, expected := range []string{`"thinking_level"`, `"high"`, `"tool_call_count"`, `"user_turn_text"`, `"user_turn_source"`, `"request_tool_names"`, `"called_tool_names"`, `"raw_request"`, `"raw_response"`} {
		if !strings.Contains(payload, expected) {
			t.Fatalf("payload does not contain %s: %s", expected, payload)
		}
	}
	var bodyFields map[string]any
	if err := common.Unmarshal([]byte(payload), &bodyFields); err != nil {
		t.Fatal(err)
	}
	for _, duplicate := range []string{"event_name", "uid", "reasoning_effort", "request_text", "request_tools", "tool_outputs", "tool_names", "tool_types"} {
		if _, ok := bodyFields[duplicate]; ok {
			t.Fatalf("payload contains duplicate field %q: %s", duplicate, payload)
		}
	}
	attributes := record["attributes"].([]any)
	attributeKeys := make(map[string]bool, len(attributes))
	for _, value := range attributes {
		attribute := value.(map[string]any)
		key, _ := attribute["key"].(string)
		attributeKeys[key] = true
		if attribute["key"] == "event.name" {
			t.Fatal("event.name must not be duplicated as an attribute")
		}
	}
	for _, expected := range []string{"user_turn_source", "request_tool_names", "request_tool_types", "called_tool_names", "called_tool_types"} {
		if !attributeKeys[expected] {
			t.Fatalf("missing attribute %q: %#v", expected, attributes)
		}
	}
	for _, removed := range []string{"tool_names", "tool_types"} {
		if attributeKeys[removed] {
			t.Fatalf("ambiguous attribute %q must not be emitted", removed)
		}
	}
}

type recordingRoundTripper struct {
	request *http.Request
	body    []byte
}

func (r *recordingRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	r.request = request.Clone(request.Context())
	r.body, _ = io.ReadAll(request.Body)
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("{}")),
		Header:     make(http.Header),
	}, nil
}
