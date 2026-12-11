package helper

import (
	"encoding/json"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/tidwall/gjson"
)

// traceJSONValue preserves integer precision in observation copies.
func traceJSONValue(v gjson.Result) any {
	if v.Type == gjson.Number {
		return json.Number(v.Raw)
	}
	if v.IsArray() {
		items := make([]any, 0)
		v.ForEach(func(_, item gjson.Result) bool {
			items = append(items, traceJSONValue(item))
			return true
		})
		return items
	}
	if v.IsObject() {
		object := make(map[string]any)
		v.ForEach(func(key, item gjson.Result) bool {
			object[key.String()] = traceJSONValue(item)
			return true
		})
		return object
	}
	return v.Value()
}

// cleanTraceContent works on an observation copy, never on the forwarded request.
// literal distinguishes application metadata from provider protocol fields.
func cleanTraceContent(value any, tool, literal bool) (any, bool) {
	switch v := value.(type) {
	case string:
		if strings.HasPrefix(v, "data:") && strings.Contains(v[:min(len(v), 256)], ";base64,") {
			return map[string]any{"_trace_omitted": "binary", "bytes": len(v)}, true
		}
	case []any:
		changed := false
		for i, item := range v {
			cleaned, omitted := cleanTraceContent(item, tool, literal)
			v[i], changed = cleaned, changed || omitted
		}
		return v, changed
	case map[string]any:
		typ, _ := v["type"].(string)
		role, _ := v["role"].(string)
		isTool := tool || !literal && (typ == "function_call" || typ == "function_call_output" || typ == "custom_tool_call" || typ == "custom_tool_call_output" || typ == "tool_use" || typ == "tool_result" || role == "tool" || role == "function")
		changed := false
		for field, item := range v {
			if !literal && (field == "arguments" || isTool && (field == "args" || field == "input" || field == "output" || field == "content" || field == "response")) {
				if marker, ok := item.(map[string]any); ok && len(marker) == 2 && marker["_trace_omitted"] == "tool_payload" {
					switch marker["bytes"].(type) {
					case int, json.Number:
						changed = true
						continue
					}
				}
				var size int
				if text, ok := item.(string); ok {
					size = len(text)
				} else {
					encoded, _ := common.Marshal(item)
					size = len(encoded)
				}
				v[field] = map[string]any{"_trace_omitted": "tool_payload", "bytes": size}
				changed = true
				continue
			}
			text, isString := item.(string)
			opaque := !literal && (field == "thoughtSignature" || field == "thought_signature" || field == "encrypted_content" || field == "signature" && (typ == "thinking" || typ == "redacted_thinking") || field == "data" && typ == "redacted_thinking")
			binary := !literal && (field == "data" && (typ == "base64" || v["mimeType"] != nil || v["mime_type"] != nil || v["format"] != nil) || field == "file_data" || field == "b64_json")
			if isString && (opaque || binary) {
				reason := "opaque"
				if binary {
					reason = "binary"
				}
				v[field] = map[string]any{"_trace_omitted": reason, "bytes": len(text)}
				changed = true
				continue
			}
			childTool := isTool || !literal && (field == "functionCall" || field == "functionResponse" || field == "tool_calls" || field == "function_call")
			childLiteral := literal || field == "metadata"
			if !literal && (field == "id" || field == "call_id" || field == "tool_call_id" || field == "tool_use_id" || field == "name" || field == "type" || field == "status") {
				continue
			}
			cleaned, omitted := cleanTraceContent(item, childTool, childLiteral)
			v[field], changed = cleaned, changed || omitted
		}
		return v, changed
	}
	return value, false
}

func traceErrorSummary(value any) any {
	object, ok := value.(map[string]any)
	if !ok {
		return map[string]any{"_trace_omitted": "error_detail"}
	}
	if nested, exists := object["error"]; exists {
		return traceErrorSummary(nested)
	}
	summary := make(map[string]any)
	for _, field := range []string{"id", "type", "code", "param", "status", "status_code"} {
		item, exists := object[field]
		if !exists {
			continue
		}
		switch item.(type) {
		case string, json.Number, bool, nil:
			summary[field] = item
		}
	}
	if len(summary) == 0 {
		return map[string]any{"_trace_omitted": "error_detail"}
	}
	summary["_trace_omitted"] = "error_detail"
	return summary
}

func cleanTraceJSON(body []byte) ([]byte, bool) {
	if !gjson.ValidBytes(body) {
		// An incomplete body may end inside binary data. Never save a raw preview.
		return []byte(`{"_trace_omitted":"invalid_or_incomplete_json"}`), true
	}
	value := traceJSONValue(gjson.ParseBytes(body))
	cleaned, changed := cleanTraceContent(value, false, false)
	if !changed {
		return body, false
	}
	if object, ok := cleaned.(map[string]any); ok {
		object["_trace_filtered"] = true
	}
	encoded, err := common.Marshal(cleaned)
	if err != nil {
		return []byte(`{"_trace_omitted":"invalid_json"}`), true
	}
	return encoded, true
}

// compactTraceTools sacrifices auxiliary payloads before the final answer.
func compactTraceTools(value any) any {
	switch v := value.(type) {
	case []any:
		for i, item := range v {
			v[i] = compactTraceTools(item)
		}
	case map[string]any:
		switch v["type"] {
		case "function_call", "function_call_output", "tool_use", "tool_result", "thinking", "reasoning":
			return traceToolSummary(v)
		}
		for key, item := range v {
			switch key {
			case "functionCall", "functionResponse", "function_call", "tool_calls", "reasoning_content":
				if items, ok := item.([]any); ok {
					for i := range items {
						items[i] = traceToolSummary(items[i])
					}
				} else {
					v[key] = traceToolSummary(item)
				}
			case "metadata", "arguments", "args", "input":
				continue
			default:
				v[key] = compactTraceTools(item)
			}
		}
	}
	return value
}

func traceAuxiliary(field string, value any, block map[string]any) bool {
	if field == "arguments" || field == "input" || field == "part" || field == "thinking" || field == "reasoning" || field == "reasoning_content" || field == "signature" {
		return true
	}
	if field == "item" {
		if item, ok := value.(map[string]any); ok {
			return item["type"] != "message"
		}
	}
	if block["type"] == "tool_use" || block["type"] == "function_call" || block["type"] == "thinking" {
		return true
	}
	return field != "text" && field != "content" && field != "refusal"
}

// traceToolSummary keeps correlation fields even when the tool payload budget is exhausted.
func traceToolSummary(value any) any {
	encoded, _ := common.Marshal(value)
	summary := map[string]any{"_trace_omitted": "tool_budget", "bytes": len(encoded)}
	if object, ok := value.(map[string]any); ok {
		for _, field := range []string{"id", "call_id", "tool_call_id", "tool_use_id", "type", "name", "status", "is_error"} {
			if item, exists := object[field]; exists {
				summary[field] = item
			}
		}
		for _, field := range []string{"functionCall", "functionResponse", "function"} {
			if item, exists := object[field]; exists {
				summary[field] = traceToolSummary(item)
			}
		}
	}
	return summary
}
