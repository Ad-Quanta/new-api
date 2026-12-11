package helper

import (
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// TraceInput retains recent messages, previewing an oversized last message.
// It never stores a byte slice that masquerades as valid JSON.
func TraceInput(body []byte, limit int) (string, bool) {
	if limit <= 0 {
		return "", false
	}
	if len(body) > TraceProcessingLimit(limit) {
		if retained := retainUserMessages(body, limit); retained != "" {
			return retained, true
		}
		return TraceJSONPreview([]byte(`{"_trace_omitted":"capture_budget","truncated":true}`), limit), true
	}
	body, filtered := cleanTraceJSON(body)
	if len(body) <= limit {
		return string(body), false
	}
	if selected := selectTraceMessages(body, limit, false, filtered); selected != "" {
		return selected, true
	}
	return TraceJSONPreview(body, limit), true
}

// retainUserMessages keeps the most recent user messages available in an
// oversized request so turn reconstruction still sees the user's input.
func retainUserMessages(body []byte, limit int) string {
	return selectTraceMessages(body, limit, true, false)
}

func selectTraceMessages(body []byte, limit int, userOnly, filtered bool) string {
	for _, field := range []string{"input", "messages", "contents"} {
		values := gjson.GetBytes(body, field)
		if !values.IsArray() {
			continue
		}
		items := values.Array()
		selected := make([]json.RawMessage, 0)
		used := len(field) + 32
		for i := len(items) - 1; i >= 0; i-- {
			item := items[i]
			raw := item.Raw
			if userOnly && item.Get("role").String() != "user" {
				continue
			}
			if !gjson.Valid(raw) {
				continue
			}
			available := limit - used - 1
			if available <= 0 {
				break
			}
			preview, itemFiltered := raw, false
			if userOnly || len(raw) > available {
				preview, itemFiltered = boundedTraceItem([]byte(raw), available)
				filtered = filtered || itemFiltered
			}
			if preview == "" || used+len(preview)+1 > limit {
				continue
			}
			selected = append(selected, json.RawMessage(preview))
			used += len(preview) + 1
		}
		if len(selected) == 0 {
			continue
		}
		slices.Reverse(selected)
		result := map[string]any{field: selected, "truncated": true}
		if filtered {
			result["_trace_filtered"] = true
		}
		encoded, err := common.Marshal(result)
		if err == nil && len(encoded) <= limit {
			return string(encoded)
		}
	}
	return ""
}

func boundedTraceItem(raw []byte, limit int) (string, bool) {
	if limit <= 0 {
		return "", false
	}
	clean, filtered := cleanTraceJSON(raw)
	if len(clean) > limit {
		clean = []byte(TraceJSONPreview(raw, limit))
	}
	if len(clean) == 0 {
		return "", filtered
	}
	if !gjson.GetBytes(clean, "_trace_filtered").Bool() {
		return string(clean), filtered
	}
	withoutMarker, err := sjson.DeleteBytes(clean, "_trace_filtered")
	if err != nil {
		return string(clean), filtered
	}
	return string(withoutMarker), true
}

// TraceJSONPreview keeps a bounded, explicitly incomplete payload valid JSON.
func TraceJSONPreview(body []byte, limit int) string {
	if limit <= 0 || len(body) == 0 {
		return ""
	}
	if len(body) > TraceProcessingLimit(limit) {
		body = []byte(`{"_trace_omitted":"capture_budget","truncated":true}`)
	}
	body, _ = cleanTraceJSON(body)
	if len(body) <= limit {
		return string(body)
	}
	value := compactTraceTools(traceJSONValue(gjson.ParseBytes(body)))
	if object, ok := value.(map[string]any); ok {
		object["truncated"] = true
	}
	if compact, err := common.Marshal(value); err == nil {
		body = compact
		if len(body) <= limit {
			return string(body)
		}
	}
	low, high := 0, min(len(body), limit)
	result := ""
	for low <= high {
		mid := low + (high-low)/2
		end := mid
		for end > 0 && end < len(body) && !utf8.RuneStart(body[end]) {
			end--
		}
		encoded, _ := common.Marshal(map[string]any{"preview": string(body[:end]), "truncated": true})
		if len(encoded) <= limit {
			result = string(encoded)
			low = mid + 1
		} else {
			high = mid - 1
		}
	}
	if result == "" && limit >= len(`{"truncated":true}`) {
		return `{"truncated":true}`
	}
	return result
}

// TraceIdentity reads explicit conversation and turn identifiers before payload truncation.
// Cache keys, request IDs and response IDs are not conversation or turn IDs.
func TraceIdentity(header http.Header, body []byte) (string, string) {
	read := func(paths ...string) string {
		for _, path := range paths {
			if value := gjson.GetBytes(body, path); value.Type == gjson.String && value.Str != "" {
				return value.Str
			}
		}
		return ""
	}
	session := read("session_id", "sessionId", "conversation_id", "conversationId", "conversation.id", "conversation", "metadata.session_id", "metadata.conversation_id", "client_metadata.session_id")
	if session == "" {
		// Some clients encode explicit session metadata in the user_id JSON string.
		value := gjson.GetBytes(body, "metadata.user_id")
		if value.Type == gjson.String {
			id := gjson.Get(value.Str, "session_id")
			if id.Type == gjson.String {
				session = id.Str
			}
		}
	}
	if session == "" {
		for _, name := range []string{"Session-Id", "Session_Id", "Thread-Id", "X-Session-Id"} {
			if session = header.Get(name); session != "" {
				break
			}
		}
	}
	turn := read("turn_id", "turnId", "metadata.turn_id", "client_metadata.turn_id")
	if turn == "" {
		turn = gjson.Get(header.Get("X-Codex-Turn-Metadata"), "turn_id").String()
	}
	if turn == "" {
		for _, name := range []string{"X-Turn-Id", "Turn-Id", "Turn_Id"} {
			if turn = header.Get(name); turn != "" {
				break
			}
		}
	}
	return session, turn
}

// TraceCapture consumes complete SSE frames or WebSocket messages, keeping only
// semantic output. Transport frames and accumulated output are independently bounded.
type TraceCapture struct {
	mu            sync.Mutex
	limit         int
	line          []byte
	lineNonEmpty  bool
	data          []byte
	discard       bool
	blocks        map[string]map[string]any
	order         []string
	used          int
	auxUsed       int
	filtered      bool
	truncated     bool
	complete      bool
	failed        bool
	stopped       map[string]bool
	argumentBytes map[string]int
}

const MaxTraceEventBytes = 16 << 20

// TraceProcessingLimit bounds raw capture work independently of upstream buffers.
func TraceProcessingLimit(limit int) int {
	return max(64<<10, min(limit, MaxTraceEventBytes/4)*4)
}

func NewTraceCapture(limit int) *TraceCapture {
	return &TraceCapture{limit: limit, blocks: make(map[string]map[string]any), stopped: make(map[string]bool), argumentBytes: make(map[string]int)}
}

func (c *TraceCapture) Write(data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	processingLimit := TraceProcessingLimit(c.limit)
	for _, b := range data {
		if b != '\n' {
			if b != '\r' {
				c.lineNonEmpty = true
			}
			if len(c.line) < processingLimit && !c.discard {
				c.line = append(c.line, b)
			} else {
				c.discard = true
				c.truncated = true
			}
			continue
		}
		line := strings.TrimSuffix(string(c.line), "\r")
		c.line = c.line[:0]
		blank := !c.lineNonEmpty
		c.lineNonEmpty = false
		if blank {
			if !c.discard && len(c.data) > 0 {
				c.observe(c.data)
			}
			c.data = c.data[:0]
			c.discard = false
		} else if strings.HasPrefix(line, "data:") && !c.discard {
			value := strings.TrimPrefix(line[5:], " ")
			if len(c.data)+len(value)+1 > processingLimit {
				c.discard = true
				c.truncated = true
			} else {
				if len(c.data) > 0 {
					c.data = append(c.data, '\n')
				}
				c.data = append(c.data, value...)
			}
		}
	}
}

func (c *TraceCapture) Observe(data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.observe(data)
}

func (c *TraceCapture) put(key, field string, value any, appendText bool) {
	if c.limit <= 0 {
		return
	}
	block := c.blocks[key]
	if block == nil {
		overhead := len(key) + 64
		auxiliary := traceAuxiliary(field, value, nil)
		if c.used+overhead > c.limit || auxiliary && c.auxUsed+overhead > c.limit/2 {
			c.truncated = true
			return
		}
		block = map[string]any{"index": key}
		c.blocks[key] = block
		c.order = append(c.order, key)
		c.used += overhead
		if auxiliary {
			c.auxUsed += overhead
		}
	}
	if appendText && c.stopped[key+"/"+field] {
		return
	}
	if text, isString := value.(string); field == "signature" && isString {
		count := len(text)
		if previous, ok := block[field].(map[string]any); ok {
			if n, ok := previous["bytes"].(int); ok {
				count += n
			}
		}
		value, appendText, c.filtered = map[string]any{"_trace_omitted": "opaque", "bytes": count}, false, true
	}
	if field == "arguments" {
		if block["type"] == "tool_use" {
			field = "input"
		}
		if text, ok := value.(string); ok {
			count := len(text)
			if appendText {
				count += c.argumentBytes[key]
				c.argumentBytes[key] = count
			}
			value = map[string]any{"_trace_omitted": "tool_payload", "bytes": count}
		}
		appendText, c.filtered = false, true
	}
	if field == "error" {
		if marker, ok := value.(map[string]any); ok && marker["_trace_omitted"] != nil {
			c.filtered = true
		}
	}
	if !appendText {
		wrapper := map[string]any{"type": block["type"], field: value}
		_, filtered := cleanTraceContent(wrapper, field == "arguments" || field == "input", false)
		value = wrapper[field]
		c.filtered = c.filtered || filtered
	}
	encoded, err := common.Marshal(value)
	if err != nil {
		return
	}
	baseCost := len(field)
	if previous, exists := block[field]; exists {
		if appendText {
			baseCost = -2
		} else {
			old, _ := common.Marshal(previous)
			baseCost = -len(old)
		}
	}
	cost := len(encoded) + baseCost
	auxiliary := traceAuxiliary(field, value, block)
	if auxiliary && !appendText && (c.used+cost > c.limit || c.auxUsed+cost > c.limit/2) {
		value = traceToolSummary(value)
		encoded, _ = common.Marshal(value)
		cost = len(encoded) + baseCost
		c.filtered = true
	}
	if c.used+cost > c.limit || auxiliary && c.auxUsed+cost > c.limit/2 {
		c.truncated = true
		if appendText {
			c.stopped[key+"/"+field] = true
		}
		return
	}
	if appendText {
		previous, _ := block[field].(string)
		text, _ := value.(string)
		block[field] = previous + text
	} else {
		block[field] = value
	}
	c.used += cost
	if auxiliary {
		c.auxUsed += cost
	}
}

// replaceItem prefers a completed Responses item over its earlier deltas.
// If it cannot fit, retain the bounded partial output instead.
func (c *TraceCapture) replaceItem(index string, item gjson.Result) {
	next := NewTraceCapture(c.limit)
	for _, key := range c.order {
		if key == index || strings.HasPrefix(key, index+":") {
			continue
		}
		for field, value := range c.blocks[key] {
			if field != "index" {
				next.put(key, field, value, false)
			}
		}
	}
	next.put(index, "item", traceJSONValue(item), false)
	if next.truncated {
		c.truncated = true
		return
	}
	// Preserve the protocol's item ordering even when items finish out of order.
	order := make([]string, 0, len(next.order))
	inserted := false
	for _, key := range c.order {
		if key == index || strings.HasPrefix(key, index+":") {
			if !inserted {
				order = append(order, index)
				inserted = true
			}
		} else {
			order = append(order, key)
		}
	}
	if !inserted {
		order = append(order, index)
	}
	c.blocks, c.order, c.used = next.blocks, order, next.used
	c.auxUsed, c.filtered = next.auxUsed, c.filtered || next.filtered
}

func (c *TraceCapture) observe(data []byte) {
	if len(data) > TraceProcessingLimit(c.limit) {
		c.truncated = true
		return
	}
	if string(data) == "[DONE]" {
		c.complete = !c.failed
		return
	}
	if !gjson.ValidBytes(data) {
		c.truncated = true
		return
	}
	r := gjson.ParseBytes(data)
	typ := r.Get("type").String()
	if typ == "" && r.Get("error").Exists() && r.Get("error").Type != gjson.Null {
		c.failed, c.complete = true, false
		c.put("error", "error", traceErrorSummary(traceJSONValue(r.Get("error"))), false)
		return
	}
	index := r.Get("output_index").String()
	switch typ {
	case "response.created", "response.in_progress", "ping":
		return
	case "response.output_item.added", "response.output_item.done":
		item := r.Get("item")
		if typ == "response.output_item.done" {
			c.replaceItem(index, item)
			return
		}
		for _, field := range []string{"type", "id", "call_id", "name"} {
			if v := item.Get(field); v.Exists() {
				c.put(index, field, traceJSONValue(v), false)
			}
		}
	case "response.output_text.delta", "response.refusal.delta", "response.reasoning_summary_text.delta":
		field := "text"
		if typ == "response.refusal.delta" {
			field = "refusal"
		}
		if typ == "response.reasoning_summary_text.delta" {
			field = "reasoning"
		}
		c.put(index+":"+r.Get("content_index").String()+":"+r.Get("summary_index").String(), field, r.Get("delta").String(), true)
	case "response.function_call_arguments.delta":
		c.put(index, "arguments", r.Get("delta").String(), true)
	case "response.completed", "response.done", "response.incomplete", "response.failed", "response.cancelled", "response.canceled":
		c.complete = typ == "response.completed" || typ == "response.done"
		c.failed = !c.complete
		// Terminal output is authoritative and avoids retaining both deltas and snapshots.
		if output := r.Get("response.output"); output.IsArray() {
			final := NewTraceCapture(c.limit)
			for i, item := range output.Array() {
				final.put(strconv.Itoa(i), "item", traceJSONValue(item), false)
			}
			if !final.truncated || len(c.blocks) == 0 {
				c.blocks, c.order, c.used = final.blocks, final.order, final.used
				c.auxUsed, c.filtered = final.auxUsed, final.filtered
			}
			c.truncated = c.truncated || final.truncated
		}
		c.put("response", "status", r.Get("response.status").String(), false)
		if v := r.Get("response.id"); v.Exists() {
			c.put("response", "id", traceJSONValue(v), false)
		}
		if v := r.Get("response.error"); v.Exists() {
			c.put("response", "error", traceErrorSummary(traceJSONValue(v)), false)
		}
	case "content_block_start":
		key := r.Get("index").String()
		r.Get("content_block").ForEach(func(k, v gjson.Result) bool { c.put(key, k.String(), traceJSONValue(v), false); return true })
	case "content_block_delta":
		key := r.Get("index").String()
		for _, field := range []string{"text", "thinking", "signature", "partial_json"} {
			if v := r.Get("delta." + field); v.Exists() {
				name := field
				if field == "partial_json" {
					name = "arguments"
				}
				c.put(key, name, v.String(), true)
			}
		}
	case "content_block_stop":
		return
	case "message_stop":
		c.complete = !c.failed
	case "message_delta":
		if v := r.Get("delta.stop_reason"); v.Exists() {
			c.put("message", "stop_reason", traceJSONValue(v), false)
		}
	case "error":
		c.failed = true
		c.complete = false
		c.put("error", "error", traceErrorSummary(traceJSONValue(r)), false)
	default:
		if feedback := r.Get("promptFeedback"); feedback.Exists() {
			c.put("response", "prompt_feedback", traceJSONValue(feedback), false)
		}
		for _, choice := range r.Get("choices").Array() {
			key := choice.Get("index").String()
			for _, field := range []string{"content", "reasoning_content", "refusal"} {
				if v := choice.Get("delta." + field); v.Type == gjson.String {
					c.put(key, field, v.String(), true)
				}
			}
			if v := choice.Get("text"); v.Type == gjson.String {
				c.put(key, "text", v.String(), true)
			}
			for _, tool := range choice.Get("delta.tool_calls").Array() {
				toolKey := key + ":tool:" + tool.Get("index").String()
				for _, field := range []string{"id", "type"} {
					if v := tool.Get(field); v.Exists() {
						c.put(toolKey, field, traceJSONValue(v), false)
					}
				}
				for _, field := range []string{"name", "arguments"} {
					if v := tool.Get("function." + field); v.Exists() {
						c.put(toolKey, field, v.String(), true)
					}
				}
			}
			for _, field := range []string{"name", "arguments"} {
				if v := choice.Get("delta.function_call." + field); v.Type == gjson.String {
					c.put(key+":function", field, v.Str, true)
				}
			}
			if v := choice.Get("finish_reason"); v.Type == gjson.String {
				c.put(key, "finish_reason", v.Str, false)
			}
		}
		for _, candidate := range r.Get("candidates").Array() {
			key := candidate.Get("index").String()
			for _, part := range candidate.Get("content.parts").Array() {
				if text := part.Get("text"); text.Exists() {
					field := "text"
					if part.Get("thought").Bool() {
						field = "thinking"
					}
					c.put(key, field, text.String(), true)
				} else {
					c.put(key+":part:"+strconv.Itoa(len(c.order)), "part", traceJSONValue(part), false)
				}
			}
			if v := candidate.Get("finishReason"); v.Exists() {
				c.put(key, "finish_reason", traceJSONValue(v), false)
				c.complete = true
			}
		}
	}
}

func (c *TraceCapture) Output() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.limit <= 0 {
		return ""
	}
	blocks := make([]map[string]any, 0, len(c.order))
	truncated := c.truncated || len(c.line) > 0 || len(c.data) > 0
	omitted := c.filtered
	for _, key := range c.order {
		// Clean a copy so reading a partial observation cannot change accumulation.
		encoded, _ := common.Marshal(c.blocks[key])
		block := traceJSONValue(gjson.ParseBytes(encoded)).(map[string]any)
		_, filtered := cleanTraceContent(block, false, false)
		omitted = omitted || filtered
		blocks = append(blocks, block)
	}
	for {
		result := map[string]any{"blocks": blocks, "complete": c.complete, "truncated": truncated}
		if omitted {
			result["omitted"] = true
		}
		encoded, _ := common.Marshal(result)
		if len(encoded) <= c.limit {
			return string(encoded)
		}
		if len(blocks) == 0 {
			return TraceJSONPreview(nil, c.limit)
		}
		// Filtering can enlarge tiny values into markers. Drop auxiliary blocks first.
		drop := len(blocks) - 1
		for i, block := range blocks {
			answer := false
			for field, value := range block {
				if !traceAuxiliary(field, value, block) {
					answer = true
					break
				}
			}
			if !answer {
				drop = i
				break
			}
		}
		blocks = append(blocks[:drop], blocks[drop+1:]...)
		truncated = true
	}
}
