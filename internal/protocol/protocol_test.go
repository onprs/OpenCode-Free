package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestSessionIDGenerationAndValidation(t *testing.T) {
	const ts = int64(1_700_000_000_000)
	sid := GenerateSessionID("conv", ts)
	if !strings.HasPrefix(sid, "ses_") || len(sid) != 30 {
		t.Fatalf("unexpected session id format: %q", sid)
	}
	if !IsValidSessionID(sid) {
		t.Fatalf("generated session id failed validation: %q", sid)
	}

	encoded, err := strconv.ParseUint(sid[4:16], 16, 64)
	if err != nil {
		t.Fatalf("parse hex timestamp: %v", err)
	}
	expected := (^(uint64(ts)*0x1000 + 1)) & 0xFFFFFFFFFFFF
	if encoded != expected {
		t.Fatalf("timestamp hex mismatch: got %x want %x", encoded, expected)
	}

	same := GenerateSessionID("conv", ts)
	other := GenerateSessionID("other", ts)
	if sid != same {
		t.Fatalf("expected deterministic session id for same seed")
	}
	if sid == other {
		t.Fatalf("expected distinct session id for different seed")
	}

	for _, bad := range []string{"", "ses_short", "abc", "ses_" + strings.Repeat("z", 26)} {
		if IsValidSessionID(bad) {
			t.Fatalf("invalid session id %q should be rejected", bad)
		}
	}
}

func TestHeadersMatchUpstreamV2(t *testing.T) {
	own := GenerateSessionID("own", 1_700_000_000_000)
	root := GenerateSessionID("root", 1_700_000_000_000)
	parent := GenerateSessionID("parent", 1_700_000_000_000)

	h, aff := FreeHeaders(own, "", root, parent, "latest", "2.5.1", "cli")
	if aff != root {
		t.Fatalf("expected affinity=%s, got %s", root, aff)
	}
	if h.Get("Authorization") != "Bearer public" {
		t.Fatalf("unexpected Authorization: %s", h.Get("Authorization"))
	}
	if h.Get("x-opencode-session-id") != own {
		t.Fatalf("unexpected own session header")
	}
	if h.Get("x-opencode-session") != root || h.Get("x-session-affinity") != root || h.Get("x-session-id") != root {
		t.Fatalf("unexpected affinity headers")
	}
	if h.Get("x-opencode-parent-session-id") != parent || h.Get("x-parent-session-id") != parent {
		t.Fatalf("unexpected parent headers")
	}
	if h.Get("x-opencode-project") != "global" {
		t.Fatalf("expected default project global, got %q", h.Get("x-opencode-project"))
	}

	// Anthropic 头处理与客户端 API key 隔离
	in := make(http.Header)
	in.Set("Authorization", "Bearer sk-user-secret")
	in.Set("x-api-key", "sk-ant-secret")
	in.Set("anthropic-beta", "interleaved-thinking-2025-05-14")
	upH, _ := BuildUpstreamHeaders(in, EndpointAnthropicMessages, "latest", "2.5.1", "cli")
	if upH.Get("x-api-key") != "public" || upH.Get("Authorization") != "Bearer public" {
		t.Fatalf("must never leak client secret keys to public upstream")
	}
	if upH.Get("anthropic-beta") != "interleaved-thinking-2025-05-14" {
		t.Fatalf("expected anthropic-* header passthrough")
	}

	if bumped := BumpedUserAgent("latest", "2.5.1", "cli"); bumped != "opencode/latest/2.6.0/cli" {
		t.Fatalf("unexpected bumped UA: %s", bumped)
	}
}

func TestOfficialClientMetadataPreserved(t *testing.T) {
	if id := GenerateMessageID(); !IsValidMessageID(id) {
		t.Fatalf("生成的请求关联 ID 不合法: %q", id)
	}
	h, _ := FreeHeaders("", "", "", "", "latest", "2.5.1", "cli")
	if !IsValidMessageID(h.Get("x-opencode-request")) {
		t.Fatalf("缺少合法的请求关联头: %q", h.Get("x-opencode-request"))
	}

	const requestID = "msg_aaaaaaaaaaaa1234567890abcd"
	const sdkUserAgent = "opencode/1.19.6 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4"
	input := make(http.Header)
	input.Set("Authorization", "Bearer sk-user-secret")
	input.Set("User-Agent", sdkUserAgent)
	input.Set("x-opencode-request", requestID)
	upstream, _ := BuildUpstreamHeaders(input, EndpointChatCompletions, "latest", "2.5.1", "cli")
	if upstream.Get("Authorization") != "Bearer public" {
		t.Fatalf("下游认证被转发到公共上游")
	}
	if upstream.Get("User-Agent") != sdkUserAgent || upstream.Get("x-opencode-request") != requestID {
		t.Fatalf("官方客户端元数据未透传: UA=%q request=%q", upstream.Get("User-Agent"), upstream.Get("x-opencode-request"))
	}

	input.Set("x-opencode-request", "msg_invalid")
	upstream, _ = BuildUpstreamHeaders(input, EndpointChatCompletions, "latest", "2.5.1", "cli")
	if id := upstream.Get("x-opencode-request"); id == "msg_invalid" || !IsValidMessageID(id) {
		t.Fatalf("非法请求 ID 未被替换: %q", id)
	}
}

func TestShapeOpenCodeRequestPreservesCompletedSDKBody(t *testing.T) {
	if !IsOpenCodeSDKUserAgent("opencode/1.19.6 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4") ||
		!IsOpenCodeSDKUserAgent("ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4") ||
		IsOpenCodeSDKUserAgent("curl/8.0") {
		t.Fatal("官方 SDK 传输识别不符合预期")
	}
	raw := []byte(`{"model":"big-pickle","max_tokens":32000,"messages":[{"role":"system","content":"OpenCode SDK 已有完整上下文"},{"role":"user","content":"Reply with exactly OK."}],"stream":true,"temperature":0.5}`)
	shaped, err := ShapeOpenCodeRequest(raw, EndpointChatCompletions, "/workspace", func(model string) string { return model })
	if err != nil {
		t.Fatalf("整形官方 SDK 请求失败: %v", err)
	}
	if !bytes.Equal(shaped.Body, raw) {
		t.Fatalf("官方 SDK 请求体被重复修改: got=%s want=%s", shaped.Body, raw)
	}
}

func TestShapeOpenCodeRequestOnlyForcesUpstreamStreaming(t *testing.T) {
	raw := []byte(`{"model":"big-pickle","messages":[{"role":"user","content":"Reply with exactly OK."}],"stream":false,"tools":[],"tool_choice":"auto"}`)
	shaped, err := ShapeOpenCodeRequest(raw, EndpointChatCompletions, "/workspace", func(model string) string { return model })
	if err != nil {
		t.Fatalf("整形非流式官方 SDK 请求失败: %v", err)
	}
	var expected, actual map[string]any
	if err := json.Unmarshal(raw, &expected); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(shaped.Body, &actual); err != nil {
		t.Fatal(err)
	}
	expected["stream"] = true
	if !reflect.DeepEqual(expected, actual) || shaped.ClientWantsStream {
		t.Fatalf("除上游流式标记外还修改了请求: expected=%v actual=%v clientStream=%v", expected, actual, shaped.ClientWantsStream)
	}
}

var expectedOfficialToolNames = []string{"read"}

func assertOfficialEnvContext(t *testing.T, content string) {
	t.Helper()
	for _, want := range []string{
		"<env>\n",
		"  Working directory: /workspace\n",
		"  Workspace root folder: /\n",
		"  Is directory a git repo: no\n",
		"  Platform: linux\n",
		"  Today's date: ",
		"\n</env>",
	} {
		if !strings.Contains(content, want) {
			t.Fatalf("official env context missing %q:\n%s", want, content)
		}
	}
	if strings.Count(content, "<env>") != 1 {
		t.Fatalf("expected exactly one official env block")
	}
	if len(content) > 200 {
		t.Fatalf("unexpected large injected system prompt (%d bytes): %s", len(content), content)
	}
	if strings.Contains(content, "You are opencode, an interactive CLI tool") || strings.Contains(content, "<available_skills>") {
		t.Fatalf("long official prompt should not be injected: %s", content)
	}
	if strings.Contains(content, "/home/onprs") || strings.Contains(content, "opencode-official-workdir") {
		t.Fatalf("official system leaked a local workspace")
	}
}

func decodedToolNames(tools []any, nested bool) []string {
	names := make([]string, 0, len(tools))
	for _, item := range tools {
		obj, _ := item.(map[string]any)
		if nested {
			if fn, ok := obj["function"].(map[string]any); ok {
				names = append(names, fn["name"].(string))
			}
			continue
		}
		if name, ok := obj["name"].(string); ok {
			names = append(names, name)
		}
	}
	return names
}

func TestRequestShapingOfficialContextAndIdempotency(t *testing.T) {
	raw := []byte(`{"messages":[{"role":"system","content":"You are helpful."},{"role":"user","content":"hi"}],"stream":false}`)
	res1, err := ShapeRequest(raw, EndpointChatCompletions, "/workspace", func(m string) string { return "big-pickle" })
	if err != nil {
		t.Fatalf("ShapeRequest failed: %v", err)
	}
	if res1.ClientWantsStream {
		t.Fatalf("expected ClientWantsStream=false")
	}
	if res1.Model != "big-pickle" {
		t.Fatalf("expected fallback model big-pickle, got %s", res1.Model)
	}

	res2, err := ShapeRequest(res1.Body, EndpointChatCompletions, "/workspace", nil)
	if err != nil {
		t.Fatalf("second ShapeRequest failed: %v", err)
	}
	if !bytes.Equal(res1.Body, res2.Body) {
		t.Fatalf("second shaping changed the request body")
	}

	var parsed map[string]any
	if err := json.Unmarshal(res2.Body, &parsed); err != nil {
		t.Fatalf("unmarshal shaped body: %v", err)
	}
	if parsed["stream"] != true {
		t.Fatalf("expected upstream stream=true")
	}
	if parsed["tool_choice"] != "none" {
		t.Fatalf("expected tool_choice=none when client sent no tools, got %v", parsed["tool_choice"])
	}

	messages := parsed["messages"].([]any)
	if len(messages) != 3 {
		t.Fatalf("expected canonical system plus original two messages, got %d", len(messages))
	}
	assertOfficialEnvContext(t, messages[0].(map[string]any)["content"].(string))
	if messages[1].(map[string]any)["content"] != "You are helpful." {
		t.Fatalf("original system prompt was modified: %v", messages[1])
	}
	if messages[2].(map[string]any)["content"] != "hi" {
		t.Fatalf("original user message was modified: %v", messages[2])
	}

	tools := parsed["tools"].([]any)
	names := decodedToolNames(tools, true)
	if !reflect.DeepEqual(names, expectedOfficialToolNames) {
		t.Fatalf("unexpected canonical Chat tools: %v", names)
	}
	for _, item := range tools {
		fn := item.(map[string]any)["function"].(map[string]any)
		if fn["description"] == "Not available. Never call this tool." {
			t.Fatalf("placeholder tool leaked into canonical context")
		}
		if _, ok := fn["parameters"].(map[string]any); !ok {
			t.Fatalf("tool %v missing schema", fn["name"])
		}
	}
}

func TestRequestShapingPreservesClientToolsAndSystem(t *testing.T) {
	customTool := `{"type":"function","function":{"name":"get_weather","description":"Get weather","parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}}`
	raw := []byte(`{"model":"big-pickle","messages":[{"role":"system","content":"Reply tersely."},{"role":"user","content":"weather?"}],"tools":[` + customTool + `],"tool_choice":"auto","stream":true}`)
	shaped, err := ShapeRequest(raw, EndpointChatCompletions, "/workspace", func(m string) string { return m })
	if err != nil {
		t.Fatalf("ShapeRequest failed: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(shaped.Body, &parsed); err != nil {
		t.Fatal(err)
	}
	messages := parsed["messages"].([]any)
	if len(messages) != 3 ||
		messages[1].(map[string]any)["content"] != "Reply tersely." ||
		messages[2].(map[string]any)["content"] != "weather?" {
		t.Fatalf("client messages/system changed: %v", messages)
	}
	tools := parsed["tools"].([]any)
	if len(tools) != 2 {
		t.Fatalf("expected custom + canonical read tool, got %d", len(tools))
	}
	first := tools[0].(map[string]any)["function"].(map[string]any)
	if first["name"] != "get_weather" || first["description"] != "Get weather" {
		t.Fatalf("custom tool changed: %v", first)
	}
	if parsed["tool_choice"] != "auto" {
		t.Fatalf("client tool_choice was not preserved: %v", parsed["tool_choice"])
	}

	// 同名自定义工具不能被误判成官方工具
	customRead := `{"type":"function","function":{"name":"read","description":"Client-provided read","parameters":{"type":"object","properties":{"key":{"type":"string"}},"required":["key"]}}}`
	rawRead := []byte(`{"model":"big-pickle","messages":[{"role":"user","content":"read?"}],"tools":[` + customRead + `],"stream":true}`)
	shapedRead, err := ShapeRequest(rawRead, EndpointChatCompletions, "/workspace", func(m string) string { return m })
	if err != nil {
		t.Fatal(err)
	}
	var parsedRead map[string]any
	if err := json.Unmarshal(shapedRead.Body, &parsedRead); err != nil {
		t.Fatal(err)
	}
	readTools := parsedRead["tools"].([]any)
	if len(readTools) != 2 {
		t.Fatalf("same-name custom tool suppressed official read tool: got %d tools", len(readTools))
	}
	readFirst := readTools[0].(map[string]any)["function"].(map[string]any)
	readSecond := readTools[1].(map[string]any)["function"].(map[string]any)
	if readFirst["description"] != "Client-provided read" {
		t.Fatalf("client custom read tool changed")
	}
	if !strings.HasPrefix(readSecond["description"].(string), "Read a file or directory") {
		t.Fatalf("official read tool not appended: %v", readSecond)
	}
}

func TestRequestShapingAnthropicAndResponsesOfficialContract(t *testing.T) {
	// Anthropic: canonical system block prepended, user list blocks preserved.
	antRaw := []byte(`{"model":"big-pickle","system":[{"type":"text","text":"Claude prompt"}],"messages":[{"role":"user","content":"hi"}]}`)
	antRes, err := ShapeRequest(antRaw, EndpointAnthropicMessages, "/workspace", func(string) string { return "big-pickle" })
	if err != nil {
		t.Fatalf("Anthropic ShapeRequest failed: %v", err)
	}
	var antParsed map[string]any
	if err := json.Unmarshal(antRes.Body, &antParsed); err != nil {
		t.Fatal(err)
	}
	sysList := antParsed["system"].([]any)
	if len(sysList) != 2 {
		t.Fatalf("expected canonical + original Anthropic system blocks, got %d", len(sysList))
	}
	assertOfficialEnvContext(t, sysList[0].(map[string]any)["text"].(string))
	if sysList[1].(map[string]any)["text"] != "Claude prompt" {
		t.Fatalf("Anthropic original system block changed: %v", sysList[1])
	}
	antTools := antParsed["tools"].([]any)
	if !reflect.DeepEqual(decodedToolNames(antTools, false), expectedOfficialToolNames) {
		t.Fatalf("unexpected Anthropic tools: %v", decodedToolNames(antTools, false))
	}
	for _, item := range antTools {
		obj := item.(map[string]any)
		if _, ok := obj["input_schema"].(map[string]any); !ok {
			t.Fatalf("Anthropic tool missing input_schema: %v", obj["name"])
		}
	}
	if !reflect.DeepEqual(antParsed["tool_choice"], map[string]any{"type": "none"}) {
		t.Fatalf("unexpected Anthropic tool_choice: %v", antParsed["tool_choice"])
	}

	// Anthropic string system keeps original text after canonical.
	antStringRaw := []byte(`{"model":"big-pickle","system":"Be concise.","messages":[{"role":"user","content":"hi"}]}`)
	antStringRes, err := ShapeRequest(antStringRaw, EndpointAnthropicMessages, "/workspace", func(string) string { return "big-pickle" })
	if err != nil {
		t.Fatal(err)
	}
	var antString map[string]any
	if err := json.Unmarshal(antStringRes.Body, &antString); err != nil {
		t.Fatal(err)
	}
	antSystem := antString["system"].(string)
	assertOfficialEnvContext(t, antSystem)
	if !strings.HasSuffix(antSystem, "Be concise.") {
		t.Fatalf("original Anthropic string system lost: %q", antSystem[len(antSystem)-80:])
	}

	// Responses: instructions + flat function tools + tool_choice none.
	respRaw := []byte(`{"model":"big-pickle","input":[{"role":"user","content":"hi"}],"stream":false}`)
	respRes, err := ShapeRequest(respRaw, EndpointResponses, "/workspace", func(string) string { return "big-pickle" })
	if err != nil {
		t.Fatalf("Responses ShapeRequest failed: %v", err)
	}
	var respParsed map[string]any
	if err := json.Unmarshal(respRes.Body, &respParsed); err != nil {
		t.Fatal(err)
	}
	assertOfficialEnvContext(t, respParsed["instructions"].(string))
	respTools := respParsed["tools"].([]any)
	if !reflect.DeepEqual(decodedToolNames(respTools, false), expectedOfficialToolNames) {
		t.Fatalf("unexpected Responses tools: %v", decodedToolNames(respTools, false))
	}
	for _, item := range respTools {
		obj := item.(map[string]any)
		if obj["type"] != "function" || obj["parameters"] == nil {
			t.Fatalf("unexpected Responses tool shape: %v", obj)
		}
		if _, nested := obj["function"]; nested {
			t.Fatalf("Responses tool must be flat, got: %v", obj)
		}
	}
	if respParsed["tool_choice"] != "none" {
		t.Fatalf("Responses tool_choice=%v", respParsed["tool_choice"])
	}
}

func TestRelaxToolChoiceToAutoForAllEndpoints(t *testing.T) {
	chatShaped, err := ShapeRequest([]byte(`{"model":"muse-ember-1.1-free","messages":[{"role":"user","content":"hi"}],"stream":true}`), EndpointChatCompletions, "/workspace", func(m string) string { return m })
	if err != nil {
		t.Fatal(err)
	}
	if !chatShaped.InjectedCompatibilityTool {
		t.Fatal("expected compatibility tool injection flag")
	}
	relaxedChat, changed, err := RelaxToolChoiceToAuto(chatShaped.Body, EndpointChatCompletions, chatShaped.InjectedCompatibilityTool)
	if err != nil || !changed {
		t.Fatalf("chat relax failed: changed=%v err=%v", changed, err)
	}
	var chat map[string]any
	if err := json.Unmarshal(relaxedChat, &chat); err != nil {
		t.Fatal(err)
	}
	if chat["tool_choice"] != "auto" {
		t.Fatalf("chat tool_choice=%v", chat["tool_choice"])
	}
	chatTools := chat["tools"].([]any)
	if desc := chatTools[0].(map[string]any)["function"].(map[string]any)["description"]; !strings.Contains(desc.(string), "compatibility marker") {
		t.Fatalf("chat injected read was not replaced: %v", desc)
	}

	responsesShaped, err := ShapeRequest([]byte(`{"model":"muse-ember-1.1-free","input":"hi","stream":true}`), EndpointResponses, "/workspace", func(m string) string { return m })
	if err != nil {
		t.Fatal(err)
	}
	relaxedResponses, changed, err := RelaxToolChoiceToAuto(responsesShaped.Body, EndpointResponses, responsesShaped.InjectedCompatibilityTool)
	if err != nil || !changed {
		t.Fatalf("responses relax failed: changed=%v err=%v", changed, err)
	}
	var responses map[string]any
	if err := json.Unmarshal(relaxedResponses, &responses); err != nil {
		t.Fatal(err)
	}
	if responses["tool_choice"] != "auto" {
		t.Fatalf("responses tool_choice=%v", responses["tool_choice"])
	}
	responsesTools := responses["tools"].([]any)
	if desc := responsesTools[0].(map[string]any)["description"]; !strings.Contains(desc.(string), "compatibility marker") {
		t.Fatalf("responses injected read was not replaced: %v", desc)
	}

	anthropicShaped, err := ShapeRequest([]byte(`{"model":"muse-ember-1.1-free","messages":[{"role":"user","content":"hi"}],"stream":true}`), EndpointAnthropicMessages, "/workspace", func(m string) string { return m })
	if err != nil {
		t.Fatal(err)
	}
	relaxedAnthropic, changed, err := RelaxToolChoiceToAuto(anthropicShaped.Body, EndpointAnthropicMessages, anthropicShaped.InjectedCompatibilityTool)
	if err != nil || !changed {
		t.Fatalf("anthropic relax failed: changed=%v err=%v", changed, err)
	}
	var anthropic map[string]any
	if err := json.Unmarshal(relaxedAnthropic, &anthropic); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(anthropic["tool_choice"], map[string]any{"type": "auto"}) {
		t.Fatalf("anthropic tool_choice=%v", anthropic["tool_choice"])
	}
	anthropicTools := anthropic["tools"].([]any)
	if desc := anthropicTools[0].(map[string]any)["description"]; !strings.Contains(desc.(string), "compatibility marker") {
		t.Fatalf("anthropic injected read was not replaced: %v", desc)
	}

	// 客户端自己提供的官方 read 定义不应被替换成内部标记。
	officialRead := officialChatTools.entries[0].raw
	clientShaped, err := ShapeRequest([]byte(`{"model":"big-pickle","messages":[{"role":"user","content":"hi"}],"tools":[`+string(officialRead)+`],"tool_choice":"none","stream":true}`), EndpointChatCompletions, "/workspace", func(m string) string { return m })
	if err != nil {
		t.Fatal(err)
	}
	if clientShaped.InjectedCompatibilityTool {
		t.Fatal("existing official read tool must not be flagged as injected")
	}
	clientRelaxed, changed, err := RelaxToolChoiceToAuto(clientShaped.Body, EndpointChatCompletions, clientShaped.InjectedCompatibilityTool)
	if err != nil || !changed {
		t.Fatalf("client relax failed: changed=%v err=%v", changed, err)
	}
	var clientBody map[string]any
	if err := json.Unmarshal(clientRelaxed, &clientBody); err != nil {
		t.Fatal(err)
	}
	if clientBody["tool_choice"] != "auto" {
		t.Fatalf("client tool_choice=%v", clientBody["tool_choice"])
	}
	clientRead := clientBody["tools"].([]any)[0].(map[string]any)["function"].(map[string]any)["description"].(string)
	if !strings.HasPrefix(clientRead, "Read a file or directory") {
		t.Fatalf("client-provided read was replaced: %q", clientRead)
	}

	// 已为 auto 时无需重复转换。
	if _, changed, err := RelaxToolChoiceToAuto(clientRelaxed, EndpointChatCompletions, false); err != nil || changed {
		t.Fatalf("auto choice should stay unchanged: changed=%v err=%v", changed, err)
	}
}

func TestToolChoiceOnlyAutoErrorDetection(t *testing.T) {
	upstreamChat := []byte(`{"error":{"message":"Upstream request failed: [invalid_request_error] only \"auto\" is supported for tool_choice."}}`)
	if !IsToolChoiceOnlyAutoError(upstreamChat) {
		t.Fatal("expected chat tool_choice restriction to match")
	}
	upstreamResponses := []byte(`{"model":"muse-ember-1.1-free","error":{"message":"only \"auto\" is supported for tool_choice."}}`)
	if !IsToolChoiceOnlyAutoError(upstreamResponses) {
		t.Fatal("expected responses tool_choice restriction to match")
	}
	if IsToolChoiceOnlyAutoError([]byte(`{"error":{"message":"prompt too long for model"}}`)) {
		t.Fatal("unrelated 400 must not match")
	}
}

func TestErrorAnd429Classification(t *testing.T) {
	cat, retry, _ := Classify429Body([]byte(`{"error":{"type":"FreeUsageLimitError","message":"quota"}}`), "3600", time.Now())
	if cat != "quota" || retry == nil || *retry != 3600 {
		t.Fatalf("expected quota with retry=3600, got cat=%s retry=%v", cat, retry)
	}

	cat2, _, _ := Classify429Body([]byte(`{"error":{"type":"RateLimitError","message":"token_quota_exceeded"}}`), "", time.Now())
	if cat2 != "rate_limit" {
		t.Fatalf("token_quota_exceeded must be classified as rate_limit, got %s", cat2)
	}

	// 异常错误值如字符串或 null 不应 panic
	for _, body := range []string{`{"error":"plain"}`, `{"error":null}`, `{"error":42}`} {
		c, _, _ := Classify429Body([]byte(body), "invalid", time.Now())
		if c != "rate_limit" {
			t.Fatalf("expected fallback rate_limit for %s", body)
		}
	}

	if r := ParseRetryAfter("99999999", time.Now()); r == nil || *r != 86400 {
		t.Fatalf("expected retry-after capped at 86400, got %v", r)
	}
}

func TestStreamAggregationAndFastUsage(t *testing.T) {
	chatSSE := strings.Join([]string{
		`data: {"id":"chat-1","created":123,"model":"big-pickle","choices":[{"delta":{"role":"assistant"}}]}`,
		`data: {"choices":[{"delta":{"content":"Hello "}}]}`,
		`data: {"choices":[{"delta":{"reasoning_details":[{"type":"reasoning.text","text":"think","index":0}]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"read","arguments":"{\"path\":"}}]}}]}`,
		`data: {"choices":[{"delta":{"content":"world","tool_calls":[{"index":0,"function":{"arguments":"\"a.txt\"}"}}]},"finish_reason":"tool_calls"}]}`,
		`data: {"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":7}}`,
		`data: [DONE]`,
	}, "\n")

	assembled, err := CollectChatCompletion(strings.NewReader(chatSSE), "big-pickle", nil)
	if err != nil {
		t.Fatalf("CollectChatCompletion error: %v", err)
	}
	choices := assembled["choices"].([]map[string]any)
	msg := choices[0]["message"].(map[string]any)
	if msg["content"] != "Hello world" || msg["reasoning_content"] != "think" {
		t.Fatalf("unexpected message content/reasoning: %v", msg)
	}
	tcs := msg["tool_calls"].([]map[string]any)
	fn := tcs[0]["function"].(map[string]any)
	if fn["name"] != "read" || fn["arguments"] != `{"path":"a.txt"}` {
		t.Fatalf("unexpected aggregated tool_call: %v", fn)
	}

	u, ok := ExtractUsageFast([]byte(`data: {"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":7}}`))
	if !ok || u.PromptTokens != 11 || u.CompletionTokens != 7 {
		t.Fatalf("ExtractUsageFast failed: ok=%v u=%+v", ok, u)
	}

	antSSE := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_1","model":"big-pickle","role":"assistant","content":[],"usage":{"input_tokens":5}}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hi"}}`,
		``,
		`event: content_block_stop`,
		`data: {"type":"content_block_stop","index":0}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":"end_marker"},"usage":{"output_tokens":2}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
	}, "\n")
	antRes, err := CollectAnthropicMessage(strings.NewReader(antSSE), "big-pickle", nil)
	if err != nil {
		t.Fatalf("CollectAnthropicMessage error: %v", err)
	}
	antBlocks := antRes["content"].([]any)
	if antBlocks[0].(map[string]any)["text"] != "Hi" || antRes["stop_reason"] != "end_turn" {
		t.Fatalf("unexpected anthropic aggregation: %v", antRes)
	}
	if antRes["stop_sequence"] != "end_marker" {
		t.Fatalf("message_delta stop_sequence was lost: %v", antRes)
	}
}

func TestSSEControlLinesAndKnownErrorInspection(t *testing.T) {
	for _, line := range []string{
		`event: response.completed`,
		`id: event-1`,
		`retry: 1000`,
	} {
		if got := ParseSSEData([]byte(line)); got != nil {
			t.Errorf("control line %q returned data %q", line, got)
		}
	}
	const bareJSON = `{"choices":[]}`
	if got := string(ParseSSEData([]byte(bareJSON))); got != bareJSON {
		t.Fatalf("bare JSON compatibility broken: %q", got)
	}

	stream := "event: message_start\nid: evt-1\nretry: 500\n\ndata: {\"id\":\"msg-1\",\"choices\":[]}\n"
	prepared, inspectErr, err := PeekAndPrepareStream(strings.NewReader(stream), nil)
	if err != nil || inspectErr != nil {
		t.Fatalf("PeekAndPrepareStream failed: err=%v inspectErr=%v", err, inspectErr)
	}
	defer ReleaseSSEReader(prepared.Reader)
	if string(prepared.FirstData) != `data: {"id":"msg-1","choices":[]}` {
		t.Fatalf("control lines were not skipped: %q", prepared.FirstData)
	}
	if string(prepared.Preface) != "event: message_start\nid: evt-1\nretry: 500\n\n" {
		t.Fatalf("unexpected preserved preface: %q", prepared.Preface)
	}

	for _, test := range []struct {
		errorType string
		wantKind  ErrorKind
	}{
		{errorType: "RateLimitError", wantKind: ErrKindRateLimit},
		{errorType: "GoUsageLimitError", wantKind: ErrKindFreeUsageLimit},
	} {
		t.Run(test.errorType, func(t *testing.T) {
			line := []byte(`data: {"type":"` + test.errorType + `","message":"upstream rejected request"}`)
			upErr := InspectFirstFrameError(line, nil)
			if upErr == nil || upErr.Kind != test.wantKind {
				t.Fatalf("known error was not inspected: %#v", upErr)
			}
		})
	}
}

func TestCollectChatCompletionAggregatesChoicesIndependently(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"id":"chat-n","choices":[{"index":1,"delta":{"content":"one ","reasoning_content":"R1","refusal":"deny-1","tool_calls":[{"index":0,"id":"call-1","function":{"name":"first","arguments":"{\"x\":"}}]}}]}`,
		`data: {"choices":[{"index":0,"delta":{"content":"zero ","reasoning":"R0","refusal":"deny-0","tool_calls":[{"index":0,"id":"call-0","function":{"name":"zeroth","arguments":"{\"x\":"}}]}}]}`,
		`data: {"choices":[{"index":1,"delta":{"content":"done","tool_calls":[{"index":0,"function":{"arguments":"1}"}}]},"finish_reason":"stop"}]}`,
		`data: {"choices":[{"index":0,"delta":{"content":"done","reasoning_details":[{"text":"-more"}],"tool_calls":[{"index":0,"function":{"arguments":"0}"}}]},"finish_reason":"tool_calls"}]}`,
		`data: [DONE]`,
	}, "\n")

	assembled, err := CollectChatCompletion(strings.NewReader(stream), "fallback", nil)
	if err != nil {
		t.Fatalf("CollectChatCompletion error: %v", err)
	}
	choices := assembled["choices"].([]map[string]any)
	if len(choices) != 2 {
		t.Fatalf("got %d choices, want 2", len(choices))
	}
	for i, want := range []struct {
		content   string
		reasoning string
		refusal   string
		finish    string
		callID    string
		callName  string
		callArgs  string
	}{
		{content: "zero done", reasoning: "R0-more", refusal: "deny-0", finish: "tool_calls", callID: "call-0", callName: "zeroth", callArgs: `{"x":0}`},
		{content: "one done", reasoning: "R1", refusal: "deny-1", finish: "stop", callID: "call-1", callName: "first", callArgs: `{"x":1}`},
	} {
		choice := choices[i]
		if choice["index"] != i || choice["finish_reason"] != want.finish {
			t.Errorf("choice %d has wrong index/finish: %v", i, choice)
		}
		message := choice["message"].(map[string]any)
		if message["content"] != want.content || message["reasoning_content"] != want.reasoning || message["refusal"] != want.refusal {
			t.Errorf("choice %d content leaked across choices: %v", i, message)
		}
		toolCalls := message["tool_calls"].([]map[string]any)
		if len(toolCalls) != 1 || toolCalls[0]["id"] != want.callID {
			t.Errorf("choice %d has wrong tool calls: %v", i, toolCalls)
			continue
		}
		function := toolCalls[0]["function"].(map[string]any)
		if function["name"] != want.callName || function["arguments"] != want.callArgs {
			t.Errorf("choice %d has wrong tool function: %v", i, function)
		}
	}
}

func TestCollectChatCompletionTermination(t *testing.T) {
	t.Run("multiple choices partially terminated", func(t *testing.T) {
		stream := strings.Join([]string{
			`data: {"choices":[{"index":0,"delta":{"content":"zero"},"finish_reason":"stop"}]}`,
			`data: {"choices":[{"index":1,"delta":{"content":"partial"}}]}`,
		}, "\n")
		assembled, err := CollectChatCompletion(strings.NewReader(stream), "fallback", nil)
		if assembled != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("partially terminated choices returned success: response=%v err=%v", assembled, err)
		}
	})

	t.Run("missing done and finish reason", func(t *testing.T) {
		stream := `data: {"choices":[{"index":0,"delta":{"content":"partial"}}]}`
		assembled, err := CollectChatCompletion(strings.NewReader(stream), "fallback", nil)
		if assembled != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("unterminated content returned success: response=%v err=%v", assembled, err)
		}
	})

	t.Run("all choices finish without done", func(t *testing.T) {
		stream := `data: {"choices":[{"index":0,"delta":{"content":"zero"},"finish_reason":"stop"},{"index":1,"delta":{"content":"one"},"finish_reason":"length"}]}`
		assembled, err := CollectChatCompletion(strings.NewReader(stream), "fallback", nil)
		if err != nil {
			t.Fatalf("valid terminal finish reasons were rejected: %v", err)
		}
		choices := assembled["choices"].([]map[string]any)
		if len(choices) != 2 || choices[0]["finish_reason"] != "stop" || choices[1]["finish_reason"] != "length" {
			t.Fatalf("valid choices were not preserved: %v", choices)
		}
	})

	t.Run("done terminates empty stream", func(t *testing.T) {
		assembled, err := CollectChatCompletion(strings.NewReader(`data: [DONE]`), "fallback", nil)
		if err != nil || assembled == nil {
			t.Fatalf("empty DONE stream was rejected: response=%v err=%v", assembled, err)
		}
	})
}

func TestCollectAnthropicMessageRequiresMessageStop(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"type":"message_start","message":{"id":"msg-truncated","model":"fallback","content":[]}}`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial"}}`,
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"}}`,
	}, "\n")
	assembled, err := CollectAnthropicMessage(strings.NewReader(stream), "fallback", nil)
	if assembled != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated Anthropic stream returned success: response=%v err=%v", assembled, err)
	}
}

func TestPeekAndPrepareStreamAcceptsInitialDone(t *testing.T) {
	stream := "event: done\n\ndata: [DONE]\n"
	prepared, inspectErr, err := PeekAndPrepareStream(strings.NewReader(stream), nil)
	if err != nil || inspectErr != nil {
		t.Fatalf("initial DONE was rejected: err=%v inspectErr=%v", err, inspectErr)
	}
	defer ReleaseSSEReader(prepared.Reader)
	if string(prepared.Preface) != "event: done\n\n" || string(prepared.FirstData) != "data: [DONE]" {
		t.Fatalf("initial DONE was not preserved: preface=%q first=%q", prepared.Preface, prepared.FirstData)
	}
}

func TestErrorKeywordsInContentAreNotUpstreamErrors(t *testing.T) {
	for _, test := range []struct {
		name    string
		payload map[string]any
	}{
		{
			name: "chat delta",
			payload: map[string]any{
				"choices": []any{map[string]any{"delta": map[string]any{"content": "explain FreeUsageLimitError"}}},
			},
		},
		{
			name: "anthropic delta",
			payload: map[string]any{
				"type":  "content_block_delta",
				"delta": map[string]any{"text": freeTierMessage},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if upErr := ErrorToException(test.payload, nil); upErr != nil {
				t.Fatalf("content was misclassified as an upstream error: %v", upErr)
			}
		})
	}

	structured := map[string]any{
		"outer": map[string]any{
			"error": map[string]any{"type": "FreeUsageLimitError", "message": "quota"},
		},
	}
	if upErr := ErrorToException(structured, nil); upErr == nil || upErr.Kind != ErrKindFreeUsageLimit {
		t.Fatalf("nested structured error was not preserved: %v", upErr)
	}
	for _, test := range []struct {
		name    string
		payload map[string]any
		kind    ErrorKind
	}{
		{
			name:    "错误对象message",
			payload: map[string]any{"error": map[string]any{"message": freeUsageMessage}},
			kind:    ErrKindFreeUsageLimit,
		},
		{
			name:    "字符串错误信封",
			payload: map[string]any{"error": freeTierMessage},
			kind:    ErrKindFreeTier,
		},
		{
			name:    "顶层错误事件message",
			payload: map[string]any{"type": "error", "message": freeUsageMessage},
			kind:    ErrKindFreeUsageLimit,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if upErr := ErrorToException(test.payload, nil); upErr == nil || upErr.Kind != test.kind {
				t.Fatalf("错误信封中的关键字未被识别：%v", upErr)
			}
		})
	}
}

func TestCollectResponsesAPITerminalSemantics(t *testing.T) {
	t.Run("completed", func(t *testing.T) {
		stream := `data: {"type":"response.completed","response":{"id":"resp-ok","object":"response","status":"completed","output":[]}}`
		assembled, err := CollectResponsesAPI(strings.NewReader(stream), "fallback", nil)
		if err != nil || assembled["id"] != "resp-ok" || assembled["status"] != "completed" {
			t.Fatalf("valid completed response was not preserved: response=%v err=%v", assembled, err)
		}
	})

	t.Run("incomplete", func(t *testing.T) {
		stream := strings.Join([]string{
			`data: {"type":"response.output_text.delta","delta":"partial"}`,
			`data: {"type":"response.incomplete","response":{"id":"resp-incomplete","object":"response","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[{"type":"message","status":"incomplete"}]}}`,
		}, "\n")
		assembled, err := CollectResponsesAPI(strings.NewReader(stream), "fallback", nil)
		if err != nil {
			t.Fatalf("CollectResponsesAPI incomplete error: %v", err)
		}
		if assembled["id"] != "resp-incomplete" || assembled["status"] != "incomplete" {
			t.Fatalf("incomplete response was replaced or forged: %v", assembled)
		}
		details := assembled["incomplete_details"].(map[string]any)
		if details["reason"] != "max_output_tokens" {
			t.Fatalf("upstream incomplete details were lost: %v", assembled)
		}
	})

	for _, test := range []struct {
		name        string
		stream      string
		wantMessage string
	}{
		{
			name:        "failed",
			stream:      `data: {"type":"response.failed","response":{"id":"resp-failed","status":"failed","error":{"code":"server_error","message":"generation failed"}}}`,
			wantMessage: "generation failed",
		},
		{
			name:        "error",
			stream:      `data: {"type":"error","code":"server_error","message":"stream failed"}`,
			wantMessage: "stream failed",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			assembled, err := CollectResponsesAPI(strings.NewReader(test.stream), "fallback", nil)
			if assembled != nil {
				t.Fatalf("terminal error returned a response: %v", assembled)
			}
			var upErr *UpstreamError
			if !errors.As(err, &upErr) || upErr.Kind != ErrKindUpstream || upErr.Message != test.wantMessage {
				t.Fatalf("terminal error was not surfaced: %v", err)
			}
		})
	}

	t.Run("EOF without terminal event", func(t *testing.T) {
		stream := `data: {"type":"response.output_text.delta","delta":"partial"}`
		assembled, err := CollectResponsesAPI(strings.NewReader(stream), "fallback", nil)
		if assembled != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("unterminated stream returned success: response=%v err=%v", assembled, err)
		}
	})
}
