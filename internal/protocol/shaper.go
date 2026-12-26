package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"time"
)

var (
	// ErrInvalidJSON 表示请求体无法解析为合法的 JSON。
	ErrInvalidJSON = errors.New("request body must contain valid JSON")
	// ErrNotJSONObject 表示请求体顶层非 JSON 对象。
	ErrNotJSONObject = errors.New("request body must be a JSON object")
)

var (
	rawTrue             = json.RawMessage("true")
	rawAutoStr          = json.RawMessage(`"auto"`)
	rawNoneStr          = json.RawMessage(`"none"`)
	rawAnthropicAutoObj = json.RawMessage(`{"type":"auto"}`)
	rawAnthropicNoneObj = json.RawMessage(`{"type":"none"}`)
)

// ShapedRequest 保存整形后的上游请求载荷及客户端原始意图元数据。
type ShapedRequest struct {
	Body                      []byte
	Model                     string
	ClientWantsStream         bool
	InjectedCompatibilityTool bool
}

// ShapeRequest 为普通客户端补齐上游要求的官方上下文与工具契约，同时保留原始消息与自定义工具。
func ShapeRequest(raw []byte, endpoint EndpointKind, workspace string, resolveModel func(string) string) (*ShapedRequest, error) {
	return shapeRequest(raw, endpoint, workspace, resolveModel, false)
}

// ShapeOpenCodeRequest 对已完成 OpenCode SDK 整形的请求直接透传，避免重复加入官方上下文和工具定义。
func ShapeOpenCodeRequest(raw []byte, endpoint EndpointKind, workspace string, resolveModel func(string) string) (*ShapedRequest, error) {
	return shapeRequest(raw, endpoint, workspace, resolveModel, true)
}

func shapeRequest(raw []byte, endpoint EndpointKind, workspace string, resolveModel func(string) string, officialSDK bool) (*ShapedRequest, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, ErrInvalidJSON
	}
	if trimmed[0] != '{' {
		var probe any
		if err := json.Unmarshal(trimmed, &probe); err != nil {
			return nil, ErrInvalidJSON
		}
		return nil, ErrNotJSONObject
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &top); err != nil {
		return nil, ErrInvalidJSON
	}
	if top == nil {
		return nil, ErrNotJSONObject
	}

	clientWantsStream := false
	if rawStream, ok := top["stream"]; ok {
		var b bool
		if err := json.Unmarshal(rawStream, &b); err == nil {
			clientWantsStream = b
		}
	}

	var reqModel string
	if rawModel, ok := top["model"]; ok {
		_ = json.Unmarshal(rawModel, &reqModel)
	}
	finalModel := reqModel
	if resolveModel != nil {
		finalModel = resolveModel(reqModel)
	}
	if finalModel != "" {
		modelBytes, _ := json.Marshal(finalModel)
		top["model"] = modelBytes
	}

	if officialSDK && reqModel != "" && finalModel == reqModel {
		if clientWantsStream {
			return &ShapedRequest{Body: trimmed, Model: finalModel, ClientWantsStream: true}, nil
		}
		top["stream"] = rawTrue
		out, err := json.Marshal(top)
		if err != nil {
			return nil, err
		}
		return &ShapedRequest{Body: out, Model: finalModel, ClientWantsStream: false}, nil
	}

	now := time.Now()
	injectedTool := false
	switch endpoint {
	case EndpointChatCompletions:
		if err := shapeChatMessages(top, workspace, now); err != nil {
			return nil, err
		}
		injected, err := ensureOfficialTools(top, officialChatTools, rawNoneStr)
		if err != nil {
			return nil, err
		}
		injectedTool = injected
	case EndpointAnthropicMessages:
		if err := shapeAnthropicSystem(top, workspace, now); err != nil {
			return nil, err
		}
		injected, err := ensureOfficialTools(top, officialAnthropicTools, rawAnthropicNoneObj)
		if err != nil {
			return nil, err
		}
		injectedTool = injected
	case EndpointResponses:
		if err := shapeResponsesInstructions(top, workspace, now); err != nil {
			return nil, err
		}
		injected, err := ensureOfficialTools(top, officialResponsesTools, rawNoneStr)
		if err != nil {
			return nil, err
		}
		injectedTool = injected
	}

	top["stream"] = rawTrue

	out, err := json.Marshal(top)
	if err != nil {
		return nil, err
	}
	return &ShapedRequest{
		Body:                      out,
		Model:                     finalModel,
		ClientWantsStream:         clientWantsStream,
		InjectedCompatibilityTool: injectedTool,
	}, nil
}

func shapeChatMessages(top map[string]json.RawMessage, workspace string, now time.Time) error {
	rawMsgs, ok := top["messages"]
	if !ok {
		return nil
	}
	var messages []json.RawMessage
	if err := json.Unmarshal(rawMsgs, &messages); err != nil {
		// 非数组类型的 messages 保持原样交由上游校验
		return nil
	}

	for _, rawMessage := range messages {
		var probe struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		if json.Unmarshal(rawMessage, &probe) != nil || probe.Role != "system" {
			continue
		}
		var content string
		if json.Unmarshal(probe.Content, &content) == nil && isOfficialSystemContent(content) {
			return nil
		}
	}

	systemMessage, err := json.Marshal(map[string]string{
		"role":    "system",
		"content": renderOfficialEnvContext(workspace, now),
	})
	if err != nil {
		return err
	}
	updated := make([]json.RawMessage, 0, len(messages)+1)
	updated = append(updated, systemMessage)
	updated = append(updated, messages...)
	encoded, err := json.Marshal(updated)
	if err != nil {
		return err
	}
	top["messages"] = encoded
	return nil
}

func shapeAnthropicSystem(top map[string]json.RawMessage, workspace string, now time.Time) error {
	canonical := renderOfficialEnvContext(workspace, now)
	rawSystem, exists := top["system"]
	if !exists || bytes.Equal(bytes.TrimSpace(rawSystem), []byte("null")) {
		encoded, err := json.Marshal(canonical)
		if err != nil {
			return err
		}
		top["system"] = encoded
		return nil
	}

	var systemText string
	if err := json.Unmarshal(rawSystem, &systemText); err == nil {
		if isOfficialSystemContent(systemText) {
			return nil
		}
		combined := canonical
		if strings.TrimSpace(systemText) != "" {
			combined += "\n\n" + systemText
		}
		encoded, err := json.Marshal(combined)
		if err != nil {
			return err
		}
		top["system"] = encoded
		return nil
	}

	var systemBlocks []json.RawMessage
	if err := json.Unmarshal(rawSystem, &systemBlocks); err == nil {
		var combined strings.Builder
		for _, block := range systemBlocks {
			var probe struct {
				Text string `json:"text"`
			}
			if json.Unmarshal(block, &probe) == nil && probe.Text != "" {
				combined.WriteString(probe.Text)
			}
		}
		if isOfficialSystemContent(combined.String()) {
			return nil
		}
		canonicalBlock, err := json.Marshal(map[string]string{
			"type": "text",
			"text": canonical,
		})
		if err != nil {
			return err
		}
		updated := make([]json.RawMessage, 0, len(systemBlocks)+1)
		updated = append(updated, canonicalBlock)
		updated = append(updated, systemBlocks...)
		encoded, err := json.Marshal(updated)
		if err != nil {
			return err
		}
		top["system"] = encoded
	}
	return nil
}

func shapeResponsesInstructions(top map[string]json.RawMessage, workspace string, now time.Time) error {
	canonical := renderOfficialEnvContext(workspace, now)
	rawInstructions, exists := top["instructions"]
	if !exists || bytes.Equal(bytes.TrimSpace(rawInstructions), []byte("null")) {
		encoded, err := json.Marshal(canonical)
		if err != nil {
			return err
		}
		top["instructions"] = encoded
		return nil
	}

	var existing string
	if err := json.Unmarshal(rawInstructions, &existing); err != nil {
		return nil
	}
	if isOfficialSystemContent(existing) {
		return nil
	}
	combined := canonical
	if strings.TrimSpace(existing) != "" {
		combined += "\n\n" + existing
	}
	encoded, err := json.Marshal(combined)
	if err != nil {
		return err
	}
	top["instructions"] = encoded
	return nil
}

func ensureOfficialTools(top map[string]json.RawMessage, required officialToolSet, noneChoice json.RawMessage) (bool, error) {
	var tools []json.RawMessage
	clientProvidedTools := false
	if rawTools, ok := top["tools"]; ok {
		if err := json.Unmarshal(rawTools, &tools); err == nil && len(tools) > 0 {
			clientProvidedTools = true
		}
	}

	present := make(map[string]struct{}, len(tools))
	for _, tool := range tools {
		if signature, ok := canonicalJSON(tool); ok {
			if _, requiredTool := required.signatures[signature]; requiredTool {
				present[signature] = struct{}{}
			}
		}
	}
	injected := false
	for _, expected := range required.entries {
		if _, ok := present[expected.signature]; ok {
			continue
		}
		tools = append(tools, expected.raw)
		injected = true
	}

	encodedTools, err := json.Marshal(tools)
	if err != nil {
		return false, err
	}
	top["tools"] = encodedTools
	if !clientProvidedTools {
		top["tool_choice"] = noneChoice
	}
	return injected, nil
}

var (
	weekdays = [...]string{"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"}
	months   = [...]string{"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}
)

func todayString(now time.Time) string {
	return fmt.Sprintf("%s %s %02d %04d", weekdays[now.Weekday()], months[now.Month()-1], now.Day(), now.Year())
}

func normalizeWorkspace(workspace string) (string, bool) {
	val := strings.TrimSpace(workspace)
	if val == "" {
		val = "/workspace"
	}
	if hasCRLF(val) || !strings.HasPrefix(val, "/") {
		return "/workspace", false
	}
	if val == "/workspace" {
		return "/workspace", false
	}
	return val, true
}

func platformName(isReal bool) string {
	if !isReal {
		return "linux"
	}
	switch runtime.GOOS {
	case "windows":
		return "win32"
	case "darwin":
		return "darwin"
	default:
		return "linux"
	}
}
