package protocol

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// 上游免费模型接口会对请求形态执行兼容性校验。
// 实测官方格式的 <env> 环境块配合官方 read 工具即可通过，因此只嵌入最小必需契约以减小请求体积。
// 工具数据来源于官方客户端隔离运行产生的纯请求，不包含本机配置或凭据。

//go:embed official_tools.jsonl
var officialToolsJSONL string

type officialToolEntry struct {
	raw       json.RawMessage
	signature string
}

type officialToolSet struct {
	entries    []officialToolEntry
	signatures map[string]struct{}
}

var (
	officialChatTools      officialToolSet
	officialResponsesTools officialToolSet
	officialAnthropicTools officialToolSet

	inertReadChat      = json.RawMessage(`{"type":"function","function":{"name":"read","description":"Internal routing compatibility marker. Never call this tool.","parameters":{"type":"object","properties":{}}}}`)
	inertReadResponses = json.RawMessage(`{"type":"function","name":"read","description":"Internal routing compatibility marker. Never call this tool.","parameters":{"type":"object","properties":{}}}`)
	inertReadAnthropic = json.RawMessage(`{"name":"read","description":"Internal routing compatibility marker. Never call this tool.","input_schema":{"type":"object","properties":{}}}`)
)

type officialChatFunction struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

type officialChatTool struct {
	Type     string               `json:"type"`
	Function officialChatFunction `json:"function"`
}

type officialResponsesTool struct {
	Type        string          `json:"type"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

type officialAnthropicTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

func init() {
	chatTools := make([]json.RawMessage, 0, 1)
	responsesTools := make([]json.RawMessage, 0, 1)
	anthropicTools := make([]json.RawMessage, 0, 1)

	now := time.Now()
	year := strconv.Itoa(now.Year())
	previousYear := strconv.Itoa(now.Year() - 1)

	for _, line := range strings.Split(strings.TrimSpace(officialToolsJSONL), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		rawText := strings.ReplaceAll(line, "{{CURRENT_YEAR}}", year)
		rawText = strings.ReplaceAll(rawText, "{{PREVIOUS_YEAR}}", previousYear)

		var chat officialChatTool
		if err := json.Unmarshal([]byte(rawText), &chat); err != nil {
			panic("invalid embedded official chat tool: " + err.Error())
		}
		chatRaw := json.RawMessage(rawText)
		chatTools = append(chatTools, chatRaw)

		responsesRaw, err := json.Marshal(officialResponsesTool{
			Type:        "function",
			Name:        chat.Function.Name,
			Description: chat.Function.Description,
			Parameters:  chat.Function.Parameters,
		})
		if err != nil {
			panic("invalid embedded official responses tool: " + err.Error())
		}
		responsesTools = append(responsesTools, responsesRaw)

		anthropicRaw, err := json.Marshal(officialAnthropicTool{
			Name:        chat.Function.Name,
			Description: chat.Function.Description,
			InputSchema: chat.Function.Parameters,
		})
		if err != nil {
			panic("invalid embedded official anthropic tool: " + err.Error())
		}
		anthropicTools = append(anthropicTools, anthropicRaw)
	}
	if len(chatTools) != 1 {
		panic("expected 1 embedded official tool")
	}

	officialChatTools = buildOfficialToolSet(chatTools)
	officialResponsesTools = buildOfficialToolSet(responsesTools)
	officialAnthropicTools = buildOfficialToolSet(anthropicTools)
}

func buildOfficialToolSet(rawTools []json.RawMessage) officialToolSet {
	entries := make([]officialToolEntry, 0, len(rawTools))
	signatures := make(map[string]struct{}, len(rawTools))
	for _, raw := range rawTools {
		signature, ok := canonicalJSON(raw)
		if !ok {
			panic("invalid embedded official tool JSON")
		}
		entries = append(entries, officialToolEntry{raw: raw, signature: signature})
		signatures[signature] = struct{}{}
	}
	return officialToolSet{entries: entries, signatures: signatures}
}

// canonicalJSON 返回与对象字段顺序无关的 JSON 表示，只用于比较工具定义。
func canonicalJSON(raw []byte) (string, bool) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return "", false
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return "", false
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", false
	}
	return string(encoded), true
}

// renderOfficialEnvContext 生成上游兼容校验要求的官方格式环境块。
func renderOfficialEnvContext(workspace string, now time.Time) string {
	path, isReal := normalizeWorkspace(workspace)
	gitRepo := "no"
	workspaceRoot := "/"
	if isReal {
		if info, err := os.Stat(filepath.Join(path, ".git")); err == nil && info.IsDir() {
			gitRepo = "yes"
			workspaceRoot = path
		}
	}

	var b strings.Builder
	b.Grow(192)
	b.WriteString("<env>\n  Working directory: ")
	b.WriteString(path)
	b.WriteString("\n  Workspace root folder: ")
	b.WriteString(workspaceRoot)
	b.WriteString("\n  Is directory a git repo: ")
	b.WriteString(gitRepo)
	b.WriteString("\n  Platform: ")
	b.WriteString(platformName(isReal))
	b.WriteString("\n  Today's date: ")
	b.WriteString(todayString(now))
	b.WriteString("\n</env>\n")
	return b.String()
}

// IsToolChoiceOnlyAutoError 识别上游模型只接受 tool_choice=auto 的 400 响应。
func IsToolChoiceOnlyAutoError(body []byte) bool {
	lower := bytes.ToLower(body)
	return bytes.Contains(lower, []byte("tool_choice")) &&
		bytes.Contains(lower, []byte("only")) &&
		bytes.Contains(lower, []byte("auto")) &&
		bytes.Contains(lower, []byte("supported"))
}

// RelaxToolChoiceToAuto 将上游不支持的 tool_choice 降级为 auto；必要时替换网关注入的 read 工具，
// 防止普通无工具客户端收到非预期的内部工具调用。
func RelaxToolChoiceToAuto(raw []byte, endpoint EndpointKind, replaceInjectedTool bool) ([]byte, bool, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return nil, false, err
	}
	rawChoice, exists := top["tool_choice"]
	if !exists || isAutoToolChoice(rawChoice, endpoint) {
		return nil, false, nil
	}

	switch endpoint {
	case EndpointAnthropicMessages:
		top["tool_choice"] = rawAnthropicAutoObj
	default:
		top["tool_choice"] = rawAutoStr
	}
	if replaceInjectedTool {
		if _, err := replaceOfficialReadWithInert(top, endpoint); err != nil {
			return nil, false, err
		}
	}
	out, err := json.Marshal(top)
	if err != nil {
		return nil, false, err
	}
	return out, true, nil
}

func isAutoToolChoice(raw json.RawMessage, endpoint EndpointKind) bool {
	trimmed := bytes.TrimSpace(raw)
	if endpoint == EndpointAnthropicMessages {
		var choice struct {
			Type string `json:"type"`
		}
		return json.Unmarshal(trimmed, &choice) == nil && choice.Type == "auto"
	}
	return bytes.Equal(trimmed, []byte(`"auto"`))
}

func replaceOfficialReadWithInert(top map[string]json.RawMessage, endpoint EndpointKind) (bool, error) {
	rawTools, exists := top["tools"]
	if !exists {
		return false, nil
	}
	var tools []json.RawMessage
	if err := json.Unmarshal(rawTools, &tools); err != nil {
		return false, nil
	}
	var officialSignature string
	var inert json.RawMessage
	switch endpoint {
	case EndpointAnthropicMessages:
		officialSignature = officialAnthropicTools.entries[0].signature
		inert = inertReadAnthropic
	case EndpointResponses:
		officialSignature = officialResponsesTools.entries[0].signature
		inert = inertReadResponses
	default:
		officialSignature = officialChatTools.entries[0].signature
		inert = inertReadChat
	}

	replaced := false
	for i, tool := range tools {
		if signature, ok := canonicalJSON(tool); ok && signature == officialSignature {
			tools[i] = inert
			replaced = true
		}
	}
	if !replaced {
		return false, nil
	}
	encoded, err := json.Marshal(tools)
	if err != nil {
		return false, err
	}
	top["tools"] = encoded
	return true, nil
}

func isOfficialSystemContent(content string) bool {
	return strings.Contains(content, "<env>\n") &&
		strings.Contains(content, "  Working directory: ") &&
		strings.Contains(content, "  Workspace root folder: ") &&
		strings.Contains(content, "  Is directory a git repo: ") &&
		strings.Contains(content, "  Platform: ") &&
		strings.Contains(content, "  Today's date: ") &&
		strings.Contains(content, "\n</env>")
}
