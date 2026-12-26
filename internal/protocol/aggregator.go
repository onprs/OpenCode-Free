package protocol

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// ExtractUsageFromMap 从聚合完成的 JSON map 中提取 Token 用量。
func ExtractUsageFromMap(assembled map[string]any) UsageTokens {
	uMap, ok := assembled["usage"].(map[string]any)
	if !ok || uMap == nil {
		return UsageTokens{}
	}
	prompt := toUint64(uMap["prompt_tokens"])
	if prompt == 0 {
		prompt = toUint64(uMap["input_tokens"])
	}
	comp := toUint64(uMap["completion_tokens"])
	if comp == 0 {
		comp = toUint64(uMap["output_tokens"])
	}
	return UsageTokens{PromptTokens: prompt, CompletionTokens: comp}
}

func toUint64(v any) uint64 {
	switch n := v.(type) {
	case float64:
		if n > 0 {
			return uint64(n)
		}
	case int:
		if n > 0 {
			return uint64(n)
		}
	case int64:
		if n > 0 {
			return uint64(n)
		}
	case uint64:
		return n
	}
	return 0
}

type toolCallEntry struct {
	ID   string
	Type string
	Name strings.Builder
	Args strings.Builder
}

// CollectChatCompletion 将上游 OpenAI Chat SSE 流聚合为单次非流式响应对象。
func CollectChatCompletion(r io.Reader, fallbackModel string, retryAfter *int) (map[string]any, error) {
	br := AcquireSSEReader(r)
	defer ReleaseSSEReader(br)

	now := time.Now().Unix()
	id := fmt.Sprintf("chatcmpl-opencode-%d", now)
	created := any(now)
	model := fallbackModel
	var usage map[string]any

	type choiceState struct {
		contentBuf       strings.Builder
		reasoningBuf     strings.Builder
		refusalBuf       strings.Builder
		reasoningDetails []any
		toolCalls        map[int]*toolCallEntry
		finishReason     string
	}
	// 每个 choice.index 都有独立状态，避免多候选流相互串联。
	choiceStates := make(map[int]*choiceState)
	sawDone := false

	for {
		line, err := ReadLine(br)
		if len(line) > 0 {
			if IsSSEDone(line) {
				sawDone = true
			}
			if payload := ParseSSEObject(line); payload != nil {
				if upErr := ErrorToException(payload, retryAfter); upErr != nil {
					return nil, upErr
				}
				if s, ok := payload["id"].(string); ok && s != "" {
					id = s
				}
				if c, ok := payload["created"]; ok && c != nil {
					created = c
				}
				if m, ok := payload["model"].(string); ok && m != "" {
					model = m
				}
				if u, ok := payload["usage"].(map[string]any); ok {
					usage = u
				}
				if choices, ok := payload["choices"].([]any); ok {
					for _, ch := range choices {
						choice, ok := ch.(map[string]any)
						if !ok {
							continue
						}
						choiceIndex := intFromAny(choice["index"])
						state, exists := choiceStates[choiceIndex]
						if !exists {
							state = &choiceState{toolCalls: make(map[int]*toolCallEntry)}
							choiceStates[choiceIndex] = state
						}
						delta, ok := choice["delta"].(map[string]any)
						if !ok {
							delta, _ = choice["message"].(map[string]any)
						}
						if delta != nil {
							switch content := delta["content"].(type) {
							case string:
								state.contentBuf.WriteString(content)
							case []any:
								for _, p := range content {
									if pm, ok := p.(map[string]any); ok {
										if txt, ok := pm["text"].(string); ok {
											state.contentBuf.WriteString(txt)
										}
									}
								}
							}

							if rc, ok := delta["reasoning_content"].(string); ok && rc != "" {
								state.reasoningBuf.WriteString(rc)
							} else if r2, ok := delta["reasoning"].(string); ok && r2 != "" {
								state.reasoningBuf.WriteString(r2)
							}

							if details, ok := delta["reasoning_details"].([]any); ok {
								for _, d := range details {
									dm, ok := d.(map[string]any)
									if !ok {
										continue
									}
									state.reasoningDetails = append(state.reasoningDetails, dm)
									if dt, ok := dm["text"].(string); ok {
										state.reasoningBuf.WriteString(dt)
									}
								}
							}

							if ref, ok := delta["refusal"].(string); ok {
								state.refusalBuf.WriteString(ref)
							}

							if tcs, ok := delta["tool_calls"].([]any); ok {
								for pos, rawTC := range tcs {
									tc, ok := rawTC.(map[string]any)
									if !ok {
										continue
									}
									idx := 0
									if fIdx, ok := tc["index"].(float64); ok {
										idx = int(fIdx)
									} else if len(tcs) > 1 {
										idx = pos
									}
									entry, exists := state.toolCalls[idx]
									if !exists {
										tcID, _ := tc["id"].(string)
										tcType, _ := tc["type"].(string)
										if tcType == "" {
											tcType = "function"
										}
										entry = &toolCallEntry{ID: tcID, Type: tcType}
										state.toolCalls[idx] = entry
									} else {
										if tcID, ok := tc["id"].(string); ok && tcID != "" {
											entry.ID = tcID
										}
										if tcType, ok := tc["type"].(string); ok && tcType != "" {
											entry.Type = tcType
										}
									}
									if fn, ok := tc["function"].(map[string]any); ok {
										if fnName, ok := fn["name"].(string); ok {
											entry.Name.WriteString(fnName)
										}
										if fnArgs, ok := fn["arguments"].(string); ok {
											entry.Args.WriteString(fnArgs)
										}
									}
								}
							}
						}
						if fr, ok := choice["finish_reason"].(string); ok && fr != "" {
							state.finishReason = fr
						}
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
	}

	// 收到 DONE 时允许空完成流；否则所有出现过的候选都必须有终止原因。
	allChoicesFinished := len(choiceStates) > 0
	for _, state := range choiceStates {
		if state.finishReason == "" {
			allChoicesFinished = false
			break
		}
	}
	if !sawDone && !allChoicesFinished {
		return nil, io.ErrUnexpectedEOF
	}

	// DONE 空完成流保留一个默认候选，维持非流式响应结构。
	if len(choiceStates) == 0 {
		choiceStates[0] = &choiceState{toolCalls: make(map[int]*toolCallEntry)}
	}
	choiceIndices := make([]int, 0, len(choiceStates))
	for idx := range choiceStates {
		choiceIndices = append(choiceIndices, idx)
	}
	sort.Ints(choiceIndices)
	choicesOut := make([]map[string]any, 0, len(choiceIndices))
	for _, choiceIndex := range choiceIndices {
		state := choiceStates[choiceIndex]
		message := map[string]any{
			"role":    "assistant",
			"content": state.contentBuf.String(),
		}
		if state.reasoningBuf.Len() > 0 {
			message["reasoning_content"] = state.reasoningBuf.String()
		}
		if len(state.reasoningDetails) > 0 {
			message["reasoning_details"] = state.reasoningDetails
		}
		if state.refusalBuf.Len() > 0 {
			message["refusal"] = state.refusalBuf.String()
		}
		if len(state.toolCalls) > 0 {
			indices := make([]int, 0, len(state.toolCalls))
			for idx := range state.toolCalls {
				indices = append(indices, idx)
			}
			sort.Ints(indices)
			tcOut := make([]map[string]any, 0, len(indices))
			for _, idx := range indices {
				e := state.toolCalls[idx]
				tcOut = append(tcOut, map[string]any{
					"id":   e.ID,
					"type": e.Type,
					"function": map[string]any{
						"name":      e.Name.String(),
						"arguments": e.Args.String(),
					},
				})
			}
			message["tool_calls"] = tcOut
		}
		finishReason := state.finishReason
		if finishReason == "" {
			finishReason = "stop"
		}
		choicesOut = append(choicesOut, map[string]any{
			"index":         choiceIndex,
			"message":       message,
			"finish_reason": finishReason,
		})
	}

	result := map[string]any{
		"id":      id,
		"object":  "chat.completion",
		"created": created,
		"model":   model,
		"choices": choicesOut,
	}
	if usage != nil {
		result["usage"] = usage
	}
	return result, nil
}

type anthropicBlockState struct {
	raw          map[string]any
	textBuf      strings.Builder
	thinkingBuf  strings.Builder
	signatureBuf strings.Builder
	inputJSONBuf strings.Builder
	flushed      bool
}

func (b *anthropicBlockState) finalize() map[string]any {
	if !b.flushed {
		if b.textBuf.Len() > 0 {
			prev, _ := b.raw["text"].(string)
			b.raw["text"] = prev + b.textBuf.String()
			b.textBuf.Reset()
		}
		if b.thinkingBuf.Len() > 0 {
			prev, _ := b.raw["thinking"].(string)
			b.raw["thinking"] = prev + b.thinkingBuf.String()
			b.thinkingBuf.Reset()
		}
		if b.signatureBuf.Len() > 0 {
			prev, _ := b.raw["signature"].(string)
			b.raw["signature"] = prev + b.signatureBuf.String()
			b.signatureBuf.Reset()
		}
		if bType, _ := b.raw["type"].(string); bType == "tool_use" && b.inputJSONBuf.Len() > 0 {
			var parsed any
			if err := json.Unmarshal([]byte(b.inputJSONBuf.String()), &parsed); err == nil {
				b.raw["input"] = parsed
			} else {
				b.raw["input"] = map[string]any{}
			}
			b.inputJSONBuf.Reset()
		}
		b.flushed = true
	}
	return b.raw
}

// CollectAnthropicMessage 将上游 Anthropic Messages SSE 流聚合为单次非流式响应对象。
func CollectAnthropicMessage(r io.Reader, fallbackModel string, retryAfter *int) (map[string]any, error) {
	br := AcquireSSEReader(r)
	defer ReleaseSSEReader(br)

	baseMsg := map[string]any{}
	var baseContent []any
	usage := map[string]any{}
	var stopReason any
	var stopSequence any
	blocks := make(map[int]*anthropicBlockState)
	sawMessageStop := false

	for {
		line, err := ReadLine(br)
		if len(line) > 0 {
			if payload := ParseSSEObject(line); payload != nil {
				if upErr := ErrorToException(payload, retryAfter); upErr != nil {
					return nil, upErr
				}
				evType, _ := payload["type"].(string)
				switch evType {
				case "message_start":
					if msg, ok := payload["message"].(map[string]any); ok {
						baseMsg = msg
						if c, ok := msg["content"].([]any); ok {
							baseContent = c
						}
						if u, ok := msg["usage"].(map[string]any); ok {
							for k, v := range u {
								usage[k] = v
							}
						}
					}
				case "content_block_start":
					idx := intFromAny(payload["index"])
					if cb, ok := payload["content_block"].(map[string]any); ok {
						cloned := make(map[string]any, len(cb))
						for k, v := range cb {
							cloned[k] = v
						}
						blocks[idx] = &anthropicBlockState{raw: cloned}
					}
				case "content_block_delta":
					idx := intFromAny(payload["index"])
					bState := blocks[idx]
					delta, ok := payload["delta"].(map[string]any)
					if bState != nil && ok {
						dType, _ := delta["type"].(string)
						switch dType {
						case "text_delta":
							if t, ok := delta["text"].(string); ok {
								bState.textBuf.WriteString(t)
							}
						case "input_json_delta":
							if pj, ok := delta["partial_json"].(string); ok {
								bState.inputJSONBuf.WriteString(pj)
							}
						case "thinking_delta":
							if th, ok := delta["thinking"].(string); ok {
								bState.thinkingBuf.WriteString(th)
							}
						case "signature_delta":
							if sig, ok := delta["signature"].(string); ok {
								bState.signatureBuf.WriteString(sig)
							}
						case "citations_delta":
							if cit, exists := delta["citation"]; exists && cit != nil {
								cits, _ := bState.raw["citations"].([]any)
								bState.raw["citations"] = append(cits, cit)
							}
						}
					}
				case "content_block_stop":
					idx := intFromAny(payload["index"])
					if bState := blocks[idx]; bState != nil {
						bState.finalize()
					}
				case "message_delta":
					if delta, ok := payload["delta"].(map[string]any); ok {
						if sr, exists := delta["stop_reason"]; exists && sr != nil {
							stopReason = sr
						}
						if ss, exists := delta["stop_sequence"]; exists && ss != nil {
							stopSequence = ss
						}
					}
					if u, ok := payload["usage"].(map[string]any); ok {
						for k, v := range u {
							usage[k] = v
						}
					}
				case "message_stop":
					sawMessageStop = true
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
	}

	if !sawMessageStop {
		return nil, io.ErrUnexpectedEOF
	}

	var contentOut []any
	if len(blocks) > 0 {
		indices := make([]int, 0, len(blocks))
		for idx := range blocks {
			indices = append(indices, idx)
		}
		sort.Ints(indices)
		contentOut = make([]any, 0, len(indices))
		for _, idx := range indices {
			contentOut = append(contentOut, blocks[idx].finalize())
		}
	} else {
		contentOut = baseContent
		if contentOut == nil {
			contentOut = []any{}
		}
	}

	id, _ := baseMsg["id"].(string)
	if id == "" {
		id = fmt.Sprintf("msg_opencode_%d", time.Now().Unix())
	}
	model, _ := baseMsg["model"].(string)
	if model == "" {
		model = fallbackModel
	}
	if stopReason == nil {
		stopReason = baseMsg["stop_reason"]
	}
	if stopSequence == nil {
		stopSequence = baseMsg["stop_sequence"]
	}
	if len(usage) == 0 {
		if baseU, ok := baseMsg["usage"].(map[string]any); ok {
			usage = baseU
		}
	}

	return map[string]any{
		"id":            id,
		"type":          "message",
		"role":          "assistant",
		"model":         model,
		"content":       contentOut,
		"stop_reason":   stopReason,
		"stop_sequence": stopSequence,
		"usage":         usage,
	}, nil
}

// CollectResponsesAPI 将上游 OpenAI Responses SSE 流聚合为单次非流式响应对象。
func CollectResponsesAPI(r io.Reader, fallbackModel string, retryAfter *int) (map[string]any, error) {
	br := AcquireSSEReader(r)
	defer ReleaseSSEReader(br)

	var terminalResponse map[string]any
	for {
		line, err := ReadLine(br)
		if len(line) > 0 {
			if payload := ParseSSEObject(line); payload != nil {
				if upErr := ErrorToException(payload, retryAfter); upErr != nil {
					return nil, upErr
				}
				evType, _ := payload["type"].(string)
				switch evType {
				case "error", "response.failed":
					return nil, responsesAPIStreamError(payload)
				case "response.completed", "response.incomplete":
					if resp, ok := payload["response"].(map[string]any); ok {
						terminalResponse = resp
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
	}

	if terminalResponse != nil {
		return terminalResponse, nil
	}
	// 增量事件并不代表成功结束，缺少有效终止事件时不能合成 completed 响应。
	return nil, io.ErrUnexpectedEOF
}

// responsesAPIStreamError 将 Responses 终态错误事件转换为上游错误。
func responsesAPIStreamError(payload map[string]any) *UpstreamError {
	message := "Upstream returned an error."
	errorPayload := any(payload)
	source := payload
	if response, ok := payload["response"].(map[string]any); ok {
		source = response
		errorPayload = response
	}
	if errObj, ok := source["error"].(map[string]any); ok {
		if msg, ok := errObj["message"].(string); ok && msg != "" {
			message = msg
		}
	} else if msg, ok := source["message"].(string); ok && msg != "" {
		message = msg
	}
	return &UpstreamError{
		Kind:       ErrKindUpstream,
		Message:    message,
		StatusCode: 502,
		Payload:    errorPayload,
	}
}

func intFromAny(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	default:
		return 0
	}
}

// CollectorFunc 定义非流式响应聚合函数签名。
type CollectorFunc func(r io.Reader, fallbackModel string, retryAfter *int) (map[string]any, error)

// PeekStreamResult 保存首包嗅探通过后的前置原始字节、首条数据行及后续缓冲读取器。
type PeekStreamResult struct {
	Preface   []byte
	FirstData []byte
	Reader    *bufio.Reader
}

// PeekAndPrepareStream 读取至上游首条有效 data: 行以检测内嵌错误，同时保留其前面的 event: 等前置帧行。
func PeekAndPrepareStream(body io.Reader, retryAfter *int) (*PeekStreamResult, *UpstreamError, error) {
	br := AcquireSSEReader(body)
	var preface []byte
	for {
		line, err := ReadLine(br)
		if len(line) > 0 {
			if ParseSSEData(line) != nil || IsSSEDone(line) {
				if inspectErr := InspectFirstFrameError(line, retryAfter); inspectErr != nil {
					ReleaseSSEReader(br)
					return nil, inspectErr, nil
				}
				return &PeekStreamResult{
					Preface:   preface,
					FirstData: line,
					Reader:    br,
				}, nil, nil
			}
			preface = append(preface, line...)
			preface = append(preface, '\n')
		} else if err == nil && len(preface) > 0 {
			preface = append(preface, '\n')
		}
		if err != nil {
			ReleaseSSEReader(br)
			if errors.Is(err, io.EOF) {
				return nil, nil, io.ErrUnexpectedEOF
			}
			return nil, nil, err
		}
	}
}
