package protocol

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sync"
)

const (
	sseReaderBufSize = 32 * 1024
	maxSSELineBytes  = 8 * 1024 * 1024
)

var ErrSSELineTooLong = errors.New("upstream SSE line exceeds maximum size limit")

var readerPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(bytes.NewReader(nil), sseReaderBufSize)
	},
}

// AcquireSSEReader 从对象池获取复用缓冲读取器。
func AcquireSSEReader(r io.Reader) *bufio.Reader {
	br := readerPool.Get().(*bufio.Reader)
	br.Reset(r)
	return br
}

// ReleaseSSEReader 将缓冲读取器归还至对象池。
func ReleaseSSEReader(br *bufio.Reader) {
	if br == nil {
		return
	}
	br.Reset(bytes.NewReader(nil))
	readerPool.Put(br)
}

// ReadLine 读取单行（去除末尾 \r\n 或 \n），支持超大 Tool Call JSON 行并设有 8MB 安全上限。
func ReadLine(br *bufio.Reader) ([]byte, error) {
	slice, isPrefix, err := br.ReadLine()
	if err != nil {
		return nil, err
	}
	if !isPrefix {
		out := make([]byte, len(slice))
		copy(out, slice)
		return out, nil
	}

	var buf bytes.Buffer
	buf.Write(slice)
	for isPrefix {
		if buf.Len() > maxSSELineBytes {
			return nil, ErrSSELineTooLong
		}
		slice, isPrefix, err = br.ReadLine()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		buf.Write(slice)
	}
	return buf.Bytes(), nil
}

var (
	dataPrefix = []byte("data:")
	doneMarker = []byte("[DONE]")
	usageKey   = []byte(`"usage"`)
)

// IsSSEDone 判断一行是否为带可选 data: 前缀的 SSE 终止标记。
func IsSSEDone(line []byte) bool {
	trimmed := bytes.TrimSpace(line)
	if bytes.HasPrefix(trimmed, dataPrefix) {
		trimmed = bytes.TrimSpace(trimmed[len(dataPrefix):])
	}
	return bytes.Equal(trimmed, doneMarker)
}

// ParseSSEData 解析 SSE data: 行，返回有效 JSON 字节；对空行、注释行和 [DONE] 返回 nil。
func ParseSSEData(line []byte) []byte {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 || trimmed[0] == ':' {
		return nil
	}
	if bytes.HasPrefix(trimmed, dataPrefix) {
		trimmed = bytes.TrimSpace(trimmed[len(dataPrefix):])
	} else if bytes.HasPrefix(trimmed, []byte("event:")) || bytes.HasPrefix(trimmed, []byte("id:")) || bytes.HasPrefix(trimmed, []byte("retry:")) {
		return nil
	}
	if len(trimmed) == 0 || IsSSEDone(trimmed) {
		return nil
	}
	return trimmed
}

// ParseSSEObject 解析单行 SSE 为 JSON 字典对象。
func ParseSSEObject(line []byte) map[string]any {
	raw := ParseSSEData(line)
	if len(raw) == 0 {
		return nil
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil
	}
	return obj
}

// InspectFirstFrameError 检查首条非空 SSE 行是否包含内嵌的上游错误。
func InspectFirstFrameError(line []byte, retryAfter *int) *UpstreamError {
	raw := ParseSSEData(line)
	if len(raw) == 0 || raw[0] != '{' {
		return nil
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	return ErrorToException(parsed, retryAfter)
}

// UsageTokens 表示单次请求提取的输入与输出 Token 计数。
type UsageTokens struct {
	PromptTokens     uint64
	CompletionTokens uint64
}

// ExtractUsageFast 旁路快速提取 SSE 数据行中的 Token 用量（跳过不含 "usage" 的常规增量帧）。
func ExtractUsageFast(line []byte) (UsageTokens, bool) {
	if !bytes.Contains(line, usageKey) {
		return UsageTokens{}, false
	}
	raw := ParseSSEData(line)
	if len(raw) == 0 {
		return UsageTokens{}, false
	}

	var probe struct {
		Usage *usageFields `json:"usage"`
		// Anthropic message_start 嵌套在 message.usage，Responses completed 嵌套在 response.usage
		Message *struct {
			Usage *usageFields `json:"usage"`
		} `json:"message"`
		Response *struct {
			Usage *usageFields `json:"usage"`
		} `json:"response"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return UsageTokens{}, false
	}

	u := probe.Usage
	if u == nil && probe.Message != nil {
		u = probe.Message.Usage
	}
	if u == nil && probe.Response != nil {
		u = probe.Response.Usage
	}
	if u == nil {
		return UsageTokens{}, false
	}

	prompt := u.PromptTokens
	if prompt == 0 {
		prompt = u.InputTokens
	}
	comp := u.CompletionTokens
	if comp == 0 {
		comp = u.OutputTokens
	}
	if prompt == 0 && comp == 0 {
		return UsageTokens{}, false
	}
	return UsageTokens{
		PromptTokens:     prompt,
		CompletionTokens: comp,
	}, true
}

type usageFields struct {
	PromptTokens     uint64 `json:"prompt_tokens"`
	CompletionTokens uint64 `json:"completion_tokens"`
	InputTokens      uint64 `json:"input_tokens"`
	OutputTokens     uint64 `json:"output_tokens"`
}
