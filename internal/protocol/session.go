package protocol

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// EndpointKind 标识兼容网关对外暴露的推理端点协议类型。
type EndpointKind string

const (
	EndpointChatCompletions   EndpointKind = "chat_completions"
	EndpointAnthropicMessages EndpointKind = "anthropic_messages"
	EndpointResponses         EndpointKind = "responses"
)

const base62Chars = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// IsValidSessionID 校验 OpenCode 会话 ID 格式 (^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$)。
func IsValidSessionID(s string) bool {
	if len(s) != 30 || s[:4] != "ses_" {
		return false
	}
	for i := 4; i < 16; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	for i := 16; i < 30; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) {
			return false
		}
	}
	return true
}

// IsValidMessageID 校验 OpenCode 请求关联 ID 格式 (^msg_[0-9a-f]{12}[0-9A-Za-z]{14}$)。
func IsValidMessageID(s string) bool {
	return strings.HasPrefix(s, "msg_") && IsValidSessionID("ses_"+strings.TrimPrefix(s, "msg_"))
}

// GenerateMessageID 为单个上游请求生成唯一关联 ID。
func GenerateMessageID() string {
	var entropy [20]byte
	_, _ = rand.Read(entropy[:])
	for i := 6; i < len(entropy); i++ {
		entropy[i] = base62Chars[int(entropy[i])%len(base62Chars)]
	}
	return "msg_" + hex.EncodeToString(entropy[:6]) + string(entropy[6:])
}

// GenerateSessionID 生成符合 OpenCode 编码规范的 30 位会话 ID。
func GenerateSessionID(seed string, timestampMs int64) string {
	if timestampMs <= 0 {
		timestampMs = time.Now().UnixMilli()
	}
	current := (uint64(timestampMs) * 0x1000) | 1
	val := (^current) & 0xFFFFFFFFFFFF

	var buf [30]byte
	copy(buf[0:4], "ses_")
	hexStr := fmt.Sprintf("%012x", val)
	copy(buf[4:16], hexStr)

	effectiveSeed := seed
	if effectiveSeed == "" {
		var rnd [16]byte
		_, _ = rand.Read(rnd[:])
		effectiveSeed = hex.EncodeToString(rnd[:])
	}
	digest := sha256.Sum256([]byte(effectiveSeed + ":opencode_free_session"))
	for i := 0; i < 14; i++ {
		buf[16+i] = base62Chars[int(digest[i])%62]
	}
	return string(buf[:])
}

// UserAgent 构造 OpenCode 客户端标准 User-Agent。
func UserAgent(channel, version, clientName string) string {
	if channel == "" {
		channel = "latest"
	}
	if version == "" {
		version = "2.5.1"
	}
	if clientName == "" {
		clientName = "cli"
	}
	return fmt.Sprintf("opencode/%s/%s/%s", channel, version, clientName)
}

// BumpedUserAgent 递增次版本号用于 HTTP 426 自愈重试。
func BumpedUserAgent(channel, version, clientName string) string {
	parts := strings.Split(version, ".")
	if len(parts) >= 2 {
		major, err1 := strconv.Atoi(parts[0])
		minor, err2 := strconv.Atoi(parts[1])
		if err1 == nil && err2 == nil {
			return UserAgent(channel, fmt.Sprintf("%d.%d.0", major, minor+1), clientName)
		}
	}
	return UserAgent(channel, version, clientName)
}

// FreeHeaders 按指定会话参数生成 OpenCode v2 协议请求头。
func FreeHeaders(sessionID, projectID, affinityID, parentID, channel, version, clientName string) (http.Header, string) {
	if !IsValidSessionID(sessionID) {
		sessionID = GenerateSessionID("", 0)
	}
	if !IsValidSessionID(affinityID) {
		affinityID = sessionID
	}
	if clientName == "" {
		clientName = "cli"
	}
	if projectID == "" || hasCRLF(projectID) {
		projectID = "global"
	}

	h := make(http.Header, 12)
	h.Set("Content-Type", "application/json")
	h.Set("Accept", "text/event-stream")
	h.Set("Authorization", "Bearer public")
	h.Set("User-Agent", UserAgent(channel, version, clientName))
	h.Set("x-opencode-client", clientName)
	h.Set("x-opencode-session", affinityID)
	h.Set("x-opencode-session-id", sessionID)
	h.Set("x-opencode-request", GenerateMessageID())
	h.Set("x-session-affinity", affinityID)
	h.Set("x-session-id", affinityID)
	if IsValidSessionID(parentID) {
		h.Set("x-opencode-parent-session-id", parentID)
		h.Set("x-parent-session-id", parentID)
	}
	h.Set("x-opencode-project", projectID)
	return h, affinityID
}

// SessionIDFromHeaders 从请求头中提取首个合法的会话 ID。
func SessionIDFromHeaders(in http.Header) string {
	return firstValidSessionHeader(in,
		"x-opencode-session",
		"x-opencode-session-id",
		"x-session-affinity",
		"x-session-id",
	)
}

// IsOpenCodeSDKUserAgent 识别官方 OpenCode 或官方 AI SDK 在 Bun 中构造的请求。
func IsOpenCodeSDKUserAgent(userAgent string) bool {
	ua := strings.ToLower(userAgent)
	return (strings.HasPrefix(ua, "opencode/") || strings.HasPrefix(ua, "ai-sdk/")) &&
		strings.Contains(ua, " runtime/bun/")
}

// BuildUpstreamHeaders 根据下游请求头与端点类型构造安全的上游请求头，并返回亲和会话 ID。
func BuildUpstreamHeaders(in http.Header, endpoint EndpointKind, channel, version, clientName string) (http.Header, string) {
	ownSession := firstValidSessionHeader(in, "x-opencode-session-id")
	affinity := firstValidSessionHeader(in, "x-opencode-session", "x-session-affinity", "x-session-id")
	parent := firstValidSessionHeader(in, "x-opencode-parent-session-id", "x-parent-session-id")
	if ownSession == "" {
		ownSession = affinity
		if ownSession == "" {
			ownSession = SessionIDFromHeaders(in)
		}
	}

	projectID := ""
	if in != nil {
		rawProj := in.Get("x-opencode-project")
		if rawProj != "" && !hasCRLF(rawProj) {
			projectID = rawProj
		}
	}

	headers, resolvedAffinity := FreeHeaders(ownSession, projectID, affinity, parent, channel, version, clientName)

	if in != nil {
		if ua := strings.TrimSpace(in.Get("User-Agent")); IsOpenCodeSDKUserAgent(ua) && !hasCRLF(ua) {
			headers.Set("User-Agent", ua)
		}
		if requestID := in.Get("x-opencode-request"); IsValidMessageID(requestID) {
			headers.Set("x-opencode-request", requestID)
		}
	}

	if endpoint == EndpointAnthropicMessages {
		headers.Set("x-api-key", "public")
		antVer := ""
		if in != nil {
			antVer = in.Get("anthropic-version")
		}
		if antVer == "" || hasCRLF(antVer) {
			antVer = "2023-06-01"
		}
		headers.Set("anthropic-version", antVer)

		for k, vals := range in {
			lower := strings.ToLower(k)
			if strings.HasPrefix(lower, "anthropic-") && lower != "anthropic-version" && len(vals) > 0 {
				v := vals[0]
				if !hasCRLF(v) {
					headers.Set(lower, v)
				}
			}
		}
	}

	return headers, resolvedAffinity
}

func firstValidSessionHeader(in http.Header, keys ...string) string {
	if in == nil {
		return ""
	}
	for _, k := range keys {
		v := in.Get(k)
		if IsValidSessionID(v) {
			return v
		}
	}
	return ""
}

func hasCRLF(s string) bool {
	return strings.ContainsAny(s, "\r\n")
}
