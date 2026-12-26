package protocol

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	freeTierMessage  = "OpenCode's free tier can only be used from within OpenCode"
	freeUsageMessage = "FreeUsageLimitError"
)

// ErrorKind 表示上游返回的标准化错误类别。
type ErrorKind string

const (
	ErrKindNone           ErrorKind = ""
	ErrKindFreeTier       ErrorKind = "free_tier"
	ErrKindFreeUsageLimit ErrorKind = "free_usage_limit"
	ErrKindRateLimit      ErrorKind = "rate_limit"
	ErrKindUpstream       ErrorKind = "upstream_error"
)

// UpstreamError 封装上游 HTTP 或流内返回的业务错误。
type UpstreamError struct {
	Kind       ErrorKind
	Message    string
	StatusCode int
	RetryAfter *int
	Payload    any
}

func (e *UpstreamError) Error() string {
	return e.Message
}

var knownErrorTypes = map[string]struct{}{
	"FreeTierError":        {},
	"FreeUsageLimitError":  {},
	"RateLimitError":       {},
	"GoUsageLimitError":    {},
	"BlackUsageLimitError": {},
	"BudgetLimitError":     {},
}

var quotaCodes = map[string]struct{}{
	"insufficient_quota":   {},
	"usage_not_included":   {},
	"billing_error":        {},
	"gousagelimiterror":    {},
	"budgetlimiterror":     {},
	"freeusagelimiterror":  {},
	"creditlimitexceeded":  {},
	"blackusagelimiterror": {},
	"freelimiterror":       {},
}

var quotaTextRe = regexp.MustCompile(`(?i)insufficient[-_\s]?(?:quota|balance)|quota[-_\s]?exceeded|budget exceeded|usage limit|limit exhausted|package has expired|plan does not yet include`)

// ExtractErrorObject 从任意嵌套 JSON 值中递归提取错误对象（上限深度 10）。
func ExtractErrorObject(val any) map[string]any {
	return extractErrorDepth(val, 0)
}

func extractErrorDepth(val any, depth int) map[string]any {
	if depth > 10 || val == nil {
		return nil
	}
	switch v := val.(type) {
	case map[string]any:
		if errField, ok := v["error"]; ok {
			if message, ok := errField.(string); ok {
				if recognized := errorFromMessage(message); recognized != nil {
					return recognized
				}
			}
			if errMap, ok := errField.(map[string]any); ok {
				if _, hasType := errMap["type"].(string); hasType {
					return errMap
				}
				if message, ok := errMap["message"].(string); ok {
					if recognized := errorFromMessage(message); recognized != nil {
						return recognized
					}
				}
				if nested := extractErrorDepth(errMap, depth+1); nested != nil {
					return nested
				}
			}
		}
		if t, ok := v["type"].(string); ok {
			if _, known := knownErrorTypes[t]; known {
				return v
			}
			if t == "error" || depth == 0 {
				if message, ok := v["message"].(string); ok {
					if recognized := errorFromMessage(message); recognized != nil {
						return recognized
					}
				}
			}
		} else if depth == 0 {
			if message, ok := v["message"].(string); ok {
				if recognized := errorFromMessage(message); recognized != nil {
					return recognized
				}
			}
		}
		for _, child := range v {
			if nested := extractErrorDepth(child, depth+1); nested != nil {
				return nested
			}
		}
	case []any:
		for _, item := range v {
			if nested := extractErrorDepth(item, depth+1); nested != nil {
				return nested
			}
		}
	case string:
		// 字符串猜测仅用于顶层非结构化错误，正文中的错误关键字不属于上游错误帧。
		if depth != 0 {
			return nil
		}
		if strings.Contains(v, freeTierMessage) {
			return map[string]any{"type": "FreeTierError", "message": v}
		}
		if strings.Contains(v, freeUsageMessage) {
			return map[string]any{"type": "FreeUsageLimitError", "message": v}
		}
	}
	return nil
}

func errorFromMessage(message string) map[string]any {
	if strings.Contains(message, freeTierMessage) {
		return map[string]any{"type": "FreeTierError", "message": message}
	}
	if strings.Contains(message, freeUsageMessage) {
		return map[string]any{"type": "FreeUsageLimitError", "message": message}
	}
	return nil
}

// ClassifyError 识别 JSON 解码后的值是否属于上游错误并返回分类。
func ClassifyError(val any) ErrorKind {
	errObj := ExtractErrorObject(val)
	if errObj == nil {
		return ErrKindNone
	}
	errType, _ := errObj["type"].(string)
	switch errType {
	case "FreeTierError":
		return ErrKindFreeTier
	case "FreeUsageLimitError", "GoUsageLimitError", "BlackUsageLimitError", "BudgetLimitError":
		return ErrKindFreeUsageLimit
	case "RateLimitError":
		return ErrKindRateLimit
	default:
		return ErrKindUpstream
	}
}

// ErrorToException 将已识别的错误结构转换为 *UpstreamError。
func ErrorToException(val any, retryAfter *int) *UpstreamError {
	kind := ClassifyError(val)
	if kind == ErrKindNone {
		return nil
	}
	msg := "Upstream returned an error."
	if errObj := ExtractErrorObject(val); errObj != nil {
		if m, ok := errObj["message"].(string); ok && m != "" {
			msg = m
		}
	}
	switch kind {
	case ErrKindFreeTier:
		return &UpstreamError{Kind: kind, Message: msg, StatusCode: http.StatusForbidden, Payload: val}
	case ErrKindFreeUsageLimit, ErrKindRateLimit:
		return &UpstreamError{Kind: kind, Message: msg, StatusCode: http.StatusTooManyRequests, RetryAfter: retryAfter, Payload: val}
	default:
		return &UpstreamError{Kind: ErrKindUpstream, Message: msg, StatusCode: http.StatusBadGateway, Payload: val}
	}
}

// IsQuota429 区分 HTTP 429 属于账户/IP 配额上限 ("quota") 还是瞬时速率限制 ("rate_limit")。
func IsQuota429(errorType string, payload any) bool {
	if _, ok := quotaCodes[strings.ToLower(strings.TrimSpace(errorType))]; ok {
		return true
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return false
	}
	text := string(raw)
	locs := quotaTextRe.FindAllStringIndex(text, -1)
	for _, loc := range locs {
		frag := strings.ToLower(text[loc[0]:loc[1]])
		prefixStart := loc[0] - 8
		if prefixStart < 0 {
			prefixStart = 0
		}
		prefix := strings.ToLower(text[prefixStart:loc[0]])
		if strings.HasPrefix(frag, "quota") && strings.HasSuffix(prefix, "token_") {
			continue
		}
		if strings.HasPrefix(frag, "limit exhausted") && strings.Contains(prefix, "rate") {
			continue
		}
		return true
	}
	return false
}

// Classify429Body 解析 HTTP 429 响应体与 Retry-After 头，返回 ("quota" | "rate_limit", retryAfter, payload)。
func Classify429Body(rawBody []byte, retryAfterHeader string, now time.Time) (string, *int, any) {
	retryAfter := ParseRetryAfter(retryAfterHeader, now)
	payload := DecodeErrorPayload(rawBody, "rate_limit", "Rate limit exceeded.")

	errType := "rate_limit"
	if m, ok := payload.(map[string]any); ok {
		if errObj, ok := m["error"].(map[string]any); ok {
			if t, ok := errObj["type"].(string); ok && t != "" {
				errType = t
			}
		}
	}
	category := "rate_limit"
	if IsQuota429(errType, payload) {
		category = "quota"
	}
	return category, retryAfter, payload
}

// DecodeErrorPayload 尝试把上游错误字节解析为 JSON，失败时回退为标准错误字典。
func DecodeErrorPayload(raw []byte, errType, defaultMsg string) any {
	if len(raw) > 0 {
		var parsed any
		if err := json.Unmarshal(raw, &parsed); err == nil && parsed != nil {
			return parsed
		}
	}
	msg := strings.TrimSpace(string(raw))
	if msg == "" {
		msg = defaultMsg
	}
	return map[string]any{
		"error": map[string]any{
			"type":    errType,
			"message": msg,
		},
	}
}

// ParseRetryAfter 解析 Retry-After 头（支持秒数与 HTTP-Date），上限封顶 24 小时。
func ParseRetryAfter(value string, now time.Time) *int {
	text := strings.TrimSpace(value)
	if text == "" {
		return nil
	}
	const maxSeconds = 24 * 3600
	if f, err := strconv.ParseFloat(text, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
		sec := int(f)
		if sec < 0 {
			sec = 0
		}
		if sec > maxSeconds {
			sec = maxSeconds
		}
		return &sec
	}
	when, err := http.ParseTime(text)
	if err != nil {
		return nil
	}
	sec := int(when.Sub(now).Seconds())
	if sec < 0 {
		sec = 0
	}
	if sec > maxSeconds {
		sec = maxSeconds
	}
	return &sec
}

// FormatUpstreamErrorResponse 将 UpstreamError 格式化为标准客户端 HTTP 错误响应参数。
func FormatUpstreamErrorResponse(err *UpstreamError) (status int, headers map[string]string, body map[string]any) {
	errType := "upstream_error"
	switch err.Kind {
	case ErrKindFreeTier:
		status = http.StatusForbidden
		errType = "free_tier_restricted"
	case ErrKindFreeUsageLimit:
		status = http.StatusTooManyRequests
		errType = "free_usage_limit"
	case ErrKindRateLimit:
		status = http.StatusTooManyRequests
		errType = "rate_limit"
	default:
		status = err.StatusCode
		if status <= 0 {
			status = http.StatusBadGateway
		}
	}
	headers = map[string]string{
		"X-Upstream-Error": string(err.Kind),
	}
	if err.RetryAfter != nil {
		headers["Retry-After"] = fmt.Sprintf("%d", *err.RetryAfter)
	}
	body = map[string]any{
		"error": map[string]any{
			"message": err.Message,
			"type":    errType,
			"code":    status,
		},
	}
	return status, headers, body
}
