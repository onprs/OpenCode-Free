package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/onprs/OpenCode-Free/internal/catalog"
	"github.com/onprs/OpenCode-Free/internal/config"
	"github.com/onprs/OpenCode-Free/internal/egress"
	"github.com/onprs/OpenCode-Free/internal/protocol"
	"github.com/onprs/OpenCode-Free/internal/store"
)

// Handler 编排请求整形、智能出口分配、426/429 自愈故障切换、SSE 流透传与非流式聚合。
type Handler struct {
	cfg     *config.Config
	catalog *catalog.Discovery
	egress  *egress.Manager
	store   *store.Store
	logger  *slog.Logger
}

// NewHandler 创建上游代理处理器。
func NewHandler(cfg *config.Config, cat *catalog.Discovery, eg *egress.Manager, st *store.Store, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		cfg:     cfg,
		catalog: cat,
		egress:  eg,
		store:   st,
		logger:  logger,
	}
}

// ServeChatCompletions 处理 POST /v1/chat/completions。
func (h *Handler) ServeChatCompletions(w http.ResponseWriter, r *http.Request) {
	h.forward(w, r, protocol.EndpointChatCompletions, h.cfg.ChatCompletionsURL, protocol.CollectChatCompletion)
}

// ServeAnthropicMessages 处理 POST /v1/messages。
func (h *Handler) ServeAnthropicMessages(w http.ResponseWriter, r *http.Request) {
	h.forward(w, r, protocol.EndpointAnthropicMessages, h.cfg.AnthropicMessagesURL, protocol.CollectAnthropicMessage)
}

// ServeResponses 处理 POST /v1/responses。
func (h *Handler) ServeResponses(w http.ResponseWriter, r *http.Request) {
	h.forward(w, r, protocol.EndpointResponses, h.cfg.ResponsesURL, protocol.CollectResponsesAPI)
}

func (h *Handler) forward(
	w http.ResponseWriter,
	r *http.Request,
	endpoint protocol.EndpointKind,
	targetURL string,
	collector protocol.CollectorFunc,
) {
	startTime := time.Now()

	if cl := r.Header.Get("Content-Length"); cl != "" {
		if n, err := strconv.ParseInt(cl, 10, 64); err == nil && n > h.cfg.MaxBodyBytes {
			writeJSON(w, http.StatusRequestEntityTooLarge, nil, map[string]any{
				"error": map[string]any{
					"message": "Request body too large",
					"type":    "invalid_request_error",
					"code":    http.StatusRequestEntityTooLarge,
				},
			})
			return
		}
	}

	limitedBody := http.MaxBytesReader(w, r.Body, h.cfg.MaxBodyBytes)
	rawBody, err := io.ReadAll(limitedBody)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, nil, map[string]any{
				"error": map[string]any{
					"message": "Request body too large",
					"type":    "invalid_request_error",
					"code":    http.StatusRequestEntityTooLarge,
				},
			})
			return
		}
		writeJSON(w, http.StatusBadRequest, nil, map[string]any{
			"error": map[string]any{
				"message": "Failed reading request body",
				"type":    "invalid_request_error",
				"code":    http.StatusBadRequest,
			},
		})
		return
	}

	var shaped *protocol.ShapedRequest
	if protocol.IsOpenCodeSDKUserAgent(r.Header.Get("User-Agent")) {
		shaped, err = protocol.ShapeOpenCodeRequest(rawBody, endpoint, h.cfg.Workspace, h.catalog.ResolveModel)
	} else {
		shaped, err = protocol.ShapeRequest(rawBody, endpoint, h.cfg.Workspace, h.catalog.ResolveModel)
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, nil, map[string]any{
			"error": map[string]any{
				"message": err.Error(),
				"type":    "invalid_request_error",
				"code":    http.StatusBadRequest,
			},
		})
		return
	}

	modelName := shaped.Model
	h.store.IncRequest(modelName, string(endpoint))

	headers, affinityID := protocol.BuildUpstreamHeaders(
		r.Header,
		endpoint,
		h.cfg.ClientChannel,
		h.cfg.ClientVersion,
		h.cfg.ClientName,
	)

	reqCtx, cancel := context.WithTimeout(r.Context(), h.cfg.StreamTimeout)
	defer cancel()

	excluded := make(map[string]struct{})
	attemptedRotation := false
	attemptedVersionBump := false
	attemptedToolChoiceFallback := false
	requestBody := shaped.Body
	failoverShifts := 0
	const maxFailoverShifts = 3

	type pendingRateLimit struct {
		node       *egress.Node
		category   string
		retryAfter *int
	}
	var pendingRateLimits []pendingRateLimit

	// 延迟隔离：429 只先排除当前请求的节点，等备用出口成功后才提交节点隔离，
	// 若所有出口均返回 429 则不隔离节点，避免请求契约问题造成误隔离。
	recoverRateLimit := func(hitNode *egress.Node, category string, retryAfter *int, source string) bool {
		pendingRateLimits = append(pendingRateLimits, pendingRateLimit{
			node:       hitNode,
			category:   category,
			retryAfter: retryAfter,
		})
		excluded[hitNode.ID] = struct{}{}

		if failoverShifts < maxFailoverShifts && h.egress.HasAlternateHealthyNode(excluded) {
			failoverShifts++
			h.logger.Warn("当前出口命中 429，切换备用出口验证", "node", hitNode.ID, "category", category, "model", modelName, "source", source)
			return true
		}

		if !attemptedRotation && h.cfg.RotateOn429 && h.egress.CanRotateWARP() {
			attemptedRotation = true
			h.logger.Warn("上游返回 429，触发公网 IP 轮换并准备重试", "category", category, "model", modelName, "source", source)
			if _, rotated, _ := h.egress.TriggerRotation(reqCtx, "upstream_429_"+category, false); rotated {
				pendingRateLimits = nil
				clear(excluded)
				return true
			}
		}

		if len(pendingRateLimits) > 1 {
			h.logger.Warn("多个出口均返回 429，疑似请求级假限流，暂不隔离节点", "attempts", len(pendingRateLimits), "category", category, "model", modelName, "source", source)
		} else {
			h.logger.Warn("429 未获得跨出口成功验证，暂不隔离节点", "node", hitNode.ID, "category", category, "model", modelName, "source", source)
		}
		return false
	}

	for {
		lease, acqErr := h.egress.Acquire(affinityID, excluded)
		if acqErr != nil {
			h.store.IncFailed()
			writeJSON(w, http.StatusBadGateway, nil, map[string]any{
				"error": map[string]any{
					"message": "No healthy outbound route available.",
					"type":    "no_outbound_proxy",
					"code":    http.StatusBadGateway,
				},
			})
			return
		}

		upReq, reqErr := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, bytes.NewReader(requestBody))
		if reqErr != nil {
			lease.Release()
			h.store.IncFailed()
			writeJSON(w, http.StatusInternalServerError, nil, map[string]any{
				"error": map[string]any{
					"message": "Failed constructing upstream request.",
					"type":    "internal_error",
					"code":    http.StatusInternalServerError,
				},
			})
			return
		}
		upReq.Header = headers.Clone()

		resp, doErr := lease.Node.Client.Do(upReq)
		if doErr != nil {
			failedNode := lease.Node
			lease.Release()
			if reqCtx.Err() != nil {
				if r.Context().Err() != nil {
					return
				}
				h.store.IncFailed()
				writeJSON(w, http.StatusGatewayTimeout, nil, map[string]any{
					"error": map[string]any{
						"message": "Upstream request timed out.",
						"type":    "upstream_timeout",
						"code":    http.StatusGatewayTimeout,
					},
				})
				return
			}

			h.egress.ReportTransportError(failedNode)
			excluded[failedNode.ID] = struct{}{}

			if failoverShifts < maxFailoverShifts && h.egress.HasAlternateHealthyNode(excluded) {
				failoverShifts++
				h.logger.Warn("出口节点连接失败，自动切换备用出口重试", "failed_node", failedNode.ID, "shift", failoverShifts)
				continue
			}

			h.store.IncFailed()
			h.logger.Error("连接上游网关失败", "url", targetURL, "node", failedNode.ID, "error", doErr)
			writeJSON(w, http.StatusBadGateway, nil, map[string]any{
				"error": map[string]any{
					"message": "Failed connecting to upstream.",
					"type":    "upstream_connect_error",
					"code":    http.StatusBadGateway,
				},
			})
			return
		}

		// HTTP 426 客户端最低版本升级要求：自增次版本号单次自愈重试
		if resp.StatusCode == http.StatusUpgradeRequired && !attemptedVersionBump {
			_ = resp.Body.Close()
			lease.Release()
			attemptedVersionBump = true
			bumpedUA := protocol.BumpedUserAgent(h.cfg.ClientChannel, h.cfg.ClientVersion, h.cfg.ClientName)
			headers.Set("User-Agent", bumpedUA)
			h.logger.Warn("上游返回 HTTP 426，升级 User-Agent 重试", "user_agent", bumpedUA)
			continue
		}

		// HTTP 429 速率限制或每日配额耗尽：优先切换健康代理，其次触发 WARP 换 IP
		if resp.StatusCode == http.StatusTooManyRequests {
			errBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
			retryHdr := resp.Header.Get("Retry-After")
			_ = resp.Body.Close()

			hitNode := lease.Node
			// 必须在触发换 IP 之前释放租约，避免当前请求自身阻碍流排空检查
			lease.Release()

			category, retrySec, errPayload := protocol.Classify429Body(errBytes, retryHdr, time.Now())
			if recoverRateLimit(hitNode, category, retrySec, "http_429") {
				continue
			}

			h.store.IncRateLimited(modelName)
			respHeaders := map[string]string{"X-Rate-Limit-Reason": category}
			if retrySec != nil {
				respHeaders["Retry-After"] = strconv.Itoa(*retrySec)
			}
			writeJSON(w, http.StatusTooManyRequests, respHeaders, errPayload)
			return
		}

		// 其他非 2xx/3xx 错误处理
		if resp.StatusCode >= http.StatusBadRequest {
			errBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
			retrySec := protocol.ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
			statusCode := resp.StatusCode
			_ = resp.Body.Close()
			if statusCode == http.StatusBadRequest && !attemptedToolChoiceFallback && protocol.IsToolChoiceOnlyAutoError(errBytes) {
				fallbackBody, changed, fallbackErr := protocol.RelaxToolChoiceToAuto(requestBody, endpoint, shaped.InjectedCompatibilityTool)
				if fallbackErr == nil && changed {
					attemptedToolChoiceFallback = true
					requestBody = fallbackBody
					lease.Release()
					h.logger.Warn("上游模型仅支持 tool_choice=auto，自动降级并重试", "model", modelName, "endpoint", string(endpoint))
					continue
				}
				if fallbackErr != nil {
					h.logger.Warn("构造 tool_choice=auto 降级请求失败", "model", modelName, "error", fallbackErr)
				}
			}
			lease.Release()
			h.store.IncFailed()

			payload := protocol.DecodeErrorPayload(errBytes, "upstream_error", fmt.Sprintf("Upstream returned HTTP %d.", statusCode))
			if upErr := protocol.ErrorToException(payload, retrySec); upErr != nil && upErr.Kind != protocol.ErrKindUpstream {
				st, hdrs, formatted := protocol.FormatUpstreamErrorResponse(upErr)
				writeJSON(w, st, hdrs, formatted)
				return
			}
			// 未知 4xx（例如 400 prompt too long）保留上游原始状态码与错误详情
			writeJSON(w, statusCode, nil, payload)
			return
		}

		// HTTP 200：执行首帧预检，拦截内嵌在 SSE 首包的 FreeTierError / FreeUsageLimitError
		retrySec := protocol.ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		peekRes, firstFrameErr, readErr := protocol.PeekAndPrepareStream(resp.Body, retrySec)
		if firstFrameErr != nil {
			_ = resp.Body.Close()
			hitNode := lease.Node
			lease.Release()

			if firstFrameErr.Kind == protocol.ErrKindFreeUsageLimit || firstFrameErr.Kind == protocol.ErrKindRateLimit {
				cat := "rate_limit"
				if firstFrameErr.Kind == protocol.ErrKindFreeUsageLimit {
					cat = "quota"
				}
				if recoverRateLimit(hitNode, cat, firstFrameErr.RetryAfter, "sse_first_frame") {
					continue
				}
				h.store.IncRateLimited(modelName)
			} else {
				h.store.IncFailed()
			}

			st, hdrs, formatted := protocol.FormatUpstreamErrorResponse(firstFrameErr)
			writeJSON(w, st, hdrs, formatted)
			return
		}

		if readErr != nil {
			_ = resp.Body.Close()
			lease.Release()
			if r.Context().Err() != nil {
				return
			}
			h.store.IncFailed()
			status := http.StatusBadGateway
			msg := "Stream error from upstream."
			if errors.Is(readErr, io.ErrUnexpectedEOF) {
				msg = "Empty response from upstream."
			}
			if reqCtx.Err() != nil {
				status = http.StatusGatewayTimeout
				msg = "Upstream request timed out."
			}
			writeJSON(w, status, nil, map[string]any{
				"error": map[string]any{
					"message": msg,
					"code":    status,
				},
			})
			return
		}

		if len(pendingRateLimits) > 0 {
			confirmed := len(pendingRateLimits)
			for _, pending := range pendingRateLimits {
				h.egress.Report429(pending.node, pending.category, pending.retryAfter)
			}
			h.logger.Warn("备用出口请求成功，确认此前 429 并提交节点隔离", "confirmed_nodes", confirmed, "model", modelName)
			pendingRateLimits = nil
		}

		if shaped.ClientWantsStream {
			h.streamToClient(r, reqCtx, w, resp.Body, lease, peekRes, modelName, string(endpoint), startTime)
			return
		}

		h.aggregateToClient(r, reqCtx, w, resp.Body, lease, peekRes, collector, retrySec, modelName, string(endpoint), startTime)
		return
	}
}

type streamEndKind uint8

const (
	streamEndNone streamEndKind = iota
	streamEndSuccess
	streamEndFailure
)

func (h *Handler) streamToClient(
	r *http.Request,
	ctx context.Context,
	w http.ResponseWriter,
	upBody io.ReadCloser,
	lease *egress.Lease,
	peek *protocol.PeekStreamResult,
	modelName string,
	endpoint string,
	startTime time.Time,
) {
	h.store.AddActiveFlows(1)
	var latestUsage protocol.UsageTokens
	defer func() {
		h.store.AddActiveFlows(-1)
		protocol.ReleaseSSEReader(peek.Reader)
		_ = upBody.Close()
		lease.Release()
		h.store.ObserveDuration(modelName, endpoint, time.Since(startTime))
		h.store.RecordUsage(modelName, latestUsage.PromptTokens, latestUsage.CompletionTokens)
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	controller := http.NewResponseController(w)
	if deadline, ok := ctx.Deadline(); ok {
		if err := controller.SetWriteDeadline(deadline); err != nil {
			h.logger.Debug("当前响应写入器不支持写超时", "error", err)
		}
	}

	failureRecorded := false
	recordFailure := func() {
		if !failureRecorded {
			h.store.IncFailed()
			failureRecorded = true
		}
	}
	write := func(payload []byte) bool {
		clientAlreadyCanceled := r.Context().Err() != nil
		if _, err := w.Write(payload); err != nil {
			if !clientAlreadyCanceled {
				recordFailure()
			}
			return false
		}
		return true
	}
	_, canFlush := w.(http.Flusher)
	flush := func() bool {
		if !canFlush {
			return true
		}
		clientAlreadyCanceled := r.Context().Err() != nil
		if err := controller.Flush(); err != nil {
			if !clientAlreadyCanceled {
				recordFailure()
			}
			return false
		}
		return true
	}
	terminal, firstPayload := classifyStreamEnd(peek.FirstData)
	chatChoices := make(map[int]bool)
	if endpoint == string(protocol.EndpointChatCompletions) {
		recordChatChoiceFinishes(firstPayload, chatChoices)
	}

	if u, ok := protocol.ExtractUsageFast(peek.FirstData); ok {
		mergeUsage(&latestUsage, u)
	}
	if len(peek.Preface) > 0 && !write(peek.Preface) {
		return
	}
	if !write(peek.FirstData) || !write([]byte("\n")) {
		return
	}
	if peek.Reader.Buffered() == 0 && !flush() {
		return
	}

	newline := []byte("\n")
	for {
		line, err := protocol.ReadLine(peek.Reader)
		if len(line) > 0 {
			endKind, payload := classifyStreamEnd(line)
			if terminal == streamEndNone {
				terminal = endKind
			}
			if endpoint == string(protocol.EndpointChatCompletions) {
				recordChatChoiceFinishes(payload, chatChoices)
			}
			if u, ok := protocol.ExtractUsageFast(line); ok {
				mergeUsage(&latestUsage, u)
			}
			if !write(line) || !write(newline) {
				return
			}
		} else if err == nil {
			if !write(newline) {
				return
			}
			if !flush() {
				return
			}
		}
		if peek.Reader.Buffered() == 0 && !flush() {
			return
		}
		if err != nil {
			if terminal == streamEndNone && endpoint == string(protocol.EndpointChatCompletions) && allChatChoicesFinished(chatChoices) {
				terminal = streamEndSuccess
			}
			switch terminal {
			case streamEndSuccess:
				if !flush() {
					return
				}
				h.store.IncSuccess(modelName)
			case streamEndFailure:
				recordFailure()
			default:
				if r.Context().Err() == nil {
					recordFailure()
					h.logger.Warn("上游流在协议终止事件前中断", "model", modelName, "endpoint", endpoint, "error", err)
					if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
						_ = controller.SetWriteDeadline(time.Now().Add(5 * time.Second))
					}
					writeStreamError(w, endpoint)
				}
			}
			_ = flush()
			return
		}
	}
}

func classifyStreamEnd(line []byte) (streamEndKind, map[string]any) {
	trimmed := bytes.TrimSpace(line)
	if bytes.HasPrefix(trimmed, []byte("data:")) {
		trimmed = bytes.TrimSpace(trimmed[len("data:"):])
	}
	if bytes.Equal(trimmed, []byte("[DONE]")) {
		return streamEndSuccess, nil
	}
	payload := protocol.ParseSSEObject(line)
	if payload == nil {
		return streamEndNone, nil
	}
	eventType, _ := payload["type"].(string)
	switch eventType {
	case "message_stop", "response.completed", "response.incomplete":
		return streamEndSuccess, payload
	case "error", "response.failed":
		return streamEndFailure, payload
	default:
		return streamEndNone, payload
	}
}

func recordChatChoiceFinishes(payload map[string]any, states map[int]bool) {
	if payload == nil {
		return
	}
	choices, ok := payload["choices"].([]any)
	if !ok {
		return
	}
	for _, rawChoice := range choices {
		choice, ok := rawChoice.(map[string]any)
		if !ok {
			continue
		}
		index := 0
		if rawIndex, ok := choice["index"].(float64); ok {
			index = int(rawIndex)
		}
		if _, exists := states[index]; !exists {
			states[index] = false
		}
		if finishReason, ok := choice["finish_reason"].(string); ok && finishReason != "" {
			states[index] = true
		}
	}
}

func allChatChoicesFinished(states map[int]bool) bool {
	if len(states) == 0 {
		return false
	}
	for _, finished := range states {
		if !finished {
			return false
		}
	}
	return true
}

func writeStreamError(w http.ResponseWriter, endpoint string) {
	payload, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"message": "Upstream stream ended before completion.",
			"type":    "upstream_stream_error",
		},
	})
	if endpoint == string(protocol.EndpointAnthropicMessages) {
		_, _ = w.Write([]byte("event: error\n"))
	}
	_, _ = w.Write([]byte("data: "))
	_, _ = w.Write(payload)
	_, _ = w.Write([]byte("\n\n"))
}

func (h *Handler) aggregateToClient(
	r *http.Request,
	ctx context.Context,
	w http.ResponseWriter,
	upBody io.ReadCloser,
	lease *egress.Lease,
	peek *protocol.PeekStreamResult,
	collector protocol.CollectorFunc,
	retrySec *int,
	modelName string,
	endpoint string,
	startTime time.Time,
) {
	defer func() {
		protocol.ReleaseSSEReader(peek.Reader)
		_ = upBody.Close()
		lease.Release()
		h.store.ObserveDuration(modelName, endpoint, time.Since(startTime))
	}()

	var head bytes.Buffer
	if len(peek.Preface) > 0 {
		head.Write(peek.Preface)
	}
	head.Write(peek.FirstData)
	head.WriteByte('\n')

	combined := io.MultiReader(&head, peek.Reader)
	assembled, err := collector(combined, modelName, retrySec)

	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if ctx.Err() != nil {
			h.store.IncFailed()
			writeJSON(w, http.StatusGatewayTimeout, nil, map[string]any{
				"error": map[string]any{
					"message": "Upstream request timed out.",
					"type":    "upstream_timeout",
					"code":    http.StatusGatewayTimeout,
				},
			})
			return
		}
		var upErr *protocol.UpstreamError
		if errors.As(err, &upErr) {
			if upErr.Kind == protocol.ErrKindFreeUsageLimit || upErr.Kind == protocol.ErrKindRateLimit {
				h.store.IncRateLimited(modelName)
			} else {
				h.store.IncFailed()
			}
			st, hdrs, formatted := protocol.FormatUpstreamErrorResponse(upErr)
			writeJSON(w, st, hdrs, formatted)
			return
		}
		h.store.IncFailed()
		h.logger.Error("聚合非流式响应失败", "model", modelName, "error", err)
		writeJSON(w, http.StatusBadGateway, nil, map[string]any{
			"error": map[string]any{
				"message": "Failed assembling response.",
				"code":    http.StatusBadGateway,
			},
		})
		return
	}

	h.store.IncSuccess(modelName)
	u := protocol.ExtractUsageFromMap(assembled)
	h.store.RecordUsage(modelName, u.PromptTokens, u.CompletionTokens)

	writeJSON(w, http.StatusOK, nil, assembled)
}

func mergeUsage(dst *protocol.UsageTokens, src protocol.UsageTokens) {
	if src.PromptTokens > 0 {
		dst.PromptTokens = src.PromptTokens
	}
	if src.CompletionTokens > 0 {
		dst.CompletionTokens = src.CompletionTokens
	}
}

func writeJSON(w http.ResponseWriter, status int, extraHeaders map[string]string, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	for k, v := range extraHeaders {
		w.Header().Set(k, v)
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
