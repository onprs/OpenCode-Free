package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onprs/OpenCode-Free/internal/catalog"
	"github.com/onprs/OpenCode-Free/internal/config"
	"github.com/onprs/OpenCode-Free/internal/egress"
	"github.com/onprs/OpenCode-Free/internal/protocol"
	"github.com/onprs/OpenCode-Free/internal/store"
)

func TestClientCancellationDoesNotQuarantineProxy(t *testing.T) {
	started := make(chan struct{})
	var calls atomic.Int32
	finishProxy := make(chan struct{})
	proxyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-r.Context().Done():
		case <-finishProxy:
		}
	}))
	defer proxyServer.Close()
	defer close(finishProxy)

	cfg := &config.Config{
		ProxyList:            []string{proxyServer.URL},
		ChatCompletionsURL:   "http://upstream.invalid/v1/chat/completions",
		DefaultModel:         "big-pickle",
		StreamTimeout:        time.Minute,
		Workspace:            "/workspace",
		MaxBodyBytes:         1024 * 1024,
		RequireOutboundProxy: true,
	}
	manager, err := egress.NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cat := catalog.New("", cfg.DefaultModel, "", "", "", "", time.Minute, nil, nil)
	statistics := store.New("", nil)
	handler := NewHandler(cfg, cat, manager, statistics, nil)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"big-pickle","messages":[],"stream":true}`)).WithContext(ctx)
	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		handler.ServeChatCompletions(response, req)
		close(done)
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("上游HTTP代理未收到请求")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("取消后处理器未退出")
	}

	if calls.Load() != 1 {
		t.Fatalf("取消后发生了无意义重试，调用次数=%d", calls.Load())
	}
	if counters := statistics.Counters(); counters.SuccessfulRequests != 0 || counters.FailedRequests != 0 {
		t.Fatalf("响应头前客户端取消不应计入成功或失败：%+v", counters)
	}
	summaries := manager.Summaries()
	for _, summary := range summaries {
		if summary.Kind == egress.KindProxy && summary.State != egress.StateHealthy {
			t.Fatalf("客户端取消不应隔离代理节点：%+v", summary)
		}
	}
}

func TestToolChoiceAutoFallbackForRestrictedModel(t *testing.T) {
	var calls atomic.Int32
	var firstHasNone, firstHasOfficialRead atomic.Bool
	var secondHasAuto, secondHasInertRead atomic.Bool

	readDescription := func(body map[string]any) string {
		tools, _ := body["tools"].([]any)
		for _, item := range tools {
			tool, _ := item.(map[string]any)
			fn, _ := tool["function"].(map[string]any)
			if fn["name"] == "read" {
				desc, _ := fn["description"].(string)
				return desc
			}
		}
		return ""
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		switch calls.Add(1) {
		case 1:
			firstHasNone.Store(body["tool_choice"] == "none")
			firstHasOfficialRead.Store(strings.HasPrefix(readDescription(body), "Read a file or directory"))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"Upstream request failed: [invalid_request_error] only \"auto\" is supported for tool_choice."}}`))
		case 2:
			secondHasAuto.Store(body["tool_choice"] == "auto")
			secondHasInertRead.Store(strings.Contains(readDescription(body), "compatibility marker"))
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintln(w, `data: {"id":"fallback-1","choices":[{"delta":{"role":"assistant","content":"Hello "}}]}`)
			_, _ = fmt.Fprintln(w, `data: {"choices":[{"delta":{"content":"fallback"},"finish_reason":"stop"}]}`)
			_, _ = fmt.Fprintln(w, `data: {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":2}}`)
			_, _ = fmt.Fprintln(w, `data: [DONE]`)
		default:
			http.Error(w, "unexpected call", http.StatusInternalServerError)
		}
	}))
	defer upstream.Close()

	cfg := &config.Config{
		ChatCompletionsURL: upstream.URL,
		DefaultModel:       "big-pickle",
		StreamTimeout:      30 * time.Second,
		Workspace:          "/workspace",
		MaxBodyBytes:       1024 * 1024,
	}
	manager, err := egress.NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cat := catalog.New("", cfg.DefaultModel, "", "", "", "", time.Minute, nil, nil)
	statistics := store.New("", nil)
	handler := NewHandler(cfg, cat, manager, statistics, nil)

	raw := `{"model":"muse-ember-1.1-free","messages":[{"role":"user","content":"hi"}],"stream":false}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(raw))
	rec := httptest.NewRecorder()
	handler.ServeChatCompletions(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("fallback request failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if calls.Load() != 2 {
		t.Fatalf("expected one fallback retry, got %d calls", calls.Load())
	}
	if !firstHasNone.Load() || !firstHasOfficialRead.Load() {
		t.Fatalf("initial request shape unexpected: none=%v officialRead=%v", firstHasNone.Load(), firstHasOfficialRead.Load())
	}
	if !secondHasAuto.Load() || !secondHasInertRead.Load() {
		t.Fatalf("fallback request shape unexpected: auto=%v inertRead=%v", secondHasAuto.Load(), secondHasInertRead.Load())
	}
	if !strings.Contains(rec.Body.String(), "Hello fallback") {
		t.Fatalf("unexpected fallback content: %s", rec.Body.String())
	}
	counters := statistics.Counters()
	if counters.TotalRequests != 1 || counters.SuccessfulRequests != 1 || counters.FailedRequests != 0 {
		t.Fatalf("成功降级不应多计失败请求: %+v", counters)
	}
}

const testRateLimitBody = `{"error":{"type":"FreeUsageLimitError","message":"quota"}}`

func testNodeStates(manager *egress.Manager) map[egress.NodeKind]egress.NodeState {
	states := make(map[egress.NodeKind]egress.NodeState)
	for _, summary := range manager.Summaries() {
		states[summary.Kind] = summary.State
	}
	return states
}

func writeTestChatStream(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintln(w, `data: {"id":"confirm-ok","choices":[{"delta":{"role":"assistant","content":"Hello "}}]}`)
	_, _ = fmt.Fprintln(w, `data: {"choices":[{"delta":{"content":"after confirm"},"finish_reason":"stop"}]}`)
	_, _ = fmt.Fprintln(w, `data: {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":2}}`)
	_, _ = fmt.Fprintln(w, `data: [DONE]`)
}

func newRateLimitTestHandler(t *testing.T, proxyURLs []string, upstreamURL string, requireProxy, rotateOn429 bool) (*Handler, *egress.Manager, *store.Store) {
	t.Helper()
	cfg := &config.Config{
		ProxyList:            proxyURLs,
		ChatCompletionsURL:   upstreamURL,
		DefaultModel:         "big-pickle",
		StreamTimeout:        30 * time.Second,
		Workspace:            "/workspace",
		MaxBodyBytes:         1024 * 1024,
		RequireOutboundProxy: requireProxy,
		RotateOn429:          rotateOn429,
	}
	manager, err := egress.NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cat := catalog.New("", cfg.DefaultModel, "", "", "", "", time.Minute, nil, nil)
	stats := store.New("", nil)
	return NewHandler(cfg, cat, manager, stats, nil), manager, stats
}

func postTestChat(t *testing.T, handler *Handler) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"big-pickle","messages":[{"role":"user","content":"hi"}],"stream":false}`))
	rec := httptest.NewRecorder()
	handler.ServeChatCompletions(rec, req)
	return rec
}

func TestRateLimitQuarantineConfirmedByAlternateEgress(t *testing.T) {
	var proxyCalls, directCalls atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(testRateLimitBody))
	}))
	defer proxySrv.Close()
	directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		directCalls.Add(1)
		writeTestChatStream(w)
	}))
	defer directSrv.Close()

	handler, manager, stats := newRateLimitTestHandler(t, []string{proxySrv.URL}, directSrv.URL, false, false)
	rec := postTestChat(t, handler)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Hello after confirm") {
		t.Fatalf("alternate success should be returned: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if proxyCalls.Load() != 1 || directCalls.Load() != 1 {
		t.Fatalf("unexpected calls proxy=%d direct=%d", proxyCalls.Load(), directCalls.Load())
	}
	states := testNodeStates(manager)
	if states[egress.KindProxy] != egress.StateQuotaExhausted {
		t.Fatalf("confirmed proxy should be quarantined: %+v", states)
	}
	if states[egress.KindDirect] != egress.StateHealthy {
		t.Fatalf("direct node should stay healthy: %+v", states)
	}
	counters := stats.Counters()
	if counters.TotalRequests != 1 || counters.SuccessfulRequests != 1 || counters.FailedRequests != 0 {
		t.Fatalf("unexpected counters after confirmed fallback: %+v", counters)
	}
}

func TestAll429AcrossEgressesDoesNotQuarantine(t *testing.T) {
	var proxyCalls, directCalls atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(testRateLimitBody))
	}))
	defer proxySrv.Close()
	directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		directCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(testRateLimitBody))
	}))
	defer directSrv.Close()

	handler, manager, _ := newRateLimitTestHandler(t, []string{proxySrv.URL}, directSrv.URL, false, false)
	rec := postTestChat(t, handler)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 when all egresses are limited: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if proxyCalls.Load() != 1 || directCalls.Load() != 1 {
		t.Fatalf("expected both egresses to be tried: proxy=%d direct=%d", proxyCalls.Load(), directCalls.Load())
	}
	states := testNodeStates(manager)
	if states[egress.KindProxy] != egress.StateHealthy || states[egress.KindDirect] != egress.StateHealthy {
		t.Fatalf("unconfirmed 429 must not quarantine egresses: %+v", states)
	}
}

func TestSingleEgress429DoesNotQuarantine(t *testing.T) {
	var proxyCalls atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(testRateLimitBody))
	}))
	defer proxySrv.Close()

	handler, manager, _ := newRateLimitTestHandler(t, []string{proxySrv.URL}, "http://upstream.invalid/v1/chat/completions", true, false)
	rec := postTestChat(t, handler)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("single egress should return 429: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if proxyCalls.Load() != 1 {
		t.Fatalf("unexpected proxy calls=%d", proxyCalls.Load())
	}
	if states := testNodeStates(manager); states[egress.KindProxy] != egress.StateHealthy {
		t.Fatalf("unconfirmed single egress must stay healthy: %+v", states)
	}
}

func TestSSEFirstFrame429ConfirmedByAlternateEgress(t *testing.T) {
	var proxyCalls, directCalls atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, `data: {"error":{"type":"FreeUsageLimitError","message":"quota"}}`)
		_, _ = fmt.Fprintln(w)
	}))
	defer proxySrv.Close()
	directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		directCalls.Add(1)
		writeTestChatStream(w)
	}))
	defer directSrv.Close()

	handler, manager, _ := newRateLimitTestHandler(t, []string{proxySrv.URL}, directSrv.URL, false, false)
	rec := postTestChat(t, handler)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Hello after confirm") {
		t.Fatalf("SSE first-frame limit should fall back successfully: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if proxyCalls.Load() != 1 || directCalls.Load() != 1 {
		t.Fatalf("unexpected calls proxy=%d direct=%d", proxyCalls.Load(), directCalls.Load())
	}
	if states := testNodeStates(manager); states[egress.KindProxy] != egress.StateQuotaExhausted {
		t.Fatalf("confirmed SSE-limited proxy should be quarantined: %+v", states)
	}
}

type failingReader struct {
	err error
}

func (r failingReader) Read([]byte) (int, error) {
	return 0, r.err
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (w *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	w.deadline = deadline
	return nil
}

type failingIORecorder struct {
	*httptest.ResponseRecorder
	cancel    context.CancelFunc
	failFlush bool
}

func (w *failingIORecorder) Write(payload []byte) (int, error) {
	if w.failFlush {
		return w.ResponseRecorder.Write(payload)
	}
	w.cancel()
	return 0, errors.New("simulated write failure")
}

func (w *failingIORecorder) FlushError() error {
	if !w.failFlush {
		return nil
	}
	w.cancel()
	return errors.New("simulated flush failure")
}

func TestStreamToClientReportsTruncationAndSetsWriteDeadline(t *testing.T) {
	cfg := &config.Config{StreamTimeout: time.Minute}
	manager, err := egress.NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	statistics := store.New("", nil)
	handler := NewHandler(cfg, nil, manager, statistics, nil)
	lease, err := manager.Acquire("", nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	readFailure := errors.New("upstream reset")
	body := io.NopCloser(io.MultiReader(
		strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n"),
		failingReader{err: readFailure},
	))
	peek, firstFrameErr, readErr := protocol.PeekAndPrepareStream(body, nil)
	if firstFrameErr != nil || readErr != nil {
		t.Fatalf("预检流失败：firstFrameErr=%v readErr=%v", firstFrameErr, readErr)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	expectedDeadline, _ := ctx.Deadline()
	response := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	handler.streamToClient(request, ctx, response, body, lease, peek, "big-pickle", "chat_completions", time.Now())

	if response.deadline.IsZero() || !response.deadline.Equal(expectedDeadline) {
		t.Fatalf("未向下游写入器设置截止时间：got=%v want=%v", response.deadline, expectedDeadline)
	}
	if !strings.Contains(response.Body.String(), "upstream_stream_error") {
		t.Fatalf("截断流未返回错误事件：%s", response.Body.String())
	}
	counters := statistics.Counters()
	if counters.FailedRequests != 1 || counters.SuccessfulRequests != 0 {
		t.Fatalf("截断流统计错误：%+v", counters)
	}
}

func TestStreamToClientIgnoresClientCancellation(t *testing.T) {
	cfg := &config.Config{StreamTimeout: time.Minute}
	manager, err := egress.NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	statistics := store.New("", nil)
	handler := NewHandler(cfg, nil, manager, statistics, nil)
	lease, err := manager.Acquire("", nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	body := io.NopCloser(strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n"))
	peek, firstFrameErr, readErr := protocol.PeekAndPrepareStream(body, nil)
	if firstFrameErr != nil || readErr != nil {
		t.Fatalf("预检流失败：firstFrameErr=%v readErr=%v", firstFrameErr, readErr)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(ctx)
	handler.streamToClient(request, ctx, response, body, lease, peek, "big-pickle", "chat_completions", time.Now())

	counters := statistics.Counters()
	if counters.SuccessfulRequests != 0 || counters.FailedRequests != 0 {
		t.Fatalf("客户端取消不应计入上游成功或失败：%+v", counters)
	}
	if strings.Contains(response.Body.String(), "upstream_stream_error") {
		t.Fatalf("客户端取消不应追加上游错误事件：%s", response.Body.String())
	}
}

func TestAggregateToClientCountsTerminalFailure(t *testing.T) {
	cfg := &config.Config{StreamTimeout: time.Minute}
	manager, err := egress.NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	statistics := store.New("", nil)
	handler := NewHandler(cfg, nil, manager, statistics, nil)
	lease, err := manager.Acquire("", nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	body := io.NopCloser(strings.NewReader("data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n"))
	peek, firstFrameErr, readErr := protocol.PeekAndPrepareStream(body, nil)
	if firstFrameErr != nil || readErr != nil {
		t.Fatalf("预检流失败：firstFrameErr=%v readErr=%v", firstFrameErr, readErr)
	}
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	handler.aggregateToClient(request, context.Background(), response, body, lease, peek, protocol.CollectResponsesAPI, nil, "big-pickle", "responses", time.Now())

	if response.Code != http.StatusBadGateway {
		t.Fatalf("缺少终止事件应返回502，实际=%d", response.Code)
	}
	counters := statistics.Counters()
	if counters.SuccessfulRequests != 0 || counters.FailedRequests != 1 {
		t.Fatalf("聚合失败统计错误：%+v", counters)
	}
}

func TestStreamToClientTerminalOutcomes(t *testing.T) {
	for _, test := range []struct {
		name           string
		endpoint       string
		stream         string
		wantSuccess    uint64
		wantFailure    uint64
		cancelUpstream bool
	}{
		{
			name:        "Chat所有候选结束后可以省略DONE",
			endpoint:    "chat_completions",
			stream:      "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
			wantSuccess: 1,
		},
		{
			name:        "Responses失败终态计入失败",
			endpoint:    "responses",
			stream:      "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"message\":\"failed\"}}}\n\n",
			wantFailure: 1,
		},
		{
			name:           "服务端context取消仍计入上游失败",
			endpoint:       "chat_completions",
			stream:         "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n",
			wantFailure:    1,
			cancelUpstream: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := &config.Config{StreamTimeout: time.Minute}
			manager, err := egress.NewManager(cfg, 0, nil, nil)
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			statistics := store.New("", nil)
			handler := NewHandler(cfg, nil, manager, statistics, nil)
			lease, err := manager.Acquire("", nil)
			if err != nil {
				t.Fatalf("Acquire: %v", err)
			}
			body := io.NopCloser(strings.NewReader(test.stream))
			peek, firstFrameErr, readErr := protocol.PeekAndPrepareStream(body, nil)
			if firstFrameErr != nil || readErr != nil {
				t.Fatalf("预检流失败：firstFrameErr=%v readErr=%v", firstFrameErr, readErr)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if test.cancelUpstream {
				cancel()
			}
			response := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, "/v1/test", nil)
			handler.streamToClient(request, ctx, response, body, lease, peek, "big-pickle", test.endpoint, time.Now())

			counters := statistics.Counters()
			if counters.SuccessfulRequests != test.wantSuccess || counters.FailedRequests != test.wantFailure {
				t.Fatalf("终态统计错误：%+v", counters)
			}
			if test.wantSuccess == 1 && strings.Contains(response.Body.String(), "upstream_stream_error") {
				t.Fatalf("正常完成流被误报截断：%s", response.Body.String())
			}
		})
	}
}

func TestStreamIOErrorsCountDespiteResultingCancellation(t *testing.T) {
	for _, failFlush := range []bool{false, true} {
		t.Run(fmt.Sprintf("failFlush=%v", failFlush), func(t *testing.T) {
			cfg := &config.Config{StreamTimeout: time.Minute}
			manager, err := egress.NewManager(cfg, 0, nil, nil)
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			statistics := store.New("", nil)
			handler := NewHandler(cfg, nil, manager, statistics, nil)
			lease, err := manager.Acquire("", nil)
			if err != nil {
				t.Fatalf("Acquire: %v", err)
			}
			body := io.NopCloser(strings.NewReader("data: [DONE]\n\n"))
			peek, firstFrameErr, readErr := protocol.PeekAndPrepareStream(body, nil)
			if firstFrameErr != nil || readErr != nil {
				t.Fatalf("预检流失败：firstFrameErr=%v readErr=%v", firstFrameErr, readErr)
			}
			clientCtx, cancelClient := context.WithCancel(context.Background())
			defer cancelClient()
			ctx, cancel := context.WithTimeout(clientCtx, time.Minute)
			defer cancel()
			response := &failingIORecorder{ResponseRecorder: httptest.NewRecorder(), cancel: cancelClient, failFlush: failFlush}
			request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(clientCtx)
			handler.streamToClient(request, ctx, response, body, lease, peek, "big-pickle", "chat_completions", time.Now())

			counters := statistics.Counters()
			if counters.SuccessfulRequests != 0 || counters.FailedRequests != 1 {
				t.Fatalf("I/O错误统计错误：%+v", counters)
			}
		})
	}
}

func TestStreamToClientExtendsExpiredDeadlineForErrorFrame(t *testing.T) {
	cfg := &config.Config{StreamTimeout: time.Minute}
	manager, err := egress.NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	statistics := store.New("", nil)
	handler := NewHandler(cfg, nil, manager, statistics, nil)
	lease, err := manager.Acquire("", nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	body := io.NopCloser(strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n"))
	peek, firstFrameErr, readErr := protocol.PeekAndPrepareStream(body, nil)
	if firstFrameErr != nil || readErr != nil {
		t.Fatalf("预检流失败：firstFrameErr=%v readErr=%v", firstFrameErr, readErr)
	}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	response := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	handler.streamToClient(request, ctx, response, body, lease, peek, "big-pickle", "chat_completions", time.Now())

	if !response.deadline.After(time.Now()) {
		t.Fatalf("错误帧仍使用过期的写截止时间：%v", response.deadline)
	}
	if !strings.Contains(response.Body.String(), "upstream_stream_error") {
		t.Fatalf("超时后未写出错误事件：%s", response.Body.String())
	}
}

func TestAggregateToClientIgnoresClientCancellation(t *testing.T) {
	cfg := &config.Config{StreamTimeout: time.Minute}
	manager, err := egress.NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	statistics := store.New("", nil)
	handler := NewHandler(cfg, nil, manager, statistics, nil)
	lease, err := manager.Acquire("", nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	body := io.NopCloser(strings.NewReader("data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n"))
	peek, firstFrameErr, readErr := protocol.PeekAndPrepareStream(body, nil)
	if firstFrameErr != nil || readErr != nil {
		t.Fatalf("预检流失败：firstFrameErr=%v readErr=%v", firstFrameErr, readErr)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(ctx)
	response := httptest.NewRecorder()
	handler.aggregateToClient(request, ctx, response, body, lease, peek, protocol.CollectResponsesAPI, nil, "big-pickle", "responses", time.Now())

	counters := statistics.Counters()
	if counters.SuccessfulRequests != 0 || counters.FailedRequests != 0 {
		t.Fatalf("聚合阶段客户端取消不应计入成功或失败：%+v", counters)
	}
}
