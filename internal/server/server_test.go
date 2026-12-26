package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onprs/OpenCode-Free/internal/catalog"
	"github.com/onprs/OpenCode-Free/internal/config"
	"github.com/onprs/OpenCode-Free/internal/egress"
	"github.com/onprs/OpenCode-Free/internal/proxy"
	"github.com/onprs/OpenCode-Free/internal/store"
)

func TestEndToEndGatewayFlowAnd429AutoRotation(t *testing.T) {
	var rotatedFlag atomic.Bool
	var upstreamCalls atomic.Int32
	var needUpgradeOnce atomic.Bool
	needUpgradeOnce.Store(true)

	// 1. 模拟远程 WARP Rotator 节点
	rotatorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/rotate" && r.Method == http.MethodPost {
			rotatedFlag.Store(true)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","verified_ip":"203.0.113.88"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer rotatorSrv.Close()

	// 2. 模拟 OpenCode 上游网关（同时验证请求头、门禁工具、426 升级自愈、429 换 IP 重试与 SSE 流）
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/inference/v1/models":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"object":"list",
				"data":[
					{"id":"big-pickle","type":"chat","cost":{"text":{"input":{"price":0},"output":{"price":0}}}}
				]
			}`))
			return

		case "/inference/openai/v1/chat/completions":
			callNum := upstreamCalls.Add(1)
			if r.Header.Get("Authorization") != "Bearer public" {
				http.Error(w, "bad auth", http.StatusForbidden)
				return
			}
			// 首次请求模拟 426 要求客户端升级次版本号
			if needUpgradeOnce.Load() {
				if !strings.Contains(r.Header.Get("User-Agent"), "/2.6.0/") {
					w.WriteHeader(http.StatusUpgradeRequired)
					return
				}
				needUpgradeOnce.Store(false)
			}

			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			tools, _ := body["tools"].([]any)
			hasReadTool := false
			for _, item := range tools {
				tool, _ := item.(map[string]any)
				fn, _ := tool["function"].(map[string]any)
				if fn["name"] == "read" {
					hasReadTool = true
					break
				}
			}
			if !hasReadTool {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":{"type":"FreeTierError","message":"OpenCode's free tier can only be used from within OpenCode"}}`))
				return
			}

			// 尚未换 IP 前模拟返回 429 FreeUsageLimitError
			if !rotatedFlag.Load() {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "120")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":{"type":"FreeUsageLimitError","message":"Free usage limit reached."}}`))
				return
			}

			_ = callNum
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_, _ = fmt.Fprintln(w, `data: {"id":"chat-ok","created":1700000000,"model":"big-pickle","choices":[{"delta":{"role":"assistant","content":"Hello "}}]}`)
			_, _ = fmt.Fprintln(w)
			if fl != nil {
				fl.Flush()
			}
			_, _ = fmt.Fprintln(w, `data: {"choices":[{"delta":{"content":"Go!"},"finish_reason":"stop"}]}`)
			_, _ = fmt.Fprintln(w)
			_, _ = fmt.Fprintln(w, `data: {"choices":[],"usage":{"prompt_tokens":15,"completion_tokens":5}}`)
			_, _ = fmt.Fprintln(w)
			_, _ = fmt.Fprintln(w, `data: [DONE]`)
			_, _ = fmt.Fprintln(w)
			if fl != nil {
				fl.Flush()
			}
		}
	}))
	defer upstreamSrv.Close()

	tmpDir := t.TempDir()
	stateFile := filepath.Join(tmpDir, "state.json")
	cfg := &config.Config{
		DataDir:              tmpDir,
		StateFile:            stateFile,
		ProxyListFile:        filepath.Join(tmpDir, "proxies.txt"),
		OpenCodeTargetBase:   upstreamSrv.URL + "/inference/openai/v1",
		ChatCompletionsURL:   upstreamSrv.URL + "/inference/openai/v1/chat/completions",
		ResponsesURL:         upstreamSrv.URL + "/inference/openai/v1/responses",
		AnthropicMessagesURL: upstreamSrv.URL + "/inference/anthropic/v1/messages",
		ModelsURL:            upstreamSrv.URL + "/inference/v1/models",
		DefaultModel:         "big-pickle",
		DiscoveryInterval:    time.Minute,
		StreamTimeout:        30 * time.Second,
		ClientChannel:        "latest",
		ClientVersion:        "2.5.1",
		ClientName:           "cli",
		Workspace:            "/workspace",
		WARPEnabled:          true,
		WARPRotatorURL:       rotatorSrv.URL,
		RotateOn429:          true,
		RotateCooldown:       time.Second,
		DrainTimeout:         5 * time.Second,
		MaxBodyBytes:         2 * 1024 * 1024,
	}

	st := store.New(stateFile, nil)
	eg, err := egress.NewManager(cfg, st.SavedRotations(), func(ip string, loc egress.LocationInfo, rotations uint64) {
		st.RecordIPChange(ip, loc.Country, loc.City, loc.Flag, rotations)
	}, nil, func(context.Context, *http.Client, string) egress.LocationInfo {
		return egress.UnknownLocation()
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	cat := catalog.New(cfg.ModelsURL, cfg.DefaultModel, "", cfg.ClientChannel, cfg.ClientVersion, cfg.ClientName, time.Minute, eg.CatalogHTTPClient, nil)
	if err := cat.RefreshOnce(context.Background()); err != nil {
		t.Fatalf("RefreshOnce: %v", err)
	}

	px := proxy.NewHandler(cfg, cat, eg, st, nil)
	gw := httptest.NewServer(NewGatewayHandler(cfg, cat, eg, st, px, nil))
	defer gw.Close()

	// 验证 /health 与 /v1/models
	resp, err := http.Get(gw.URL + "/health")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/health failed: status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	resp, err = http.Get(gw.URL + "/v1/models")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/v1/models failed")
	}
	modelsRaw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(modelsRaw), "big-pickle") {
		t.Fatalf("expected big-pickle in /v1/models: %s", string(modelsRaw))
	}

	// 验证非流式请求自动经历 426 自愈 -> 429 自动换 IP -> 重试成功聚合
	nonStreamReq := `{"model":"big-pickle","messages":[{"role":"user","content":"hi"}],"stream":false}`
	resp, err = http.Post(gw.URL+"/v1/chat/completions", "application/json", strings.NewReader(nonStreamReq))
	if err != nil {
		t.Fatalf("POST chat/completions non-stream: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 after 426+429 recovery, got %d: %s", resp.StatusCode, string(bodyBytes))
	}
	if !strings.Contains(string(bodyBytes), "Hello Go!") {
		t.Fatalf("unexpected non-stream content: %s", string(bodyBytes))
	}
	if eg.RotationCount() != 1 {
		t.Fatalf("expected rotation_count=1, got %d", eg.RotationCount())
	}

	// 验证流式请求透传同样能旁路统计 Token 用量！
	streamReq := `{"model":"big-pickle","messages":[{"role":"user","content":"hi"}],"stream":true}`
	resp, err = http.Post(gw.URL+"/v1/chat/completions", "application/json", strings.NewReader(streamReq))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST chat/completions stream failed: %v", err)
	}
	streamBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !bytes.Contains(streamBytes, []byte("Hello ")) || !bytes.Contains(streamBytes, []byte("[DONE]")) {
		t.Fatalf("unexpected SSE stream output: %s", string(streamBytes))
	}

	usage := st.AllModelUsage()["big-pickle"]
	if usage.Requests != 2 || usage.TotalTokens != 40 {
		t.Fatalf("expected both non-stream and stream requests counted (2 reqs, 40 tokens), got %+v", usage)
	}
	counters := st.Counters()
	if counters.SuccessfulRequests != 2 || counters.FailedRequests != 0 {
		t.Fatalf("最终请求统计应为2次成功、0次失败，实际=%+v", counters)
	}

	// 验证状态快照持久化与重新加载恢复
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush state.json: %v", err)
	}
	stReloaded := store.New(stateFile, nil)
	if stReloaded.AllModelUsage()["big-pickle"].TotalTokens != 40 || stReloaded.SavedRotations() != 1 {
		t.Fatalf("persisted state reload mismatch: usage=%+v rot=%d", stReloaded.AllModelUsage(), stReloaded.SavedRotations())
	}

	// 验证 Prometheus 文本格式指标与 Dashboard 渲染
	reqProm, _ := http.NewRequest(http.MethodGet, gw.URL+"/metrics", nil)
	reqProm.Header.Set("Accept", "text/plain")
	respProm, err := http.DefaultClient.Do(reqProm)
	if err != nil || respProm.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics prometheus failed")
	}
	promBody, _ := io.ReadAll(respProm.Body)
	_ = respProm.Body.Close()
	if !bytes.Contains(promBody, []byte("proxy_requests_total")) {
		t.Fatalf("expected prometheus output, got: %s", string(promBody))
	}

	respDash, err := http.Get(gw.URL + "/dashboard")
	if err != nil || respDash.StatusCode != http.StatusOK {
		t.Fatalf("GET /dashboard failed")
	}
	_ = respDash.Body.Close()
}
