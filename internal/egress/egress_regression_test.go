package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onprs/OpenCode-Free/internal/config"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func testHTTPResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func publicIPTestClient(ip string) *http.Client {
	return &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "api.ipify.org" {
			body := "{}"
			if ip != "" {
				body = `{"ip":` + strconvQuote(ip) + `}`
			}
			return testHTTPResponse(http.StatusOK, body), nil
		}
		return testHTTPResponse(http.StatusServiceUnavailable, ""), nil
	})}
}

func strconvQuote(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func newRegressionManager(t *testing.T, cfg *config.Config) *Manager {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mgr, err := NewManager(cfg, 0, nil, logger, func(context.Context, *http.Client, string) LocationInfo {
		return LocationInfo{Country: "Test", CountryCode: "TS", City: "Deterministic"}
	})
	if err != nil {
		t.Fatalf("创建出口管理器失败: %v", err)
	}
	mgr.warpBinPath = ""
	mgr.directNode.Client = publicIPTestClient("")
	return mgr
}

func installStaticProxyClients(mgr *Manager, count int, client *http.Client) {
	nodes := make([]*Node, count)
	byURL := make(map[string]*Node, count)
	for i := range nodes {
		proxyURL := fmt.Sprintf("http://proxy-%d.invalid:8080", i)
		nodes[i] = &Node{
			ID:       fmt.Sprintf("proxy:test:%d", i),
			Kind:     KindProxy,
			ProxyURL: proxyURL,
			Client:   client,
			state:    StateHealthy,
		}
		byURL[proxyURL] = nodes[i]
	}
	mgr.poolMu.Lock()
	mgr.proxyNodes = nodes
	mgr.proxyByURL = byURL
	mgr.poolLoadedOnce = true
	mgr.lastStatCheckAt = time.Now()
	mgr.poolMu.Unlock()
}

func receiveRotationResult(t *testing.T, ch <-chan rotationResult) rotationResult {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(2 * time.Second):
		t.Fatal("等待轮换结果超时")
		return rotationResult{}
	}
}

// blockingDoneContext 可将等待方精确暂停在 Singleflight 结果选择之前。
type blockingDoneContext struct {
	context.Context
	called  chan struct{}
	proceed chan struct{}
	once    sync.Once
}

func (c *blockingDoneContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.called) })
	<-c.proceed
	return nil
}

func TestSingleFlightResultBelongsToItsFlight(t *testing.T) {
	var calls atomic.Int32
	firstArrived := make(chan struct{})
	releaseFirst := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		call := calls.Add(1)
		if call == 1 {
			close(firstArrived)
			<-releaseFirst
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"status":"success","verified_ip":"203.0.113.%d"}`, 70+call)
	}))
	defer server.Close()
	mgr := newRegressionManager(t, &config.Config{
		WARPEnabled:    true,
		WARPRotatorURL: server.URL,
	})

	leaderResult := make(chan rotationResult, 1)
	go func() {
		ip, ok, err := mgr.TriggerRotation(context.Background(), "flight_one", true)
		leaderResult <- rotationResult{ip: ip, ok: ok, err: err}
	}()
	select {
	case <-firstArrived:
	case <-time.After(2 * time.Second):
		t.Fatal("第一轮轮换未启动")
	}

	waitCtx := &blockingDoneContext{
		Context: context.Background(),
		called:  make(chan struct{}),
		proceed: make(chan struct{}),
	}
	followerResult := make(chan rotationResult, 1)
	go func() {
		ip, ok, err := mgr.TriggerRotation(waitCtx, "flight_one_waiter", true)
		followerResult <- rotationResult{ip: ip, ok: ok, err: err}
	}()
	select {
	case <-waitCtx.called:
	case <-time.After(2 * time.Second):
		t.Fatal("等待方未加入第一轮轮换")
	}

	close(releaseFirst)
	first := receiveRotationResult(t, leaderResult)
	if !first.ok || first.err != nil || first.ip != "203.0.113.71" {
		t.Fatalf("第一轮主调用结果异常: %+v", first)
	}
	secondIP, secondOK, secondErr := mgr.TriggerRotation(context.Background(), "flight_two", true)
	if !secondOK || secondErr != nil || secondIP != "203.0.113.72" {
		t.Fatalf("第二轮轮换结果异常: ip=%q, ok=%v, err=%v", secondIP, secondOK, secondErr)
	}

	close(waitCtx.proceed)
	follower := receiveRotationResult(t, followerResult)
	if !follower.ok || follower.err != nil || follower.ip != first.ip {
		t.Fatalf("第一轮等待方收到跨轮结果: %+v，期望地址 %q", follower, first.ip)
	}
}

func TestStaticRotationRequiresChangedPublicIP(t *testing.T) {
	for _, tc := range []struct {
		name      string
		probedIP  string
		wantOK    bool
		wantCount uint64
	}{
		{name: "公网地址变化", probedIP: "203.0.113.22", wantOK: true, wantCount: 1},
		{name: "公网地址未变", probedIP: "192.0.2.11", wantOK: false, wantCount: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{
				WARPEnabled: false,
				RotateOn429: false,
			}
			mgr := newRegressionManager(t, cfg)
			installStaticProxyClients(mgr, 2, publicIPTestClient(tc.probedIP))
			oldUpdatedAt := time.Now().Add(-time.Hour).UTC()
			oldLocation := LocationInfo{Country: "Old", CountryCode: "OL", City: "Before"}
			mgr.publicSnap.Store(&PublicIPSnapshot{
				IP:        "192.0.2.11",
				Location:  oldLocation,
				UpdatedAt: oldUpdatedAt,
			})
			var observations []string
			mgr.observer = func(ip string, _ LocationInfo, rotations uint64) {
				observations = append(observations, fmt.Sprintf("%s/%d", ip, rotations))
			}

			ip, ok, err := mgr.TriggerRotation(context.Background(), "scheduled_interval", false)
			if ok != tc.wantOK {
				t.Fatalf("scheduled_interval 轮换成功状态 = %v，错误 = %v，期望 %v", ok, err, tc.wantOK)
			}
			if tc.wantOK && (err != nil || ip != tc.probedIP) {
				t.Fatalf("轮换结果 = (%q, %v)，期望新地址 %q", ip, err, tc.probedIP)
			}
			if !tc.wantOK && err == nil {
				t.Fatal("公网地址未变化时必须返回失败")
			}
			if got := mgr.RotationCount(); got != tc.wantCount {
				t.Fatalf("轮换计数 = %d，期望 %d", got, tc.wantCount)
			}
			snapshot := mgr.CurrentPublicIP()
			if tc.wantOK {
				if snapshot.IP != tc.probedIP || len(observations) != 1 || observations[0] != tc.probedIP+"/1" {
					t.Fatalf("成功路径快照或观察记录不一致: snapshot=%+v, observations=%v", snapshot, observations)
				}
			} else if snapshot.IP != "192.0.2.11" || !snapshot.UpdatedAt.Equal(oldUpdatedAt) || len(observations) != 0 {
				t.Fatalf("失败路径不应更新快照或观察记录: snapshot=%+v, observations=%v", snapshot, observations)
			}
		})
	}
}

func TestWARPDisabledSkipsRemoteAndLocalRotation(t *testing.T) {
	t.Run("远程服务", func(t *testing.T) {
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"status":"success","verified_ip":"203.0.113.30"}`)
		}))
		defer server.Close()

		mgr := newRegressionManager(t, &config.Config{
			WARPEnabled:    false,
			WARPRotatorURL: server.URL,
		})
		_, ok, _ := mgr.executeRotation(context.Background(), "disabled_check", false)
		if ok {
			t.Fatal("禁用 WARP 后不得执行远程轮换")
		}
		if calls.Load() != 0 {
			t.Fatalf("远程轮换服务被调用 %d 次", calls.Load())
		}
	})

	t.Run("本地命令", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("该辅助命令使用 POSIX shell")
		}
		dir := t.TempDir()
		marker := filepath.Join(dir, "warp-called")
		script := filepath.Join(dir, "warp-cli")
		contents := fmt.Sprintf("#!/bin/sh\nprintf called > '%s'\n", marker)
		if err := os.WriteFile(script, []byte(contents), 0o700); err != nil {
			t.Fatalf("创建辅助命令失败: %v", err)
		}
		mgr := newRegressionManager(t, &config.Config{WARPEnabled: false})
		mgr.warpBinPath = script
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, _, _ = mgr.executeRotation(ctx, "disabled_check", false)
		if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("禁用 WARP 后仍执行了本地命令，stat 错误 = %v", err)
		}
	})
}

func TestProtectsDirectStreamsForEveryWARPDriver(t *testing.T) {
	for _, tc := range []struct {
		name        string
		warpEnabled bool
		inDocker    bool
		remote      bool
		localCLI    bool
		want        bool
	}{
		{name: "非 Docker 默认 TUN 本地命令", warpEnabled: true, localCLI: true, want: true},
		{name: "Docker 本地命令", warpEnabled: true, inDocker: true, localCLI: true, want: true},
		{name: "远程 Rotator", warpEnabled: true, remote: true, want: true},
		{name: "禁用 WARP", remote: true, localCLI: true, want: false},
		{name: "没有轮换驱动", warpEnabled: true, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{WARPEnabled: tc.warpEnabled, InDocker: tc.inDocker}
			if tc.remote {
				cfg.WARPRotatorURL = "http://rotator.invalid"
			}
			mgr := newRegressionManager(t, cfg)
			if tc.localCLI {
				mgr.warpBinPath = "/deterministic/warp-cli"
			}
			mgr.directNode.activeStreams.Store(2)
			if got := mgr.protectsDirectStreams(); got != tc.want {
				t.Fatalf("protectsDirectStreams = %v，期望 %v", got, tc.want)
			}
			wantStreams := int64(0)
			if tc.want {
				wantStreams = 2
			}
			if got := mgr.ActiveProtectedStreams(); got != wantStreams {
				t.Fatalf("ActiveProtectedStreams = %d，期望 %d", got, wantStreams)
			}
		})
	}
}

func TestCatalogDirectFallbackRequiresAvailableNode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		freeze bool
	}{
		{name: "轮换冻结", freeze: true},
		{name: "健康隔离"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newRegressionManager(t, &config.Config{})
			if tc.freeze {
				mgr.directNode.freezeRotation()
			} else {
				mgr.directNode.setState(StateCooldown, time.Now().Add(time.Hour))
			}
			client := mgr.CatalogHTTPClient()
			_, err := client.Get("http://catalog.invalid/models")
			if !errors.Is(err, ErrNoOutboundProxy) {
				t.Fatalf("不可用 direct 回退错误 = %v，期望 ErrNoOutboundProxy", err)
			}
		})
	}
}

func TestHasAlternateHealthyNodeIncludesDirect(t *testing.T) {
	for _, tc := range []struct {
		name          string
		requireProxy  bool
		excludeDirect bool
		state         NodeState
		want          bool
	}{
		{name: "健康 direct 可作为备选", state: StateHealthy, want: true},
		{name: "direct 已排除", excludeDirect: true, state: StateHealthy, want: false},
		{name: "direct 未恢复", state: StateCooldown, want: false},
		{name: "强制代理禁止 direct", requireProxy: true, state: StateHealthy, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newRegressionManager(t, &config.Config{RequireOutboundProxy: tc.requireProxy})
			recoverAt := time.Time{}
			if tc.state != StateHealthy {
				recoverAt = time.Now().Add(time.Hour)
			}
			mgr.directNode.setState(tc.state, recoverAt)
			var excluded map[string]struct{}
			if tc.excludeDirect {
				excluded = map[string]struct{}{mgr.directNode.ID: {}}
			}
			if got := mgr.HasAlternateHealthyNode(excluded); got != tc.want {
				t.Fatalf("HasAlternateHealthyNode = %v，期望 %v", got, tc.want)
			}
		})
	}
}

func TestRequiredProxyNeverFallsBackToDirect(t *testing.T) {
	mgr := newRegressionManager(t, &config.Config{
		RequireOutboundProxy: true,
		WARPRotatorURL:       "http://rotator.invalid",
	})
	var directCalls atomic.Int32
	mgr.directNode.Client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		directCalls.Add(1)
		return testHTTPResponse(http.StatusOK, "direct"), nil
	})}

	_, err := mgr.CatalogHTTPClient().Get("http://catalog.invalid/models")
	if !errors.Is(err, ErrNoOutboundProxy) {
		t.Fatalf("没有健康代理时目录请求错误 = %v，期望 ErrNoOutboundProxy", err)
	}
	if _, err := mgr.Acquire("", nil); !errors.Is(err, ErrNoOutboundProxy) {
		t.Fatalf("远程 Rotator 不能允许裸直连，Acquire 错误 = %v", err)
	}
	if directCalls.Load() != 0 {
		t.Fatalf("强制代理模式下发生 %d 次裸直连", directCalls.Load())
	}
}

func TestAcquireDirectRequiresIncludedAndHealthy(t *testing.T) {
	for _, tc := range []struct {
		name    string
		exclude bool
		state   NodeState
	}{
		{name: "显式排除", exclude: true, state: StateHealthy},
		{name: "健康恢复前", state: StateCooldown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newRegressionManager(t, &config.Config{})
			var recoverAt time.Time
			if tc.state != StateHealthy {
				recoverAt = time.Now().Add(time.Hour)
			}
			mgr.directNode.setState(tc.state, recoverAt)
			var excluded map[string]struct{}
			if tc.exclude {
				excluded = map[string]struct{}{mgr.directNode.ID: {}}
			}
			if _, err := mgr.Acquire("", excluded); !errors.Is(err, ErrNoOutboundProxy) {
				t.Fatalf("不可用直连节点不应被分配，错误 = %v", err)
			}
			if got := mgr.directNode.ActiveStreams(); got != 0 {
				t.Fatalf("失败选路不应增加活跃流，当前 = %d", got)
			}
		})
	}
}

func waitNodeState(node *Node, want NodeState) bool {
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		state, _ := node.StateSnapshot(time.Now())
		if state == want {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return false
}

func TestRotationFreezesProtectedDirectAndRestoresState(t *testing.T) {
	for _, tc := range []struct {
		name         string
		remoteStatus string
		wantOK       bool
	}{
		{name: "成功后恢复健康", remoteStatus: "success", wantOK: true},
		{name: "失败后恢复原状态", remoteStatus: "failure", wantOK: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remoteReached := make(chan struct{})
			var stateAtRemote NodeState
			var managerRef atomic.Pointer[Manager]
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				stateAtRemote, _ = managerRef.Load().directNode.StateSnapshot(time.Now())
				close(remoteReached)
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"status":%q,"verified_ip":"203.0.113.44"}`, tc.remoteStatus)
			}))
			defer server.Close()

			mgr := newRegressionManager(t, &config.Config{
				WARPEnabled:    true,
				WARPRotatorURL: server.URL,
				DrainTimeout:   time.Second,
			})
			managerRef.Store(mgr)
			recoverAt := time.Now().Add(time.Hour)
			mgr.directNode.setState(StateCooldown, recoverAt)
			mgr.directNode.activeStreams.Add(1)
			lease := &Lease{Node: mgr.directNode, mgr: mgr}

			resultCh := make(chan rotationResult, 1)
			go func() {
				ip, ok, err := mgr.TriggerRotation(context.Background(), "state_test", true)
				resultCh <- rotationResult{ip: ip, ok: ok, err: err}
			}()
			if !waitNodeState(mgr.directNode, StateRotating) {
				lease.Release()
				t.Fatal("排空前未冻结受保护的 direct 节点")
			}
			if _, err := mgr.Acquire("", nil); !errors.Is(err, ErrNoOutboundProxy) {
				t.Fatalf("冻结期间不应接受新 direct 流，错误 = %v", err)
			}
			lease.Release()
			select {
			case <-remoteReached:
			case <-time.After(2 * time.Second):
				t.Fatal("远程轮换未被调用")
			}
			result := receiveRotationResult(t, resultCh)
			if result.ok != tc.wantOK {
				t.Fatalf("轮换成功状态 = %v，错误 = %v", result.ok, result.err)
			}
			if stateAtRemote != StateRotating {
				t.Fatalf("实际轮换时 direct 状态 = %s，期望 rotating", stateAtRemote)
			}
			state, restoredRecoverAt := mgr.directNode.StateSnapshot(time.Now())
			if tc.wantOK {
				if state != StateHealthy || !restoredRecoverAt.IsZero() {
					t.Fatalf("成功后 direct 状态 = %s/%v，期望 healthy", state, restoredRecoverAt)
				}
			} else if state != StateCooldown || !restoredRecoverAt.Equal(recoverAt) {
				t.Fatalf("失败后 direct 状态 = %s/%v，期望原冷却状态/%v", state, restoredRecoverAt, recoverAt)
			}
		})
	}
}

func TestFailedRotationUnfreezeKeepsLatestHealthReport(t *testing.T) {
	for _, tc := range []struct {
		name      string
		warp      bool
		report    func(*Manager, *Node)
		wantState NodeState
		wantZero  bool
	}{
		{
			name: "429 配额报告",
			report: func(mgr *Manager, node *Node) {
				mgr.Report429(node, "quota", nil)
			},
			wantState: StateQuotaExhausted,
		},
		{
			name: "传输错误",
			warp: true,
			report: func(mgr *Manager, node *Node) {
				mgr.ReportTransportError(node)
			},
			wantState: StateUnhealthy,
		},
		{
			name: "探活恢复报告",
			warp: true,
			report: func(_ *Manager, node *Node) {
				node.setState(StateHealthy, time.Time{})
			},
			wantState: StateHealthy,
			wantZero:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remoteReached := make(chan struct{})
			releaseRemote := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				close(remoteReached)
				<-releaseRemote
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"status":"failure"}`)
			}))
			defer server.Close()
			mgr := newRegressionManager(t, &config.Config{
				WARPEnabled:    true,
				WARPRotatorURL: server.URL,
				DrainTimeout:   time.Second,
			})
			mgr.warpNode = &Node{ID: "warp-test", Kind: KindWARP, state: StateHealthy}
			node := mgr.directNode
			if tc.warp {
				node = mgr.warpNode
			}
			oldRecoverAt := time.Now().Add(2 * time.Hour)
			node.setState(StateQuotaExhausted, oldRecoverAt)
			resultCh := make(chan rotationResult, 1)
			go func() {
				ip, ok, err := mgr.TriggerRotation(context.Background(), "concurrent_health", true)
				resultCh <- rotationResult{ip: ip, ok: ok, err: err}
			}()
			select {
			case <-remoteReached:
			case <-time.After(2 * time.Second):
				t.Fatal("远程轮换未启动")
			}

			tc.report(mgr, node)
			if node.IsAvailable(time.Now()) || node.tryAcquire(time.Now()) {
				t.Fatal("冻结期间的健康报告不得恢复调度")
			}
			if state, _ := node.StateSnapshot(time.Now()); state != StateRotating {
				t.Fatalf("冻结期间状态 = %s，期望 rotating", state)
			}
			close(releaseRemote)
			result := receiveRotationResult(t, resultCh)
			if result.ok {
				t.Fatalf("模拟失败轮换却成功: %+v", result)
			}
			state, recoverAt := node.StateSnapshot(time.Now())
			if state != tc.wantState {
				t.Fatalf("失败解冻状态 = %s，期望最新报告 %s", state, tc.wantState)
			}
			if tc.wantZero && !recoverAt.IsZero() {
				t.Fatalf("健康恢复后 recoverAt = %v，期望为零", recoverAt)
			}
			if !tc.wantZero && (recoverAt.IsZero() || recoverAt.Equal(oldRecoverAt)) {
				t.Fatalf("失败解冻保留了旧 recoverAt %v，未保留最新健康报告", recoverAt)
			}
		})
	}
}

func TestRotatorSelfCallAddressMatching(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
		addr string
		want bool
	}{
		{name: "IPv4 loopback", raw: "http://127.0.0.1:8001/rotate", addr: "127.0.0.1:8001", want: true},
		{name: "localhost", raw: "http://localhost:8001", addr: ":8001", want: true},
		{name: "IPv6 loopback", raw: "http://[::1]:8001", addr: "[::]:8001", want: true},
		{name: "非通配监听不匹配loopback", raw: "http://127.0.0.1:8001", addr: "192.0.2.10:8001", want: false},
		{name: "非通配监听不匹配localhost", raw: "http://localhost:8001", addr: "192.0.2.10:8001", want: false},
		{name: "明确监听地址精确匹配", raw: "http://192.0.2.10:8001", addr: "192.0.2.10:8001", want: true},
		{name: "loopback监听匹配localhost", raw: "http://localhost:8001", addr: "127.0.0.1:8001", want: true},
		{name: "localhost监听匹配loopback", raw: "http://127.0.0.1:8001", addr: "localhost:8001", want: true},
		{name: "IPv6 loopback监听匹配localhost", raw: "http://localhost:8001", addr: "[::1]:8001", want: true},
		{name: "IPv4 unspecified", raw: "http://0.0.0.0:8001", addr: ":8001", want: true},
		{name: "IPv6 unspecified", raw: "http://[::]:8001", addr: "[::]:8001", want: true},
		{name: "默认 HTTP 端口", raw: "http://localhost", addr: ":80", want: true},
		{name: "端口不相同", raw: "http://127.0.0.1:8002", addr: ":8001", want: false},
		{name: "恶意后缀不匹配", raw: "http://127.0.0.1.evil.com:8001", addr: ":8001", want: false},
		{name: "localhost 后缀不匹配", raw: "http://localhost.evil.com:8001", addr: ":8001", want: false},
		{name: "远程主机不匹配", raw: "http://rotator.example.com:8001", addr: ":8001", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSelfRotatorURL(tc.raw, tc.addr); got != tc.want {
				t.Fatalf("isSelfRotatorURL(%q, %q) = %v，期望 %v", tc.raw, tc.addr, got, tc.want)
			}
		})
	}
	if hostname, err := os.Hostname(); err == nil && hostname != "" {
		raw := "http://" + hostname + ":8001"
		if !isSelfRotatorURL(raw, ":8001") {
			t.Fatalf("本机 hostname 未识别为自调用: %q", raw)
		}
	}
}

func TestExecuteRotationSkipsOwnRotatorEndpoint(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"success","verified_ip":"203.0.113.90"}`)
	}))
	defer server.Close()
	mgr := newRegressionManager(t, &config.Config{
		WARPEnabled:       true,
		WARPRotatorURL:    server.URL,
		RotatorListenAddr: server.Listener.Addr().String(),
	})
	if _, ok, err := mgr.executeRotation(context.Background(), "self_call", true); ok || err == nil {
		t.Fatalf("没有本地回退时自调用保护应返回失败: ok=%v, err=%v", ok, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("自调用保护仍请求了本地 Rotator %d 次", calls.Load())
	}
}

func TestSlowRefreshCannotOverwriteRotationSnapshot(t *testing.T) {
	const oldIP = "192.0.2.40"
	const newIP = "203.0.113.40"
	oldLocationStarted := make(chan struct{})
	releaseOldLocation := make(chan struct{})
	probe := func(_ context.Context, _ *http.Client, ip string) LocationInfo {
		if ip == oldIP {
			close(oldLocationStarted)
			<-releaseOldLocation
			return LocationInfo{Country: "Stale", City: "Old"}
		}
		return LocationInfo{Country: "Fresh", City: "New"}
	}
	history := make(chan string, 2)
	mgr, err := NewManager(&config.Config{}, 0, func(ip string, _ LocationInfo, rotations uint64) {
		history <- fmt.Sprintf("%s/%d", ip, rotations)
	}, slog.New(slog.NewTextHandler(io.Discard, nil)), probe)
	if err != nil {
		t.Fatalf("创建出口管理器失败: %v", err)
	}
	mgr.warpBinPath = ""
	mgr.directNode.Client = publicIPTestClient(oldIP)

	refreshResult := make(chan PublicIPSnapshot, 1)
	go func() {
		refreshResult <- mgr.RefreshPublicIP(context.Background(), true)
	}()
	select {
	case <-oldLocationStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("旧刷新未进入慢地理位置查询")
	}
	rotationDone := make(chan struct{})
	go func() {
		mgr.publicIPCommitMu.Lock()
		mgr.publicIPGeneration++
		mgr.rotationCount.Add(1)
		mgr.publicIPCommitMu.Unlock()
		mgr.afterRotationSuccess(context.Background(), newIP)
		close(rotationDone)
	}()
	select {
	case <-rotationDone:
	case <-time.After(2 * time.Second):
		close(releaseOldLocation)
		t.Fatal("轮换快照被旧刷新阻塞")
	}
	if snapshot := mgr.CurrentPublicIP(); snapshot.IP != newIP || snapshot.Location.Country != "Fresh" {
		t.Fatalf("轮换快照异常: %+v", snapshot)
	}
	close(releaseOldLocation)
	select {
	case snapshot := <-refreshResult:
		if snapshot.IP != newIP || snapshot.Location.Country != "Fresh" {
			t.Fatalf("旧刷新返回了过期快照: %+v", snapshot)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("旧刷新未结束")
	}
	if snapshot := mgr.CurrentPublicIP(); snapshot.IP != newIP || snapshot.Location.Country != "Fresh" {
		t.Fatalf("旧刷新覆盖了轮换快照: %+v", snapshot)
	}
	if len(history) != 1 {
		t.Fatalf("历史记录数量 = %d，期望只记录轮换结果", len(history))
	}
	if got := <-history; got != newIP+"/1" {
		t.Fatalf("历史记录 = %q，期望 %q", got, newIP+"/1")
	}
}

func TestLocalRotationRequiresKnownIPBaseline(t *testing.T) {
	client := publicIPTestClient("203.0.113.101")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	newIP, err := rotateLocalWarpCLI(context.Background(), "unused-warp-cli", false, "", "", client, nil, logger)
	if err == nil || newIP != "" {
		t.Fatalf("未知基线不得返回成功结果: newIP=%q err=%v", newIP, err)
	}
}

func TestDrainWaitCancellationStopsHelper(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{name: "超时"},
		{name: "取消", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newRegressionManager(t, &config.Config{
				WARPEnabled:    true,
				WARPRotatorURL: "http://rotator.invalid",
			})
			mgr.directNode.activeStreams.Add(1)
			lease := &Lease{Node: mgr.directNode, mgr: mgr}
			defer lease.Release()
			ctx, cancel := context.WithCancel(context.Background())
			if tc.cancel {
				cancel()
			} else {
				defer cancel()
			}
			if mgr.waitProtectedStreamsDrain(ctx, 5*time.Millisecond) {
				t.Fatal("仍有活跃流时不应报告排空成功")
			}
			stacks := make([]byte, 1<<20)
			length := runtime.Stack(stacks, true)
			if bytes.Contains(stacks[:length], []byte("waitProtectedStreamsDrain.func")) {
				t.Fatal("排空等待超时或取消后辅助协程仍未退出")
			}
		})
	}
}

func TestRotationExecutionOutlivesFirstCallerCancellation(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"success","verified_ip":"203.0.113.55"}`)
	}))
	defer server.Close()
	mgr := newRegressionManager(t, &config.Config{
		WARPEnabled:    true,
		WARPRotatorURL: server.URL,
	})

	ctx, cancel := context.WithCancel(context.Background())
	resultCh := make(chan rotationResult, 1)
	go func() {
		ip, ok, err := mgr.TriggerRotation(ctx, "cancel_test", true)
		resultCh <- rotationResult{ip: ip, ok: ok, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("远程轮换未被调用")
	}
	cancel()
	var result rotationResult
	select {
	case result = <-resultCh:
		close(release)
	case <-time.After(100 * time.Millisecond):
		close(release)
		result = receiveRotationResult(t, resultCh)
		t.Fatalf("首个调用方取消后未及时返回: %+v", result)
	}
	if !errors.Is(result.err, context.Canceled) {
		t.Fatalf("首个调用方错误 = %v，期望 context.Canceled", result.err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for mgr.RotationCount() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if mgr.RotationCount() != 1 || mgr.CurrentPublicIP().IP != "203.0.113.55" {
		t.Fatalf("首个调用方取消不应中止共享轮换: count=%d, snapshot=%+v", mgr.RotationCount(), mgr.CurrentPublicIP())
	}
}

func TestProxyCredentialsAreUniqueAndRedacted(t *testing.T) {
	firstURL := "http://alice:first-secret@proxy.example:8080"
	secondURL := "http://bob:second-secret@proxy.example:8080"
	firstID := proxyNodeID(0, firstURL)
	secondID := proxyNodeID(1, secondURL)
	if firstID == secondID {
		t.Fatalf("同端点不同凭据生成了相同节点 ID: %s", firstID)
	}
	for _, secret := range []string{"alice", "bob", "first-secret", "second-secret", "@"} {
		if strings.Contains(firstID+secondID, secret) {
			t.Fatalf("节点 ID 泄露用户信息 %q: %s / %s", secret, firstID, secondID)
		}
	}

	for _, invalid := range []string{
		"http://alice:first-secret@%",
		"http://alice:first-secret@",
	} {
		_, err := NormalizeProxyURL(invalid)
		if err == nil {
			t.Fatalf("无效代理地址 %q 未返回错误", invalid)
		}
		if strings.Contains(err.Error(), "alice") || strings.Contains(err.Error(), "first-secret") {
			t.Fatalf("规范化错误泄露凭据: %v", err)
		}
	}

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	_, err := NewManager(&config.Config{ProxyList: []string{"http://alice:first-secret@%"}}, 0, nil, logger)
	if err != nil {
		t.Fatalf("创建出口管理器失败: %v", err)
	}
	if strings.Contains(logs.String(), "alice") || strings.Contains(logs.String(), "first-secret") {
		t.Fatalf("无效代理日志泄露凭据: %s", logs.String())
	}
}

func TestSOCKS5IPv6DefaultPort(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{raw: "socks5://[2001:db8::1]", want: "[2001:db8::1]:1080"},
		{raw: "socks5://[2001:db8::1]:2080", want: "[2001:db8::1]:2080"},
	} {
		parsed, err := url.Parse(tc.raw)
		if err != nil {
			t.Fatalf("解析测试地址失败: %v", err)
		}
		if got := socks5ProxyAddress(parsed); got != tc.want {
			t.Fatalf("SOCKS5 地址 = %q，期望 %q", got, tc.want)
		}
	}
}
