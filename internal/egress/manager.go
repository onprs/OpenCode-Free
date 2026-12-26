package egress

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash/fnv"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/onprs/OpenCode-Free/internal/config"
)

// ErrNoOutboundProxy 表示开启了强制代理模式但当前不存在可用的健康出口代理。
var ErrNoOutboundProxy = errors.New("no healthy outbound proxy available")

const rotationExecutionTimeout = 5 * time.Minute

// rotationResult 是单次轮换完成后的不可变结果。
type rotationResult struct {
	ip  string
	ok  bool
	err error
}

// rotationFlight 在 done 关闭后向任意数量等待方广播本轮专属结果。
type rotationFlight struct {
	done   chan struct{}
	result rotationResult
}

// rejectOutboundRoundTripper 在强制代理模式下阻断意外裸直连。
type rejectOutboundRoundTripper struct{}

func (rejectOutboundRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, ErrNoOutboundProxy
}

var noOutboundProxyClient = &http.Client{Transport: rejectOutboundRoundTripper{}}

// NodeKind 区分出口节点类型。
type NodeKind string

const (
	KindProxy  NodeKind = "proxy"
	KindWARP   NodeKind = "warp"
	KindDirect NodeKind = "direct"
)

// NodeState 表示出口节点的健康与配额状态。
type NodeState string

const (
	StateHealthy        NodeState = "healthy"
	StateCooldown       NodeState = "cooldown"
	StateQuotaExhausted NodeState = "quota_exhausted"
	StateUnhealthy      NodeState = "unhealthy"
	StateRotating       NodeState = "rotating"
)

// Node 封装单个上游出站通道及其专属连接池与流计数。
type Node struct {
	ID        string
	Kind      NodeKind
	ProxyURL  string
	Client    *http.Client
	Transport *UpstreamTransport

	activeStreams atomic.Int64

	mu        sync.RWMutex
	state     NodeState
	recoverAt time.Time
	rotating  bool
}

// ActiveStreams 返回当前正在通过该节点传输的活跃请求/SSE 流数量。
func (n *Node) ActiveStreams() int64 {
	return n.activeStreams.Load()
}

// IsAvailable 判断节点在给定时刻是否处于可调度状态。
func (n *Node) IsAvailable(now time.Time) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.isAvailableLocked(now)
}

func (n *Node) isAvailableLocked(now time.Time) bool {
	if n.rotating {
		return false
	}
	if n.state == StateHealthy {
		return true
	}
	if !n.recoverAt.IsZero() && !now.Before(n.recoverAt) {
		n.state = StateHealthy
		n.recoverAt = time.Time{}
		return true
	}
	return false
}

// tryAcquire 在同一临界区内确认可用并占用流，避免冻结与租约计数交错。
func (n *Node) tryAcquire(now time.Time) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.isAvailableLocked(now) {
		return false
	}
	n.activeStreams.Add(1)
	return true
}

// StateSnapshot 返回节点当前状态的只读视图。
func (n *Node) StateSnapshot(now time.Time) (NodeState, time.Time) {
	_ = n.IsAvailable(now)
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.rotating {
		return StateRotating, n.recoverAt
	}
	return n.state, n.recoverAt
}

// freezeRotation 只冻结调度，不覆盖健康报告可能并发更新的状态。
func (n *Node) freezeRotation() {
	n.mu.Lock()
	n.rotating = true
	n.mu.Unlock()
}

// unfreezeRotation 失败时保留冻结期间的最新健康状态，成功时才明确恢复健康。
func (n *Node) unfreezeRotation(healthy bool) {
	n.mu.Lock()
	if healthy {
		n.state = StateHealthy
		n.recoverAt = time.Time{}
	}
	n.rotating = false
	n.mu.Unlock()
}

func (n *Node) setState(st NodeState, recoverAt time.Time) {
	n.mu.Lock()
	n.state = st
	n.recoverAt = recoverAt
	n.mu.Unlock()
}

// CloseIdleConnections 清理该节点底层连接池的所有空闲连接。
func (n *Node) CloseIdleConnections() {
	if n.Transport != nil {
		n.Transport.CloseIdleConnections()
	}
}

// Lease 代表一次请求持有的出口节点流租约，释放时自动递减活跃计数并唤醒排空等待协程。
type Lease struct {
	Node     *Node
	mgr      *Manager
	released atomic.Bool
}

// Release 幂等释放流租约。
func (l *Lease) Release() {
	if l == nil || !l.released.CompareAndSwap(false, true) {
		return
	}
	rem := l.Node.activeStreams.Add(-1)
	if l.mgr != nil {
		l.mgr.onLeaseReleased(l.Node, rem)
	}
}

// IPHistoryObserver 在每次确认新的公网出口 IP 时回调持久化存储。
type IPHistoryObserver func(ip string, loc LocationInfo, rotations uint64)

// LocationProbe 查询公网 IP 的地理位置，可在测试中注入确定性实现。
type LocationProbe func(ctx context.Context, client *http.Client, ip string) LocationInfo

// NodeSummary 用于监控与仪表盘展示出口池概况。
type NodeSummary struct {
	ID            string    `json:"id"`
	Kind          NodeKind  `json:"kind"`
	State         NodeState `json:"state"`
	ActiveStreams int64     `json:"active_streams"`
	RecoverAt     string    `json:"recover_at,omitempty"`
}

// Manager 负责管理多源出口池、会话亲和选路、429 配额隔离及无锁流排空 WARP 换 IP。
type Manager struct {
	cfg           *config.Config
	logger        *slog.Logger
	observer      IPHistoryObserver
	locationProbe LocationProbe

	poolMu          sync.RWMutex
	proxyNodes      []*Node
	proxyByURL      map[string]*Node
	lastStatCheckAt time.Time
	fileModTimes    map[string]time.Time
	poolLoadedOnce  bool
	rrCounter       atomic.Uint64

	warpNode       *Node
	warpPortOnline atomic.Bool
	warpBinPath    string
	serveLocalHTTP bool

	directNode *Node

	publicSnap atomic.Pointer[PublicIPSnapshot]

	// 刷新彼此串行；轮换代际使轮换前启动的慢刷新不能提交旧快照或历史。
	publicIPRefreshMu  sync.Mutex
	publicIPCommitMu   sync.Mutex
	publicIPGeneration uint64

	drainMu   sync.Mutex
	drainCond *sync.Cond

	rotMu         sync.Mutex
	rotInProg     bool
	rotFlight     *rotationFlight
	lastRotateAt  time.Time
	rotationCount atomic.Uint64
}

// NewManager 初始化智能出口管理器。
func NewManager(cfg *config.Config, initialRotations uint64, observer IPHistoryObserver, logger *slog.Logger, probes ...LocationProbe) (*Manager, error) {
	if logger == nil {
		logger = slog.Default()
	}
	locationProbe := ProbeLocation
	if len(probes) > 0 && probes[0] != nil {
		locationProbe = probes[0]
	}
	m := &Manager{
		cfg:           cfg,
		logger:        logger,
		observer:      observer,
		locationProbe: locationProbe,
		proxyByURL:    make(map[string]*Node),
		fileModTimes:  make(map[string]time.Time),
		warpBinPath:   FindWarpBinary(),
	}
	m.drainCond = sync.NewCond(&m.drainMu)
	m.rotationCount.Store(initialRotations)
	m.publicSnap.Store(&PublicIPSnapshot{
		IP:       "Unknown",
		Location: UnknownLocation(),
	})

	directTr, err := NewUpstreamTransport("", cfg.TLSCompatMode, cfg.UpstreamBunPath)
	if err != nil {
		return nil, err
	}
	m.directNode = &Node{
		ID:        "direct",
		Kind:      KindDirect,
		Client:    &http.Client{Transport: directTr},
		Transport: directTr,
		state:     StateHealthy,
	}

	if cfg.WARPEnabled && cfg.WARPProxyAddr != "" {
		warpURL := "socks5://" + cfg.WARPProxyAddr
		warpTr, err := NewUpstreamTransport(warpURL, cfg.TLSCompatMode, cfg.UpstreamBunPath)
		if err == nil {
			m.warpNode = &Node{
				ID:        "warp-socks5",
				Kind:      KindWARP,
				ProxyURL:  warpURL,
				Client:    &http.Client{Transport: warpTr},
				Transport: warpTr,
				state:     StateHealthy,
			}
			m.warpPortOnline.Store(isTCPPortOpen(cfg.WARPProxyAddr, 250*time.Millisecond))
		}
	}

	m.ReloadProxyList(true)
	return m, nil
}

// SetServingLocalRotatorHTTP 标记当前进程本身正监听本地 Rotator HTTP 端口，防止远程回退自调用死锁。
func (m *Manager) SetServingLocalRotatorHTTP(serving bool) {
	m.rotMu.Lock()
	m.serveLocalHTTP = serving
	m.rotMu.Unlock()
}

// Start 启动后台出口探活、公网 IP 缓存刷新及可选周期性 WARP 轮换协程。
func (m *Manager) Start(ctx context.Context) {
	go func() {
		m.RefreshPublicIP(ctx, false)

		probeTicker := time.NewTicker(10 * time.Second)
		defer probeTicker.Stop()

		var rotChan <-chan time.Time
		if m.cfg.PeriodicRotationInterval > 0 {
			rotTicker := time.NewTicker(m.cfg.PeriodicRotationInterval)
			defer rotTicker.Stop()
			rotChan = rotTicker.C
		}

		ipRefreshTicks := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-probeTicker.C:
				if m.warpNode != nil && m.cfg.WARPProxyAddr != "" {
					wasOnline := m.warpPortOnline.Load()
					nowOnline := isTCPPortOpen(m.cfg.WARPProxyAddr, 250*time.Millisecond)
					m.warpPortOnline.Store(nowOnline)
					if !wasOnline && nowOnline {
						m.warpNode.setState(StateHealthy, time.Time{})
						go m.RefreshPublicIP(ctx, false)
					}
				}
				ipRefreshTicks++
				if ipRefreshTicks >= 30 {
					ipRefreshTicks = 0
					go m.RefreshPublicIP(ctx, false)
				}
			case <-rotChan:
				if m.ActiveProtectedStreams() > 0 {
					m.logger.Info("检测到活跃 SSE 流，推迟本轮定时 IP 轮换")
					continue
				}
				_, _, _ = m.TriggerRotation(ctx, "scheduled_interval", false)
			}
		}
	}()
}

// CatalogHTTPClient 返回用于拉取模型目录的优先健康客户端。
func (m *Manager) CatalogHTTPClient() *http.Client {
	now := time.Now()
	m.ReloadProxyList(false)

	m.poolMu.RLock()
	for _, n := range m.proxyNodes {
		if n.IsAvailable(now) {
			m.poolMu.RUnlock()
			return n.Client
		}
	}
	m.poolMu.RUnlock()

	if m.warpNode != nil && m.warpPortOnline.Load() && m.warpNode.IsAvailable(now) {
		return m.warpNode.Client
	}
	if m.cfg.RequireOutboundProxy || !m.directNode.IsAvailable(now) {
		return noOutboundProxyClient
	}
	return m.directNode.Client
}

// Acquire 为上游请求分配一个健康的出口节点并返回流租约。
func (m *Manager) Acquire(affinityKey string, excludeIDs map[string]struct{}) (*Lease, error) {
	now := time.Now()
	m.ReloadProxyList(false)

	isExcluded := func(id string) bool {
		if len(excludeIDs) == 0 {
			return false
		}
		_, ok := excludeIDs[id]
		return ok
	}

	// 1. 优先从自定义代理池中分配健康节点（兼顾会话亲和与故障漂移）
	m.poolMu.RLock()
	if len(m.proxyNodes) > 0 {
		healthy := make([]*Node, 0, len(m.proxyNodes))
		for _, n := range m.proxyNodes {
			if !isExcluded(n.ID) && n.IsAvailable(now) {
				healthy = append(healthy, n)
			}
		}
		if len(healthy) > 0 {
			var chosen *Node
			if affinityKey != "" {
				h := fnv.New64a()
				_, _ = h.Write([]byte(affinityKey))
				chosen = healthy[h.Sum64()%uint64(len(healthy))]
			} else {
				idx := m.rrCounter.Add(1) - 1
				chosen = healthy[idx%uint64(len(healthy))]
			}
			chosen.activeStreams.Add(1)
			m.poolMu.RUnlock()
			return &Lease{Node: chosen, mgr: m}, nil
		}
	}
	m.poolMu.RUnlock()

	// 2. 尝试本地 WARP SOCKS5 代理节点
	if m.warpNode != nil && m.warpPortOnline.Load() && !isExcluded(m.warpNode.ID) && m.warpNode.tryAcquire(now) {
		return &Lease{Node: m.warpNode, mgr: m}, nil
	}

	// 3. 强制代理模式下，远程 Rotator 的存在并不代表本机拥有健康代理。
	if m.cfg.RequireOutboundProxy {
		return nil, ErrNoOutboundProxy
	}

	// 4. 仅在默认路由节点未排除且健康时回退。
	if !isExcluded(m.directNode.ID) && m.directNode.tryAcquire(now) {
		return &Lease{Node: m.directNode, mgr: m}, nil
	}

	return nil, ErrNoOutboundProxy
}

// Report429 根据上游 429 类别更新节点状态：配额耗尽隔离至 UTC 次日零点，速率限流按 Retry-After 冷却。
func (m *Manager) Report429(node *Node, category string, retryAfter *int) {
	if node == nil {
		return
	}
	now := time.Now()
	if category == "quota" {
		nextUTCReset := time.Date(now.UTC().Year(), now.UTC().Month(), now.UTC().Day()+1, 0, 0, 5, 0, time.UTC)
		recoverAt := nextUTCReset
		if retryAfter != nil && *retryAfter > 0 {
			candidate := now.Add(time.Duration(*retryAfter) * time.Second)
			if candidate.Before(recoverAt) {
				recoverAt = candidate
			}
		}
		node.setState(StateQuotaExhausted, recoverAt)
		return
	}

	cooldown := 45 * time.Second
	if retryAfter != nil && *retryAfter > 0 {
		cooldown = time.Duration(*retryAfter) * time.Second
	}
	node.setState(StateCooldown, now.Add(cooldown))
}

// ReportTransportError 在连接代理或上游网络失败时短暂隔离故障代理节点。
func (m *Manager) ReportTransportError(node *Node) {
	if node == nil || node.Kind == KindDirect {
		return
	}
	node.CloseIdleConnections()
	node.setState(StateUnhealthy, time.Now().Add(30*time.Second))
}

// HasAlternateHealthyNode 判断排除当前失败节点后池中是否还有其他立即可用的健康出口。
func (m *Manager) HasAlternateHealthyNode(excludeIDs map[string]struct{}) bool {
	now := time.Now()
	m.ReloadProxyList(false)

	m.poolMu.RLock()
	for _, n := range m.proxyNodes {
		if _, excluded := excludeIDs[n.ID]; !excluded && n.IsAvailable(now) {
			m.poolMu.RUnlock()
			return true
		}
	}
	m.poolMu.RUnlock()

	if m.warpNode != nil && m.warpPortOnline.Load() {
		if _, excluded := excludeIDs[m.warpNode.ID]; !excluded && m.warpNode.IsAvailable(now) {
			return true
		}
	}
	if m.cfg.RequireOutboundProxy {
		return false
	}
	if _, excluded := excludeIDs[m.directNode.ID]; !excluded && m.directNode.IsAvailable(now) {
		return true
	}
	return false
}

// CanRotateWARP 判断当前环境是否具备执行 WARP 换 IP 的条件。
func (m *Manager) CanRotateWARP() bool {
	if !m.cfg.WARPEnabled {
		return false
	}
	return m.warpBinPath != "" || m.cfg.WARPRotatorURL != ""
}

// ActiveProtectedStreams 返回当前受 WARP 换 IP 影响的活跃流总数。
func (m *Manager) ActiveProtectedStreams() int64 {
	var total int64
	if m.warpNode != nil {
		total += m.warpNode.ActiveStreams()
	}
	if m.protectsDirectStreams() {
		total += m.directNode.ActiveStreams()
	}
	return total
}

func (m *Manager) protectsDirectStreams() bool {
	return m.cfg.WARPEnabled && (m.cfg.WARPRotatorURL != "" || m.warpBinPath != "")
}

func (m *Manager) onLeaseReleased(node *Node, remaining int64) {
	if remaining <= 0 && (node.Kind == KindWARP || node.Kind == KindDirect) {
		m.drainMu.Lock()
		m.drainCond.Broadcast()
		m.drainMu.Unlock()
	}
}

func (m *Manager) waitProtectedStreamsDrain(ctx context.Context, timeout time.Duration) bool {
	if m.ActiveProtectedStreams() <= 0 {
		return true
	}
	done := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(done)
		m.drainMu.Lock()
		defer m.drainMu.Unlock()
		for m.ActiveProtectedStreams() > 0 {
			select {
			case <-stop:
				return
			default:
			}
			m.drainCond.Wait()
		}
	}()

	stopWaiting := func() {
		close(stop)
		m.drainMu.Lock()
		m.drainCond.Broadcast()
		m.drainMu.Unlock()
		<-done
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
		return true
	case <-ctx.Done():
		stopWaiting()
		return false
	case <-timer.C:
		stopWaiting()
		return m.ActiveProtectedStreams() <= 0
	}
}

// TriggerRotation 触发出口公网 IP 轮换（内置 Singleflight 合并并发请求、冷却防抖与活跃流安全排空）。
func (m *Manager) TriggerRotation(ctx context.Context, reason string, force bool) (string, bool, error) {
	m.rotMu.Lock()
	if m.rotInProg {
		flight := m.rotFlight
		m.rotMu.Unlock()
		return waitRotationResult(ctx, flight)
	}

	now := time.Now()
	if !force && m.cfg.RotateCooldown > 0 && !m.lastRotateAt.IsZero() && now.Sub(m.lastRotateAt) < m.cfg.RotateCooldown {
		m.rotMu.Unlock()
		m.logger.Info("处于 IP 轮换冷却窗口内，跳过重复触发", "cooldown", m.cfg.RotateCooldown, "reason", reason)
		return "", false, nil
	}

	m.rotInProg = true
	flight := &rotationFlight{done: make(chan struct{})}
	m.rotFlight = flight
	m.lastRotateAt = now
	serveLocal := m.serveLocalHTTP

	execCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rotationExecutionTimeout)
	go func() {
		defer cancel()
		newIP, ok, err := m.executeRotation(execCtx, reason, serveLocal)
		result := rotationResult{ip: newIP, ok: ok, err: err}

		m.rotMu.Lock()
		if !ok {
			// 轮换未成功时清除冷却时间戳，允许下一次请求继续尝试
			m.lastRotateAt = time.Time{}
		}
		m.rotInProg = false
		flight.result = result
		close(flight.done)
		m.rotMu.Unlock()
	}()
	m.rotMu.Unlock()

	return waitRotationResult(ctx, flight)
}

func waitRotationResult(ctx context.Context, flight *rotationFlight) (string, bool, error) {
	select {
	case <-flight.done:
		return flight.result.ip, flight.result.ok, flight.result.err
	case <-ctx.Done():
		return "", false, ctx.Err()
	}
}

// isSelfRotatorURL 精确识别当前进程监听的 Rotator 地址，避免放宽主机名匹配造成误判。
func isSelfRotatorURL(rawURL, listenAddr string) bool {
	target, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || target.Hostname() == "" {
		return false
	}
	listenHost, listenPort, err := net.SplitHostPort(strings.TrimSpace(listenAddr))
	if err != nil {
		return false
	}
	targetPort := target.Port()
	if targetPort == "" {
		switch strings.ToLower(target.Scheme) {
		case "http":
			targetPort = "80"
		case "https":
			targetPort = "443"
		}
	}
	if targetPort == "" || targetPort != listenPort {
		return false
	}

	normalizeHost := func(host string) string {
		host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
		if zone := strings.LastIndexByte(host, '%'); zone >= 0 {
			host = host[:zone]
		}
		return host
	}
	targetHost := normalizeHost(target.Hostname())
	listenHost = normalizeHost(listenHost)
	targetIP := net.ParseIP(targetHost)
	listenIP := net.ParseIP(listenHost)
	wildcardListen := listenHost == "" || (listenIP != nil && listenIP.IsUnspecified())
	if wildcardListen {
		if targetIP != nil && (targetIP.IsLoopback() || targetIP.IsUnspecified()) {
			return true
		}
		if targetHost == "localhost" {
			return true
		}
		hostname, err := os.Hostname()
		return err == nil && targetHost == normalizeHost(hostname)
	}
	if listenIP != nil {
		if targetIP != nil {
			return targetIP.Equal(listenIP)
		}
		return targetHost == "localhost" && listenIP.IsLoopback()
	}
	if targetIP != nil && targetIP.IsLoopback() && listenHost == "localhost" {
		return true
	}
	if targetHost == "localhost" {
		return listenHost == "localhost"
	}
	return targetHost == listenHost
}

func (m *Manager) executeRotation(ctx context.Context, reason string, serveLocalHTTP bool) (string, bool, error) {
	// 冻结只阻止新流，健康报告仍写入独立状态，失败解冻时不得用旧备份覆盖。
	protected := make([]*Node, 0, 2)
	if m.warpNode != nil {
		protected = append(protected, m.warpNode)
	}
	if m.protectsDirectStreams() {
		protected = append(protected, m.directNode)
	}
	for _, node := range protected {
		node.freezeRotation()
	}
	succeeded := false
	defer func() {
		if succeeded {
			return
		}
		for _, node := range protected {
			node.unfreezeRotation(false)
		}
	}()
	completeSuccess := func() {
		// 先发布新代际和计数，旧刷新随后提交时必须失效。
		m.publicIPCommitMu.Lock()
		m.publicIPGeneration++
		m.rotationCount.Add(1)
		m.publicIPCommitMu.Unlock()
		succeeded = true
		for _, node := range protected {
			node.unfreezeRotation(true)
		}
	}

	if m.ActiveProtectedStreams() > 0 {
		m.logger.Info("等待活跃 SSE 流完成后执行 IP 轮换", "active_streams", m.ActiveProtectedStreams(), "timeout", m.cfg.DrainTimeout)
		if !m.waitProtectedStreamsDrain(ctx, m.cfg.DrainTimeout) {
			m.logger.Warn("等待活跃流排空超时，为保护进行中的流取消本次轮换")
			return "", false, errors.New("active streaming flow drain timed out")
		}
	}

	oldSnap := m.CurrentPublicIP()
	oldIP := oldSnap.IP
	if oldIP == "Unknown" {
		oldIP = ""
	}

	// 路径 A/B 仅在显式启用 WARP 时执行，静态代理轮换不受该开关限制。
	if m.cfg.WARPEnabled {
		// 路径 A：已配置远程 WARP Rotator 服务
		if m.cfg.WARPRotatorURL != "" && !(serveLocalHTTP && isSelfRotatorURL(m.cfg.WARPRotatorURL, m.cfg.RotatorListenAddr)) {
			verifiedIP, err := rotateViaRemoteService(ctx, m.cfg.WARPRotatorURL, m.cfg.RotatorToken)
			if err == nil {
				completeSuccess()
				m.afterRotationSuccess(ctx, verifiedIP)
				m.logger.Info("通过远程轮换节点完成公网 IP 切换", "new_ip", verifiedIP, "reason", reason)
				return verifiedIP, true, nil
			}
			m.logger.Warn("远程轮换节点调用失败，尝试本地回退", "error", err)
		}

		// 路径 B：调用本地 warp-cli
		if m.warpBinPath != "" {
			useProxyMode := !m.cfg.InDocker || m.cfg.WARPProxyAddr != ""
			if m.cfg.InDocker && !m.warpPortOnline.Load() {
				// 容器内以全局 TUN (mode warp) 运行时保持原模式
				useProxyMode = false
			}
			proxyPort := "40000"
			if _, p, err := net.SplitHostPort(m.cfg.WARPProxyAddr); err == nil && p != "" {
				proxyPort = p
			}

			probeClient := m.directNode.Client
			resetFn := func() {
				m.directNode.CloseIdleConnections()
				if m.warpNode != nil {
					m.warpNode.CloseIdleConnections()
				}
			}
			if useProxyMode && m.warpNode != nil {
				probeClient = m.warpNode.Client
			}
			if oldIP == "" {
				// 启动缓存尚未就绪时先建立真实基线，禁止把未知到任意IP当作轮换成功。
				oldIP = ProbePublicIP(ctx, probeClient)
			}

			newIP, err := rotateLocalWarpCLI(ctx, m.warpBinPath, useProxyMode, proxyPort, oldIP, probeClient, resetFn, m.logger)
			if err == nil && newIP != "" {
				if useProxyMode && m.cfg.WARPProxyAddr != "" {
					m.warpPortOnline.Store(isTCPPortOpen(m.cfg.WARPProxyAddr, 300*time.Millisecond))
				}
				completeSuccess()
				m.afterRotationSuccess(ctx, newIP)
				m.logger.Info("本地 WARP 公网 IP 切换成功", "new_ip", newIP, "reason", reason)
				return newIP, true, nil
			}
			if err != nil {
				m.logger.Warn("本地 WARP 轮换失败", "error", err)
			}
		}
	}

	// 路径 C：仅将静态代理实际探测到不同公网 IP 记为成功。
	if m.ProxyPoolSize() > 1 {
		probeClient := m.staticProxyHTTPClient()
		if probeClient != nil && oldIP != "" {
			newIP := strings.TrimSpace(ProbePublicIP(ctx, probeClient))
			oldParsedIP := net.ParseIP(oldIP)
			newParsedIP := net.ParseIP(newIP)
			if oldParsedIP != nil && newParsedIP != nil && !newParsedIP.Equal(oldParsedIP) {
				completeSuccess()
				m.afterRotationSuccess(ctx, newIP)
				m.logger.Info("静态代理池完成公网 IP 切换", "new_ip", newIP, "reason", reason)
				return newIP, true, nil
			}
		}
		m.logger.Warn("静态代理池轮换后公网 IP 未发生有效变化", "old_ip", oldIP)
	}

	return "", false, errors.New("all IP rotation methods unavailable or failed")
}

func (m *Manager) staticProxyHTTPClient() *http.Client {
	now := time.Now()
	m.poolMu.RLock()
	defer m.poolMu.RUnlock()
	for _, node := range m.proxyNodes {
		if node.IsAvailable(now) {
			return node.Client
		}
	}
	return nil
}

func (m *Manager) afterRotationSuccess(ctx context.Context, verifiedIP string) {
	if m.warpNode != nil {
		m.warpNode.CloseIdleConnections()
	}
	m.directNode.CloseIdleConnections()

	probeClient := m.CatalogHTTPClient()
	if verifiedIP == "" {
		verifiedIP = ProbePublicIP(ctx, probeClient)
	}
	loc := m.locationProbe(ctx, probeClient, verifiedIP)
	if verifiedIP == "" {
		verifiedIP = "Unknown"
	}
	m.publicIPCommitMu.Lock()
	defer m.publicIPCommitMu.Unlock()
	rotations := m.rotationCount.Load()
	m.publicSnap.Store(&PublicIPSnapshot{
		IP:        verifiedIP,
		Location:  loc,
		UpdatedAt: time.Now(),
	})
	if m.observer != nil && verifiedIP != "Unknown" {
		m.observer(verifiedIP, loc, rotations)
	}
}

// RefreshPublicIP 串行刷新公网出口快照，并拒绝提交轮换前启动的旧结果。
func (m *Manager) RefreshPublicIP(ctx context.Context, recordHistory bool) PublicIPSnapshot {
	// 在排队前记录代际，等待锁期间发生的轮换同样会使本次调用失效。
	m.publicIPCommitMu.Lock()
	generation := m.publicIPGeneration
	m.publicIPCommitMu.Unlock()

	m.publicIPRefreshMu.Lock()
	defer m.publicIPRefreshMu.Unlock()
	m.publicIPCommitMu.Lock()
	stale := generation != m.publicIPGeneration
	m.publicIPCommitMu.Unlock()
	if stale {
		return m.CurrentPublicIP()
	}

	probeClient := m.CatalogHTTPClient()
	ip := ProbePublicIP(ctx, probeClient)
	var remoteRot uint64
	if ip == "" && m.cfg.WARPEnabled && m.cfg.WARPRotatorURL != "" {
		if remoteIP, rotations, ok := queryRemoteRotatorStatus(ctx, m.cfg.WARPRotatorURL); ok && remoteIP != "" {
			ip = remoteIP
			remoteRot = rotations
		}
	}
	if ip == "" {
		m.publicIPCommitMu.Lock()
		defer m.publicIPCommitMu.Unlock()
		if generation != m.publicIPGeneration {
			return m.CurrentPublicIP()
		}
		cur := m.publicSnap.Load()
		if cur != nil && cur.IP != "Unknown" {
			return *cur
		}
		return PublicIPSnapshot{IP: "Unknown", Location: UnknownLocation(), UpdatedAt: time.Now()}
	}

	prev := m.publicSnap.Load()
	var loc LocationInfo
	if prev != nil && prev.IP == ip && prev.Location.Country != "Unknown" {
		loc = prev.Location
	} else {
		loc = m.locationProbe(ctx, probeClient, ip)
	}

	m.publicIPCommitMu.Lock()
	defer m.publicIPCommitMu.Unlock()
	if generation != m.publicIPGeneration {
		return m.CurrentPublicIP()
	}
	if remoteRot > m.rotationCount.Load() {
		m.rotationCount.Store(remoteRot)
	}
	rotations := m.rotationCount.Load()
	snap := &PublicIPSnapshot{
		IP:        ip,
		Location:  loc,
		UpdatedAt: time.Now(),
	}
	m.publicSnap.Store(snap)

	if m.observer != nil && (recordHistory || prev == nil || prev.IP == "Unknown") {
		m.observer(ip, loc, rotations)
	}
	return *snap
}

// CurrentPublicIP 无锁读取缓存的公网 IP 快照（零网络阻塞）。
func (m *Manager) CurrentPublicIP() PublicIPSnapshot {
	snap := m.publicSnap.Load()
	if snap == nil {
		return PublicIPSnapshot{IP: "Unknown", Location: UnknownLocation()}
	}
	return *snap
}

// RotationCount 返回累计成功执行的 IP 轮换次数。
func (m *Manager) RotationCount() uint64 {
	return m.rotationCount.Load()
}

// RotatorOnline 判断当前是否存在可用的轮换驱动或静态代理池（>1 节点）。
func (m *Manager) RotatorOnline() bool {
	if m.cfg.WARPEnabled && (m.warpBinPath != "" || m.cfg.WARPRotatorURL != "") {
		return true
	}
	return m.ProxyPoolSize() > 1
}

// ProxyPoolSize 返回当前已加载的出站代理池大小。
func (m *Manager) ProxyPoolSize() int {
	m.ReloadProxyList(false)
	m.poolMu.RLock()
	defer m.poolMu.RUnlock()
	return len(m.proxyNodes)
}

// Summaries 返回所有出口节点的状态摘要。
func (m *Manager) Summaries() []NodeSummary {
	now := time.Now()
	m.ReloadProxyList(false)

	var out []NodeSummary
	m.poolMu.RLock()
	for _, n := range m.proxyNodes {
		st, rec := n.StateSnapshot(now)
		s := NodeSummary{
			ID:            n.ID,
			Kind:          n.Kind,
			State:         st,
			ActiveStreams: n.ActiveStreams(),
		}
		if !rec.IsZero() && rec.After(now) {
			s.RecoverAt = rec.UTC().Format(time.RFC3339)
		}
		out = append(out, s)
	}
	m.poolMu.RUnlock()

	if m.warpNode != nil && (m.warpPortOnline.Load() || m.warpBinPath != "") {
		st, rec := m.warpNode.StateSnapshot(now)
		if !m.warpPortOnline.Load() {
			st = StateUnhealthy
		}
		s := NodeSummary{
			ID:            m.warpNode.ID,
			Kind:          m.warpNode.Kind,
			State:         st,
			ActiveStreams: m.warpNode.ActiveStreams(),
		}
		if !rec.IsZero() && rec.After(now) {
			s.RecoverAt = rec.UTC().Format(time.RFC3339)
		}
		out = append(out, s)
	}

	st, _ := m.directNode.StateSnapshot(now)
	out = append(out, NodeSummary{
		ID:            m.directNode.ID,
		Kind:          m.directNode.Kind,
		State:         st,
		ActiveStreams: m.directNode.ActiveStreams(),
	})
	return out
}

// ReloadProxyList 支持 1 秒节流 mtime 检查的热重载代理池读取（全面兼容 CRLF/LF）。
func (m *Manager) ReloadProxyList(force bool) {
	now := time.Now()
	m.poolMu.RLock()
	if !force && m.poolLoadedOnce && now.Sub(m.lastStatCheckAt) < time.Second {
		m.poolMu.RUnlock()
		return
	}
	m.poolMu.RUnlock()

	m.poolMu.Lock()
	defer m.poolMu.Unlock()

	if !force && m.poolLoadedOnce && now.Sub(m.lastStatCheckAt) < time.Second {
		return
	}
	m.lastStatCheckAt = now

	files := []string{m.cfg.ProxyListFile}
	if m.cfg.WorkdirProxyFile != "" && m.cfg.WorkdirProxyFile != m.cfg.ProxyListFile {
		files = append(files, m.cfg.WorkdirProxyFile)
	}

	changed := force || !m.poolLoadedOnce
	curMod := make(map[string]time.Time, len(files))
	for _, f := range files {
		if f == "" {
			continue
		}
		if info, err := os.Stat(f); err == nil && !info.IsDir() {
			curMod[f] = info.ModTime()
			if prev, ok := m.fileModTimes[f]; !ok || !prev.Equal(info.ModTime()) {
				changed = true
			}
		} else if _, had := m.fileModTimes[f]; had {
			changed = true
		}
	}
	if !changed {
		return
	}

	seen := make(map[string]struct{})
	var urls []string
	addRaw := func(raw string) {
		norm, err := NormalizeProxyURL(raw)
		if err != nil || norm == "" {
			if err != nil {
				m.logger.Warn("忽略无效代理配置项", "error", err)
			}
			return
		}
		if _, dup := seen[norm]; !dup {
			seen[norm] = struct{}{}
			urls = append(urls, norm)
		}
	}

	for _, f := range files {
		if _, exists := curMod[f]; !exists {
			continue
		}
		file, err := os.Open(f)
		if err != nil {
			m.logger.Warn("读取代理池文件失败", "file", f, "error", err)
			continue
		}
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			addRaw(line)
		}
		_ = file.Close()
	}

	for _, p := range m.cfg.ProxyList {
		addRaw(p)
	}
	if m.cfg.CustomOutboundProxy != "" {
		addRaw(m.cfg.CustomOutboundProxy)
	}

	nextByURL := make(map[string]*Node, len(urls))
	nextNodes := make([]*Node, 0, len(urls))
	for i, u := range urls {
		if existing, ok := m.proxyByURL[u]; ok {
			nextByURL[u] = existing
			nextNodes = append(nextNodes, existing)
			continue
		}
		tr, err := NewUpstreamTransport(u, m.cfg.TLSCompatMode, m.cfg.UpstreamBunPath)
		if err != nil {
			m.logger.Warn("构建代理传输层失败", "error", err)
			continue
		}
		n := &Node{
			ID:        proxyNodeID(i, u),
			Kind:      KindProxy,
			ProxyURL:  u,
			Client:    &http.Client{Transport: tr},
			Transport: tr,
			state:     StateHealthy,
		}
		nextByURL[u] = n
		nextNodes = append(nextNodes, n)
	}

	// 关闭已被移除的旧代理空闲连接
	for u, oldNode := range m.proxyByURL {
		if _, kept := nextByURL[u]; !kept {
			oldNode.CloseIdleConnections()
		}
	}

	m.fileModTimes = curMod
	m.poolLoadedOnce = true
	m.proxyByURL = nextByURL
	m.proxyNodes = nextNodes
	if len(nextNodes) > 0 {
		m.logger.Info("出站代理池加载完成", "count", len(nextNodes))
	}
}

func proxyNodeID(index int, rawURL string) string {
	// 完整 URL 参与哈希以区分凭据，展示部分不包含任何用户信息。
	display := "<invalid>"
	if parsed, err := url.Parse(rawURL); err == nil {
		parsed.User = nil
		display = parsed.String()
	}
	digest := sha256.Sum256([]byte(rawURL))
	_ = index
	return "proxy:" + display + ":" + hex.EncodeToString(digest[:])
}

// CleanupWarpOnExit 在独立 rotator 模式下收到退出信号时清理本地 WARP 连接状态。
func (m *Manager) CleanupWarpOnExit() {
	if !m.cfg.WARPEnabled || m.warpBinPath == "" || !m.cfg.InDocker {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	_, _ = runWarpCmd(ctx, m.warpBinPath, 4*time.Second, "disconnect")
}
