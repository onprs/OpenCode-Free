package store

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxIPHistory = 20

var durationBuckets = [...]float64{0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0}

// ModelUsage 记录单个模型的累计调用与 Token 消耗。
type ModelUsage struct {
	Requests         uint64  `json:"requests"`
	PromptTokens     uint64  `json:"prompt_tokens"`
	CompletionTokens uint64  `json:"completion_tokens"`
	TotalTokens      uint64  `json:"total_tokens"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd"`
}

// IPRecord 记录单次出口公网 IP 变更条目。
type IPRecord struct {
	Timestamp string `json:"timestamp"`
	IP        string `json:"ip"`
	Country   string `json:"country"`
	City      string `json:"city"`
	Flag      string `json:"flag"`
}

type persistedState struct {
	RotationCount uint64                 `json:"rotation_count"`
	ModelUsage    map[string]*ModelUsage `json:"model_usage"`
	IPHistory     []IPRecord             `json:"ip_history"`
	UpdatedAt     string                 `json:"updated_at"`
}

type labelKey struct {
	Model    string
	Endpoint string
}

type histBucket struct {
	Counts [len(durationBuckets)]uint64
	Total  uint64
	Sum    float64
}

// CountersSnapshot 提供全局计数器的原子快照视图。
type CountersSnapshot struct {
	TotalRequests       uint64
	SuccessfulRequests  uint64
	RateLimitedRequests uint64
	FailedRequests      uint64
	ActiveFlows         int64
	UptimeSeconds       int64
}

// Store 维护运行期无锁/细粒度锁统计指标，并异步防抖持久化至单个 JSON 状态文件。
type Store struct {
	stateFile   string
	startupTime time.Time
	logger      *slog.Logger

	totalRequests       atomic.Uint64
	successfulRequests  atomic.Uint64
	rateLimitedRequests atomic.Uint64
	failedRequests      atomic.Uint64
	activeFlows         atomic.Int64
	dirty               atomic.Bool

	mu                 sync.RWMutex
	savedRotations     uint64
	modelUsage         map[string]*ModelUsage
	ipHistory          []IPRecord
	reqByLabel         map[labelKey]uint64
	durByLabel         map[labelKey]*histBucket
	successByModel     map[string]uint64
	rateLimitedByModel map[string]uint64

	flushMu sync.Mutex
}

// New 创建状态存储并尝试从已有的快照文件恢复累计用量与 IP 历史。
func New(stateFile string, logger *slog.Logger) *Store {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Store{
		stateFile:          stateFile,
		startupTime:        time.Now(),
		logger:             logger,
		modelUsage:         make(map[string]*ModelUsage),
		reqByLabel:         make(map[labelKey]uint64),
		durByLabel:         make(map[labelKey]*histBucket),
		successByModel:     make(map[string]uint64),
		rateLimitedByModel: make(map[string]uint64),
	}
	s.loadFromDisk()
	return s
}

func (s *Store) loadFromDisk() {
	if s.stateFile == "" {
		return
	}
	raw, err := os.ReadFile(s.stateFile)
	if err != nil {
		if !os.IsNotExist(err) {
			s.logger.Warn("读取历史状态快照失败，将以空状态启动", "file", s.stateFile, "error", err)
		}
		return
	}
	var ps persistedState
	if err := json.Unmarshal(raw, &ps); err != nil {
		s.logger.Warn("解析历史状态快照失败，将以空状态启动", "file", s.stateFile, "error", err)
		return
	}
	s.mu.Lock()
	s.savedRotations = ps.RotationCount
	if ps.ModelUsage != nil {
		for k, v := range ps.ModelUsage {
			if v != nil {
				copied := *v
				s.modelUsage[k] = &copied
			}
		}
	}
	if len(ps.IPHistory) > 0 {
		if len(ps.IPHistory) > maxIPHistory {
			ps.IPHistory = ps.IPHistory[:maxIPHistory]
		}
		s.ipHistory = append([]IPRecord(nil), ps.IPHistory...)
	}
	s.mu.Unlock()
}

// SavedRotations 返回快照中保存的历史轮换次数。
func (s *Store) SavedRotations() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.savedRotations
}

// Start 启动后台防抖持久化协程。
func (s *Store) Start(ctx context.Context) {
	if s.stateFile == "" {
		return
	}
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				_ = s.Flush()
				return
			case <-ticker.C:
				if s.dirty.CompareAndSwap(true, false) {
					if err := s.Flush(); err != nil {
						s.dirty.Store(true)
						s.logger.Warn("写入状态快照失败", "error", err)
					}
				}
			}
		}
	}()
}

// Flush 立即将当前统计数据原子写入磁盘文件。
func (s *Store) Flush() error {
	if s.stateFile == "" {
		return nil
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	s.mu.RLock()
	usageCopy := make(map[string]*ModelUsage, len(s.modelUsage))
	for k, v := range s.modelUsage {
		cp := *v
		usageCopy[k] = &cp
	}
	histCopy := append([]IPRecord(nil), s.ipHistory...)
	rot := s.savedRotations
	s.mu.RUnlock()

	ps := persistedState{
		RotationCount: rot,
		ModelUsage:    usageCopy,
		IPHistory:     histCopy,
		UpdatedAt:     time.Now().UTC().Format(time.RFC3339),
	}

	encoded, err := json.MarshalIndent(ps, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(s.stateFile)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}

	tmpFile := s.stateFile + ".tmp"
	f, err := os.OpenFile(tmpFile, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(encoded); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmpFile, s.stateFile)
}

// IncRequest 记录一次新进入的代理请求。
func (s *Store) IncRequest(model, endpoint string) {
	s.totalRequests.Add(1)
	s.mu.Lock()
	s.reqByLabel[labelKey{Model: model, Endpoint: endpoint}]++
	s.mu.Unlock()
}

// IncSuccess 记录一次上游响应成功。
func (s *Store) IncSuccess(model string) {
	s.successfulRequests.Add(1)
	s.mu.Lock()
	s.successByModel[model]++
	s.mu.Unlock()
}

// IncRateLimited 记录一次 429 限流响应。
func (s *Store) IncRateLimited(model string) {
	s.rateLimitedRequests.Add(1)
	s.mu.Lock()
	s.rateLimitedByModel[model]++
	s.mu.Unlock()
}

// IncFailed 记录一次连接或上游错误。
func (s *Store) IncFailed() {
	s.failedRequests.Add(1)
}

// AddActiveFlows 增减当前进行中的流式响应数。
func (s *Store) AddActiveFlows(delta int64) {
	s.activeFlows.Add(delta)
}

// ObserveDuration 记录请求总耗时至直方图桶。
func (s *Store) ObserveDuration(model, endpoint string, d time.Duration) {
	sec := d.Seconds()
	if sec < 0 {
		sec = 0
	}
	key := labelKey{Model: model, Endpoint: endpoint}
	s.mu.Lock()
	hb, ok := s.durByLabel[key]
	if !ok {
		hb = &histBucket{}
		s.durByLabel[key] = hb
	}
	for i, bound := range durationBuckets {
		if sec <= bound {
			hb.Counts[i]++
		}
	}
	hb.Total++
	hb.Sum += sec
	s.mu.Unlock()
}

// RecordUsage 累加指定模型的调用次数与输入/输出 Token 用量。
func (s *Store) RecordUsage(model string, promptTokens, completionTokens uint64) {
	if model == "" {
		return
	}
	s.mu.Lock()
	entry, ok := s.modelUsage[model]
	if !ok {
		entry = &ModelUsage{}
		s.modelUsage[model] = entry
	}
	entry.Requests++
	entry.PromptTokens += promptTokens
	entry.CompletionTokens += completionTokens
	entry.TotalTokens += promptTokens + completionTokens
	s.mu.Unlock()
	s.dirty.Store(true)
}

// RecordIPChange 记录新的出口公网 IP（若与最新一条 IP 相同且非强制轮换则去重跳过）。
func (s *Store) RecordIPChange(ip, country, city, flag string, rotations uint64) {
	if ip == "" || ip == "Unknown" {
		return
	}
	if flag == "" {
		flag = "🌐"
	}
	rec := IPRecord{
		Timestamp: time.Now().Format("2006-01-02 15:04:05"),
		IP:        ip,
		Country:   country,
		City:      city,
		Flag:      flag,
	}

	s.mu.Lock()
	s.savedRotations = rotations
	if len(s.ipHistory) > 0 && s.ipHistory[0].IP == ip {
		s.ipHistory[0].Country = country
		s.ipHistory[0].City = city
		s.ipHistory[0].Flag = flag
		s.mu.Unlock()
		s.dirty.Store(true)
		return
	}
	next := make([]IPRecord, 0, maxIPHistory)
	next = append(next, rec)
	for _, item := range s.ipHistory {
		if len(next) >= maxIPHistory {
			break
		}
		next = append(next, item)
	}
	s.ipHistory = next
	s.mu.Unlock()
	s.dirty.Store(true)
}

// Counters 返回当前全局计数快照。
func (s *Store) Counters() CountersSnapshot {
	return CountersSnapshot{
		TotalRequests:       s.totalRequests.Load(),
		SuccessfulRequests:  s.successfulRequests.Load(),
		RateLimitedRequests: s.rateLimitedRequests.Load(),
		FailedRequests:      s.failedRequests.Load(),
		ActiveFlows:         s.activeFlows.Load(),
		UptimeSeconds:       int64(time.Since(s.startupTime).Seconds()),
	}
}

// AllModelUsage 返回所有模型用量的深拷贝字典。
func (s *Store) AllModelUsage() map[string]ModelUsage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]ModelUsage, len(s.modelUsage))
	for k, v := range s.modelUsage {
		out[k] = *v
	}
	return out
}

// RecentIPs 返回最近 limit 条公网 IP 记录（最新在前）。
func (s *Store) RecentIPs(limit int) []IPRecord {
	if limit <= 0 || limit > maxIPHistory {
		limit = maxIPHistory
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.ipHistory) == 0 {
		return []IPRecord{}
	}
	if limit > len(s.ipHistory) {
		limit = len(s.ipHistory)
	}
	out := make([]IPRecord, limit)
	copy(out, s.ipHistory[:limit])
	return out
}

// RenderPrometheus 零外部依赖输出标准 Prometheus 文本指标格式。
func (s *Store) RenderPrometheus(warpHealthy bool) string {
	var b strings.Builder
	b.Grow(2048)

	s.mu.RLock()
	reqKeys := make([]labelKey, 0, len(s.reqByLabel))
	for k := range s.reqByLabel {
		reqKeys = append(reqKeys, k)
	}
	sort.Slice(reqKeys, func(i, j int) bool {
		if reqKeys[i].Model != reqKeys[j].Model {
			return reqKeys[i].Model < reqKeys[j].Model
		}
		return reqKeys[i].Endpoint < reqKeys[j].Endpoint
	})

	b.WriteString("# HELP proxy_requests_total Total proxied requests\n")
	b.WriteString("# TYPE proxy_requests_total counter\n")
	for _, k := range reqKeys {
		fmt.Fprintf(&b, "proxy_requests_total{model=%q,endpoint=%q} %d\n", k.Model, k.Endpoint, s.reqByLabel[k])
	}

	b.WriteString("# HELP proxy_requests_success_total Successful proxied requests\n")
	b.WriteString("# TYPE proxy_requests_success_total counter\n")
	for model, val := range s.successByModel {
		fmt.Fprintf(&b, "proxy_requests_success_total{model=%q} %d\n", model, val)
	}

	b.WriteString("# HELP proxy_requests_rate_limited_total Rate-limited requests\n")
	b.WriteString("# TYPE proxy_requests_rate_limited_total counter\n")
	for model, val := range s.rateLimitedByModel {
		fmt.Fprintf(&b, "proxy_requests_rate_limited_total{model=%q} %d\n", model, val)
	}

	b.WriteString("# HELP proxy_request_duration_seconds Request duration in seconds\n")
	b.WriteString("# TYPE proxy_request_duration_seconds histogram\n")
	for _, k := range reqKeys {
		hb, ok := s.durByLabel[k]
		if !ok {
			continue
		}
		for idx, bound := range durationBuckets {
			fmt.Fprintf(&b, "proxy_request_duration_seconds_bucket{model=%q,endpoint=%q,le=\"%g\"} %d\n", k.Model, k.Endpoint, bound, hb.Counts[idx])
		}
		fmt.Fprintf(&b, "proxy_request_duration_seconds_bucket{model=%q,endpoint=%q,le=\"+Inf\"} %d\n", k.Model, k.Endpoint, hb.Total)
		fmt.Fprintf(&b, "proxy_request_duration_seconds_sum{model=%q,endpoint=%q} %.6f\n", k.Model, k.Endpoint, hb.Sum)
		fmt.Fprintf(&b, "proxy_request_duration_seconds_count{model=%q,endpoint=%q} %d\n", k.Model, k.Endpoint, hb.Total)
	}
	s.mu.RUnlock()

	b.WriteString("# HELP proxy_active_flows Active in-flight streaming requests\n")
	b.WriteString("# TYPE proxy_active_flows gauge\n")
	fmt.Fprintf(&b, "proxy_active_flows %d\n", s.activeFlows.Load())

	b.WriteString("# HELP proxy_warp_health WARP rotator health status (1=healthy, 0=unhealthy)\n")
	b.WriteString("# TYPE proxy_warp_health gauge\n")
	healthVal := 0
	if warpHealthy {
		healthVal = 1
	}
	fmt.Fprintf(&b, "proxy_warp_health %d\n", healthVal)
	return b.String()
}
