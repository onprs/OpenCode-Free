package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/onprs/OpenCode-Free/internal/protocol"
)

// Snapshot 保存一次成功发现的免费模型不可变快照，供高并发无锁读取。
type Snapshot struct {
	Models       []json.RawMessage
	ModelIDs     []string
	IDSet        map[string]struct{}
	ListResponse []byte
	UpdatedAt    time.Time
}

// Discovery 负责周期拉取并缓存 OpenCode 免费模型目录。
type Discovery struct {
	modelsURL       string
	defaultModel    string
	defaultOverride string
	userAgent       string
	interval        time.Duration
	clientFunc      func() *http.Client
	logger          *slog.Logger

	snap atomic.Pointer[Snapshot]

	sfMu     sync.Mutex
	sfInProg bool
	sfDone   chan struct{}
	sfErr    error
}

// New 创建免费模型发现器。
func New(modelsURL, defaultModel, defaultOverride, channel, version, clientName string, interval time.Duration, clientFunc func() *http.Client, logger *slog.Logger) *Discovery {
	if logger == nil {
		logger = slog.Default()
	}
	if defaultModel == "" {
		defaultModel = "big-pickle"
	}
	d := &Discovery{
		modelsURL:       modelsURL,
		defaultModel:    defaultModel,
		defaultOverride: defaultOverride,
		userAgent:       protocol.UserAgent(channel, version, clientName),
		interval:        interval,
		clientFunc:      clientFunc,
		logger:          logger,
	}
	emptyResp, _ := json.Marshal(map[string]any{
		"object": "list",
		"data":   []any{},
	})
	d.snap.Store(&Snapshot{
		Models:       []json.RawMessage{},
		ModelIDs:     []string{},
		IDSet:        map[string]struct{}{},
		ListResponse: emptyResp,
	})
	return d
}

// Current 返回当前缓存的不可变快照。
func (d *Discovery) Current() *Snapshot {
	return d.snap.Load()
}

// ResolveModel 校验请求的模型名称，为空或不在当前已发现免费目录时回退至默认模型。
func (d *Discovery) ResolveModel(requested string) string {
	snap := d.snap.Load()
	if requested != "" {
		if len(snap.IDSet) == 0 {
			return requested
		}
		if _, ok := snap.IDSet[requested]; ok {
			return requested
		}
	}
	return d.DefaultModel()
}

// DefaultModel 返回当前生效的默认免费模型。
func (d *Discovery) DefaultModel() string {
	if d.defaultOverride != "" {
		return d.defaultOverride
	}
	snap := d.snap.Load()
	if len(snap.ModelIDs) > 0 {
		return snap.ModelIDs[0]
	}
	return d.defaultModel
}

// Start 启动后台周期刷新协程（首轮立即异步执行，不阻塞主服务启动）。
func (d *Discovery) Start(ctx context.Context) {
	go func() {
		_ = d.RefreshOnce(ctx)
		ticker := time.NewTicker(d.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = d.RefreshOnce(ctx)
			}
		}
	}()
}

// RefreshOnce 执行一次目录拉取与免费模型筛选，并发调用自动合并。
func (d *Discovery) RefreshOnce(ctx context.Context) error {
	d.sfMu.Lock()
	if d.sfInProg {
		ch := d.sfDone
		d.sfMu.Unlock()
		select {
		case <-ch:
			return d.sfErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	d.sfInProg = true
	d.sfDone = make(chan struct{})
	d.sfMu.Unlock()

	err := d.doRefresh(ctx)

	d.sfMu.Lock()
	d.sfErr = err
	d.sfInProg = false
	close(d.sfDone)
	d.sfMu.Unlock()
	return err
}

func (d *Discovery) doRefresh(ctx context.Context) error {
	reqCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, d.modelsURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer public")
	req.Header.Set("User-Agent", d.userAgent)

	hc := http.DefaultClient
	if d.clientFunc != nil {
		if custom := d.clientFunc(); custom != nil {
			hc = custom
		}
	}

	resp, err := hc.Do(req)
	if err != nil {
		d.logger.Warn("免费模型目录刷新失败，保留已有缓存", "error", err, "cached_count", len(d.Current().ModelIDs))
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("catalog upstream returned HTTP %d", resp.StatusCode)
		d.logger.Warn("免费模型目录状态码异常，保留已有缓存", "status", resp.StatusCode, "cached_count", len(d.Current().ModelIDs))
		return err
	}

	rawBody, err := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
	if err != nil {
		return err
	}

	rawModels, ids, err := ParseFreeModelsRaw(rawBody)
	if err != nil {
		d.logger.Warn("解析免费模型目录失败，保留已有缓存", "error", err)
		return err
	}
	if len(rawModels) == 0 {
		d.logger.Warn("上游目录未检出免费模型，保留已有缓存", "url", d.modelsURL)
		return nil
	}

	idSet := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		idSet[id] = struct{}{}
	}
	listResp, err := json.Marshal(struct {
		Object string            `json:"object"`
		Data   []json.RawMessage `json:"data"`
	}{
		Object: "list",
		Data:   rawModels,
	})
	if err != nil {
		return err
	}

	d.snap.Store(&Snapshot{
		Models:       rawModels,
		ModelIDs:     ids,
		IDSet:        idSet,
		ListResponse: listResp,
		UpdatedAt:    time.Now(),
	})
	d.logger.Info("免费模型目录已更新", "free_models", len(ids))
	return nil
}

// ParseFreeModelsRaw 解析上游目录 JSON 并完整保留每条免费 chat 模型的全部原始字段。
func ParseFreeModelsRaw(payload []byte) ([]json.RawMessage, []string, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		var check any
		if err := json.Unmarshal(payload, &check); err != nil {
			return nil, nil, err
		}
		return []json.RawMessage{}, []string{}, nil
	}

	var wrapper struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(trimmed, &wrapper); err != nil {
		return nil, nil, err
	}
	dataTrimmed := bytes.TrimSpace(wrapper.Data)
	if len(dataTrimmed) == 0 || dataTrimmed[0] != '[' {
		return []json.RawMessage{}, []string{}, nil
	}

	var items []json.RawMessage
	if err := json.Unmarshal(dataTrimmed, &items); err != nil {
		return nil, nil, err
	}

	var outModels []json.RawMessage
	var outIDs []string
	seen := make(map[string]struct{})

	for _, item := range items {
		var decoded map[string]any
		dec := json.NewDecoder(bytes.NewReader(item))
		dec.UseNumber()
		if err := dec.Decode(&decoded); err != nil || decoded == nil {
			continue
		}
		id, ok := decoded["id"].(string)
		if !ok || id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		if rawType, exists := decoded["type"]; exists && rawType != nil {
			tStr, isStr := rawType.(string)
			if !isStr || tStr != "chat" {
				continue
			}
		}
		if !IsFreeModelMap(decoded) {
			continue
		}
		seen[id] = struct{}{}
		cloned := make(json.RawMessage, len(item))
		copy(cloned, item)
		outModels = append(outModels, cloned)
		outIDs = append(outIDs, id)
	}
	if outModels == nil {
		outModels = []json.RawMessage{}
		outIDs = []string{}
	}
	return outModels, outIDs, nil
}

// IsFreeModelMap 校验模型字典是否所有计费维度均为数值 0（严格拒绝布尔值或缺失 cost）。
func IsFreeModelMap(model map[string]any) bool {
	cost, ok := model["cost"].(map[string]any)
	if !ok || cost == nil {
		return false
	}
	text, ok := cost["text"].(map[string]any)
	if !ok || text == nil {
		return false
	}
	inputCost, ok := text["input"].(map[string]any)
	if !ok || inputCost == nil {
		return false
	}
	outputCost, ok := text["output"].(map[string]any)
	if !ok || outputCost == nil {
		return false
	}
	if !isNumericZero(inputCost["price"]) || !isNumericZero(outputCost["price"]) {
		return false
	}
	return !hasAnyNonZeroPrice(cost)
}

func isNumericZero(v any) bool {
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		return err == nil && f == 0
	case float64:
		return n == 0
	case int:
		return n == 0
	case int64:
		return n == 0
	default:
		return false
	}
}

func isNumericNonZero(v any) bool {
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		return err == nil && f != 0
	case float64:
		return n != 0
	case int:
		return n != 0
	case int64:
		return n != 0
	default:
		return false
	}
}

func hasAnyNonZeroPrice(v any) bool {
	switch val := v.(type) {
	case map[string]any:
		for k, child := range val {
			if k == "price" && isNumericNonZero(child) {
				return true
			}
			if hasAnyNonZeroPrice(child) {
				return true
			}
		}
	case []any:
		for _, item := range val {
			if hasAnyNonZeroPrice(item) {
				return true
			}
		}
	}
	return false
}
