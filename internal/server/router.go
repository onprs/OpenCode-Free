package server

import (
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/onprs/OpenCode-Free/internal/catalog"
	"github.com/onprs/OpenCode-Free/internal/config"
	"github.com/onprs/OpenCode-Free/internal/egress"
	"github.com/onprs/OpenCode-Free/internal/proxy"
	"github.com/onprs/OpenCode-Free/internal/server/web"
	"github.com/onprs/OpenCode-Free/internal/store"
)

// NewGatewayHandler 构建 OpenCode-Free 主网关 HTTP 路由与中间件链。
func NewGatewayHandler(
	cfg *config.Config,
	cat *catalog.Discovery,
	eg *egress.Manager,
	st *store.Store,
	px *proxy.Handler,
	logger *slog.Logger,
) http.Handler {
	mux := http.NewServeMux()

	// AI 兼容推理与目录端点
	mux.HandleFunc("POST /v1/chat/completions", withAPIAuth(cfg.APIAuthKey, px.ServeChatCompletions))
	mux.HandleFunc("POST /v1/messages", withAPIAuth(cfg.APIAuthKey, px.ServeAnthropicMessages))
	mux.HandleFunc("POST /v1/responses", withAPIAuth(cfg.APIAuthKey, px.ServeResponses))
	mux.HandleFunc("GET /v1/models", withAPIAuth(cfg.APIAuthKey, func(w http.ResponseWriter, r *http.Request) {
		snap := cat.Current()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(snap.ListResponse)
	}))

	// 探活与运维指标端点
	healthHandler := func(w http.ResponseWriter, r *http.Request) {
		counters := st.Counters()
		snap := cat.Current()
		writeJSON(w, http.StatusOK, map[string]any{
			"status":                  "healthy",
			"timestamp":               time.Now().Unix(),
			"uptime_seconds":          counters.UptimeSeconds,
			"discovered_models_count": len(snap.ModelIDs),
			"outbound_proxy_count":    eg.ProxyPoolSize(),
			"rotator_online":          eg.RotatorOnline(),
		})
	}
	mux.HandleFunc("GET /health", healthHandler)
	mux.HandleFunc("GET /status", healthHandler)

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		accept := strings.ToLower(r.Header.Get("Accept"))
		if strings.Contains(accept, "text/plain") || strings.Contains(accept, "openmetrics") {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(st.RenderPrometheus(eg.RotatorOnline())))
			return
		}

		counters := st.Counters()
		ipSnap := eg.CurrentPublicIP()
		catSnap := cat.Current()
		writeJSON(w, http.StatusOK, map[string]any{
			"total_requests":        counters.TotalRequests,
			"successful_requests":   counters.SuccessfulRequests,
			"rate_limited_requests": counters.RateLimitedRequests,
			"failed_requests":       counters.FailedRequests,
			"active_flows":          counters.ActiveFlows,
			"rotation_count":        eg.RotationCount(),
			"outbound_proxy_count":  eg.ProxyPoolSize(),
			"verified_public_ip":    ipSnap.IP,
			"location":              ipSnap.Location,
			"uptime_seconds":        counters.UptimeSeconds,
			"discovered_models":     catSnap.ModelIDs,
		})
	})

	// Web 监控面板端点
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/dashboard", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("GET /dashboard", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(web.DashboardHTML)
	})
	mux.HandleFunc("GET /dashboard/stats", func(w http.ResponseWriter, r *http.Request) {
		counters := st.Counters()
		ipSnap := eg.CurrentPublicIP()
		catSnap := cat.Current()
		rotOnline := eg.RotatorOnline()
		rotStatus := "unavailable"
		if rotOnline {
			rotStatus = "online"
		}
		var rotCount any
		if rotOnline || eg.RotationCount() > 0 {
			rotCount = eg.RotationCount()
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"verified_ip":           ipSnap.IP,
			"location":              ipSnap.Location,
			"total_requests":        counters.TotalRequests,
			"successful_requests":   counters.SuccessfulRequests,
			"rate_limited_requests": counters.RateLimitedRequests,
			"active_flows":          counters.ActiveFlows,
			"outbound_proxy_count":  eg.ProxyPoolSize(),
			"rotation_count":        rotCount,
			"rotator_status":        rotStatus,
			"uptime_seconds":        counters.UptimeSeconds,
			"active_models_count":   len(catSnap.Models),
			"models":                catSnap.Models,
			"model_usage":           st.AllModelUsage(),
			"recent_ips":            st.RecentIPs(10),
			"egress_nodes":          eg.Summaries(),
		})
	})
	mux.HandleFunc("POST /dashboard/rotate", func(w http.ResponseWriter, r *http.Request) {
		if !dashboardRotationAuthorized(cfg.RotatorToken, r) {
			writeJSON(w, http.StatusForbidden, map[string]any{"status": "forbidden"})
			return
		}
		newIP, ok, _ := eg.TriggerRotation(r.Context(), "manual_dashboard_trigger", true)
		statusStr := "failed"
		if ok {
			statusStr = "success"
		}
		if newIP == "" {
			newIP = eg.CurrentPublicIP().IP
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":      statusStr,
			"verified_ip": newIP,
		})
	})

	return withRecovery(logger, withCORS(cfg.CORSAllowOrigins, mux))
}

// NewRotatorHandler 构建独立 rotator 子命令的远程控制 HTTP 服务（兼容 :8001 /health /status /rotate）。
func NewRotatorHandler(cfg *config.Config, eg *egress.Manager, st *store.Store, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":     "healthy",
			"current_ip": eg.CurrentPublicIP().IP,
			"rotations":  eg.RotationCount(),
		})
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"current_ip": eg.CurrentPublicIP().IP,
			"rotations":  eg.RotationCount(),
			"history":    st.RecentIPs(20),
		})
	})
	mux.HandleFunc("POST /rotate", func(w http.ResponseWriter, r *http.Request) {
		if !checkRotatorToken(cfg.RotatorToken, r) {
			writeJSON(w, http.StatusForbidden, map[string]any{"status": "forbidden"})
			return
		}
		newIP, ok, _ := eg.TriggerRotation(r.Context(), "remote_http_trigger", true)
		statusStr := "failed"
		if ok {
			statusStr = "success"
		}
		if newIP == "" {
			newIP = eg.CurrentPublicIP().IP
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":      statusStr,
			"verified_ip": newIP,
		})
	})

	return withRecovery(logger, mux)
}

func checkRotatorToken(expected string, r *http.Request) bool {
	if expected == "" {
		return true
	}
	got := r.Header.Get("X-Rotator-Token")
	return subtle.ConstantTimeCompare([]byte(got), []byte(expected)) == 1
}

func dashboardRotationAuthorized(expectedToken string, r *http.Request) bool {
	if expectedToken != "" {
		if r.Header.Get("X-Rotator-Token") != "" {
			return checkRotatorToken(expectedToken, r)
		}
		if strings.TrimSpace(r.Header.Get("Origin")) == "" {
			return false
		}
	}
	if r.Header.Get("X-Requested-With") != "OpenCode-Free" {
		return false
	}
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" {
		return false
	}
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	parsed, err := url.Parse(origin)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return false
	}
	return strings.EqualFold(parsed.Host, r.Host)
}

func withAPIAuth(expectedKey string, next http.HandlerFunc) http.HandlerFunc {
	if expectedKey == "" {
		return next
	}
	expectedBytes := []byte(expectedKey)
	return func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimSpace(r.Header.Get("x-api-key"))
		if auth := r.Header.Get("Authorization"); token == "" && auth != "" {
			if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
				token = strings.TrimSpace(auth[7:])
			}
		}
		if subtle.ConstantTimeCompare([]byte(token), expectedBytes) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"error": map[string]any{
					"message": "Invalid API key.",
					"type":    "authentication_error",
					"code":    http.StatusUnauthorized,
				},
			})
			return
		}
		next(w, r)
	}
}

func withCORS(allowed []string, next http.Handler) http.Handler {
	if len(allowed) == 0 {
		return next
	}
	allowMap := make(map[string]struct{}, len(allowed))
	for _, origin := range allowed {
		if origin != "" && origin != "*" {
			allowMap[origin] = struct{}{}
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if _, ok := allowMap[origin]; ok {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "*")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func withRecovery(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				logger.Error("捕获未处理异常", "panic", rec, "path", r.URL.Path)
				writeJSON(w, http.StatusInternalServerError, map[string]any{
					"error": map[string]any{
						"message": "Internal server error",
						"type":    "internal_error",
						"code":    http.StatusInternalServerError,
					},
				})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
