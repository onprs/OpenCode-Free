package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/onprs/OpenCode-Free/internal/catalog"
	"github.com/onprs/OpenCode-Free/internal/config"
	"github.com/onprs/OpenCode-Free/internal/egress"
	"github.com/onprs/OpenCode-Free/internal/proxy"
	"github.com/onprs/OpenCode-Free/internal/store"
)

func TestDashboardRotateAuthorization(t *testing.T) {
	cfg := &config.Config{
		DefaultModel: "big-pickle",
		RotatorToken: "test-rotation-token",
		WARPEnabled:  false,
	}
	statistics := store.New("", nil)
	manager, err := egress.NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cat := catalog.New("", cfg.DefaultModel, "", "", "", "", time.Minute, nil, nil)
	handler := NewGatewayHandler(cfg, cat, manager, statistics, proxy.NewHandler(cfg, cat, manager, statistics, nil), nil)

	tests := []struct {
		name       string
		origin     string
		token      string
		sameOrigin bool
		wantStatus int
	}{
		{
			name:       "配置令牌后同源页面仍可轮换",
			origin:     "http://gateway.local",
			sameOrigin: true,
			wantStatus: http.StatusOK,
		},
		{
			name:       "显式令牌可用于非浏览器调用",
			token:      cfg.RotatorToken,
			wantStatus: http.StatusOK,
		},
		{
			name:       "配置令牌后无Origin不能绕过鉴权",
			sameOrigin: true,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "跨源页面即使带自定义头也不允许轮换",
			origin:     "https://attacker.invalid",
			sameOrigin: true,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "错误令牌不能覆盖同源校验",
			origin:     "http://gateway.local",
			token:      "wrong",
			sameOrigin: true,
			wantStatus: http.StatusForbidden,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://gateway.local/dashboard/rotate", nil)
			if test.sameOrigin {
				req.Header.Set("X-Requested-With", "OpenCode-Free")
			}
			if test.origin != "" {
				req.Header.Set("Origin", test.origin)
			}
			if test.token != "" {
				req.Header.Set("X-Rotator-Token", test.token)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			if response.Code != test.wantStatus {
				t.Fatalf("状态码=%d，期望=%d，响应=%s", response.Code, test.wantStatus, response.Body.String())
			}
		})
	}
}
