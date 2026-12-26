package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// FindWarpBinary 在 Windows 与 Linux/macOS 标准安装路径中查找 warp-cli 可执行文件。
func FindWarpBinary() string {
	if p, err := exec.LookPath("warp-cli"); err == nil && p != "" {
		return p
	}
	var candidates []string
	if runtime.GOOS == "windows" {
		if pf := os.Getenv("ProgramFiles"); pf != "" {
			candidates = append(candidates, filepath.Join(pf, "Cloudflare", "Cloudflare WARP", "warp-cli.exe"))
		}
		if pfx86 := os.Getenv("ProgramFiles(x86)"); pfx86 != "" {
			candidates = append(candidates, filepath.Join(pfx86, "Cloudflare", "Cloudflare WARP", "warp-cli.exe"))
		}
		candidates = append(candidates,
			`C:\Program Files\Cloudflare\Cloudflare WARP\warp-cli.exe`,
			`C:\Program Files (x86)\Cloudflare\Cloudflare WARP\warp-cli.exe`,
		)
	} else {
		candidates = append(candidates,
			"/usr/bin/warp-cli",
			"/usr/local/bin/warp-cli",
			"/bin/warp-cli",
		)
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			return c
		}
	}
	return ""
}

// isTCPPortOpen 快速检测本地代理端口是否处于监听状态。
func isTCPPortOpen(addr string, timeout time.Duration) bool {
	if addr == "" {
		return false
	}
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func runWarpCmd(ctx context.Context, bin string, timeout time.Duration, args ...string) (string, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	fullArgs := make([]string, 0, len(args)+1)
	fullArgs = append(fullArgs, "--accept-tos")
	fullArgs = append(fullArgs, args...)

	cmd := exec.CommandContext(cmdCtx, bin, fullArgs...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	return out.String(), err
}

// rotateLocalWarpCLI 调用本地 warp-cli 重新注册以获取全新的出口公网 IP。
func rotateLocalWarpCLI(
	ctx context.Context,
	warpBin string,
	useProxyMode bool,
	proxyPort string,
	oldIP string,
	probeClient *http.Client,
	resetIdle func(),
	logger *slog.Logger,
) (string, error) {
	if warpBin == "" {
		return "", errors.New("warp-cli not found on host")
	}
	if oldIP == "" {
		return "", errors.New("current public IP unknown; cannot verify a distinct egress IP")
	}

	const maxAttempts = 4
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		logger.Info("执行本地 WARP 注册轮换", "attempt", attempt, "max_attempts", maxAttempts)

		_, _ = runWarpCmd(ctx, warpBin, 10*time.Second, "disconnect")
		if !sleepContext(ctx, 800*time.Millisecond) {
			return "", ctx.Err()
		}

		_, _ = runWarpCmd(ctx, warpBin, 10*time.Second, "registration", "delete")
		for i := 0; i < 10; i++ {
			if !sleepContext(ctx, 300*time.Millisecond) {
				return "", ctx.Err()
			}
			out, _ := runWarpCmd(ctx, warpBin, 5*time.Second, "registration", "show")
			if strings.Contains(out, "Missing registration") || strings.Contains(strings.ToLower(out), "missing") {
				break
			}
		}

		_, _ = runWarpCmd(ctx, warpBin, 12*time.Second, "registration", "new")
		if !sleepContext(ctx, 500*time.Millisecond) {
			return "", ctx.Err()
		}

		if useProxyMode {
			// 兼容新版与旧版 warp-cli 设置代理模式语法
			if _, err := runWarpCmd(ctx, warpBin, 8*time.Second, "mode", "proxy"); err != nil {
				_, _ = runWarpCmd(ctx, warpBin, 8*time.Second, "set-mode", "proxy")
			}
			if proxyPort != "" && proxyPort != "40000" {
				_, _ = runWarpCmd(ctx, warpBin, 8*time.Second, "proxy", "port", proxyPort)
			}
			if !sleepContext(ctx, 300*time.Millisecond) {
				return "", ctx.Err()
			}
		}

		if _, err := runWarpCmd(ctx, warpBin, 12*time.Second, "connect"); err != nil {
			logger.Warn("warp-cli connect 返回错误", "attempt", attempt, "error", err)
			continue
		}

		if !sleepContext(ctx, 2500*time.Millisecond) {
			return "", ctx.Err()
		}
		if resetIdle != nil {
			resetIdle()
		}

		newIP := ProbePublicIP(ctx, probeClient)
		if newIP != "" && newIP != oldIP {
			return newIP, nil
		}
		logger.Warn("WARP 轮换后公网 IP 未变化，准备重新注册", "attempt", attempt, "old_ip", oldIP, "new_ip", newIP)
	}

	return "", fmt.Errorf("WARP failed to obtain a distinct public IP after %d attempts", maxAttempts)
}

// rotateViaRemoteService 请求独立部署的远程 rotator HTTP 节点执行换 IP。
func rotateViaRemoteService(ctx context.Context, baseURL, token string) (string, error) {
	if baseURL == "" {
		return "", errors.New("remote rotator URL not configured")
	}
	reqCtx, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()

	endpoint := strings.TrimRight(baseURL, "/") + "/rotate"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(nil))
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "opencode-free-gateway")
	if token != "" {
		req.Header.Set("X-Rotator-Token", token)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("remote rotator returned HTTP %d", resp.StatusCode)
	}

	var data struct {
		Status     string `json:"status"`
		VerifiedIP string `json:"verified_ip"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return "", err
	}
	if data.Status != "success" {
		return "", fmt.Errorf("remote rotator reported status=%q", data.Status)
	}
	return strings.TrimSpace(data.VerifiedIP), nil
}

// queryRemoteRotatorStatus 查询远程 rotator 节点的当前状态。
func queryRemoteRotatorStatus(ctx context.Context, baseURL string) (ip string, rotations uint64, ok bool) {
	if baseURL == "" {
		return "", 0, false
	}
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/status", nil)
	if err != nil {
		return "", 0, false
	}
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", 0, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", 0, false
	}
	var payload struct {
		CurrentIP string `json:"current_ip"`
		Rotations uint64 `json:"rotations"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&payload); err != nil {
		return "", 0, false
	}
	return strings.TrimSpace(payload.CurrentIP), payload.Rotations, true
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
